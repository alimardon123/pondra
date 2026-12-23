//! A session's settings and prepared statements (round 31): `SET name = value`, `SET TIME ZONE`,
//! `RESET name | ALL`, `PREPARE name AS …`, `EXECUTE name(…)`, `DEALLOCATE name | ALL` and `DISCARD`, as in
//! Postgres. A session is a Postgres connection, or a client's `x-pondra-session` (`temp.rs`).
//!
//! - A `datafusion.*` name is one of DataFusion's options (`datafusion.execution.time_zone`,
//!   `datafusion.execution.batch_size`, …), checked as it is set. The session's queries use it,
//!   so they run on its node and aren't answered from the result cache. `datafusion.runtime.*` is
//!   the node's (its memory), not a session's.
//! - A session's own settings Pondra reads (`search_path`, `lock_timeout`, …: `SESSION`) and the node's a session may set
//!   over it (`statement_timeout`, `default_table_format`: `settings::Setting::session`) are entries of the settings
//!   table, checked as each is set: a value not of its kind, or one Pondra does another way, is refused, and so is a
//!   node's own setting, by its name or another engine's (`memory_limit`), saying how a node is given it. `SHOW ALL` and
//!   `pondra.settings` list them, with what each is now (`now`). `TIME ZONE` and `timezone` are DataFusion's
//!   `datafusion.execution.time_zone`.
//! - Any other name without a dot is Postgres's (`extra_float_digits`, `DateStyle`, …): kept and shown by `SHOW`,
//!   whatever it is, as clients set many on connect.
//! - A prepared statement is kept as its text. `EXECUTE` puts its arguments where `$1`, `$2`, …
//!   were (cast to the types `PREPARE` gave) and runs it as if it were sent: a query or a write.
use crate::answer::Kind;
use crate::settings::{session as own, Kind::{Bool, Int, List, Text, Time}, Scope, Setting, Topic, Unset::{Is, No}, Who};
use crate::store::Lake;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{LogicalPlan, SetVariable, Statement as Plan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, Expr, Reset, Set, Statement, Value, VisitorMut};
use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
use std::ops::ControlFlow;

pub const NO_SESSION: &str = "a setting or a prepared statement is a session's: a Postgres connection's, the Python or JavaScript client's (over HTTP, send x-pondra-session: <id>, 8 to 128 letters, digits, - or _), or a script's (send it with the statements that use it)";

/// Is this one of the statements kept here? (`USE`, too: the session's search path, `path.rs`.)
pub fn is(sql: &str) -> bool {
    let word = crate::text::first_word(sql).split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("").to_uppercase();
    (matches!(word.as_str(), "SET" | "RESET" | "PREPARE" | "EXECUTE" | "EXEC" | "DEALLOCATE" | "DISCARD" | "ANALYZE" | "ANALYSE" | "VACUUM" | "USE")
        && crate::runs::execute_of(sql).is_none()) // (EXECUTE TASK: the leader's)
        || crate::extension::is(sql) // (DuckDB's INSTALL, FORCE INSTALL and LOAD, and Pondra's: `extension.rs`)
}

/// What Postgres's tools send that has nothing to do here (dbt and BI tools send it, and `pgbench -i` its `v` step): `ANALYZE
/// [t]`, since statistics are kept with every write; `VACUUM` in Postgres's forms (`vacuum`), since each table's upkeep
/// (compaction, tiering) runs on its own, which a notice says, with CHECKPOINT to do it now for the whole lake. As in
/// Postgres, VACUUM refuses a transaction block (25001), and then a table it names that isn't there (42P01: `there`).
/// (`REFRESH MATERIALIZED VIEW v` is the leader's: `rerun::refresh`.)
fn upkeep(sql: &str) -> Result<Option<Upkeep>> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
    let word = |p: &mut Parser, w: &str| crate::routines::word(p, w);
    if word(&mut p, "analyze") || word(&mut p, "analyse") {
        return Ok(Some(Upkeep::Analyze));
    }
    if !word(&mut p, "vacuum") {
        return Ok(None);
    }
    let tables = vacuum(&mut p)?;
    if crate::txn::open() {
        return Err(crate::codes::coded("25001", "VACUUM cannot run inside a transaction block"));
    }
    Ok(Some(Upkeep::Vacuum(tables)))
}

/// What `upkeep` read: an ANALYZE, or a VACUUM and the tables it names (none: every table).
enum Upkeep {
    Analyze,
    Vacuum(Vec<ast::ObjectName>),
}

/// Each of a VACUUM's tables, as its asker would read it (its search path, its session's temporary tables, attached lakes,
/// its rights: `query::session_for`, as PREPARE plans its statement): one that isn't there is refused as Postgres refuses
/// it, by its name as written (42P01; 12-20 audit L9). A view or one whose plan fails otherwise is there.
async fn there(lake: &Lake, tables: &[ast::ObjectName], scope: &crate::rights::Scope) -> Result<()> {
    for name in tables {
        let probe = format!("SELECT 1 FROM {} WHERE false", crate::text::print(name));
        // (the probe is Pondra's print of the name, read as Pondra's SQL whatever the session's dialect: `query::for_printed`)
        let planned = async { crate::query::for_printed(crate::query::session_for(lake, &probe, "", None, scope).await?).state().create_logical_plan(&probe).await.map_err(anyhow::Error::from) };
        if let Err(e) = planned.await {
            if crate::codes::of(&e) == "42P01" {
                return Err(crate::codes::coded("42P01", format!("relation \"{name}\" does not exist")));
            }
        }
    }
    Ok(())
}

/// What a VACUUM says it did (`statement`).
const VACUUMED: &str = "VACUUM: nothing to do here, as each table's upkeep (compaction, tiering) runs on its own; CHECKPOINT writes every table's log into Parquet now";

/// Postgres 16's options of `VACUUM (option [value], …)`.
const VACUUM_OPTIONS: [&str; 14] = ["full", "freeze", "verbose", "analyze", "disable_page_skipping", "skip_locked", "index_cleanup", "process_main", "process_toast", "truncate", "parallel", "skip_database_stats", "only_database_stats", "buffer_usage_limit"];

/// The rest of a VACUUM after its first word, in either of Postgres's forms: `VACUUM [FULL] [FREEZE] [VERBOSE] [ANALYZE]
/// [t [(c, …)], …]` and `VACUUM (option [value], …) [t [(c, …)], …]`. An option Postgres doesn't know is refused, as
/// Postgres refuses it (42601). Its tables, for `there` to look up (ANALYZE's aren't: statistics are every table's).
fn vacuum(p: &mut Parser) -> Result<Vec<ast::ObjectName>> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let end = |p: &Parser| matches!(p.peek_token().token, Token::SemiColon | Token::EOF);
    if p.consume_token(&Token::LParen) {
        loop {
            let option = p.parse_identifier()?.value.to_lowercase();
            if !VACUUM_OPTIONS.contains(&option.as_str()) {
                return Err(crate::codes::coded("42601", format!("unrecognized \"vacuum\" option \"{option}\"")));
            }
            while !matches!(p.peek_token().token, Token::Comma | Token::RParen | Token::EOF) {
                p.next_token(); // (its value: ON, 0, 'auto', 256 kB)
            }
            if !p.consume_token(&Token::Comma) {
                break;
            }
        }
        p.expect_token(&Token::RParen)?;
    } else {
        for w in ["full", "freeze", "verbose"] {
            crate::routines::word(p, w);
        }
        let _ = crate::routines::word(p, "analyze") || crate::routines::word(p, "analyse");
    }
    let tables = match end(p) {
        true => vec![],
        false => p.parse_comma_separated(|p| {
            let name = p.parse_object_name(false)?;
            if p.consume_token(&Token::LParen) {
                p.parse_comma_separated(|p| p.parse_identifier())?;
                p.expect_token(&Token::RParen)?;
            }
            Ok(name)
        })?,
    };
    let _ = p.consume_token(&Token::SemiColon);
    p.expect_token(&Token::EOF)?;
    Ok(tables)
}

/// What a statement kept here comes to.
pub enum Done {
    Said(Kind), // (its command tag)
    Run(String),        // an `EXECUTE`: this statement, run as if sent (the front reads it: a diff call its PREPARE left is answered there)
}

/// Carry out a `SET`, `RESET`, `PREPARE`, `EXECUTE`, `DEALLOCATE` or `DISCARD` for the current session. `scope`: the asker's, whom a
/// PREPARE's query plans for (the rest plan nothing).
pub async fn statement(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Done> {
    if let Some(said) = crate::extension::statement(lake, sql).await {
        let said = said?; // (DuckDB's INSTALL and LOAD: no session needed; the notice goes to the client as the others do)
        crate::routines::heard(crate::answer::Notice::notice(said.notice));
        return Ok(Done::Said(Kind::new(said.tag)));
    }
    match upkeep(sql)? {
        Some(Upkeep::Analyze) => return Ok(Done::Said(Kind::new("ANALYZE"))),
        Some(Upkeep::Vacuum(tables)) => {
            there(lake, &tables, scope).await?;
            crate::routines::heard(crate::answer::Notice::notice(VACUUMED));
            return Ok(Done::Said(Kind::new("VACUUM")));
        }
        None => {}
    }
    let session = crate::temp::current();
    let session = || session.clone().context(NO_SESSION);
    // `USE` and `SET SCHEMA` set the session's search path (`path.rs`). sqlparser reads neither, so
    // they are taken here. The session is looked for first: a USE with none says so, by name.
    if crate::path::is_use(sql) {
        let session = session()?;
        set(&session, "search_path", crate::path::use_of(lake, sql, scope).await?)?;
        return Ok(Done::Said(Kind::new("USE")));
    }
    if let Some(schema) = crate::path::set_schema(sql) {
        set(&session()?, "search_path", schema)?;
        return Ok(Done::Said(Kind::new("SET")));
    }
    let mut parsed = crate::parsed::once(sql)?;
    ensure!(parsed.len() == 1, "one statement at a time");
    Ok(match parsed.remove(0) {
        Statement::Set(Set::SingleAssignment { variable, values, .. }) => {
            let value = values.iter().map(text).collect::<Result<Vec<_>>>()?.join(", ");
            assign(lake, &session()?, &variable.to_string(), value).await?;
            Done::Said(Kind::new("SET"))
        }
        Statement::Set(Set::SetTimeZone { value, .. }) => {
            set(&session()?, "timezone", text(&value)?)?;
            Done::Said(Kind::new("SET"))
        }
        Statement::Set(Set::MultipleAssignments { assignments }) => {
            let session = session()?;
            for a in assignments {
                assign(lake, &session, &a.name.to_string(), text(&a.value)?).await?;
            }
            Done::Said(Kind::new("SET"))
        }
        // What other statements called SET ask for is done as asked, or refused by name: a SET
        // answered and not done would be a quiet lie (principle 10).
        Statement::Set(Set::SetTransaction { modes, snapshot, session: for_session }) => {
            // SET TRANSACTION (the open transaction) and SET SESSION CHARACTERISTICS (the session's levels):
            // ADR-067 §1. An imported snapshot isn't built, so it is refused by name.
            if snapshot.is_some() {
                return Err(crate::codes::coded("0A000", "SET TRANSACTION SNAPSHOT isn't built here"));
            }
            if let Some(w) = crate::txn::modes(&modes, for_session)? {
                crate::routines::heard(crate::answer::Notice::warning(w));
            }
            Done::Said(Kind::new("SET"))
        }
        Statement::Set(Set::SetRole { role_name: None, .. }) => Done::Said(Kind::new("SET")), // (SET ROLE NONE: the sign-in's own rights, which a session always has)
        Statement::Set(Set::SetRole { role_name: Some(role), .. }) => return Err(crate::codes::coded("0A000", format!("SET ROLE {role}: {}", ROLE_IS_SIGN_INS.replacen("the role", &role.to_string(), 1)))), // (the role named: "GRANT analyst TO …")
        Statement::Set(Set::SetSessionAuthorization(_)) => return Err(crate::codes::coded("0A000", format!("SET SESSION AUTHORIZATION: {AUTHORIZATION_IS_SIGN_INS}"))),
        Statement::Set(Set::SetNames { charset_name, .. }) => {
            set(&session()?, "client_encoding", charset_name.value)?; // (Postgres's SET NAMES is client_encoding)
            Done::Said(Kind::new("SET"))
        }
        Statement::Set(Set::SetNamesDefault {}) => Done::Said(Kind::new("SET")),
        Statement::Set(Set::ParenthesizedAssignments { variables, values }) => {
            let each = variables.iter().zip(values).map(|(n, v)| format!("${n} = {v}")).collect::<Vec<_>>().join("; ");
            let first = variables.first().map(|n| format!("${n}")).unwrap_or_default();
            return Err(crate::codes::coded("0A000", format!("SET (…) = (…) is Snowflake's for variables: here each is set on its own, {each} (or DECLARE {first} INT = …), and {first} reads it")));
        }
        Statement::Set(other) => return Err(crate::codes::coded("0A000", format!("{other}: not a setting here (SET name = value, or SHOW name)"))),
        Statement::Reset(r) => {
            let name = match r.reset {
                Reset::ALL => None,
                Reset::ConfigurationParameter(n) => Some(name(&n.to_string())),
            };
            reset(&session()?, name.as_deref())?;
            Done::Said(Kind::new("RESET"))
        }
        Statement::Prepare { name, data_types, statement } => {
            if !matches!(*statement, Statement::Insert(_) | Statement::Update(..) | Statement::Delete(_) | Statement::Merge(..)) {
                // (planned as a statement of its own, so nothing runs: a `pondra.diff_steps` call the front left for each
                // EXECUTE (`diff::rewrite`) is checked here as the front answers it, and the text kept still calls it)
                crate::context::scope(async {
                    let (body, checked) = match crate::diff::mentioned(sql) {
                        false => (crate::text::sql(&statement), sql.to_string()),
                        true => {
                            let body = crate::routines::expand(lake, &crate::text::sql(&statement), scope).await?;
                            let Some(answered) = crate::parsed::once(&body)?.pop() else { bail!("PREPARE {name}: its statement reads as none") };
                            let checked = crate::text::sql(&Statement::Prepare { name: name.clone(), data_types: data_types.clone(), statement: Box::new(answered) });
                            (body, checked)
                        }
                    };
                    let ctx = crate::query::session_for(lake, &body, "", None, scope).await?;
                    let state = ctx.state();
                    ctx.execute_logical_plan(state.statement_to_plan(crate::engine::statement_of(&state, &checked)?).await?).await?; // (its parameters and their types agree; its tables are there)
                    anyhow::Ok(())
                })
                .await?;
            }
            let name = name.value.to_lowercase();
            crate::temp::with(&session()?, false, |s| Ok(s.prepared.insert(name, sql.to_string())))?;
            Done::Said(Kind::new("PREPARE"))
        }
        Statement::Execute { name: Some(name), parameters, .. } if !name.to_string().starts_with('\'') => {
            let name = name.to_string().to_lowercase();
            let kept = crate::temp::with(&session()?, false, |s| Ok(s.prepared.get(&name).cloned()))?;
            let kept = kept.ok_or_else(|| crate::codes::coded("26000", format!("Prepared statement '{name}' does not exist")))?;
            let Some(Statement::Prepare { data_types, statement, .. }) = crate::parsed::once(&kept)?.pop() else { bail!("{name}: not a prepared statement (PREPARE {name} AS … makes one)") };
            let mut statement = *statement;
            let mut args = Arguments { values: parameters, types: data_types, wrong: None };
            let _ = crate::walk::visit_mut(&mut statement, &mut args);
            if let Some(e) = args.wrong {
                bail!(e);
            }
            let run = crate::text::sql(&statement); // (`text::sql`: a value's `''` and `\'` read back as written)
            written_as_read(&run)?; // (its PREPARE was asked in the dialect the session had then)
            Done::Run(run)
        }
        Statement::Execute { .. } => bail!("EXECUTE statement requires a name (EXECUTE name, or EXECUTE name(1, 'a') with its values)"),
        Statement::Deallocate { name, .. } => {
            let name = name.value.to_lowercase();
            crate::temp::with(&session()?, false, |s| match name.as_str() {
                "all" => Ok(s.prepared.clear()),
                _ => s.prepared.remove(&name).map(drop).ok_or_else(|| crate::codes::coded("26000", format!("Prepared statement '{name}' does not exist"))),
            })?;
            Done::Said(Kind::new(if name == "all" { "DEALLOCATE ALL" } else { "DEALLOCATE" })) // (Postgres's tags: psycopg forgets its own prepared statements at DEALLOCATE ALL's)
        }
        Statement::Discard { object_type } => {
            discard(&session()?, object_type)?;
            Done::Said(Kind::new(format!("DISCARD {object_type}")))
        }
        _ => bail!("not a setting or a prepared statement (SET name = value or SHOW name for a setting, PREPARE name AS … for a statement)"),
    })
}

/// `SET variable = value` in `session`: one of an installed extension's settings (`h3.resolution`, step 15-4) checked
/// against its record (the extension host's `settings::Installed`), and `DEFAULT` unsetting it; any other as `set` takes it.
async fn assign(lake: &Lake, session: &str, variable: &str, value: String) -> Result<()> {
    let n = variable.to_lowercase();
    let check = crate::settings::Installed::check(crate::registry::get()).filter(|_| n.contains('.') && !n.starts_with("datafusion."));
    if let Some(check) = check {
        if let Some(taken) = check(lake, &n, &value).await {
            if value.eq_ignore_ascii_case("default") {
                return reset(session, Some(&n));
            }
            let taken = taken?;
            return crate::temp::with(session, false, |s| Ok(drop(s.settings.insert(n, taken))));
        }
    }
    set(session, variable, value)
}

/// The settings the current session set for the installed extension `of` (`SET of.name = …`), by their own names: what its
/// calls read (`pondra:settings`, `ext_host::functions`).
#[cfg(feature = "wasm-host")]
pub fn of_extension(of: &str) -> Vec<(String, String)> {
    let prefix = format!("{of}.");
    given(|s| Some(s.iter().filter_map(|(k, v)| Some((k.strip_prefix(&prefix)?.to_string(), v.clone()))).collect())).unwrap_or_default()
}

/// `RESET name` in `session`, or `RESET ALL` for None. `name` as kept (`name`).
fn reset(session: &str, name: Option<&str>) -> Result<()> {
    if let Some(n) = name.filter(|n| n.starts_with("datafusion.") && !n.starts_with("datafusion.runtime.")) {
        datafusion::config::ConfigField::reset(&mut datafusion::config::ConfigOptions::new(), n)?; // (a name DataFusion has)
    }
    crate::temp::with(session, false, |s| Ok(match name {
        Some(DIALECT) => drop([DIALECT, "language"].map(|n| s.settings.remove(n))), // (the dialect's setting names the language too)
        Some(n) => drop(s.settings.remove(n)),
        None => s.settings.clear(),
    }))
}

/// Postgres's `set_config(name, value, is_local)` in the current session: `SET name = value`, or `RESET name` for a NULL
/// value (asyncpg turns `jit` off so while it reads the catalog, and back after). Its `is_local` is SET LOCAL's, which
/// is SET's here. The caller answers with the value the setting then has (`current_setting`'s).
pub fn config(n: &str, value: Option<String>) -> Result<()> {
    let session = crate::temp::current().context(NO_SESSION)?;
    match value {
        Some(v) => set(&session, n, v),
        None => reset(&session, Some(&name(n))),
    }
}

/// `DISCARD`, as Postgres's. `ALL` is what a pooler sends before it hands a connection to another client (PgBouncer's
/// reset), and is Postgres's CLOSE ALL, SET SESSION AUTHORIZATION DEFAULT, RESET ALL, DEALLOCATE ALL, UNLISTEN *,
/// pg_advisory_unlock_all(), DISCARD PLANS, TEMP and SEQUENCES. A session here has of those its cursors, settings (the
/// language among them), prepared statements, temporary objects and sequences' currval, and its `$variables` beside:
/// all go, as `Sessions::end` ends a session. It has no role but its sign-in's (SET ROLE and SET SESSION AUTHORIZATION are
/// refused), no LISTEN and no advisory lock yet: each, once there is one, goes here too. The statements the protocol
/// prepared (a Parse's) are pgwire's, and the Postgres port drops them after DISCARD ALL and DEALLOCATE (`pg::forgets`).
fn discard(session: &str, what: ast::DiscardObject) -> Result<()> {
    let Some(at) = crate::temp::here().map(|n| n.at) else { bail!("no session here") };
    match what {
        ast::DiscardObject::ALL if crate::txn::held(&at, session) => {
            bail!(crate::codes::coded("25001", "DISCARD ALL cannot run inside a transaction block (COMMIT or ROLLBACK first)"))
        }
        ast::DiscardObject::ALL => drop(at.end(session)),
        ast::DiscardObject::TEMP => crate::temp::discard_temporary(session)?,
        ast::DiscardObject::SEQUENCES => crate::temp::with(session, false, |s| Ok(s.currval.clear()))?,
        ast::DiscardObject::PLANS => {} // (a session keeps no plan: each statement is planned as it runs)
    }
    Ok(())
}

/// A setting's name as kept: lower case, a session setting's by its own name (`worker_threads` is `threads`), or the
/// DataFusion option it is kept as (Postgres's `timezone` is `datafusion.execution.time_zone`).
fn name(n: &str) -> String {
    let n = n.to_lowercase();
    match crate::settings::named(&n).filter(|s| s.scope == Scope::Session) {
        Some(s) => s.kept_as.map_or_else(|| s.name(), str::to_string),
        None => n,
    }
}

/// `name(n)` without a String made, for a name written as the code asks it (ASCII, lowercase): a session setting's
/// names and the name it is kept by, found once from the registry. Any other name is `name`'s. (A fast hash: the names
/// are the registry's, and a statement asks it some five times.)
fn key(n: &str) -> std::borrow::Cow<'_, str> {
    static KEPT: std::sync::LazyLock<datafusion::common::HashMap<String, String>> = std::sync::LazyLock::new(|| {
        crate::settings::all()
            .iter()
            .filter(|s| s.scope == Scope::Session && matches!(s.who, Who::Node | Who::Session))
            .flat_map(|s| {
                let kept = s.kept_as.map_or_else(|| s.name(), str::to_string);
                std::iter::once(s.name()).chain(s.also.iter().map(|a| a.to_ascii_lowercase())).map(move |n| (n, kept.clone()))
            })
            .collect()
    });
    if !n.is_ascii() || n.bytes().any(|b| b.is_ascii_uppercase()) {
        return std::borrow::Cow::Owned(name(n));
    }
    KEPT.get(n).map_or(std::borrow::Cow::Borrowed(n), |k| std::borrow::Cow::Borrowed(k.as_str()))
}

/// A value as `SET` takes it: a string's text, a number, a word.
fn text(e: &Expr) -> Result<String> {
    Ok(match e {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
            Value::Number(n, _) => n.to_string(),
            Value::Boolean(b) => b.to_string(),
            v => bail!("SET takes a string, a number or a word, not {v}"),
        },
        Expr::Identifier(i) => i.value.clone(),
        Expr::CompoundIdentifier(parts) => parts.iter().map(|i| i.value.as_str()).collect::<Vec<_>>().join("."), // (SET search_path TO dev.sales)
        Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr } => format!("-{}", text(expr)?),
        Expr::UnaryOp { op: ast::UnaryOperator::Plus, expr } => format!("+{}", text(expr)?),
        e => bail!("SET takes a string, a number or a word, not {e}"),
    })
}

/// The isolation levels a session may ask for: each runs as READ COMMITTED or REPEATABLE READ here (ADR-067 §1).
const LEVELS: &[&str] = &["read committed", "read uncommitted", "repeatable read"];
const ON: &[&str] = &["on", "true", "1", "yes"];

/// A session's own settings that Pondra reads, each by its reader's name, or does one way (`only`: Postgres's that ask for
/// what is done one way here; the others' values are refused by name with their SQLSTATE). The node's settings a session may
/// set over it are the node's entries (`Setting::session`: `statement_timeout`, `language`, the table and file formats).
const SESSION: &[Setting] = &[
    own("search_path", List, Is("public"))
        .on(Topic::Session, r#"the session's path of schemas: a name with one part is looked for in each, in order (`SET search_path TO crm, public`)"#), // (`path.rs`)
    own("lock_timeout", Time, Is("0"))
        .on(Topic::Session, r#"how long a statement waits for a lock before it is refused, as Postgres writes a time (`500ms`, `2s`, `1min`); 0 is none"#),     // (`locks::lock_wait`)
    own("idle_in_transaction_session_timeout", Time, Is("0"))
        .on(Topic::Session, r#"how long a session may sit idle in a transaction before it ends: the shorter of this and `PONDRA_TXN_IDLE_SECS`; 0 is the node's"#), // (`txn::Idle`: the shorter of it and PONDRA_TXN_IDLE_SECS; 0 is the node's)
    own("default_transaction_read_only", Bool, Is("off"))
        .on(Topic::Session, r#"whether a new transaction is read-only (`on` or `off`), as `SET SESSION CHARACTERISTICS` sets it"#), // (`txn.rs`, as SET SESSION CHARACTERISTICS sets it)
    own("default_transaction_isolation", Text, Is("read committed")).only(LEVELS, "0A000", SERIALIZABLE)
        .on(Topic::Session, r#"the isolation level a new transaction starts at: `read committed`, `read uncommitted` or `repeatable read`"#),
    own("transaction_isolation", Text, Is("read committed")).only(LEVELS, "0A000", SERIALIZABLE)
        .on(Topic::Session, r#"the isolation level of the current transaction, the same choice as `default_transaction_isolation`"#),
    own("timezone", Text, Is("UTC")).kept_as("datafusion.execution.time_zone").also(&["time zone", "time.zone"])
        .on(Topic::Session, r#"the time zone the session's times are read and shown in: a name, or hours east of Greenwich (`datafusion.execution.time_zone`)"#),
    // (DuckDB's: how many parts a query runs in at once; the node's, by its cores and memory, until set)
    own("threads", Int, No).kept_as("datafusion.execution.target_partitions").also(&["worker_threads"])
        .on(Topic::Session, r#"how many parts a query runs in at once in this session, as DuckDB names it; the node's cores and memory decide it until set"#),
    own("agent_answer_bytes", Int, Is("32768"))
        .on(Topic::Session, r#"how many bytes an `?format=agent` answer may take in this session (32768 by default; the first row is always sent)"#), // (`answer.rs`'s `agent` format: the bytes an answer may take, the first row always sent)
    // (how a query that likely counts wrong is told, as its role's MEASURE_CHECKS says; the strictest of the two wins: `measure_checks`)
    own("measure_checks", Text, Is("notice")).only(&["error", "notice", "off"], "22023", "it is 'error', 'notice' or 'off' (the stricter of this and the role's holds)")
        .on(Topic::Session, r#"how a query that likely counts wrong is told in this session: `notice`, `error` (refused before it runs, `42000`) or `off`"#),
    own("application_name", Text, No)
        .on(Topic::Session, r#"the client's name for the session, which Postgres clients set as they connect; kept and shown by `SHOW`"#), // (`pg_catalog.rs`, the sessions' list)
    own("client_encoding", Text, Is("UTF8")).only(&["utf8", "utf-8", "unicode", "utf8mb4", "utf8mb3"], "22023", "text is UTF-8 here: SET client_encoding = 'UTF8'")
        .on(Topic::Session, r#"the text encoding of the session: `UTF8`, the only one here, since text is UTF-8; any other is refused"#),
    own("standard_conforming_strings", Bool, Is("on")).only(ON, "22023", "a backslash in '…' is itself here, as Postgres has it by default; E'a\\nb' writes an escape")
        .on(Topic::Session, r#"Postgres's option for backslashes in string literals, checked as it is set"#),
    own("autocommit", Bool, Is("on")).only(ON, "22023", "each statement commits on its own here: BEGIN … COMMIT makes several one")
        .on(Topic::Session, r#"whether a statement outside a transaction commits by itself, checked as it is set"#),
    // (by its name too, `SET role = …` or `set_config('role', …)`, which would only say so: 11-28 audit L1)
    own("role", Text, Is("none")).only(&["none"], "0A000", ROLE_IS_SIGN_INS)
        .on(Topic::Session, r#"the role the session's statements run as, checked as it is set"#),
    own("session_authorization", Text, No).only(&[], "0A000", AUTHORIZATION_IS_SIGN_INS)
        .on(Topic::Session, r#"the user the session is authorized as, Postgres's name for it; kept and shown by `SHOW`"#),
];

/// A session's settings in the registry (`core_statements`): its own (`SESSION`) in the settings section, and what each
/// setting a session may set is now, for `pondra.settings` (`now`).
pub fn register(r: &mut crate::registry::Registry) {
    let settings = r.section_mut::<crate::settings::Settings>();
    settings.add(SESSION);
    settings.now_by(|s| now(&s.name()));
}

/// Why a session takes no other role (`SET ROLE`, or the setting `role`): who it is is its sign-in's.
const ROLE_IS_SIGN_INS: &str = "a session has its sign-in's rights, and no other: sign in as a user who has them, or GRANT the role TO the user you sign in as";

/// Why a session is no other user (`SET SESSION AUTHORIZATION`, or the setting `session_authorization`).
const AUTHORIZATION_IS_SIGN_INS: &str = "a session is its sign-in's: sign in as that user (with its token or password)";

pub use crate::rules::txn::SERIALIZABLE; // (one definition: rules::txn)

/// Why a session may not set `n` (as it named it) to `value`, with the SQLSTATE: a name a setting had (42704, naming the one
/// it has now: kept as given, as a name no entry has is, its value would be set and read by nothing); a node's own setting, by its name or
/// another engine's (`memory_limit`), whatever the value (55P02, saying how a node is given it); a value that isn't of the
/// setting's kind (22023); one Pondra does another way (`Setting::only`). `DEFAULT` is always kept. `DateStyle` takes any
/// order of days and months, but only ISO's output. None: kept.
fn refused(n: &str, value: &str) -> Option<(&'static str, String)> {
    let n = n.to_lowercase();
    if let Some(why) = crate::settings::renamed(&n) {
        return Some(("42704", why)); // (undefined_object, as Postgres refuses a name it has no parameter of)
    }
    let s = crate::settings::named(&n).filter(|s| matches!(s.who, Who::Node | Who::Session));
    if let Some(s) = s.filter(|s| !s.session) {
        return Some(("55P02", format!("{n} is the node's, not a session's: {}", s.how()))); // (cant_change_runtime_param)
    }
    let v = value.trim().to_lowercase();
    if v == "default" {
        return None;
    }
    if n == "datestyle" {
        let other = v.split(|c: char| c == ',' || c.is_whitespace()).find(|w| matches!(*w, "postgres" | "sql" | "german"))?;
        return Some(("22023", format!("DateStyle {other}: dates are shown as ISO 8601 here (2026-10-11): SET DateStyle = 'ISO'")));
    }
    let s = s?;
    if !s.reads(value) {
        return Some(("22023", format!("invalid value for parameter \"{n}\": \"{value}\": it takes {}", s.kind.what())));
    }
    let only = s.only?;
    (!only.kept.contains(&v.as_str())).then(|| (only.code, format!("{n} = '{value}': {}", only.why)))
}

/// The table formats a new table can be made in, and the file formats its files can be written in: what
/// `default_table_format` and `default_file_format` take (I11). `iceberg` is this lake's own Iceberg tables (I9c, `CREATE TABLE … USING iceberg`);
/// `delta` comes in 1.1, until then published with `WITH (publish = 'delta')`.
pub const TABLE_FORMATS: &[&str] = &["pondra", "iceberg"];
pub const FILE_FORMATS: &[&str] = &["parquet"];

/// Where a new table's default format came from, nearest first (I11): its session's `SET`, its schema's default
/// (`CREATE SCHEMA … WITH`, `ALTER SCHEMA … SET`), its database's (`ALTER DATABASE … SET`), its node's setting
/// (`--default-table-format`), else Pondra's own.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Source {
    Session,
    Schema,
    Database,
    Node,
    Pondra,
}

/// One of the defaults a CREATE TABLE that names no format takes: its session name, its node setting, what it takes.
struct FormatDefault {
    name: &'static str,
    var: &'static str,
    takes: &'static [&'static str],
    what: &'static str,
}

const TABLE: FormatDefault = FormatDefault { name: "default_table_format", var: "PONDRA_DEFAULT_TABLE_FORMAT", takes: TABLE_FORMATS, what: "table format" };
const FILE: FormatDefault = FormatDefault { name: "default_file_format", var: "PONDRA_DEFAULT_FILE_FORMAT", takes: FILE_FORMATS, what: "file format" };

/// The format default a key names, if it names one.
fn named(key: &str) -> Option<&'static FormatDefault> { [&TABLE, &FILE].into_iter().find(|d| d.name == key) }

/// The format default a key names, or refused (42601) naming both: what a schema's or a database's `defaults` take.
fn named_or_refused(key: &str) -> Result<&'static FormatDefault> {
    named(key).ok_or_else(|| crate::codes::coded("42601", format!("{key}: a schema's or a database's default is default_table_format or default_file_format")))
}

/// Is `key` one of the two format defaults (`default_table_format`, `default_file_format`)?
pub(crate) fn is_format_default(key: &str) -> bool { named(key).is_some() }

/// `key` as a schema's or a database's default takes it, or refused (`named_or_refused`).
pub(crate) fn format_key(key: &str) -> Result<()> { named_or_refused(key).map(|_| ()) }

/// A schema's or a database's default for a new table, as it is set (`CREATE SCHEMA … WITH`, `ALTER SCHEMA … SET`, `ALTER
/// DATABASE … SET`): its key named (`format_key`), its value a format this build has (`taken`). `DEFAULT` is refused, since
/// RESET takes a default off.
pub(crate) fn format_default(key: &str, value: &str) -> Result<String> {
    let d = named_or_refused(key)?;
    ensure!(!value.trim().eq_ignore_ascii_case("default"), crate::codes::coded("22023", format!("{key} = 'DEFAULT' is not a value here: RESET ({key}) takes the default off")));
    taken(d, value)
}

/// A new table's format when its CREATE TABLE names none, and where it came from (I11): what CREATE's planning reads
/// (step 8, L1 and L6), as `SHOW default_table_format` does. `schema` is the table's schema, as CREATE resolves it.
pub async fn table_format(lake: &Lake, schema: &str) -> Result<(String, Source)> {
    let (own, database) = stored(lake, schema, &TABLE).await?;
    resolved(&TABLE, shown(TABLE.name), own, database, lake.node.settings.get(TABLE.var))
}

/// A new table's file format when its CREATE TABLE names none (`WITH (file_format = …)`), and where it came from (I11).
#[allow(dead_code)] // (until step 8's CREATE reads it)
pub async fn file_format(lake: &Lake, schema: &str) -> Result<(String, Source)> {
    let (own, database) = stored(lake, schema, &FILE).await?;
    resolved(&FILE, shown(FILE.name), own, database, lake.node.settings.get(FILE.var))
}

/// The schema's and the database's stored values of `d`, each with its owner's name for a refusal: the schema's record's
/// (none for public, which has none, or for a schema that is not there), then the database's (`ddl::FORMAT_DEFAULTS_KEY`).
async fn stored(lake: &Lake, schema: &str, d: &FormatDefault) -> Result<(Option<(String, String)>, Option<(String, String)>)> {
    let own = lake.cat.get::<crate::ddl::Schema>(&crate::ddl::schema_key(schema)).await?.and_then(|s| s.defaults.get(d.name).map(|v| (schema.to_string(), v.clone())));
    let database = lake.cat.get::<std::collections::BTreeMap<String, String>>(crate::ddl::FORMAT_DEFAULTS_KEY).await?.and_then(|m| m.get(d.name).map(|v| (crate::naming::lake_name(lake), v.clone())));
    Ok((own, database))
}

/// The session's value (checked as it was set), else the schema's, the database's (each checked here, as stored: a value a
/// later build stored is refused by name), else the node's (checked here: a setting is read as given), else Pondra's own.
fn resolved(d: &FormatDefault, session: Option<String>, schema: Option<(String, String)>, database: Option<(String, String)>, node: Option<&str>) -> Result<(String, Source)> {
    if let Some(v) = session.filter(|v| !v.eq_ignore_ascii_case("default")) {
        return Ok((v, Source::Session));
    }
    if let Some((owner, v)) = schema {
        return Ok((taken(d, &v).with_context(|| format!("schema {owner}'s {}", d.name))?, Source::Schema));
    }
    if let Some((owner, v)) = database {
        return Ok((taken(d, &v).with_context(|| format!("database {owner}'s {}", d.name))?, Source::Database));
    }
    match node {
        Some(v) => Ok((taken(d, v).with_context(|| format!("the node's {}", d.var))?, Source::Node)),
        None => Ok((d.takes[0].to_string(), Source::Pondra)),
    }
}

/// `value` as one of `d`'s formats, lower case, or why not: by name for a format that comes later.
fn taken(d: &FormatDefault, value: &str) -> Result<String> {
    let v = value.trim().to_ascii_lowercase();
    if d.takes.contains(&v.as_str()) {
        return Ok(v);
    }
    let later = |when: &str, publish: &str| crate::codes::coded("0A000", format!("{} = '{value}': this lake's own {publish} tables come {when}; until then a table is published as {publish} with WITH (publish = '{v}')", d.name));
    Err(match (d.name, v.as_str()) {
        ("default_table_format", "delta") => later("in 1.1", "Delta"),
        _ => crate::codes::coded("22023", format!("invalid value for parameter \"{}\": \"{value}\": a {} here is {}", d.name, d.what, d.takes.join(" or "))),
    })
}

/// A CREATE TABLE's own format (`USING x`, `WITH (table_format = …)`, I9c): as `default_table_format` takes it.
pub(crate) fn table_format_named(value: &str) -> Result<String> { taken(&TABLE, value).with_context(|| format!("CREATE TABLE … USING {value}")) }

/// The defaults' values as `SET` keeps them (I11): a format this build has (or `DEFAULT`, which leaves it to the node).
/// Postgres's `default_table_access_method` is taken for its one value here, `heap`, which is Pondra's own format
/// (`pg_dump` sets it before each table): it sets `default_table_format` to `pondra`.
fn defaults_kept(n: String, value: String) -> Result<(String, String)> {
    let default = value.trim().eq_ignore_ascii_case("default");
    match n.as_str() {
        "default_table_format" | "default_file_format" if default => Ok((n, "default".into())),
        "default_table_format" => Ok((n, taken(&TABLE, &value)?)),
        "default_file_format" => Ok((n, taken(&FILE, &value)?)),
        "default_table_access_method" if default || value.trim().eq_ignore_ascii_case("heap") => Ok((TABLE.name.into(), if default { "default".into() } else { "pondra".into() })),
        "default_table_access_method" => Err(crate::codes::coded("22023", format!("default_table_access_method = '{value}': a table here is kept in Pondra's own format (heap); SET default_table_format names another"))),
        // (a bare name is a table's own, live; `default_` is what new tables copy: the names point at each other)
        "table_format" | "file_format" => {
            let (d, own) = if n == "table_format" { (&TABLE, "named by its CREATE TABLE's USING") } else { (&FILE, "set with the table") };
            Err(crate::codes::coded("42704", format!("unrecognized configuration parameter \"{n}\": a table's {} is its own, {own}; SET {} = '{}' sets the one new tables take", d.what, d.name, d.takes[0])))
        }
        _ => Ok((n, value)),
    }
}

/// What setting `n` is now in the current session, as `SHOW n` says it and `pondra.settings`' `value`: the open
/// transaction's level and mode (`txn::shown`), what the session set, else the node's for a node setting a session may
/// set over it, else the setting's default. (No lake here: the node's as the process was given it, `env::get`.) None: a
/// node's own setting, or a name no setting has that the session didn't set.
pub fn now(n: &str) -> Option<String> {
    let n = n.to_lowercase();
    if n == "language" {
        return Some(language().into());
    }
    if let Some(v) = crate::txn::shown(&n).or_else(|| shown(&n)) {
        return Some(v);
    }
    if let Some(d) = named(&n) {
        return resolved(d, None, None, None, crate::env::get(d.var).as_deref()).ok().map(|(v, _)| v); // (Pondra's own, for a node's bad one: SHOW isn't CREATE)
    }
    let s = crate::settings::named(&n).filter(|s| s.session)?;
    (s.scope != Scope::Session).then(|| crate::env::get(s.var)).flatten().or_else(|| s.default())
}

/// The settings a client sent as its session started, set for the current session as `SET name = 'value'` sets each, in
/// order: a Postgres client's startup `options` (`-c name=value`) and `application_name`, as Postgres sets them. A value
/// `SET` refuses is refused here with its code, and the connection with it.
pub fn at_start(settings: &[(String, String)]) -> Result<()> {
    let session = crate::temp::current().context(NO_SESSION)?;
    settings.iter().try_for_each(|(n, v)| set(&session, n, v.clone()))
}

fn set(session: &str, variable: &str, value: String) -> Result<()> {
    let mut n = name(variable);
    // (the session's language, `languages.rs`: by its name, or by DataFusion's dialect where that names one (`spark`). A
    // language picks the parse, so DataFusion's dialect is then generic, the one its print is read in; another dialect
    // (`mysql`, until step 8's PR 9) is Pondra's SQL read so)
    let value = if n == "language" {
        language_named(&value)?
    } else if n == DIALECT {
        match crate::languages::get().named(&value) {
            Some(l) => {
                n = "language".into();
                l.name.to_string()
            }
            // (Spark SQL's dialect in a lean build: refused by name, not kept as a dialect of Pondra's SQL, which would read
            // `7 / 2` as 3 where Spark SQL reads 3.5: 12-11 audit H1)
            None => match spark_left_out(&value, cfg!(feature = "spark")) {
                Some(refused) => return Err(refused),
                None => value,
            },
        }
    } else {
        value
    };
    if n == "language" || n == DIALECT {
        let other = if n == "language" { DIALECT } else { "language" };
        crate::temp::with(session, false, |s| Ok(drop(s.settings.remove(other))))?;
    }
    if let Some(v) = n.strip_prefix('@') {
        return Err(crate::codes::coded("0A000", crate::dialect_stmts::user_variable(v)));
    }
    if let Some((code, why)) = refused(variable, &value) {
        return Err(crate::codes::coded(code, why));
    }
    let (n, value) = defaults_kept(n, value)?;
    // (Postgres's time zone as its SET reads it, or Spark SQL's in a Spark session; DataFusion's own name keeps Arrow's)
    let value = match n == "datafusion.execution.time_zone" && !variable.trim().to_lowercase().starts_with("datafusion.") {
        true => crate::zones::setting(&value, language() == "spark")?,
        false => value,
    };
    if n.starts_with("datafusion.runtime.") {
        let how = |var| crate::settings::find(var).map(|s| s.how()).unwrap_or_default();
        return Err(crate::codes::coded("55P02", format!("{n} is the node's, not a session's: {} for its queries' memory; {} for where its spill files go", how("PONDRA_MEMORY_GB"), how("PONDRA_SPILL_DIR"))));
    }
    if n.contains('.') {
        // (a name DataFusion has is datafusion.…: any other dotted name is no setting of Pondra's, refused as Postgres refuses
        // one it doesn't have; a Spark one says where its settings are)
        if !n.starts_with("datafusion.") {
            let spark = match n.starts_with("spark.") {
                true => ": Spark's settings aren't Pondra's (SHOW ALL lists Pondra's)",
                false => "",
            };
            return Err(crate::codes::coded("42704", format!("unrecognized configuration parameter \"{n}\"{spark}")));
        }
        datafusion::config::ConfigOptions::new().set(&n, &value)?; // (a value DataFusion takes for a name it has)
    }
    crate::temp::with(session, false, |s| Ok(s.settings.insert(n, value)))?;
    Ok(())
}

/// Does the current session have settings of DataFusion's, or of an installed extension's (`h3.resolution`, the only other
/// names with a dot `SET` keeps)? Its queries then run on its node, planned with them (an extension's calls read them as
/// the query is planned: `ext_host::functions`), and aren't answered from what another query found.
pub fn any() -> bool { given(|s| Some(s.keys().any(|k| k.contains('.')))).unwrap_or(false) }

/// What a session's settings are kept as (`temp::Session`), by name.
pub type Settings = std::collections::BTreeMap<String, String>;

tokio::task_local! {
    /// The settings of the session a change came from (`planning`), as its table's leader carries it out (`planned_as`).
    static ASKER: Settings;
    /// Set while the node's own work runs in a writer's task (`of_node`).
    static OF_NODE: ();
}

/// `work` planned as the node's own, by none of the session's settings: a view's rows, whoever's write brings them.
pub fn of_node<F: std::future::Future>(work: F) -> impl std::future::Future<Output = F::Output> { OF_NODE.scope((), work) }

/// The settings the running statement is read and planned by: the current session's, or, on the leader a change was sent to,
/// those of the session it was sent from (`planned_as`). None: neither, or `f` finds none in them, or the node's own work
/// (`of_node`).
fn given<T>(f: impl FnOnce(&Settings) -> Option<T>) -> Option<T> {
    if OF_NODE.try_with(|_| ()).is_ok() {
        return None;
    }
    match crate::temp::current() {
        Some(s) => crate::temp::peek(&s, |x| f(&x.settings)),
        None => ASKER.try_with(f).ok().flatten(),
    }
}

/// Does setting `n` say how a statement is planned: one of DataFusion's or of an extension's (`any`), or the session's language?
fn plans(n: &str) -> bool { n == "language" || n.contains('.') && !n.starts_with("datafusion.runtime.") }

/// The settings the running statement is planned by, for the leader of the table it changes (`change::Asked`): an UPDATE's
/// `at::TIMESTAMP` is in its session's time zone wherever it is carried out.
pub fn planning() -> Settings { given(|s| Some(s.iter().filter(|(n, _)| plans(n)).map(|(n, v)| (n.clone(), v.clone())).collect())).unwrap_or_default() }

/// `run`, a change sent from another node, planned by `settings`: its session's there (`planning`).
pub fn planned_as<F: std::future::Future>(mut settings: Settings, run: F) -> impl std::future::Future<Output = F::Output> + use<F> {
    settings.retain(|n, _| plans(n)); // (what a session could set, whoever sent it)
    ASKER.scope(settings, run)
}

/// A query's session with the current session's settings of DataFusion's. (Spark SQL's meaning is in the statement
/// itself, its functions and casts turned as it arrives: `sparksql.rs`, `statement::in_language`.)
pub async fn apply(ctx: SessionContext) -> Result<SessionContext> {
    for (variable, value) in planning().into_iter().filter(|(n, _)| n.starts_with("datafusion.")) {
        ctx.execute_logical_plan(LogicalPlan::Statement(Plan::SetVariable(SetVariable { variable, value }))).await?; // (as DataFusion sets one: functions that read it told)
    }
    Ok(ctx)
}

const DIALECT: &str = "datafusion.sql_parser.dialect";

/// The node's DataFusion dialect (`PONDRA_SQL_OPTIONS`).
fn node_dialect() -> Option<String> {
    crate::env::get("PONDRA_SQL_OPTIONS")?.split(',').find_map(|kv| Some(kv.trim().split_once('=').filter(|(k, _)| *k == DIALECT)?.1.trim().to_string()))
}

/// The SQL dialect the session set (or the node: `PONDRA_SQL_OPTIONS`), for a statement the generic parser doesn't take
/// (DuckDB's `STRUCT(a INT)`, …). A dialect that names a language (`spark`) is the language's, read as the statement
/// arrives (`language`), and none here.
pub fn dialect() -> Option<Box<dyn datafusion::sql::sqlparser::dialect::Dialect>> {
    datafusion::sql::sqlparser::dialect::dialect_from_str(dialect_name()?)
}

/// The name of `dialect`'s: the session's setting, else the node's, unless it names a language.
fn dialect_name() -> Option<String> {
    given(|s| s.get(DIALECT).cloned()).or_else(node_dialect).filter(|d| crate::languages::get().named(d).is_none())
}

/// A row write sent in a session whose queries plan in another SQL dialect (its `SET datafusion.sql_parser.dialect`, or the
/// node's `PONDRA_SQL_OPTIONS`: `dialect`), refused (0A000) where that dialect reads its text as another statement than
/// Pondra's reader does: MySQL's `"bob"` a string where Pondra's is a column, its `'a\\b'` the value `a\b` where Pondra's
/// is `a\\b`. The session's queries plan in its dialect and a write's
/// rows are picked by Pondra's reading (`write::parse`, `query::for_printed`), so the one condition would pick other rows
/// in a write than in a query (12-21 audit M1). Asked of the text a door sent (`statement::run`) before any of it runs, of
/// each statement of a script a door sent as it is about to (`script::Runner`: a SET before it may have changed the dialect),
/// and of what an EXECUTE runs: the texts Pondra writes and runs are its own SQL (`statement::run_rows`), a stored body
/// too, and none of them is asked. A text that holds no row write by its words is not parsed for it (`may_write`), and in a
/// session with no dialect none is.
pub fn written_as_read(sql: &str) -> Result<()> {
    use datafusion::sql::sqlparser::dialect::dialect_from_str;
    let Some(name) = dialect_name().filter(|n| !n.eq_ignore_ascii_case("generic")) else { return Ok(()) };
    if !may_write(sql) {
        return Ok(());
    }
    let Some(theirs) = dialect_from_str(&name) else { return Ok(()) };
    let Ok(ours) = crate::parsed::read(sql) else { return Ok(()) }; // (Pondra's reader refuses it: the write path reads it in the session's dialect)
    if !ours.iter().any(writes_rows) {
        return Ok(());
    }
    match read_in(theirs.as_ref(), sql) {
        Ok(read) if read != ours => Err(crate::codes::coded("0A000", format!("this write reads otherwise in the session's SQL dialect ({name}) than Pondra reads a write, so it could change other rows than the same condition picks in a query: write each string in single quotes without backslash escapes, each name in backticks or bare, or SET datafusion.sql_parser.dialect = 'generic'"))),
        _ => Ok(()),
    }
}

/// Does `stmt` write rows, itself or in a statement it holds: a WITH's (`WITH … DELETE`, `WITH d AS (DELETE …)`), a PREPARE's,
/// an EXPLAIN's?
fn writes_rows(stmt: &Statement) -> bool {
    struct Write;
    impl ast::Visitor for Write {
        type Break = ();
        fn pre_visit_statement(&mut self, s: &Statement) -> ControlFlow<()> {
            match s {
                Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_) => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    crate::walk::visit(stmt, &mut Write).is_break()
}

/// Whether a statement of `sql` begins with the word of a row write (REPLACE is read as an INSERT), or with that of one that
/// may hold one and has such a word in it: the first, or one after a `;` of code (`text::stretches`: not one in a string or
/// a comment). One inside a body (a procedure's) counts too, and costs `written_as_read` its parse alone.
fn may_write(sql: &str) -> bool {
    const WRITES: [&str; 5] = ["insert", "update", "delete", "merge", "replace"];
    let (mut first, mut holds) = (false, false);
    let mut look = |from: usize| {
        let head = crate::text::head(&sql[from..]);
        first |= WRITES.contains(&head.as_str());
        holds |= ["with", "prepare", "explain"].contains(&head.as_str());
    };
    look(0);
    if sql.contains(';') {
        crate::text::stretches(sql, |s, r| {
            if s == crate::text::Stretch::Code {
                sql[r.clone()].match_indices(';').for_each(|(i, _)| look(r.start + i + 1));
            }
        });
    }
    first || holds && crate::text::has_word_ci(sql, &WRITES)
}

/// `sql` as `theirs` reads it, but for its placeholders, read as Pondra reads them: MySQL, Hive and Teradata begin a name
/// with `$`, so `$1` and `$day` are names to them. Pondra's reader finds a placeholder and writes its value in
/// (`routines::bind_given`) before the session's dialect reads the text, a query's and a write's alike.
fn read_in(theirs: &dyn datafusion::sql::sqlparser::dialect::Dialect, sql: &str) -> Result<Vec<Statement>> {
    use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
    let mut tokens = Tokenizer::new(theirs, sql).tokenize_with_location()?;
    for t in &mut tokens {
        let name = match &t.token {
            Token::Word(w) if w.quote_style.is_none() && w.value.starts_with('$') => w.value.clone(),
            _ => continue,
        };
        t.token = Token::Placeholder(name);
    }
    Ok(crate::parsed::settled(Parser::new(theirs).with_tokens_with_locations(tokens).parse_statements()?)?)
}

/// Whether the session's dialect (`dialect`) would read the string value `s`, written into a text as Pondra's own SQL
/// writes it (`'…'`, its quotes doubled: the generic dialect's), as something else: a `\` where that dialect reads
/// backslash escapes (MySQL, BigQuery, Snowflake, ClickHouse, Redshift), where `\'` ends the string; a leading `'` where
/// `'''` opens a string (BigQuery's triple quotes), where `'''x` does. Read otherwise, what follows the value is read as
/// SQL (12-20 audit H1).
pub fn reads_otherwise(s: &str) -> bool {
    // (the cheap tests on the value first: a value with neither never asks for the session)
    let (backslash, quote) = (s.contains('\\'), s.starts_with('\''));
    (backslash || quote) && dialect().is_some_and(|d| backslash && d.supports_string_literal_backslash_escape() || quote && d.supports_triple_quoted_string())
}

/// The language the session's statements are written in (`languages.rs`): its own `SET language` (or the dialect's
/// setting that names one), else the node's (`PONDRA_LANGUAGE`, or `PONDRA_SQL_OPTIONS`'s dialect where that names one),
/// else Pondra's SQL.
pub fn language() -> &'static str {
    own_language().unwrap_or_else(node_language)
}

/// The node's language, a session's when it sets none: `PONDRA_LANGUAGE`, or `PONDRA_SQL_OPTIONS`'s dialect where that
/// names one, else Pondra's SQL.
pub fn node_language() -> &'static str {
    let named = |n: String| crate::languages::get().named(&n).map(|l| l.name);
    crate::env::get("PONDRA_LANGUAGE").and_then(named).or_else(|| node_dialect().and_then(named)).unwrap_or(crate::parsed::LANGUAGE.name)
}

/// What a statement does to the session's language, as `statement` does it: `Some(Some(name))` when it sets one (by
/// `language`, or by DataFusion's dialect where that names one), `Some(None)` when it lets the session's own go (RESET
/// language or ALL, DISCARD ALL, a dialect that names none), `None` when it doesn't touch it. A request's statements
/// after it are read in the language it leaves (`statement::in_language`), as each would be sent on its own.
pub(crate) fn language_change(one: &str) -> Option<Option<String>> {
    let head = crate::text::head(one);
    if !["set", "reset", "discard"].iter().any(|h| head.eq_ignore_ascii_case(h)) {
        return None;
    }
    let mut parsed = crate::parsed::once(one).ok()?;
    let assigned = |n: &str, value: String| match name(n).as_str() {
        "language" => Some(Some(value)),
        DIALECT => Some(crate::languages::get().named(&value).map(|l| l.name.to_string())),
        _ => None,
    };
    match (parsed.len(), parsed.pop()?) {
        (1, Statement::Set(Set::SingleAssignment { variable, values, .. })) => assigned(&variable.to_string(), values.iter().map(text).collect::<Result<Vec<_>>>().ok()?.join(", ")),
        (1, Statement::Set(Set::MultipleAssignments { assignments })) => assignments.iter().filter_map(|a| assigned(&a.name.to_string(), text(&a.value).ok()?)).last(),
        (1, Statement::Reset(r)) => match r.reset {
            Reset::ALL => Some(None),
            Reset::ConfigurationParameter(n) => matches!(name(&n.to_string()).as_str(), "language" | DIALECT).then_some(None),
        },
        (1, Statement::Discard { object_type: ast::DiscardObject::ALL }) => Some(None),
        _ => None,
    }
}

/// The language the session itself set (`SET language`, or the dialect's setting that names one), not the node's.
pub fn own_language() -> Option<&'static str> {
    let session = given(|s| s.get("language").cloned())?;
    crate::languages::get().named(&session).map(|l| l.name)
}

/// The language `SET language` names, by its name: one no language has is refused, naming those there are.
fn language_named(value: &str) -> Result<String> {
    let languages = crate::languages::get();
    match languages.named(value) {
        Some(l) => Ok(l.name.to_string()),
        None => match spark_left_out(value, cfg!(feature = "spark")) {
            Some(refused) => Err(refused),
            None => Err(crate::codes::coded("22023", format!("invalid value for parameter \"language\": \"{value}\" (the languages are {})", languages.listed()))),
        },
    }
}

/// The 0A000 refusal of Spark SQL's name (`spark`, `databricks`) in a build without it: a lean build leaves it out, and says
/// so. None for any other name, and in a build with Spark SQL (`spark_built`).
fn spark_left_out(value: &str, spark_built: bool) -> Option<anyhow::Error> {
    let v = value.trim().to_ascii_lowercase();
    (!spark_built && ["spark", "databricks"].contains(&v.as_str())).then(|| crate::codes::coded("0A000", format!("language {value}: this lean build leaves out Spark SQL (built without the spark feature): {}", crate::codes::IN_THE_STANDARD_BUILD)))
}

/// A lean build refuses a node's Spark SQL language (`PONDRA_LANGUAGE`, or `PONDRA_SQL_OPTIONS`'s dialect), which it would
/// otherwise read every statement as Pondra's SQL (12-10 audit H4): a node's start runs it (`node/run.rs`), so the node
/// stops by name before it serves. A session that sets its own language is not the node's.
pub(crate) fn node_language_refused() -> Result<()> {
    if cfg!(feature = "spark") || own_language().is_some() {
        return Ok(());
    }
    for (from, v) in [("PONDRA_LANGUAGE", crate::env::get("PONDRA_LANGUAGE")), ("PONDRA_SQL_OPTIONS dialect", node_dialect())] {
        if let Some(v) = v.filter(|v| spark_left_out(v, false).is_some()) {
            return Err(crate::codes::coded("0A000", format!("{from} {v}: this lean build leaves out Spark SQL (built without the spark feature): {}", crate::codes::IN_THE_STANDARD_BUILD)));
        }
    }
    Ok(())
}

/// A type's name in the session's language (Spark SQL's, in a Spark session, as `pondra.spark` writes a column's), else
/// Pondra's (`type_names::name`).
pub fn type_name(t: &DataType) -> String {
    crate::languages::get().named(language()).and_then(|l| l.type_name).map_or_else(|| crate::type_names::name(t), |f| f(t))
}

/// `SHOW name` of a setting a session may set, or a Postgres one the session keeps: one row, its column named as the
/// setting, as Postgres answers it (`now`: `search_path` is `public` until set). `SHOW ALL` is every setting, with what
/// each is now (`pondra.settings`), and `SHOW name` of a node's own is its row's value there (`SHOW cores`). `SHOW threads`
/// is the threads a query runs on (DuckDB's name; DataFusion's `target_partitions`, which a session's `SET threads` sets).
/// DataFusion's own (`datafusion.*`, `TIME ZONE`) and a name never set that no setting has are left to DataFusion's `SHOW`.
pub fn show(sql: &str) -> Option<String> {
    if crate::text::head(sql) != "show" {
        return None;
    }
    static SHOW: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)^\s*show\s+([a-z_][a-z0-9_]*)\s*;?\s*$").expect("a regex"));
    static DOTTED: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)^\s*show\s+([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)\s*;?\s*$").expect("a regex"));
    if let Some(c) = DOTTED.captures(sql).filter(|c| !["datafusion", "spark"].contains(&c[1].to_lowercase().as_str())) {
        // (an installed extension's setting, `SHOW h3.resolution`: its row of `pondra.settings`, which the lake's records add,
        // the session's value else its default; a name no installed extension declares is refused as Postgres refuses it)
        let n = format!("{}.{}", c[1].to_lowercase(), c[2].to_lowercase());
        let unknown = format!("unrecognized configuration parameter \"{n}\"");
        return Some(format!("SELECT CASE WHEN count(*) = 0 THEN error('{unknown}') ELSE max(value) END AS \"{n}\" FROM pondra.settings WHERE name = '{n}'"));
    }
    let n = SHOW.captures(sql)?[1].to_lowercase();
    if n == "all" {
        return Some("SELECT name, value, type, default_value, scope, change FROM pondra.settings ORDER BY name".into());
    }
    if let Some(kept) = Some(name(&n)).filter(|k| k.contains('.')) {
        return (kept == "datafusion.execution.target_partitions").then(|| format!("SELECT CAST(value AS BIGINT) AS {n} FROM information_schema.df_settings WHERE name = '{kept}'"));
    }
    if n == "ack" {
        return Some(ack()); // (the node's, now: `replica::Ack`, from `pondra.metrics`, which reads the lake)
    }
    match now(&n) {
        Some(v) => Some(format!("SELECT '{}' AS {n}", v.replace('\'', "''"))),
        // (a node's or the process's, its row's value; a session's own never set, as `application_name` after RESET ALL, is
        // DataFusion's SHOW, '' as Postgres's)
        None => crate::settings::named(&n).filter(|s| s.scope != crate::settings::Scope::Session).map(|s| format!("SELECT coalesce(nullif(value, ''), default_value) AS {n} FROM pondra.settings WHERE name = '{}'", s.name())),
    }
}

/// `SHOW ack`: what a write's acknowledgement promises in this session now, in `replica::Ack::promise`'s words (which
/// `/stats` says): a session's `SET ack = 'durable'` (`durable`), else its node's, from its `ack_copies` metric: the copies an
/// ack waits for, and the node's `--ack`.
fn ack() -> String {
    use crate::replica::{AUTO, DURABLE, REPLICATED};
    let q = |s: &str| s.replace('\'', "''");
    if durable() {
        return format!("SELECT '{}' AS ack", q(&format!("{DURABLE}{SESSION_DURABLE}")));
    }
    format!(
        "SELECT CASE WHEN value > 1 THEN '{}' || CAST(CAST(value AS BIGINT) AS VARCHAR) || '{}' ELSE '{}' END || CASE WHEN labels = 'ack=auto' THEN '{}' ELSE '' END AS ack FROM pondra.metrics WHERE name = 'ack_copies'",
        q(REPLICATED.0), q(REPLICATED.1), q(DURABLE), q(AUTO)
    )
}

/// What `SHOW ack` adds to the durable promise in a session that asked for it.
pub const SESSION_DURABLE: &str = " (this session: SET ack = 'durable'; RESET ack for the node's)";

/// The statement `sql` runs when it is an `EXECUTE name(…)` of a statement this session prepared (its PREPARE's, its
/// parameters not bound: what it does is what counts, `statement::acked`); None for any other text.
pub fn executed(sql: &str) -> Option<String> {
    if !crate::text::first_word(sql).split(|c: char| !c.is_ascii_alphabetic()).next().is_some_and(|w| w.eq_ignore_ascii_case("execute") || w.eq_ignore_ascii_case("exec")) {
        return None; // (a word read, nothing allocated: the Postgres door asks it of every answer it types, L3)
    }
    let Some(Statement::Execute { name: Some(name), .. }) = crate::parsed::once(sql).ok()?.pop() else { return None };
    let name = name.to_string().to_lowercase();
    let kept = crate::temp::peek(&crate::temp::current()?, |s| s.prepared.get(&name).cloned())?; // (read: a session isn't made for it)
    match crate::parsed::once(&kept).ok()?.pop()? {
        Statement::Prepare { statement, .. } => Some(crate::text::sql(&statement)),
        _ => None,
    }
}

/// Did this session PREPARE a statement `name` (lower case, as PREPARE keeps one)? The Postgres door asks it of a
/// DEALLOCATE whose name one of its Parses gave (`pg::Backend::protocols_only`).
pub fn prepared(name: &str) -> bool {
    crate::temp::current().is_some_and(|s| crate::temp::peek(&s, |x| x.prepared.contains_key(name).then_some(())).is_some())
}

/// Did the current session ask for durable acks (`SET ack = 'durable'`): each write answered once it is in the bucket
/// (`statement::acked`, `App::durable`), whatever its node's `--ack`?
pub fn durable() -> bool { shown("ack").is_some_and(|v| v.trim().eq_ignore_ascii_case("durable")) }

/// The byte budget an `agent` answer is cut to in the current session (`agent_answer_bytes`), if the session sets one.
pub fn agent_budget() -> Option<usize> { shown("agent_answer_bytes")?.trim().parse().ok() }

/// The level a query that likely counts wrong is told at, in the current session (`measure_checks`, semantic S3-7): the
/// strictest of the session's own SET and its role's (`limits`: MEASURE_CHECKS, or ERROR for an agent's), so a session
/// tightens what its role says and never loosens it; NOTICE where neither says.
pub(crate) fn measure_checks(limits: Option<&crate::users::Limits>) -> crate::users::Checks {
    let session = shown("measure_checks").and_then(|v| crate::users::Checks::of(&v));
    session.max(limits.and_then(|l| l.measure_checks())).unwrap_or(crate::users::Checks::Notice)
}

/// Tell what the checks on a query found (semantic S3-7) at `level`: each as a warning (01000) under NOTICE, the first as
/// the query's refusal (42000) under ERROR, nothing under OFF. The answer is never changed.
pub(crate) fn tell_checks(level: crate::users::Checks, found: impl IntoIterator<Item = String>) -> Result<()> {
    use crate::users::Checks;
    let mut found = found.into_iter();
    match level {
        Checks::Off => {}
        Checks::Notice => found.for_each(|f| crate::routines::heard(crate::answer::Notice::warning(f))),
        Checks::Error => {
            if let Some(f) = found.next() {
                return Err(crate::codes::coded("42000", f));
            }
        }
    }
    Ok(())
}

/// A setting the current session set (`SHOW name`): one set `TO DEFAULT` is unset, as Postgres's is.
pub fn shown(n: &str) -> Option<String> {
    let here = crate::temp::here()?;
    shown_by(&here.at, &here.name, n)
}

/// A setting session `s` of `at` set (`shown`), read where it isn't the current session (a statement's end: `txn::Busy`).
pub fn shown_by(at: &crate::temp::Sessions, s: &str, n: &str) -> Option<String> {
    at.peek(s, |x| x.settings.get(&*key(n)).cloned()).filter(|v| !v.eq_ignore_ascii_case("default")) // (a peek: reading a setting makes no session)
}

/// `EXECUTE`'s arguments put where `$1`, `$2`, … are.
struct Arguments {
    values: Vec<Expr>,
    types: Vec<ast::DataType>,
    wrong: Option<String>,
}

impl VisitorMut for Arguments {
    type Break = ();
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        let Expr::Value(v) = e else { return ControlFlow::Continue(()) };
        let Value::Placeholder(p) = &v.value else { return ControlFlow::Continue(()) };
        let Some(i) = p.strip_prefix('$').and_then(|n| n.parse::<usize>().ok()).filter(|i| *i >= 1) else {
            self.wrong = Some(format!("Unknown placeholder: {p} (the placeholders are $1, $2, … in order)"));
            return ControlFlow::Break(());
        };
        let Some(value) = self.values.get(i - 1).cloned() else {
            self.wrong = Some(format!("No value found for placeholder with name {p} (EXECUTE name(1, 'a') gives one value per placeholder, in order)"));
            return ControlFlow::Break(());
        };
        *e = match self.types.get(i - 1) {
            Some(t) => Expr::Cast { kind: ast::CastKind::Cast, expr: Box::new(value), data_type: t.clone(), array: false, format: None },
            None => Expr::Nested(Box::new(value)),
        };
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `key` answers what `name` does for every name a session setting is read by: its own, its `also` names, lower and
    /// upper case, so the lookup made without a String is the one `name` makes.
    #[test]
    fn key_answers_what_name_does() {
        for s in crate::settings::all() {
            let mut names = vec![s.name()];
            names.extend(s.also.iter().map(|a| a.to_ascii_lowercase()));
            for n in names.clone() {
                names.push(n.to_ascii_uppercase());
            }
            for n in &names {
                assert_eq!(&*key(n), name(n).as_str(), "{n}");
            }
        }
    }

    /// `measure_checks` (semantic S3-7): NOTICE where neither the session nor the role says, else the strictest of the two,
    /// so an agent's ERROR can't be set off by a session.
    #[test]
    fn measure_checks_is_the_strictest_of_the_session_and_the_role() {
        use crate::users::{Checks, Limits};
        let role = |c: Option<Checks>| Limits { measure_checks: c, ..Default::default() };
        assert_eq!(measure_checks(None), Checks::Notice, "no session, no role: the default");
        assert_eq!(measure_checks(Some(&role(Some(Checks::Off)))), Checks::Off, "a role that says OFF, and no SET");
        assert_eq!(measure_checks(Some(&role(Some(Checks::Error)))), Checks::Error);
        let agent = Limits { to_branch: Some(true), ..Default::default() };
        assert_eq!(measure_checks(Some(&agent)), Checks::Error, "an agent's errors by default");
        assert_eq!(measure_checks(Some(&Limits { to_branch: Some(true), measure_checks: Some(Checks::Off), ..Default::default() })), Checks::Off, "an agent's role that says no to the default");
    }

    /// VACUUM in Postgres's two forms (`pgbench -i`'s `vacuum analyze pgbench_branches` among them) is taken as ANALYZE is,
    /// with the notice that says the tables' upkeep does it; an option Postgres doesn't know, or a form it doesn't read,
    /// is refused, 42601 as Postgres's.
    #[test]
    fn vacuum_is_taken_in_postgres_forms_and_its_mistakes_refused() {
        let tag = |sql: &str| match upkeep(sql) {
            Ok(Some(Upkeep::Vacuum(_))) => "VACUUM".to_string(),
            Ok(Some(Upkeep::Analyze)) => "ANALYZE".into(),
            Ok(None) => "none".into(),
            Err(e) => format!("{}: {}", crate::codes::of(&e), crate::codes::words(&e)),
        };
        for sql in ["VACUUM", "vacuum analyze pgbench_branches", "VACUUM FULL t;", "VACUUM FULL FREEZE VERBOSE ANALYZE s.t (a, b), u",
                    "VACUUM (ANALYZE, VERBOSE false, INDEX_CLEANUP auto, BUFFER_USAGE_LIMIT '256kB', PARALLEL 2) t", "vacuum (full) \"T\"(\"c\")"] {
            assert!(is(sql), "{sql}");
            assert_eq!(tag(sql), "VACUUM", "{sql}");
        }
        assert_eq!(tag("ANALYZE t"), "ANALYZE");
        assert_eq!(tag("VACUUM (nosuch) t"), "42601: unrecognized \"vacuum\" option \"nosuch\"");
        for sql in ["VACUUM t u", "VACUUM ANALYZE FULL t", "VACUUM (FULL t", "VACUUM t (", "VACUUM t, "] {
            assert!(tag(sql).starts_with("42601"), "{sql}: {}", tag(sql));
        }
    }

    /// A VACUUM's tables are looked up as its asker reads them: one that isn't there is refused as Postgres refuses it
    /// (42P01), alone or in a list; the lake's own, a bare VACUUM and a quoted name that is there pass (12-20 audit L9).
    #[tokio::test]
    async fn a_vacuum_of_a_table_that_isnt_there_is_refused() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-vacuum-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["id", "Int64"]]}"#).await?;
        let scope = crate::rights::Scope::everything();
        for sql in ["VACUUM", "VACUUM t", "vacuum analyze \"t\" (id)", "VACUUM (VERBOSE) t"] {
            statement(&lake, sql, &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        }
        for sql in ["VACUUM nosuch", "VACUUM FULL t, nosuch", "VACUUM \"T\""] {
            let e = statement(&lake, sql, &scope).await.err().unwrap_or_else(|| panic!("{sql}: refused"));
            assert_eq!(crate::codes::of(&e), "42P01", "{sql}: {e:#}");
            assert!(crate::codes::words(&e).starts_with("relation \""), "{sql}: {e:#}");
        }
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A session takes no other role or user by the setting's name either, as SET ROLE and SET SESSION AUTHORIZATION refuse
    /// them (0A000): `set_config('role', …)` doesn't answer what it didn't do (11-28 audit L1). NONE and DEFAULT keep.
    #[test]
    fn the_role_settings_are_refused_as_set_role_is() {
        for (n, v) in [("role", "ann"), ("ROLE", "admin"), ("session_authorization", "bob")] {
            let (code, why) = refused(n, v).unwrap_or_else(|| panic!("{n} = {v} is refused"));
            assert_eq!(code, "0A000");
            assert!(why.contains("sign-in's"), "{why}");
        }
        for (n, v) in [("role", "none"), ("role", "NONE"), ("role", "default"), ("session_authorization", "default")] {
            assert!(refused(n, v).is_none(), "{n} = {v} keeps");
        }
    }

    /// A lean build refuses `spark` and `databricks` as 0A000, naming what it leaves out; the standard build and other names
    /// keep (12-10 audit H4).
    #[test]
    fn a_lean_build_refuses_the_spark_names_it_leaves_out() {
        for v in ["spark", " Databricks "] {
            let e = spark_left_out(v, false).unwrap_or_else(|| panic!("{v} is refused"));
            assert_eq!(crate::codes::of(&e), "0A000");
            let msg = e.to_string();
            assert!(msg.contains("this lean build leaves out Spark SQL") && msg.contains(crate::codes::IN_THE_STANDARD_BUILD), "{msg}");
        }
        assert!(spark_left_out("spark", true).is_none());
        assert!(spark_left_out("pondra", false).is_none());
    }

    /// A session's SET is checked against its setting's entry: a node's own is refused by any of its names whatever the
    /// value (55P02, saying how a node is given it), a value not of its kind is refused naming the kind (22023), and one
    /// Pondra does another way with its code; Postgres's names no entry has are kept as given.
    #[test]
    fn a_set_is_checked_against_its_settings_entry() {
        let code = refused;
        for (n, how) in [("memory_limit", "--memory-gb (PONDRA_MEMORY_GB)"), ("MAX_MEMORY", "--memory-gb"), ("temp_directory", "PONDRA_SPILL_DIR"), ("memory_cache_mb", "PONDRA_MEMORY_CACHE_MB")] {
            let (c, why) = code(n, "1GB").unwrap_or_else(|| panic!("{n} is the node's"));
            assert!(c == "55P02" && why.contains("is the node's, not a session's: start the node with") && why.contains(how), "{why}");
            assert_eq!(code(n, "default").map(|c| c.0), Some("55P02"), "whatever the value");
        }
        let (c, why) = code("Cache_MB", "512").expect("a name a setting had");
        assert!(c == "42704" && why == "cache_mb is now memory_cache_mb: a setting's old name is refused, not read", "{why}");
        for (n, v, what) in [("statement_timeout", "soon", "a number and its unit"), ("lock_timeout", "-1", "a number and its unit"), ("idle_in_transaction_session_timeout", "a while", "a number and its unit"), ("default_transaction_read_only", "maybe", "on or off")] {
            let (c, why) = code(n, v).unwrap_or_else(|| panic!("{n} = {v} is refused"));
            assert!(c == "22023" && why.starts_with(&format!("invalid value for parameter \"{n}\": \"{v}\": it takes")) && why.contains(what), "{why}");
        }
        for (n, v, c) in [("client_encoding", "LATIN1", "22023"), ("standard_conforming_strings", "off", "22023"), ("autocommit", "off", "22023"), ("default_transaction_isolation", "serializable", "0A000"), ("transaction_isolation", "SERIALIZABLE", "0A000"), ("DateStyle", "SQL, DMY", "22023")] {
            assert_eq!(code(n, v).map(|c| c.0), Some(c), "{n} = {v}");
        }
        for (n, v) in [("statement_timeout", "1.5s"), ("lock_timeout", "200ms"), ("idle_in_transaction_session_timeout", "5min"), ("default_transaction_read_only", "ON"), ("client_encoding", "utf8"), ("autocommit", "yes"), ("search_path", "crm, public"),
            ("default_transaction_isolation", "repeatable read"), ("DateStyle", "ISO, DMY"), ("extra_float_digits", "3"), ("application_name", "psql"), ("statement_timeout", "DEFAULT")] {
            assert!(code(n, v).is_none(), "{n} = {v} keeps");
        }
        assert_eq!((name("TIME ZONE"), name("Worker_Threads"), name("Search_Path")), ("datafusion.execution.time_zone".into(), "datafusion.execution.target_partitions".into(), "search_path".into()));
    }

    /// What a setting is now: what the session set, else the node's for one a session may set over it, else its default;
    /// none for a node's own. SHOW says the same, and SHOW ALL lists every setting with it.
    #[tokio::test]
    async fn a_setting_is_now_the_sessions_else_the_nodes_else_its_default() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named { name: s.clone(), at: at.clone() }), || {
            for (n, v) in [("search_path", "public"), ("lock_timeout", "0"), ("statement_timeout", "0"), ("default_transaction_read_only", "off"), ("timezone", "UTC"), ("client_encoding", "UTF8")] {
                assert_eq!(now(n).as_deref(), Some(v), "{n} unset");
            }
            assert_eq!((now("memory_gb"), now("threads"), now("extra_float_digits")), (None, None, None), "a node's own; the node's own count; a name no setting has");
            set(&s, "lock_timeout", "2s".into()).unwrap();
            set(&s, "Search_Path", "crm".into()).unwrap();
            set(&s, "worker_threads", "3".into()).unwrap();
            set(&s, "statement_timeout", "default".into()).unwrap();
            assert_eq!((now("lock_timeout"), now("search_path"), now("threads"), now("statement_timeout")), (Some("2s".into()), Some("crm".into()), Some("3".into()), Some("0".into())));
            assert_eq!(show("SHOW lock_timeout").as_deref(), Some("SELECT '2s' AS lock_timeout"));
            assert_eq!(crate::locks::lock_wait(), Some(std::time::Duration::from_secs(2)));
            let e = set(&s, "lock_timeout", "a while".into()).unwrap_err();
            assert_eq!(crate::codes::of(&e), "22023");
            assert_eq!(now("lock_timeout").as_deref(), Some("2s"), "a refused value leaves the one set");
        });
        at.end(&s);
        assert_eq!(show("show all;").as_deref(), Some("SELECT name, value, type, default_value, scope, change FROM pondra.settings ORDER BY name"));
        // (DuckDB's SHOW threads: the threads a query runs on, a session's SET threads too; a node's own setting, its row's value)
        assert_eq!(show("SHOW threads").as_deref(), Some("SELECT CAST(value AS BIGINT) AS threads FROM information_schema.df_settings WHERE name = 'datafusion.execution.target_partitions'"));
        assert_eq!(show("SHOW cores").as_deref(), Some("SELECT coalesce(nullif(value, ''), default_value) AS cores FROM pondra.settings WHERE name = 'cores'"));
        assert_eq!((show("SHOW TIMEZONE"), show("SHOW no_such_setting")), (None, None));
        let list = crate::lists::all().iter().find(|l| l.name == "settings").expect("pondra.settings");
        let rows = crate::lists::rows(list);
        let row = |n: &str| rows.iter().find(|r| r["name"] == n).unwrap_or_else(|| panic!("{n} is listed")).clone();
        assert_eq!((row("search_path")["value"].as_str(), row("search_path")["variable"].is_null(), row("search_path")["who"].as_str()), (Some("public"), true, Some("session")));
        assert!(row("memory_gb")["value"].is_null() && row("admin_token")["value"].is_null(), "a node's own shows no value");
        assert_eq!(row("statement_timeout")["variable"].as_str(), Some("PONDRA_STATEMENT_TIMEOUT"));
    }

    /// A table's default formats (I11): SET keeps a format this build has, refuses one that comes later by name and any
    /// other with the ones it has; pg_dump's `heap` is Pondra's own; the session's comes before the node's, which comes
    /// before Pondra's own, and a node's bad value is refused naming its setting.
    #[test]
    fn a_new_tables_default_formats_are_kept_checked_and_resolved_nearest_first() {
        let kept = |n: &str, v: &str| defaults_kept(n.into(), v.into());
        assert_eq!(kept("default_table_format", "Pondra").unwrap(), ("default_table_format".into(), "pondra".into()));
        assert_eq!(kept("default_file_format", " PARQUET ").unwrap(), ("default_file_format".into(), "parquet".into()));
        assert_eq!(kept("default_table_format", "DEFAULT").unwrap().1, "default");
        assert_eq!(kept("default_table_format", "Iceberg").unwrap(), ("default_table_format".into(), "iceberg".into()));
        assert!(kept("default_table_format", "delta").unwrap_err().to_string().contains("Delta tables come in 1.1"));
        let e = kept("default_file_format", "orc").unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string()), ("22023", "invalid value for parameter \"default_file_format\": \"orc\": a file format here is parquet".into()));
        // (pg_dump's `SET default_table_access_method = heap`: Pondra's own format; another access method names the setting)
        assert_eq!(kept("default_table_access_method", "heap").unwrap(), ("default_table_format".into(), "pondra".into()));
        let e = kept("default_table_access_method", "columnar").unwrap_err();
        assert!(crate::codes::of(&e) == "22023" && e.to_string().contains("SET default_table_format"), "{e}");
        let e = kept("file_format", "parquet").unwrap_err();
        assert!(crate::codes::of(&e) == "42704" && e.to_string().contains("SET default_file_format = 'parquet' sets the one new tables take"), "{e}");
        assert!(kept("table_format", "pondra").unwrap_err().to_string().contains("named by its CREATE TABLE's USING; SET default_table_format"));
        assert_eq!(kept("search_path", "crm").unwrap(), ("search_path".into(), "crm".into()), "any other setting is kept as given");

        assert_eq!(resolved(&TABLE, Some("pondra".into()), None, None, Some("nope")).unwrap(), ("pondra".into(), Source::Session), "the session's first");
        assert_eq!(resolved(&TABLE, Some("default".into()), None, None, Some("POndra")).unwrap(), ("pondra".into(), Source::Node), "DEFAULT: the node's");
        assert_eq!(resolved(&FILE, None, None, None, None).unwrap(), ("parquet".into(), Source::Pondra), "else Pondra's own");
        let e = resolved(&TABLE, None, None, None, Some("hudi")).unwrap_err();
        assert!(format!("{e:#}").starts_with("the node's PONDRA_DEFAULT_TABLE_FORMAT: invalid value"), "{e:#}");
        assert_eq!(now("default_table_format").as_deref(), Some("pondra"), "SHOW with nothing set: Pondra's own");
        let flag = crate::settings::find(TABLE.var).and_then(|s| s.flag.map(|_| s.default()));
        assert_eq!(flag, Some(Some("pondra".into())), "pondra serve --default-table-format");
    }

    /// The chain a new table's format takes, nearest first: the session's, the schema's, the database's, the node's, Pondra's
    /// own (`resolved`). A schema's or a database's stored value this build doesn't take is refused by name, and the
    /// checker a schema's or a database's default is set by takes the two keys and their formats, nothing else.
    #[test]
    fn a_schemas_and_a_databases_default_sit_between_the_session_and_the_node() {
        let own = |v: &str| Some(("s".to_string(), v.to_string()));
        let database = |v: &str| Some(("d".to_string(), v.to_string()));
        assert_eq!(resolved(&TABLE, Some("pondra".into()), own("iceberg"), database("iceberg"), None).unwrap(), ("pondra".into(), Source::Session), "the session's first, a stored one not read");
        assert_eq!(resolved(&TABLE, Some("default".into()), own("pondra"), database("iceberg"), Some("hudi")).unwrap(), ("pondra".into(), Source::Schema), "DEFAULT: the schema's, over the database's");
        assert_eq!(resolved(&FILE, None, own("parquet"), database("orc"), None).unwrap(), ("parquet".into(), Source::Schema), "the schema's over the database's");
        assert_eq!(resolved(&FILE, None, None, database("parquet"), Some("orc")).unwrap(), ("parquet".into(), Source::Database), "the database's over the node's");
        assert_eq!(resolved(&TABLE, None, None, None, Some("POndra")).unwrap(), ("pondra".into(), Source::Node), "the node's over Pondra's");
        assert_eq!(resolved(&TABLE, None, own("iceberg"), None, None).unwrap(), ("iceberg".into(), Source::Schema), "iceberg is a table format now (I9c)");
        let e = resolved(&TABLE, None, None, database("delta"), None).unwrap_err();
        assert!(format!("{e:#}").starts_with("database d's default_table_format") && format!("{e:#}").contains("Delta tables come in 1.1"), "{e:#}");
        assert_eq!(format_default("default_table_format", " Pondra ").unwrap(), "pondra");
        let e = format_default("default_table_format", "DEFAULT").unwrap_err();
        assert!(crate::codes::of(&e) == "22023" && e.to_string().contains("RESET (default_table_format)"), "{e}");
        let e = format_default("search_path", "crm").unwrap_err();
        assert_eq!(crate::codes::of(&e), "42601");
        assert!(e.to_string().contains("default_table_format or default_file_format"), "{e}");
        assert!(is_format_default("default_file_format") && !is_format_default("search_path"));
    }

    /// A session's language is its own (`SET language`, or the dialect's setting that names one), else the node's, else
    /// Pondra's SQL; a dialect that names none is DataFusion's, read in Pondra's SQL, and the two never stand together.
    #[tokio::test]
    async fn a_session_s_language_is_its_own_or_pondra_s_sql() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named { name: s.clone(), at: at.clone() }), || {
            assert_eq!((language(), own_language()), ("pondra", None));
            set(&s, "language", " Spark".into()).unwrap();
            assert_eq!((language(), own_language()), ("spark", Some("spark")));
            set(&s, DIALECT, "mysql".into()).unwrap();
            assert_eq!((language(), dialect().is_some()), ("pondra", true), "another dialect: Pondra's SQL read so");
            set(&s, DIALECT, "databricks".into()).unwrap();
            assert_eq!((language(), dialect().is_none()), ("spark", true), "a dialect that names a language is the language's alone");
            set(&s, "LANGUAGE", "pondra".into()).unwrap();
            assert_eq!((language(), own_language()), ("pondra", Some("pondra")));
            let refused = set(&s, "language", "cobol".into()).unwrap_err();
            assert_eq!(crate::codes::of(&refused), "22023");
            assert!(refused.to_string().contains("(the languages are pondra (Pondra's SQL) or spark (Spark SQL))"), "{refused}");
        });
        at.end(&s);
    }

    /// A write with placeholders is taken where the session's dialect begins a name with `$` (MySQL, Hive), as in one that
    /// doesn't (`read_in`): refused with words about its quotes before, though it has none. What those dialects do read
    /// otherwise beside one is refused still.
    #[tokio::test]
    async fn a_write_s_placeholders_are_placeholders_in_every_dialect() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named { name: s.clone(), at: at.clone() }), || {
            for d in ["mysql", "hive", "postgresql"] {
                set(&s, DIALECT, d.into()).unwrap();
                for sql in ["DELETE FROM t WHERE name = $1", "UPDATE t SET name = $1 WHERE name IN ($2, 'a')", "INSERT INTO t VALUES ($1, 'a')", "DELETE FROM t WHERE name < $top"] {
                    written_as_read(sql).unwrap_or_else(|e| panic!("{d}, {sql}: {e:#}"));
                }
            }
            set(&s, DIALECT, "mysql".into()).unwrap();
            for sql in [r#"DELETE FROM t WHERE name = $1 OR name = "a""#, r"UPDATE t SET name = $1 WHERE name = 'a\\b'", "DELETE FROM t WHERE name = $a$b$a$"] {
                assert_eq!(crate::codes::of(&written_as_read(sql).expect_err(sql)), "0A000", "{sql}");
            }
        });
        at.end(&s);
    }

    /// In a session with its own dialect, `written_as_read` parses only a text one of whose statements begins as a row write
    /// does, wherever it stands: a read, a setting or a definition isn't parsed for it, nor one whose string or comment
    /// holds a write's words; a write after another statement or a comment is still read, and refused.
    #[tokio::test]
    async fn only_a_text_with_a_write_is_parsed_for_the_sessions_dialect() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named { name: s.clone(), at: at.clone() }), || {
            set(&s, DIALECT, "mysql".into()).unwrap();
            for sql in ["SELECT name FROM t WHERE name = 'a'", "SET ack = 'durable'", "CREATE TABLE u (a INT);", "SELECT 1; SELECT 2", "SELECT 'a; DELETE FROM t'", "SELECT 1; -- b; DELETE FROM t\nSELECT 2"] {
                crate::context::sync_scope(|| {
                    written_as_read(sql).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    assert!(crate::parsed::already(sql).is_none(), "{sql}: parsed for nothing");
                });
            }
            for sql in ["WITH x AS (SELECT 1 AS a) SELECT a FROM x", "PREPARE p AS SELECT name FROM t WHERE updated = $1", "EXPLAIN SELECT name FROM t"] {
                assert!(!may_write(sql), "{sql}");
            }
            for write in [r#"DELETE FROM t WHERE name = "a""#, r#"update t SET name = "a""#, r#"INSERT INTO t VALUES ("a")"#, r#"REPLACE INTO t VALUES ("a")"#, r#"MERGE INTO t USING u ON t.name = "a" WHEN MATCHED THEN DELETE"#,
                r"WITH x AS (SELECT 1) DELETE FROM t WHERE name = 'a\\b'", r#"WITH d AS (DELETE FROM t WHERE name = "a" RETURNING *) SELECT * FROM d"#, r#"PREPARE p AS DELETE FROM t WHERE name = "a""#, r"EXPLAIN DELETE FROM t WHERE name = 'a\\b'"] {
                for sql in [write.to_string(), format!("SELECT 1; {write}"), format!("SELECT ';'; /* b; c */ {write};"), format!("; -- b\n{write}")] {
                    assert_eq!(crate::codes::of(&written_as_read(&sql).expect_err(&sql)), "0A000", "{sql}");
                }
            }
        });
        at.end(&s);
    }

    /// An `EXECUTE` is what its PREPARE runs, so a durable session's prepared write waits for the bucket as the write
    /// does (`statement::acked`); any other text, or a name the session didn't prepare, runs nothing kept.
    #[tokio::test]
    async fn an_execute_runs_what_its_session_prepared() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named { name: s.clone(), at: at.clone() }), || {
            crate::temp::with(&s, false, |x| Ok(x.prepared.insert("put".into(), "PREPARE put AS INSERT INTO t VALUES ($1)".into()))).unwrap();
            assert_eq!(executed("EXECUTE put(6)").as_deref(), Some("INSERT INTO t VALUES ($1)"));
            assert_eq!(executed("  execute PUT (6);").as_deref(), Some("INSERT INTO t VALUES ($1)"), "its name in any case");
            assert_eq!(executed("EXEC put(6)").as_deref(), Some("INSERT INTO t VALUES ($1)"), "EXEC runs it too, as the parser reads it");
            assert_eq!(executed("EXECUTE other(6)"), None, "not prepared");
            assert_eq!(executed("SELECT 1"), None);
        });
        at.end(&s);
        assert_eq!(executed("EXECUTE put(6)"), None, "no session");
    }

    /// An EXECUTE's values are put into its statement, which runs as printed the way the parse reads it back (`text::sql`): a
    /// value's `\'` and `''` stay in its string, so `x\' OR true --` written the standard way can't end it (12-18 audit H4).
    #[tokio::test]
    async fn an_executes_values_stay_in_their_strings() {
        let lake = Lake::open(&format!("memory://execute-values-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.scope(Some(crate::temp::Named { name: s.clone(), at: at.clone() }), async {
            crate::temp::with(&s, false, |x| Ok(x.prepared.insert("del".into(), "PREPARE del AS DELETE FROM t WHERE name = $1".into()))).unwrap();
            for value in ["'x\\'' OR true --'", "'a''''b'"] {
                let done = statement(&lake, &format!("EXECUTE del({value})"), &crate::auth::Principal::node().scope).await.unwrap();
                let Done::Run(sql) = done else { panic!("{value}: runs") };
                assert_eq!(sql, format!("DELETE FROM t WHERE name = ({value})"), "{value}");
            }
        }).await;
        at.end(&s);
    }

    #[tokio::test]
    async fn discard_is_a_sessions() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named { name: s.clone(), at: at.clone() }), || {
            let kept = |f: fn(&crate::temp::Session) -> bool| crate::temp::peek(&s, |x| Some(f(x))).unwrap_or(false);
            let fill = || {
                set(&s, "language", "spark".into()).unwrap();
                crate::temp::with(&s, false, |x| Ok(x.currval.insert("s".into(), 1))).unwrap();
            };
            fill();
            discard(&s, ast::DiscardObject::SEQUENCES).unwrap();
            assert!(kept(|x| x.currval.is_empty() && !x.settings.is_empty()), "SEQUENCES: currval alone");
            discard(&s, ast::DiscardObject::PLANS).unwrap();
            discard(&s, ast::DiscardObject::TEMP).unwrap();
            assert_eq!(own_language(), Some("spark"), "PLANS and TEMP keep the settings");
            fill();
            discard(&s, ast::DiscardObject::ALL).unwrap();
            assert_eq!((own_language(), kept(|x| !x.currval.is_empty())), (None, false), "ALL: the session starts again");
        });
        at.end(&s);
        for form in ["DISCARD ALL", "discard temp;", "/* a pooler's */ DISCARD  ALL"] {
            assert!(is(form), "{form}");
        }
        assert!(!is("-- DISCARD ALL\nSELECT 1"));
    }

    /// A session may ask for durable acks alone (`SET ack = 'durable'`), each of its writes then answered once it is in the
    /// bucket (`statement::run`), whatever its node's `--ack`: `SHOW ack` says so, the other modes are refused saying what
    /// a session may ask, and RESET leaves it to the node's again (`SHOW ack` then reads the node's metric).
    #[tokio::test]
    async fn a_session_may_ask_for_durable_acks_alone() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named { name: s.clone(), at: at.clone() }), || {
            let node_s = show("SHOW ack").expect("SHOW ack");
            assert!(!durable() && node_s.contains("FROM pondra.metrics WHERE name = 'ack_copies'"), "the node's: {node_s}");
            for v in ["replicated", "auto", "Fast"] {
                let e = set(&s, "ack", v.into()).unwrap_err();
                assert_eq!(crate::codes::of(&e), "22023", "{v}");
                assert!(e.to_string().starts_with(&format!("ack = '{v}': a session may ask for durable acks alone")) && e.to_string().contains("RESET ack"), "{e}");
            }
            assert!(!durable(), "a refused value sets nothing");
            set(&s, "ACK", " Durable".into()).unwrap();
            assert!(durable());
            assert_eq!(show("show ack").as_deref(), Some("SELECT 'durable: a write is acknowledged once it is in the bucket (this session: SET ack = ''durable''; RESET ack for the node''s)' AS ack"));
            reset(&s, Some("ack")).unwrap();
            assert!(!durable() && show("SHOW ack").as_deref() == Some(node_s.as_str()), "RESET: the node's again");
            set(&s, "ack", "durable".into()).unwrap();
            set(&s, "ack", "DEFAULT".into()).unwrap();
            assert!(!durable(), "DEFAULT: the node's");
        });
        at.end(&s);
    }

    /// The node's settings a session may set over it are the registry's rows that say so (`pondra.settings`' `session`), each
    /// read here by its name: the defaults kept here, the language, the statement timeout (`users::quota`), durable acks
    /// (`durable`).
    #[test]
    fn the_settings_a_session_sets_over_its_nodes_are_the_registrys() {
        let mut rows: Vec<(String, &str)> = crate::settings::all().iter().filter(|s| s.session && s.who != Who::Session).map(|s| (s.name(), s.var)).collect();
        rows.sort();
        let mut kept: Vec<(String, &str)> = [&TABLE, &FILE].iter().map(|d| (d.name.to_string(), d.var)).chain([("ack".into(), "PONDRA_ACK"), ("language".into(), "PONDRA_LANGUAGE"), ("statement_timeout".into(), "PONDRA_STATEMENT_TIMEOUT")]).collect();
        kept.sort();
        assert_eq!(rows, kept);
    }

    /// An EXECUTE is read for the statement it runs by its word, and only of one the session prepared: none without a
    /// session (`executed`, `prepared`).
    #[test]
    fn only_an_execute_of_a_prepared_statement_runs_one() {
        assert_eq!(executed("SELECT 1"), None);
        assert_eq!(executed("/* c */ EXECUTE p(1)"), None);
        assert!(!prepared("p"));
    }
}
