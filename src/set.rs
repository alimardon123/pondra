//! A session's settings and prepared statements (round 31): `SET name = value`, `SET TIME ZONE`,
//! `RESET name | ALL`, `PREPARE name AS …`, `EXECUTE name(…)`, `DEALLOCATE name | ALL` and `DISCARD`, as in
//! Postgres. A session is a Postgres connection, or a client's `x-pondra-session` (`temp.rs`).
//!
//! - A `datafusion.*` name is one of DataFusion's options (`datafusion.execution.time_zone`,
//!   `datafusion.execution.batch_size`, …), checked as it is set. The session's queries use it,
//!   so they run on its node and aren't answered from the result cache (`pins`), and a change it sends the leader says
//!   those that can change what it writes (`sent`). `datafusion.runtime.*` is the node's (its memory), not a session's.
//! - The time zone is one of them that keeps neither to itself, since drivers send one on every connection: a query's
//!   parts carry it to the other nodes (`spmd::Slice::zone`), and an answer is remembered under it (`zone`).
//! - A session's own settings Pondra reads (`search_path`, `lock_timeout`, …: `SESSION`) and the node's a session may set
//!   over it (`statement_timeout`, `default_table_format`: `settings::Setting::session`) are entries of the settings
//!   table, checked as each is set: a value not of its kind, or one Pondra does another way, is refused, and so is a
//!   node's own setting, by its name or another engine's (`memory_limit`), saying how a node is given it. `SHOW ALL` and
//!   `pondra.settings` list them, with what each is now (`now`). `TIME ZONE` and `timezone` are DataFusion's
//!   `datafusion.execution.time_zone`.
//! - Any other setting of Postgres 16's (`extra_float_digits`, `DateStyle`, …: `POSTGRES`) is kept and shown by `SHOW`, as
//!   clients set many on connect; most do nothing here. A name neither has is refused (42704), and one with a dot is a
//!   setting of the client's own (`my.tenant`), kept as given: `current_setting('my.tenant')` reads it, as '' once it is unset
//!   (`placeholder`).
//! - Each change comes in by `change`, which keeps it with the open transaction, or with the statements it was sent with
//!   (a Query of several, a pipeline, a script: `txn::Block`): a ROLLBACK or an error undoes it, and `SET LOCAL` lasts until
//!   they end (`txn::Sets`). RESET goes back to what the session began with (`Session::start`).
//! - A prepared statement is kept as its text. `EXECUTE` puts its arguments where `$1`, `$2`, …
//!   were (cast to the types `PREPARE` gave) and runs it as if it were sent: a query or a write.
use crate::answer::Kind;
use crate::settings::{session as own, Kind::{Bool, Int, List, Text, Time}, Scope, Setting, Topic, Unset::{Is, No}, Who};
use crate::store::Lake;
use crate::temp::{Session, Settings};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{LogicalPlan, SetVariable, Statement as Plan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, Expr, Reset, Set, Statement, Value, VisitorMut};
use datafusion::sql::sqlparser::{dialect::GenericDialect, keywords::Keyword, parser::Parser, tokenizer::Token};
use std::ops::ControlFlow;

pub const NO_SESSION: &str = "a setting or a prepared statement is a session's: a Postgres connection's, the Python or JavaScript client's (over HTTP, send x-pondra-session: <id>, 8 to 128 letters, digits, - or _), or a script's (send it with the statements that use it)";

/// Is this one of the statements kept here? (`USE`, too: the session's search path, `path.rs`.)
pub fn is(sql: &str) -> bool {
    let word = crate::text::first_word(sql).split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("").to_uppercase();
    (matches!(word.as_str(), "SET" | "RESET" | "PREPARE" | "EXECUTE" | "EXEC" | "DEALLOCATE" | "DISCARD" | "ANALYZE" | "ANALYSE" | "VACUUM" | "USE" | "UNLISTEN" | "LOCK")
        && crate::runs::execute_of(sql).is_none()) // (EXECUTE TASK: the leader's)
        || crate::extension::is(sql) // (DuckDB's INSTALL, FORCE INSTALL and LOAD, and Pondra's: `extension.rs`)
        || matches!(word.as_str(), "CREATE" | "ALTER" | "DROP" | "COMMENT") && crate::built_in_already::is(sql) // (Postgres's built-in extensions, and OWNER TO: `built_in_already.rs`)
        || word == "ALTER" && triggers(sql).is_some()
}

/// What Postgres's tools send that has nothing to do here (dbt and BI tools send it, and `pgbench -i` its `v` step): `ANALYZE
/// [t]`, since statistics are kept with every write; `VACUUM` in Postgres's forms (`vacuum`), since each table's upkeep
/// (compaction, tiering) runs on its own, which a notice says, with CHECKPOINT to do it now for the whole lake. As in
/// Postgres, VACUUM refuses a transaction block (25001), and then either refuses a table it names that isn't there (42P01:
/// `there`). Another engine's ANALYZE (Spark's `ANALYZE TABLE t COMPUTE STATISTICS`) is taken as one that names none.
/// (`REFRESH MATERIALIZED VIEW v` is the leader's: `rerun::refresh`.)
fn upkeep(sql: &str) -> Result<Option<Upkeep>> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
    let word = |p: &mut Parser, w: &str| crate::routines::word(p, w);
    if word(&mut p, "analyze") || word(&mut p, "analyse") {
        return Ok(Some(Upkeep::Analyze(analyzed(&mut p).unwrap_or_default())));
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

/// What `upkeep` read: an ANALYZE or a VACUUM, and the tables it names (none: every table).
enum Upkeep {
    Analyze(Vec<ast::ObjectName>),
    Vacuum(Vec<ast::ObjectName>),
}

/// Each of a VACUUM's or an ANALYZE's tables, as its asker would read it (its search path, its session's temporary tables,
/// attached lakes, its rights: `query::session_for`, as PREPARE plans its statement): one that isn't there is refused as
/// Postgres refuses it, by its name as written (42P01; 12-20 audit L9). A view or one whose plan fails otherwise is there.
async fn there(lake: &Lake, tables: &[ast::ObjectName], scope: &crate::rights::Scope) -> Result<()> {
    for name in tables {
        let probe = format!("SELECT 1 FROM {} WHERE false", crate::text::print(name));
        let probe = crate::path::door(lake, &probe, &Default::default(), scope).await?; // (an ANALYZE's names come here as they were sent)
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

/// `LOCK TABLE t [, …] [IN … MODE]`, checked as Postgres checks it: a transaction block (25P01), its tables (42P01) and what
/// its asker holds on them (42501). The three weakest modes (pg_dump's, for the tables it is about to read) wait for nobody's
/// rows and make nobody's wait, which holds here with no lock, so none is kept; what they also keep out in Postgres, another
/// session's DROP, ALTER or TRUNCATE, nothing keeps out here (the site's change-rows page says what is read then). The modes
/// that keep each other out (ACCESS EXCLUSIVE, which none written is, and EF Core's migrations) answer the names to lock
/// (`txn::lock_tables`), which the next session's LOCK in one of them waits for: two migrations run one after the other. SHARE
/// keeps only writes out, as nothing here does: refused by name.
async fn lock(lake: &Lake, l: &ast::Lock, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    use crate::codes::coded;
    use crate::rights::Privilege;
    use ast::LockTableMode as Mode;
    if crate::temp::here().is_none_or(|n| crate::txn::lone(&n)) {
        return Err(crate::rules::txn::outside("LOCK TABLE"));
    }
    let mode = l.lock_mode.clone().unwrap_or(Mode::AccessExclusive); // (Postgres's, where none is written)
    // (UPDATE or DELETE is enough for any mode, INSERT for the three weakest, SELECT for the first: `LockTableAclCheck`)
    let any = Privilege::TABLE;
    let (enough, or) = match mode {
        Mode::AccessShare => (&any[..], "SELECT, INSERT, "),
        Mode::RowShare | Mode::RowExclusive => (&any[1..], "INSERT, "),
        Mode::Share => {
            return Err(coded("0A000", "LOCK TABLE … IN SHARE MODE isn't built here, as nothing keeps a table's writes out: SELECT … FOR UPDATE locks the rows it returns until the COMMIT, and BEGIN ISOLATION LEVEL REPEATABLE READ reads every table as of one moment"))
        }
        _ => (&any[2..], ""),
    };
    let keeps_out = !matches!(mode, Mode::AccessShare | Mode::RowShare | Mode::RowExclusive);
    let mut names = vec![];
    for table in &l.tables {
        let name = crate::text::object(&table.name);
        if crate::pg_catalog::columns_of(&name).is_some() || crate::temp::made(&name).is_some() {
            continue; // (Postgres's own, which anyone reads, and the session's)
        }
        there(lake, std::slice::from_ref(&table.name), scope).await?;
        let (other, local) = crate::ddl::resolve(lake, &name).await?;
        if other.is_none() {
            let kind = match crate::ddl::relation_kind(lake, &local).await? {
                Some("materialized view") => "materialized views",
                None if lake.cat.get_raw(&crate::seq::key(&local)).await?.is_some() => "sequences",
                _ => "",
            };
            ensure!(kind.is_empty(), coded("42809", format!("cannot lock relation \"{local}\": this operation is not supported for {kind}")));
        }
        // (as grants name it: another lake's by the name it is attached as)
        let granted = if other.is_some() { format!("{}.{local}", name.split('.').next().unwrap_or_default()) } else { local.clone() };
        let holds = |p: &Privilege| scope.holds(p, &granted, other.is_some()) == Some(None);
        ensure!(enough.iter().any(holds), coded("42501", format!("permission denied for table {local}: LOCK TABLE … IN {mode} MODE needs {or}UPDATE or DELETE on it")));
        if keeps_out {
            ensure!(other.is_none(), coded("0A000", format!("LOCK TABLE {granted}: an attached lake's table is locked on the lake that holds it: run it there")));
            names.push(crate::txn::stored_as(lake, &local).unwrap_or(local));
        }
    }
    Ok(names)
}

/// `SET CONSTRAINTS ALL | name [, …] DEFERRED | IMMEDIATE`, which sqlparser doesn't read: the constraints it names (none: ALL), and
/// whether it defers them. Django sends ALL IMMEDIATE, then ALL DEFERRED, to have what waits checked now: `txn::constraints_set`
/// does that (`links::now`). None: another statement.
fn constraints(sql: &str) -> Result<Option<(Vec<ast::ObjectName>, bool)>> {
    if !crate::text::begins(&crate::text::first_words(sql, 2), &["SET", "CONSTRAINTS"]) {
        return Ok(None);
    }
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
    p.next_token();
    p.next_token();
    if matches!(p.peek_token().token, Token::Eq) || p.peek_keyword(Keyword::TO) {
        return Ok(None); // (`SET constraints = …`: a setting's, which no one has)
    }
    let names = match p.parse_keyword(Keyword::ALL) {
        true => vec![],
        false => p.parse_comma_separated(|p| p.parse_object_name(false))?,
    };
    let mode = p.expect_one_of_keywords(&[Keyword::DEFERRED, Keyword::IMMEDIATE])?;
    let _ = p.consume_token(&Token::SemiColon);
    p.expect_token(&Token::EOF)?;
    Ok(Some((names, mode == Keyword::DEFERRED)))
}

/// `ALTER TABLE [IF EXISTS] t DISABLE | ENABLE TRIGGER ALL | USER | name`: the ALTER, whether it switches off, and the word after
/// TRIGGER. Rails sends ALL for each table around its fixtures, and `pg_restore --disable-triggers` around its rows. None: another
/// statement (one with more actions beside it too).
fn triggers(sql: &str) -> Option<(ast::AlterTable, bool, ast::Ident)> {
    use ast::AlterTableOperation as Op;
    if !crate::text::begins(&crate::text::first_words(sql, 2), &["ALTER", "TABLE"]) || !sql.to_ascii_lowercase().contains("trigger") {
        return None;
    }
    let Ok([Statement::AlterTable(mut a)]) = <[Statement; 1]>::try_from(crate::parsed::read(sql).ok()?) else { return None };
    let (off, which) = match a.operations.pop()? {
        Op::DisableTrigger { name } => (true, name),
        Op::EnableTrigger { name } | Op::EnableAlwaysTrigger { name } | Op::EnableReplicaTrigger { name } => (false, name),
        _ => return None,
    };
    a.operations.is_empty().then_some((a, off, which))
}

/// What a `triggers` statement asks for, checked as Postgres checks it: its table (42P01, or skipped under IF EXISTS), a table and no
/// view (42809), and its trigger (42704: there is none here, but those Postgres has for a FOREIGN KEY, which ALL names and USER
/// doesn't). ALL is the transaction's to do (`txn::triggers_set`).
async fn switched(lake: &Lake, (a, off, which): (ast::AlterTable, bool, ast::Ident), scope: &crate::rights::Scope) -> Result<Done> {
    use crate::codes::coded;
    let done = || Ok(Done::Said(Kind::new("ALTER TABLE")));
    let name = crate::path::table(lake, &a.name.to_string(), scope).await?;
    let name = Parser::new(&GenericDialect {}).try_with_sql(&name)?.parse_object_name(false)?;
    match there(lake, std::slice::from_ref(&name), scope).await {
        Err(e) if a.if_exists && crate::codes::of(&e) == "42P01" => {
            crate::routines::heard(crate::answer::Notice::notice(format!("relation \"{}\" does not exist, skipping", a.name)));
            return done();
        }
        Err(e) if crate::codes::of(&e) == "42P01" => return Err(coded("42P01", format!("relation \"{}\" does not exist", a.name))),
        out => out?,
    }
    let (other, table) = crate::ddl::resolve(lake, &crate::text::object(&name)).await?;
    let short = crate::text::split(&table).1.to_string();
    if let (None, Some(kind @ ("view" | "materialized view"))) = (&other, crate::ddl::relation_kind(lake, &table).await?) {
        return Err(coded("42809", format!("ALTER TABLE … {} TRIGGER cannot be performed on relation \"{short}\": it is a {kind}", if off { "DISABLE" } else { "ENABLE" })));
    }
    match which.quote_style.is_none().then(|| which.value.to_lowercase()).as_deref() {
        Some("user") => done(), // (nothing but keys: there are no other triggers here)
        Some("all") if other.is_some() => Err(coded("0A000", format!("the foreign keys of {name} are another database's: switch them off there"))),
        Some("all") => Ok(Done::Triggers { table, off }),
        _ => Err(coded("42704", format!("trigger \"{}\" for table \"{short}\" does not exist", crate::text::ident(&which)))),
    }
}

/// The setting that says a session is a replica's, for which Postgres runs no trigger, and so no FOREIGN KEY's: `txn::switched_off`.
pub(crate) const REPLICATION_ROLE: &str = "session_replication_role";

/// What a VACUUM says it did (`statement`).
const VACUUMED: &str = "VACUUM: nothing to do here, as each table's upkeep (compaction, tiering) runs on its own; CHECKPOINT writes every table's log into Parquet now";

/// Postgres 16's options of `VACUUM (option [value], …)`.
const VACUUM_OPTIONS: [&str; 14] = ["full", "freeze", "verbose", "analyze", "disable_page_skipping", "skip_locked", "index_cleanup", "process_main", "process_toast", "truncate", "parallel", "skip_database_stats", "only_database_stats", "buffer_usage_limit"];

/// The rest of a VACUUM after its first word, in either of Postgres's forms: `VACUUM [FULL] [FREEZE] [VERBOSE] [ANALYZE]
/// [t [(c, …)], …]` and `VACUUM (option [value], …) [t [(c, …)], …]`. An option Postgres doesn't know is refused, as
/// Postgres refuses it (42601). Its tables, for `there` to look up.
fn vacuum(p: &mut Parser) -> Result<Vec<ast::ObjectName>> {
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
    listed(p)
}

/// The rest of an ANALYZE after its first word, in Postgres's form: `[VERBOSE | (option [value], …)] [t [(c, …)], …]`.
fn analyzed(p: &mut Parser) -> Result<Vec<ast::ObjectName>> {
    if p.consume_token(&Token::LParen) {
        while !matches!(p.next_token().token, Token::RParen | Token::EOF) {}
    } else {
        crate::routines::word(p, "verbose");
    }
    listed(p)
}

/// The tables a VACUUM or an ANALYZE names, to its end: `[t [(c, …)], …]`.
fn listed(p: &mut Parser) -> Result<Vec<ast::ObjectName>> {
    let tables = match matches!(p.peek_token().token, Token::SemiColon | Token::EOF) {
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
    Lock { tables: Vec<String>, nowait: bool }, // a `LOCK TABLE` whose tables' names the transaction is to lock (`txn::lock_tables`)
    Constraints { names: Vec<ast::ObjectName>, deferred: bool }, // a `SET CONSTRAINTS`, whose names are looked for (`txn::constraints_set`)
    Triggers { table: String, off: bool }, // an `ALTER TABLE … DISABLE | ENABLE TRIGGER ALL`: its FOREIGN KEYs' (`txn::triggers_set`)
    Run(String),        // an `EXECUTE`: this statement, run as if sent (the front reads it: a diff call its PREPARE left is answered there)
}

/// Carry out a `SET`, `RESET`, `PREPARE`, `EXECUTE`, `DEALLOCATE` or `DISCARD` for the current session. `scope`: the asker's, whom a
/// PREPARE's query plans for (the rest plan nothing).
pub async fn statement(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Done> {
    if let Some(said) = crate::built_in_already::said(sql) {
        let said = said?; // (Postgres's built-in extensions and OWNER TO: a notice, and nothing changes)
        crate::routines::heard(crate::answer::Notice::notice(said.notice));
        return Ok(Done::Said(Kind::new(said.tag)));
    }
    if let Some(asked) = triggers(sql) {
        return switched(lake, asked, scope).await;
    }
    if let Some(said) = crate::extension::statement(lake, sql).await {
        let said = said?; // (DuckDB's INSTALL and LOAD: no session needed; the notice goes to the client as the others do)
        crate::routines::heard(crate::answer::Notice::notice(said.notice));
        return Ok(Done::Said(Kind::new(said.tag)));
    }
    match upkeep(sql)? {
        Some(Upkeep::Analyze(tables)) => {
            there(lake, &tables, scope).await?;
            return Ok(Done::Said(Kind::new("ANALYZE")));
        }
        Some(Upkeep::Vacuum(tables)) => {
            there(lake, &tables, scope).await?;
            crate::routines::heard(crate::answer::Notice::notice(VACUUMED));
            return Ok(Done::Said(Kind::new("VACUUM")));
        }
        None => {}
    }
    let session = crate::temp::current();
    let session = || session.clone().context(NO_SESSION);
    // `USE` sets the session's database and search path, and `SET SCHEMA` its path (`path.rs`). sqlparser reads neither, so
    // they are taken here. The session is looked for first: a USE with none says so, by name.
    if crate::path::is_use(sql) {
        let session = session()?;
        let (database, path) = crate::path::use_of(lake, sql, scope).await?;
        change(&session, false, |x| {
            x.insert(DATABASE.into(), database.clone());
            x.insert(PATH.into(), path.clone());
        })?;
        return Ok(Done::Said(Kind::new("USE")));
    }
    if let Some(schema) = crate::path::set_schema(sql) {
        set(&session()?, PATH, schema, false)?;
        return Ok(Done::Said(Kind::new("SET")));
    }
    // `UNLISTEN *`, which a pool sends as it resets a connection (asyncpg): nobody listens here (LISTEN is refused:
    // `kept.rs`), so it is done as Postgres does one that stops nothing. (Its own dialect reads it.)
    if crate::text::head(sql) == "unlisten" {
        Parser::parse_sql(&datafusion::sql::sqlparser::dialect::PostgreSqlDialect {}, sql).and_then(crate::parsed::settled)?;
        return Ok(Done::Said(Kind::new("UNLISTEN")));
    }
    if let Some((names, deferred)) = constraints(sql)? {
        if crate::temp::here().is_none_or(|n| crate::txn::lone(&n)) {
            crate::routines::heard(crate::answer::Notice { code: "25P01", ..crate::answer::Notice::warning("SET CONSTRAINTS can only be used in transaction blocks") });
        }
        return Ok(Done::Constraints { names, deferred });
    }
    // (sqlparser reads it as the PREPARE of a statement named so; what would end one, COMMIT PREPARED, is refused by name too)
    if crate::text::head(sql) == "prepare" && matches!(&crate::text::first_words(sql, 3)[..], [_, transaction, id] if transaction == "TRANSACTION" && id.starts_with('\'')) {
        return Err(crate::codes::coded("0A000", "PREPARE TRANSACTION, which keeps a transaction for a COMMIT PREPARED, isn't built here: write COMMIT in the session that began it"));
    }
    let mut parsed = crate::parsed::read(sql)?; // (as the front reads it, its hooks' forms too: `PREPARE p AS SELECT * FROM ONLY t` names no table `only`)
    ensure!(parsed.len() == 1, "one statement at a time");
    Ok(match parsed.remove(0) {
        Statement::Set(Set::SingleAssignment { scope, variable, values, .. }) => {
            let (n, value) = (crate::text::object(&variable), values.iter().map(text).collect::<Result<Vec<_>>>()?.join(", "));
            assign(lake, &session()?, &n, value, is_local(&scope)).await.map_err(|e| or_a_variable(e, &n))?;
            Done::Said(Kind::new("SET"))
        }
        Statement::Set(Set::SetTimeZone { value, local }) => {
            assign(lake, &session()?, "timezone", text(&value)?, local).await?;
            Done::Said(Kind::new("SET"))
        }
        Statement::Set(Set::MultipleAssignments { assignments }) => {
            let session = session()?;
            for a in assignments {
                assign(lake, &session, &crate::text::object(&a.name), text(&a.value)?, is_local(&a.scope)).await?;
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
        Statement::Set(Set::SetSessionAuthorization(a)) if a.kind == ast::SetSessionAuthorizationParamKind::Default => Done::Said(Kind::new("SET")), // (its sign-in's, which it always is: a pool's reset sends it)
        Statement::Set(Set::SetSessionAuthorization(_)) => return Err(crate::codes::coded("0A000", format!("SET SESSION AUTHORIZATION: {AUTHORIZATION_IS_SIGN_INS}"))),
        Statement::Set(Set::SetNames { charset_name, .. }) => {
            set(&session()?, "client_encoding", charset_name.value, false)?; // (Postgres's SET NAMES is client_encoding)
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
            match r.reset {
                Reset::ALL => {
                    reset(&session()?, None, false)?;
                }
                Reset::ConfigurationParameter(n) => assign(lake, &session()?, &crate::text::object(&n), "DEFAULT".into(), false).await?, // (SET name TO DEFAULT, as Postgres says it)
            }
            Done::Said(Kind::new("RESET"))
        }
        Statement::Prepare { name, data_types, statement } => {
            // (nor one over Postgres's catalog: its tables are in the session that answers it, `pg_catalog::answer`, which an EXECUTE makes)
            let catalog = crate::pg_catalog::asked(&crate::text::sql(&statement));
            if !catalog && !matches!(*statement, Statement::Insert(_) | Statement::Update(..) | Statement::Delete(_) | Statement::Merge(..)) {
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
                    ctx.execute_logical_plan(crate::engine::planned(&ctx, &checked).await?).await?; // (its parameters and their types agree; its tables are there)
                    anyhow::Ok(())
                })
                .await?;
            }
            let name = crate::text::ident(&name);
            crate::temp::with(&session()?, false, |s| Ok(s.prepared.insert(name, sql.to_string())))?;
            Done::Said(Kind::new("PREPARE"))
        }
        Statement::Execute { name: Some(name), parameters, .. } if !name.to_string().starts_with('\'') => {
            let name = crate::text::object(&name);
            let kept = crate::temp::with(&session()?, false, |s| Ok(s.prepared.get(&name).cloned()))?;
            let kept = kept.ok_or_else(|| crate::codes::coded("26000", format!("Prepared statement '{name}' does not exist")))?;
            let run = filled(&name, &kept, parameters, false)?;
            written_as_read(&run)?; // (its PREPARE was asked in the dialect the session had then)
            Done::Run(run)
        }
        Statement::Execute { .. } => bail!("EXECUTE statement requires a name (EXECUTE name, or EXECUTE name(1, 'a') with its values)"),
        Statement::Deallocate { name, .. } => {
            let all = name.quote_style.is_none() && name.value.eq_ignore_ascii_case("all"); // (`"all"` is a name)
            let name = crate::text::ident(&name);
            crate::temp::with(&session()?, false, |s| match all {
                true => Ok(s.prepared.clear()),
                false => s.prepared.remove(&name).map(drop).ok_or_else(|| crate::codes::coded("26000", format!("Prepared statement '{name}' does not exist"))),
            })?;
            Done::Said(Kind::new(if all { "DEALLOCATE ALL" } else { "DEALLOCATE" })) // (Postgres's tags: psycopg forgets its own prepared statements at DEALLOCATE ALL's)
        }
        Statement::Discard { object_type } => {
            discard(&session()?, object_type)?;
            Done::Said(Kind::new(format!("DISCARD {object_type}")))
        }
        Statement::Lock(l) => {
            let tables = lock(lake, &l, scope).await?;
            if tables.is_empty() { Done::Said(Kind::new("LOCK TABLE")) } else { Done::Lock { tables, nowait: l.nowait } }
        }
        _ => bail!("not a setting or a prepared statement (SET name = value or SHOW name for a setting, PREPARE name AS … for a statement)"),
    })
}

/// The refusal `e` of `SET n = …`, saying what makes a variable where no setting has the name: Snowflake's SET makes one.
fn or_a_variable(e: anyhow::Error, n: &str) -> anyhow::Error {
    match crate::codes::words(&e) {
        words if words == format!("unrecognized configuration parameter \"{n}\"") => crate::codes::coded("42704", format!("{words} (a variable is ${n} = …)")),
        _ => e,
    }
}

/// Is a SET's scope LOCAL: until its transaction ends?
fn is_local(scope: &Option<ast::ContextModifier>) -> bool { *scope == Some(ast::ContextModifier::Local) }

/// `SET variable = value` in `session`: one of an installed extension's settings (`h3.resolution`, step 15-4) checked
/// against its record (the extension host's `settings::Installed`), and `DEFAULT` unsetting it; any other as `set` takes it.
/// A `SET LOCAL` sent alone outside a transaction is checked, and over with its statement, with Postgres's warning.
async fn assign(lake: &Lake, session: &str, variable: &str, value: String, local: bool) -> Result<()> {
    let n = variable.to_lowercase();
    let check = crate::settings::Installed::check(crate::registry::get()).filter(|_| custom(&n));
    let taken = match check {
        Some(check) => check(lake, &n, &value).await,
        None => None,
    };
    match taken {
        Some(_) if is_default(&value) => reset(session, Some(&n), local)?,
        Some(taken) => {
            let taken = taken?;
            tuned(session)?;
            change(session, local, |x| drop(x.insert(n.clone(), taken.clone())))?
        }
        None => given(session, variable, value, local)?,
    };
    if local && crate::temp::here().is_some_and(|n| crate::txn::lone(&n)) {
        crate::routines::heard(crate::answer::Notice { code: "25P01", ..crate::answer::Notice::warning("SET LOCAL can only be used in transaction blocks") });
    }
    Ok(())
}

/// Is `n` (lower case) a name with a dot that is none of DataFusion's: an installed extension's setting, or a client's own?
fn custom(n: &str) -> bool { n.contains('.') && !n.starts_with("datafusion.") }

/// `set` of a name the client gave. One of its own (`my.tenant`) is its session's from here on, whatever takes its value away
/// (RESET, DISCARD ALL, its transaction's end): unset, it reads as '' (`placeholder`), as Postgres's does.
fn given(session: &str, variable: &str, value: String, local: bool) -> Result<bool> {
    let kept = set(session, variable, value, local)?;
    let n = name(variable);
    if custom(&n) {
        crate::temp::with(session, false, |x| {
            x.placeholders.insert(n);
            Ok(())
        })?;
    }
    Ok(kept)
}

/// Is `n` a setting of the client's own that this session once named (`given`)? With no value it reads as '', which policies
/// compare with; one never named is unrecognized (42704).
pub fn placeholder(n: &str) -> bool {
    crate::temp::current().is_some_and(|s| crate::temp::peek(&s, |x| x.placeholders.contains(&n.to_lowercase()).then_some(())).is_some())
}

/// Is `value` DEFAULT, which unsets its setting, as RESET does?
fn is_default(value: &str) -> bool { value.trim().eq_ignore_ascii_case("default") }

/// Changes `session`'s settings by `f`: the one way in of every SET, RESET and `set_config`, so that each is undone with its
/// transaction, or the statements it was sent with (`txn::sets`), `local` ones whatever its end. A statement in neither is
/// its own transaction, so a local one changes nothing: false.
fn change(session: &str, local: bool, f: impl Fn(&mut Settings)) -> Result<bool> {
    let here = crate::temp::here().context("no session here")?;
    here.at.with(session, false, |_| Ok(()))?; // (the session, made by its first setting)
    if !crate::txn::sets(&here, local, &f) && local {
        return Ok(false);
    }
    here.at.set(session, |x| f(&mut x.settings));
    Ok(true)
}

/// A setting the session is about to set may be an installed extension's, whose calls read it as a query is planned: the
/// session's queries keep to its node from here (`pins`).
fn tuned(session: &str) -> Result<()> { crate::temp::with(session, false, |x| Ok(x.tuned = true)) }

/// The settings the current session set for the installed extension `of` (`SET of.name = …`), by their own names: what its
/// calls read (`pondra:settings`, `ext_host::functions`).
#[cfg(feature = "wasm-host")]
pub fn of_extension(of: &str) -> Vec<(String, String)> {
    let Some(s) = planning() else { return vec![] };
    let prefix = format!("{of}.");
    crate::temp::peek(&s, |x| Some(x.settings.iter().filter_map(|(k, v)| Some((k.strip_prefix(&prefix)?.to_string(), v.clone()))).collect())).unwrap_or_default()
}

/// `RESET name` in `session`, or `RESET ALL` for None, and `SET [LOCAL] name = DEFAULT`: what the session began with
/// (`Session::start`), or unset. As `change` answers.
fn reset(session: &str, variable: Option<&str>, local: bool) -> Result<bool> {
    let start = crate::temp::peek(session, |x| Some(x.start.clone())).unwrap_or_default();
    let Some(variable) = variable else { return change(session, local, |x| x.clone_from(&start)) };
    let (n, _) = defaults_kept(name(variable), "default".into())?;
    if let Some((code, why)) = refused(variable, "default") {
        return Err(crate::codes::coded(code, why));
    }
    if n.starts_with("datafusion.") {
        datafusion::config::ConfigField::reset(&mut datafusion::config::ConfigOptions::new(), &n)?; // (a name DataFusion has)
    }
    let names = match n.as_str() {
        DIALECT => vec![DIALECT, "language"], // (the dialect's setting names the language too)
        PATH => vec![PATH, DATABASE], // (back in the database it began in, past any USE)
        n => vec![n],
    };
    change(session, local, |x| {
        for n in &names {
            match start.get(*n) {
                Some(v) => drop(x.insert(n.to_string(), v.clone())),
                None => drop(x.remove(*n)),
            }
        }
    })
}

/// Postgres's `set_config(name, value, is_local)` in the current session: `SET name = value`, or `RESET name` for a NULL
/// value (asyncpg turns `jit` off so while it reads the catalog, and back after); `local`, SET LOCAL's. The caller answers with
/// the value the setting then has (`current_setting`'s); a local one sent alone outside a transaction is over with its
/// statement (false: nothing kept). A name with a dot may be an installed extension's, which this can't ask the lake about: its calls
/// check the value as they read it (`ext_host::functions`).
pub fn config(n: &str, value: Option<String>, local: bool) -> Result<bool> {
    let session = crate::temp::current().context(NO_SESSION)?;
    if custom(&n.to_lowercase()) {
        tuned(&session)?;
    }
    given(&session, n, value.unwrap_or_else(|| "DEFAULT".into()), local)
}

/// `DISCARD`, as Postgres's. `ALL` is what a pooler sends before it hands a connection to another client (PgBouncer's
/// reset), and is Postgres's CLOSE ALL, SET SESSION AUTHORIZATION DEFAULT, RESET ALL, DEALLOCATE ALL, UNLISTEN *,
/// pg_advisory_unlock_all(), DISCARD PLANS, TEMP and SEQUENCES. A session here has of those its cursors, settings (the
/// language among them), prepared statements, temporary objects and sequences' currval, and its `$variables` beside:
/// all go, as `Sessions::end` ends a session, but for the settings its client's startup gave, which it begins again with (an
/// extension's among them: `tuned`), and the names of its own it set, which stay known (`placeholder`). It
/// has no role but its sign-in's (SET ROLE and SET SESSION AUTHORIZATION are refused), no LISTEN. Its advisory locks go with
/// `at.end` (each lock lets go of itself when its session's entry is dropped). The statements the protocol
/// prepared (a Parse's) are pgwire's, and the Postgres port drops them after DISCARD ALL and DEALLOCATE (`pg::forgets`).
fn discard(session: &str, what: ast::DiscardObject) -> Result<()> {
    let Some(at) = crate::temp::here().map(|n| n.at) else { bail!("no session here") };
    match what {
        ast::DiscardObject::ALL if crate::txn::held(&at, session) => {
            bail!(crate::codes::coded("25001", "DISCARD ALL cannot run inside a transaction block (COMMIT or ROLLBACK first)"))
        }
        ast::DiscardObject::ALL => {
            let (start, tuned, names) = at.peek(session, |x| Some((x.start.clone(), x.tuned, x.placeholders.clone()))).unwrap_or_default();
            at.end(session);
            crate::txn::owes_nothing(); // (nothing set before it in its Query or pipeline comes back at their end)
            if !(start.is_empty() && names.is_empty()) {
                at.with(session, false, |_| Ok(()))?;
            }
            at.set(session, |x| (x.settings, x.start, x.tuned, x.placeholders) = (start.clone(), start, tuned, names)); // (told to its client even where it has none: `pg::Backend::report`)
        }
        ast::DiscardObject::TEMP => crate::temp::discard_temporary(session)?,
        ast::DiscardObject::SEQUENCES => crate::temp::with(session, false, |s| Ok(s.moved.clear()))?,
        ast::DiscardObject::PLANS => {} // (a session keeps no plan: each statement is planned as it runs)
    }
    Ok(())
}

/// The setting a session's path of schemas is kept as.
const PATH: &str = "search_path";

/// What the database a session is in is kept as, beside its settings, so that what undoes a SET (a ROLLBACK, RESET ALL,
/// DISCARD ALL) undoes a USE alike: the one its Postgres client connected to, or its last USE's. No setting's name has a
/// bracket: no client sets it, and SHOW lists none.
const DATABASE: &str = "(database)";

/// The database the current session was put in and its `search_path`, where it has either: in one look, as every statement asks
/// (`path::current`).
pub(crate) fn place() -> (Option<String>, Option<String>) {
    let kept = |x: &Session| Some((x.settings.get(DATABASE).cloned(), x.settings.get(PATH).cloned()));
    crate::temp::mine(kept).unwrap_or_default()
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
    own("idle_session_timeout", Time, Is("0"))
        .on(Topic::Session, r#"how long a session may stay quiet out of a transaction before its Postgres connection ends, as Postgres writes a time; 0 is none"#), // (`pg::Backend::idle_limit`)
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
    own("client_encoding", Text, Is("UTF8")).only(&["utf8", "sql_ascii"], "22023", "text is UTF-8 here: SET client_encoding = 'UTF8'")
        .on(Topic::Session, r#"the text encoding of the session: `UTF8`, the only one here, since text is UTF-8 (`SQL_ASCII`, which asks for the bytes as they are, is taken); any other is refused"#), // (psql asks for SQL_ASCII in a C locale, a container's)
    own("standard_conforming_strings", Bool, Is("on")).only(ON, "22023", "a backslash in '…' is itself here, as Postgres has it by default; E'a\\nb' writes an escape")
        .on(Topic::Session, r#"Postgres's option for backslashes in string literals, checked as it is set"#),
    own("autocommit", Bool, Is("on")).only(ON, "22023", "each statement commits on its own here: BEGIN … COMMIT makes several one")
        .on(Topic::Session, r#"whether a statement outside a transaction commits by itself, checked as it is set"#),
    own(REPLICATION_ROLE, Text, Is("origin")).only(&["origin", "replica", "local"], "22023", "it is 'origin', 'replica' or 'local'")
        .on(Topic::Session, r#"`replica` leaves foreign keys to a transaction's `COMMIT`: its statements ask them nothing and run none of their `ON DELETE` or `ON UPDATE` actions"#), // (`txn::switched_off`)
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
    r.section_mut::<crate::lists::Mores>().tell(crate::lists::Told { list: "settings", tell: own_told });
}

/// A row of `pondra.settings` with what a setting no session sets is on `lake`'s node, where its reader may examine it
/// (`on_node`; `process`: `node_metrics::sees_process`).
fn own_told(lake: &dyn std::any::Any, process: bool, row: &mut serde_json::Value) {
    let Some(lake) = lake.downcast_ref::<Lake>() else { return };
    let Some(s) = row["variable"].as_str().and_then(crate::settings::find).filter(|s| !s.session) else { return };
    row["value"] = on_node(&lake.node.settings, s, process).ok().flatten().into();
}

/// What `s`, a setting no session sets, is on a node whose own are `own`: what the node was given (its process, for one every
/// node in it reads: `Scope::Process`), else its default. None for one with neither, for the command line's own, and for a
/// secret, which nobody is told. As Postgres says its server's settings to anyone, but those that name a place on its machine
/// or a command to its superusers alone, one that names a folder, a file, an address or a command is said only to whoever runs
/// the node (`process`), and refused to anyone else in Postgres's words (42501).
pub(crate) fn on_node(own: &crate::settings::Values, s: &Setting, process: bool) -> Result<Option<String>> {
    use crate::settings::Kind::{Path, Paths, Secret, Url};
    if s.kind == Secret || !matches!(s.who, Who::Node | Who::Starter | Who::Standard) {
        return Ok(None);
    }
    // (a list's are the hosts, origins and proxies a node knows)
    if !process && (matches!(s.kind, Path | Paths | Url | List) || s.var == "PONDRA_KMS_COMMAND") {
        return Err(crate::codes::coded("42501", format!("permission denied to examine \"{}\"", s.name())));
    }
    let given = match s.scope {
        Scope::Node => own.get(s.var).map(str::to_string),
        Scope::Process => crate::env::get(s.var),
        Scope::Session | Scope::Lake => None,
    };
    Ok(given.filter(|v| !v.is_empty()).or_else(|| s.default()))
}

/// Refuses a `SHOW name` of a setting of the node's own that `scope` may not examine (`on_node`): its row of `pondra.settings`
/// holds no value for it, and `show`'s query would say its default.
pub(crate) async fn may_show(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<()> {
    let mut words = crate::text::first_word(sql).trim_end_matches(|c: char| c == ';' || c.is_whitespace()).split_whitespace().skip(1);
    let (Some(name), None) = (words.next(), words.next()) else { return Ok(()) };
    match crate::settings::named(name).filter(|s| !s.session) {
        Some(s) => on_node(&lake.node.settings, s, crate::node_metrics::sees_process(lake, scope).await).map(|_| ()),
        None => Ok(()),
    }
}

/// Why a session takes no other role (`SET ROLE`, or the setting `role`): who it is is its sign-in's.
const ROLE_IS_SIGN_INS: &str = "a session has its sign-in's rights, and no other: sign in as a user who has them, or GRANT the role TO the user you sign in as";

/// Why a session is no other user (`SET SESSION AUTHORIZATION`, or the setting `session_authorization`).
const AUTHORIZATION_IS_SIGN_INS: &str = "a session is its sign-in's: sign in as that user (with its token or password)";

pub use crate::rules::txn::SERIALIZABLE; // (one definition: rules::txn)

/// Postgres 16's settings a session may set (`pg_settings`' contexts user, superuser and backend, and the few it leaves out:
/// `seed`, `sort_mem`, …): each is taken, checked where Pondra has an entry for it (`SESSION`) and otherwise kept as given,
/// since most of what they tune isn't here. In lower case, by name.
const POSTGRES: &str = "allow_in_place_tablespaces allow_system_table_mods application_name array_nulls backend_flush_after backslash_quote \
    backtrace_functions bytea_output check_function_bodies client_connection_check_interval client_encoding client_min_messages commit_delay \
    commit_siblings compute_query_id constraint_exclusion cpu_index_tuple_cost cpu_operator_cost cpu_tuple_cost createrole_self_grant \
    cursor_tuple_fraction datestyle deadlock_timeout debug_discard_caches debug_logical_replication_streaming debug_parallel_query \
    debug_pretty_print debug_print_parse debug_print_plan debug_print_rewritten default_statistics_target default_table_access_method \
    default_tablespace default_text_search_config default_toast_compression default_transaction_deferrable default_transaction_isolation \
    default_transaction_read_only default_with_oids dynamic_library_path effective_cache_size effective_io_concurrency enable_async_append \
    enable_bitmapscan enable_gathermerge enable_hashagg enable_hashjoin enable_incremental_sort enable_indexonlyscan enable_indexscan \
    enable_material enable_memoize enable_mergejoin enable_nestloop enable_parallel_append enable_parallel_hash enable_partition_pruning \
    enable_partitionwise_aggregate enable_partitionwise_join enable_presorted_aggregate enable_seqscan enable_sort enable_tidscan \
    escape_string_warning exit_on_error extra_float_digits from_collapse_limit geqo geqo_effort geqo_generations geqo_pool_size geqo_seed \
    geqo_selection_bias geqo_threshold gin_fuzzy_search_limit gin_pending_list_limit hash_mem_multiplier icu_validation_level \
    idle_in_transaction_session_timeout idle_session_timeout ignore_checksum_failure ignore_system_indexes intervalstyle jit jit_above_cost \
    jit_debugging_support jit_dump_bitcode jit_expressions jit_inline_above_cost jit_optimize_above_cost jit_profiling_support \
    jit_tuple_deforming join_collapse_limit lc_messages lc_monetary lc_numeric lc_time lo_compat_privileges local_preload_libraries \
    lock_timeout log_connections log_disconnections log_duration log_error_verbosity log_executor_stats log_lock_waits \
    log_min_duration_sample log_min_duration_statement log_min_error_statement log_min_messages log_parameter_max_length \
    log_parameter_max_length_on_error log_parser_stats log_planner_stats log_replication_commands log_statement log_statement_sample_rate \
    log_statement_stats log_temp_files log_transaction_sample_rate logical_decoding_work_mem maintenance_io_concurrency \
    maintenance_work_mem max_parallel_maintenance_workers max_parallel_workers max_parallel_workers_per_gather max_stack_depth \
    min_parallel_index_scan_size min_parallel_table_scan_size output_plugin_libraries parallel_leader_participation parallel_setup_cost parallel_tuple_cost \
    password_encryption plan_cache_mode post_auth_delay quote_all_identifiers random_page_cost recursive_worktable_factor \
    restrict_nonsystem_relation_kind role row_security scram_iterations search_path seed seq_page_cost session_authorization \
    session_preload_libraries session_replication_role sort_mem ssl_renegotiation_limit standard_conforming_strings statement_timeout \
    stats_fetch_consistency synchronize_seqscans synchronous_commit tcp_keepalives_count tcp_keepalives_idle tcp_keepalives_interval \
    tcp_user_timeout temp_buffers temp_file_limit temp_tablespaces timezone timezone_abbreviations trace_notify trace_sort track_activities \
    track_counts track_functions track_io_timing track_wal_io_timing transaction_deferrable transaction_isolation transaction_read_only \
    transform_null_equals update_process_title vacuum_buffer_usage_limit vacuum_cost_delay vacuum_cost_limit vacuum_cost_page_dirty \
    vacuum_cost_page_hit vacuum_cost_page_miss vacuum_failsafe_age vacuum_freeze_min_age vacuum_freeze_table_age vacuum_mem \
    vacuum_multixact_failsafe_age vacuum_multixact_freeze_min_age vacuum_multixact_freeze_table_age wal_compression \
    wal_consistency_checking wal_init_zero wal_recycle wal_sender_timeout wal_skip_threshold work_mem xmlbinary xmloption \
    zero_damaged_pages";

/// And those it has that no session sets (contexts postmaster, sighup and internal): refused as Postgres refuses them (55P02),
/// and SHOW knows them. In lower case, by name.
const POSTGRES_SERVERS: &str = "archive_cleanup_command archive_command archive_library archive_mode archive_timeout authentication_timeout autovacuum \
    autovacuum_analyze_scale_factor autovacuum_analyze_threshold autovacuum_freeze_max_age autovacuum_max_workers \
    autovacuum_multixact_freeze_max_age autovacuum_naptime autovacuum_vacuum_cost_delay autovacuum_vacuum_cost_limit \
    autovacuum_vacuum_insert_scale_factor autovacuum_vacuum_insert_threshold autovacuum_vacuum_scale_factor autovacuum_vacuum_threshold \
    autovacuum_work_mem bgwriter_delay bgwriter_flush_after bgwriter_lru_maxpages bgwriter_lru_multiplier block_size bonjour bonjour_name \
    checkpoint_completion_target checkpoint_flush_after checkpoint_timeout checkpoint_warning cluster_name config_file data_checksums \
    data_directory data_directory_mode data_sync_retry db_user_namespace debug_assertions debug_io_direct dynamic_shared_memory_type \
    event_source external_pid_file file_extend_method fsync full_page_writes gss_accept_delegation hba_file hot_standby hot_standby_feedback \
    huge_page_size huge_pages ident_file ignore_invalid_pages in_hot_standby integer_datetimes is_superuser jit_provider krb_caseins_users \
    krb_server_keyfile lc_collate lc_ctype listen_addresses log_autovacuum_min_duration log_checkpoints log_destination log_directory \
    log_file_mode log_filename log_hostname log_line_prefix log_recovery_conflict_waits log_rotation_age log_rotation_size \
    log_startup_progress_interval log_timezone log_truncate_on_rotation logging_collector max_connections max_files_per_process \
    max_function_args max_identifier_length max_index_keys max_locks_per_transaction max_logical_replication_workers \
    max_parallel_apply_workers_per_subscription max_pred_locks_per_page max_pred_locks_per_relation max_pred_locks_per_transaction \
    max_prepared_transactions max_replication_slots max_slot_wal_keep_size max_standby_archive_delay max_standby_streaming_delay \
    max_sync_workers_per_subscription max_wal_senders max_wal_size max_worker_processes min_dynamic_shared_memory min_wal_size \
    old_snapshot_threshold port pre_auth_delay primary_conninfo primary_slot_name recovery_end_command recovery_init_sync_method \
    recovery_min_apply_delay recovery_prefetch recovery_target recovery_target_action recovery_target_inclusive recovery_target_lsn \
    recovery_target_name recovery_target_time recovery_target_timeline recovery_target_xid remove_temp_files_after_crash reserved_connections \
    restart_after_crash restore_command segment_size send_abort_for_crash send_abort_for_kill server_encoding server_version \
    server_version_num shared_buffers shared_memory_size shared_memory_size_in_huge_pages shared_memory_type shared_preload_libraries ssl \
    ssl_ca_file ssl_cert_file ssl_ciphers ssl_crl_dir ssl_crl_file ssl_dh_params_file ssl_ecdh_curve ssl_key_file ssl_library \
    ssl_max_protocol_version ssl_min_protocol_version ssl_passphrase_command ssl_passphrase_command_supports_reload ssl_prefer_server_ciphers \
    superuser_reserved_connections synchronous_standby_names syslog_facility syslog_ident syslog_sequence_numbers syslog_split_messages \
    trace_recovery_messages track_activity_query_size track_commit_timestamp unix_socket_directories unix_socket_group unix_socket_permissions \
    wal_block_size wal_buffers wal_decode_buffer_size wal_keep_size wal_level wal_log_hints wal_receiver_create_temp_slot \
    wal_receiver_status_interval wal_receiver_timeout wal_retrieve_retry_interval wal_segment_size wal_sync_method wal_writer_delay \
    wal_writer_flush_after";

/// Is `n` (lower case) one of `names`' (`POSTGRES`, `POSTGRES_SERVERS`)? Asked as a setting is set or shown by name, never by
/// a statement that does neither.
fn among(names: &str, n: &str) -> bool { names.split(' ').any(|p| p == n) }

/// Is `n` a setting's name here: one of Pondra's, one of Postgres 16's, or a client's own this session set?
pub fn known(n: &str) -> bool {
    let n = n.to_lowercase();
    crate::settings::named(&n).is_some_and(|s| matches!(s.who, Who::Node | Who::Session)) || among(POSTGRES, &n) || among(POSTGRES_SERVERS, &n) || shown(&n).is_some()
}

/// Why a session may not set `n` (lower case), a name the settings table has no entry of, if it may not: one Postgres keeps
/// from a session too (55P02), the node's memory (`datafusion.runtime.*`, 55P02), a name with a dot that isn't written as
/// one of a client's own is (42602), and one no setting has (42704), all as Postgres refuses each. A Spark setting says where
/// Pondra's are.
fn no_setting(n: &str) -> Option<(&'static str, String)> {
    let unknown = |more: &str| Some(("42704", format!("unrecognized configuration parameter \"{n}\"{more}")));
    if n.starts_with("datafusion.runtime.") {
        let how = |var| crate::settings::find(var).map(|s| s.how()).unwrap_or_default();
        return Some(("55P02", format!("{n} is the node's, not a session's: {} for its queries' memory; {} for where its spill files go", how("PONDRA_MEMORY_GB"), how("PONDRA_SPILL_DIR"))));
    }
    if n.starts_with("spark.") {
        return unknown(": Spark's settings aren't Pondra's (SHOW ALL lists Pondra's)");
    }
    if custom(n) {
        let word = |w: &str| w.starts_with(|c: char| c.is_alphabetic() || c == '_') && w.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$');
        return (!n.split('.').all(word)).then(|| ("42602", format!("invalid configuration parameter name \"{n}\": a name with a dot is two or more words separated by dots")));
    }
    if among(POSTGRES_SERVERS, n) {
        return Some(("55P02", format!("parameter \"{n}\" cannot be changed: it is a server's, and no session's")));
    }
    if n.starts_with("datafusion.") || among(POSTGRES, n) {
        return None; // (DataFusion says itself which names it has: `set`)
    }
    unknown("")
}

/// `DateStyle`'s words Pondra takes, with the order of days and months each asks for (none: the one there was).
const DATE_STYLES: &[(&str, Option<&str>)] =
    &[("iso", None), ("mdy", Some("MDY")), ("us", Some("MDY")), ("noneuro", Some("MDY")), ("noneuropean", Some("MDY")), ("dmy", Some("DMY")), ("euro", Some("DMY")), ("european", Some("DMY")), ("ymd", Some("YMD"))];

/// The words of a `DateStyle`, in lower case.
fn styles(value: &str) -> Vec<String> { value.to_lowercase().split(|c: char| c == ',' || c.is_whitespace()).filter(|w| !w.is_empty()).map(str::to_string).collect() }

/// `value` as setting `n` (lower case) keeps it, by the one spelling Postgres shows and tells a client whatever it was given,
/// since drivers read what they are told: pgjdbc ends a connection whose `client_encoding` isn't `UTF8` to the letter, or
/// whose `DateStyle` doesn't begin `ISO`. A switch is `on` or `off`. A value it doesn't take is left for `refused` to say.
fn spelled(n: &str, value: String) -> String {
    let as_kept = match n {
        // (as Postgres reads an encoding's name: its letters and digits alone, so asyncpg's `'utf-8'`, quotes and all, is UTF8)
        "client_encoding" => match value.to_lowercase().replace(|c: char| !c.is_ascii_alphanumeric(), "").as_str() {
            "utf8" | "unicode" | "utf8mb4" | "utf8mb3" => Some("UTF8".to_string()),
            "sqlascii" => Some("SQL_ASCII".to_string()),
            _ => None,
        },
        "datestyle" => {
            let asked = styles(&value).iter().map(|w| DATE_STYLES.iter().find(|(d, _)| d == w).map(|(_, o)| *o)).collect::<Option<Vec<_>>>();
            asked.map(|asked| match asked.into_iter().flatten().last() {
                Some(order) => format!("ISO, {order}"),
                None => shown(n).unwrap_or_else(|| "ISO, MDY".into()),
            })
        }
        "intervalstyle" => Some(value.to_lowercase()),
        _ => crate::settings::named(n).filter(|s| s.kind == Bool).and_then(|_| crate::settings::on(&value)).map(|on| if on { "on" } else { "off" }.to_string()),
    };
    as_kept.unwrap_or(value)
}

/// Why a session may not set `n` (as it named it) to `value`, with the SQLSTATE: a name a setting had (42704, naming the one
/// it has now); a node's own setting, by its name or
/// another engine's (`memory_limit`), whatever the value (55P02, saying how a node is given it); a name no setting has
/// (`no_setting`); a value that isn't of the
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
    if let (None, Some(no)) = (s, no_setting(&n)) {
        return Some(no);
    }
    if is_default(value) {
        return None;
    }
    let v = value.trim().to_lowercase();
    if n == "datestyle" {
        let other = styles(value).into_iter().find(|w| !DATE_STYLES.iter().any(|(d, _)| d == w))?;
        return Some(("22023", match other.as_str() {
            "postgres" | "sql" | "german" => format!("DateStyle {other}: dates are shown as ISO 8601 here (2026-10-11): SET DateStyle = 'ISO'"),
            _ => format!("invalid value for parameter \"DateStyle\": \"{value}\""),
        }));
    }
    if n == "intervalstyle" && crate::interval_text::Style::named(value).is_none() {
        return Some(("22023", format!("invalid value for parameter \"IntervalStyle\": \"{value}\": it takes postgres, postgres_verbose, sql_standard or iso_8601")));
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
/// set over it, else the setting's default. (No lake here: the node's as the process was given it, `env::get`.) One of the
/// node's that Postgres has by the same name (`max_connections`) is said too, as Postgres says it to anyone. None: another of
/// the node's own, or a name no setting has that the session didn't set.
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
    let s = crate::settings::named(&n).filter(|s| s.session || among(POSTGRES_SERVERS, &n))?;
    (s.scope != Scope::Session).then(|| crate::env::get(s.var)).flatten().or_else(|| s.default())
}

/// The settings a client sent as its session started, each set for the current session as `SET name = 'value'` sets it, in
/// order (`pg::startup_settings`). A value `SET` refuses is refused here with its code, and the connection with it. What the
/// session then has, its database's search path with it, is what a RESET goes back to.
pub async fn at_start(lake: &Lake, settings: &[(String, String)]) -> Result<()> {
    let here = crate::temp::here().context(NO_SESSION)?;
    here.at.set(&here.name, |x| x.start = x.settings.clone()); // (the database it connected to: a `search_path = default` among them goes back to it too)
    for (n, v) in settings {
        assign(lake, &here.name, n, v.clone(), false).await.map_err(|e| match name(n).as_str() {
            // (psql asks for its locale's, LATIN1 or WIN1252: no SET can be sent on a connection that never opens)
            "client_encoding" => crate::codes::coded("22023", format!("client_encoding = '{v}': text is UTF-8 here: connect with PGCLIENTENCODING=UTF8 in the environment, or client_encoding=UTF8 in the connection string")),
            _ => e,
        })?;
    }
    here.at.set(&here.name, |x| x.start = x.settings.clone());
    crate::txn::settled(true); // (a first message that fails undoes none of them)
    Ok(())
}

/// `SET variable = value` in `session`, `local` or until it is set again: checked, then kept by its one name and spelling. As
/// `change` answers.
fn set(session: &str, variable: &str, value: String, local: bool) -> Result<bool> {
    if let Some(v) = variable.strip_prefix('@') {
        return Err(crate::codes::coded("0A000", crate::dialect_stmts::user_variable(v)));
    }
    if is_default(&value) {
        return reset(session, Some(variable), local);
    }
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
        spelled(&n, value)
    };
    let (n, value) = defaults_kept(n, value)?;
    if let Some((code, why)) = refused(variable, &value) {
        return Err(crate::codes::coded(code, why));
    }
    // (Postgres's time zone as its SET reads it, or Spark SQL's in a Spark session; DataFusion's own name keeps Arrow's)
    let value = match n == ZONE && !variable.trim().to_lowercase().starts_with("datafusion.") {
        true => crate::zones::setting(&value, language() == "spark")?,
        false => value,
    };
    if n.starts_with("datafusion.") {
        datafusion::config::ConfigOptions::new().set(&n, &value)?; // (a value DataFusion takes for a name it has)
    }
    // (the language and the dialect are one choice: setting either lets the other go)
    let other = [("language", DIALECT), (DIALECT, "language")].into_iter().find(|(of, _)| *of == n).map(|(_, other)| other);
    change(session, local, |x| {
        if let Some(other) = other {
            x.remove(other);
        }
        x.insert(n.clone(), value.clone());
    })
}

/// Do session `x`'s settings keep its queries to its node (`any`)? One of DataFusion's does, but the time zone, which goes
/// where they go (`zone_of`), and an installed extension's (`h3.resolution`: `tuned`); a setting of the client's own
/// (`my.tenant`) is read by nothing that spreads. Asked as the settings change (`Sessions::set`).
pub fn pins(x: &Session) -> bool {
    x.settings.keys().any(|k| match k.starts_with("datafusion.") {
        true => k != ZONE,
        false => x.tuned && k.contains('.'),
    })
}

/// Session `x`'s time zone, where it isn't its node's own: UTC, but for a node given another (`PONDRA_SQL_OPTIONS`). None:
/// the node's, whose queries are planned, spread and remembered as a session's with no zone are; pgjdbc sends one on every
/// connection. Asked as the settings change (`Sessions::set`).
pub fn zone_of(x: &Session) -> Option<String> {
    let (zone, node) = (x.settings.get(ZONE)?, node_option(ZONE));
    let same = match crate::zones::is_utc(Some(zone)) {
        true => crate::zones::is_utc(node.as_deref()),
        false => node.as_ref() == Some(zone),
    };
    (!same).then(|| zone.clone())
}

/// Do the current session's settings change how its queries are planned (`pins`)? They then run on its node, planned with
/// them (an extension's calls read them as the query is planned: `ext_host::functions`), and aren't answered from what
/// another query found.
pub fn any() -> bool {
    planning().is_some_and(|s| crate::temp::with(&s, false, |s| Ok(s.pinned)).unwrap_or(false))
}

tokio::task_local! {
    /// The time zone what runs here is planned in, whatever session it runs in (`in_zone`; None: the node's own).
    static IN_ZONE: Option<String>;
    /// Set while the node's own work runs in a writer's task (`of_node`).
    static OF_NODE: ();
}

/// The session whose settings what is planned here follows: the current one, but in the node's own work (`of_node`), none.
fn planning() -> Option<String> { crate::temp::current().filter(|_| OF_NODE.try_with(|_| ()).is_err()) }

/// `work` planned in time zone `zone`: a part of a spread query in the zone of the session it was sent from
/// (`spmd::Slice::zone`), on its own node and every other alike.
pub fn in_zone<F: std::future::Future>(zone: Option<String>, work: F) -> impl std::future::Future<Output = F::Output> { IN_ZONE.scope(zone, work) }

/// `work` planned as the node's own, by none of the session's settings, in the node's time zone and over the lake's tables and
/// views alone (`temp::aside`): a view's rows, whoever's write brings them.
pub fn of_node<F: std::future::Future>(work: F) -> impl std::future::Future<Output = F::Output> { OF_NODE.scope((), crate::temp::aside(in_zone(None, work))) }

/// The time zone the current session's queries are planned in, where it isn't the node's own (`zone_of`). What an answer is
/// kept under and a query's parts carry; None in no session.
pub fn zone() -> Option<String> {
    IN_ZONE.try_with(Clone::clone).unwrap_or_else(|_| crate::temp::mine(|x| x.zone.clone()))
}

/// The current session's time zone where it isn't UTC (`zone`'s, or the node's own): the one a text that names no zone is read
/// in where it becomes a TIMESTAMPTZ outside any plan (a write's row, a key looked up: `zones`).
pub fn clock() -> Option<String> { zone().or_else(|| node_option(ZONE)).filter(|z| !crate::zones::is_utc(Some(z))) }

/// A query's session with the current session's settings of DataFusion's, where they change anything (`any`), and the time
/// zone it is planned in (`zone`), before anything is planned there. (Spark SQL's meaning is in the statement itself, its
/// functions and casts turned as it arrives: `sparksql.rs`, `statement::in_language`.)
pub async fn apply(ctx: SessionContext) -> Result<SessionContext> {
    let own = |x: &Session| x.settings.iter().filter(|(k, _)| k.starts_with("datafusion.") && *k != ZONE).map(|(k, v)| (k.clone(), v.clone())).collect::<Vec<_>>();
    let kept = planning().map(|s| crate::temp::with(&s, false, |x| Ok((if x.pinned { own(x) } else { vec![] }, x.zone.clone()))));
    let (own, zone) = kept.transpose()?.unwrap_or_default(); // (one look at the session for both: every query's)
    let zone = IN_ZONE.try_with(Clone::clone).unwrap_or(zone).map(|z| (ZONE.to_string(), z));
    for (variable, value) in own.into_iter().chain(zone) {
        told(&ctx, variable, value).await?;
    }
    Ok(ctx)
}

/// `ctx`'s option `variable` set as DataFusion sets one: the functions that read it are told.
async fn told(ctx: &SessionContext, variable: String, value: String) -> Result<()> {
    ctx.execute_logical_plan(LogicalPlan::Statement(Plan::SetVariable(SetVariable { variable, value }))).await?;
    Ok(())
}

/// `ctx`, a session of the node's own, planning in time zone `zone`: a condition read as its maker's session reads it
/// (`write::condition_told`), by none of its other settings.
pub(crate) async fn planned_in(ctx: SessionContext, zone: &str) -> Result<SessionContext> {
    told(&ctx, ZONE.into(), zone.into()).await?;
    Ok(ctx)
}

/// What a change for the leader of `lake` says of the session it was asked in, so that the leader plans it as the session would
/// (`write::change_for`): each option of DataFusion's it set that can change what a statement writes (`writes`), each setting
/// of an extension installed there, and its time zone (`zone`) by its option's name. A session with none of them set says
/// nothing, for one look at it. A setting of the client's own (`my.tenant`) stays here: no change reads one there.
pub async fn sent(lake: &Lake) -> Result<Settings> {
    let own = planning().and_then(|s| crate::temp::peek(&s, |x| x.pinned.then(|| x.settings.clone()))).unwrap_or_default();
    let (mut sent, mut others): (Settings, Settings) = own.into_iter().partition(|(k, _)| k.starts_with("datafusion."));
    sent.retain(|k, _| writes(k));
    others.retain(|k, _| custom(k));
    if !others.is_empty() {
        let installed = crate::extension::listed(lake).await?;
        others.retain(|k, _| k.split_once('.').is_some_and(|(of, n)| installed.iter().any(|(x, r)| x == of && r.settings.iter().any(|s| s.name == n))));
        sent.append(&mut others);
    }
    sent.extend(zone().map(|z| (ZONE.to_string(), z)));
    Ok(sent)
}

/// The options of `execution` that change more than how a statement runs (`writes`).
const RUN_AND_WRITE: [&str; 7] = ["enable_ansi_mode", "enable_recursive_ctes", "listing_table_ignore_subdirectory", "listing_table_factory_infer_partitions", "parquet.binary_as_string", "parquet.coerce_int96", "parquet.coerce_int96_tz"];

/// Can DataFusion's option `k` change what a statement writes, and not only how it runs (`optimizer`, most of `execution`) or
/// is shown (`explain`, `format`)? How names, literals and the order of NULLs are read, what a function answers, and which rows
/// and values a file's read gives. Not the time zone, which `zone` says, nor the dialect: a change's text is Pondra's own
/// print, read as that at its leader (`query::for_printed`).
fn writes(k: &str) -> bool {
    match k.strip_prefix("datafusion.").and_then(|k| k.split_once('.')) {
        Some(("sql_parser", _)) => k != DIALECT,
        Some(("catalog" | "spark", _)) => true,
        Some(("execution", n)) => RUN_AND_WRITE.contains(&n),
        _ => false,
    }
}

/// DataFusion's option Postgres's `timezone` is kept as.
pub const ZONE: &str = "datafusion.execution.time_zone";

const DIALECT: &str = "datafusion.sql_parser.dialect";

/// The node's own value of DataFusion's option `name` (`optimize::options`).
fn node_option(name: &str) -> Option<String> { crate::optimize::options().iter().rev().find(|(k, _)| k == name).map(|(_, v)| v.clone()) }

/// The node's DataFusion dialect (`node_option`).
fn node_dialect() -> Option<String> { node_option(DIALECT) }

/// The SQL dialect the session set (or the node: `PONDRA_SQL_OPTIONS`), for a statement the generic parser doesn't take
/// (DuckDB's `STRUCT(a INT)`, …). A dialect that names a language (`spark`) is the language's, read as the statement
/// arrives (`language`), and none here.
pub fn dialect() -> Option<Box<dyn datafusion::sql::sqlparser::dialect::Dialect>> {
    datafusion::sql::sqlparser::dialect::dialect_from_str(dialect_name()?)
}

/// The name of `dialect`'s: the session's setting, else the node's, unless it names a language.
fn dialect_name() -> Option<String> {
    let session = crate::temp::mine(|x| x.settings.get(DIALECT).cloned()).filter(|_| OF_NODE.try_with(|_| ()).is_err()); // (`planning`'s)
    session.or_else(node_dialect).filter(|d| crate::languages::get().named(d).is_none())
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
    use datafusion::sql::sqlparser::tokenizer::Tokenizer;
    let mut tokens = Tokenizer::new(theirs, sql).tokenize_with_location()?;
    crate::dialect::without_only(&mut tokens); // (a dialect of sqlparser's reads a table named `only`, Postgres's own too)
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
/// language or ALL, DISCARD ALL, a dialect that names none), `None` when it doesn't touch it; and whether it is a SET
/// LOCAL's, over with its transaction. A request's statements after it are read in the language it leaves
/// (`statement::Reading`), as each would be sent on its own.
pub(crate) fn language_change(one: &str) -> Option<(Option<String>, bool)> {
    let head = crate::text::head(one);
    if !["set", "reset", "discard"].iter().any(|h| head.eq_ignore_ascii_case(h)) {
        return None;
    }
    let mut parsed = crate::parsed::once(one).ok()?;
    let assigned = |n: &str, value: String, scope: &Option<ast::ContextModifier>| {
        let to = match name(n).as_str() {
            "language" => (!is_default(&value)).then_some(value),
            DIALECT => crate::languages::get().named(&value).map(|l| l.name.to_string()),
            _ => return None,
        };
        Some((to, is_local(scope)))
    };
    match (parsed.len(), parsed.pop()?) {
        (1, Statement::Set(Set::SingleAssignment { scope, variable, values, .. })) => assigned(&variable.to_string(), values.iter().map(text).collect::<Result<Vec<_>>>().ok()?.join(", "), &scope),
        (1, Statement::Set(Set::MultipleAssignments { assignments })) => assignments.iter().filter_map(|a| assigned(&a.name.to_string(), text(&a.value).ok()?, &a.scope)).last(),
        (1, Statement::Reset(r)) => match r.reset {
            Reset::ALL => Some((None, false)),
            Reset::ConfigurationParameter(n) => matches!(name(&n.to_string()).as_str(), "language" | DIALECT).then_some((None, false)),
        },
        (1, Statement::Discard { object_type: ast::DiscardObject::ALL }) => Some((None, false)),
        _ => None,
    }
}

/// The language of a session whose settings are `x`: its own, or its node's.
fn language_in(x: &Settings) -> &'static str { x.get("language").and_then(|l| crate::languages::get().named(l)).map_or_else(node_language, |l| l.name) }

/// The language a ROLLBACK and a COMMIT of the session's open transaction would leave it, where it SET anything (`txn::leaves`).
pub(crate) fn language_ends() -> Option<(&'static str, &'static str)> { crate::txn::leaves(language_in) }

/// The savepoints of the session's open transaction, each with the language a ROLLBACK TO it, and a COMMIT after that, would
/// leave the session, where the transaction had SET anything (`txn::points`).
pub(crate) fn language_points() -> Vec<(String, Option<(&'static str, &'static str)>)> { crate::txn::points(language_in) }

/// The language the session itself set (`SET language`, or the dialect's setting that names one), not the node's.
pub fn own_language() -> Option<&'static str> {
    let session = crate::temp::current().and_then(|s| crate::temp::peek(&s, |x| x.settings.get("language").cloned()))?;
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
/// each is now (`pondra.settings`), and `SHOW name` of a node's own is its row's value there (`SHOW cores`), which its door
/// refuses first to who may not examine it (`may_show`). `SHOW threads`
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
        // its default; a name no installed extension declares is as `current_setting` has it: refused as Postgres refuses it,
        // or '' where it is one of the client's own, unset)
        let n = format!("{}.{}", c[1].to_lowercase(), c[2].to_lowercase());
        if let Some(v) = shown(&n) {
            return Some(format!("SELECT '{}' AS \"{n}\"", v.replace('\'', "''"))); // (the session's: a client's own, or an extension's it set)
        }
        let none = if placeholder(&n) { "''".to_string() } else { format!("error('unrecognized configuration parameter \"{n}\"')") };
        return Some(format!("SELECT CASE WHEN count(*) = 0 THEN {none} ELSE max(value) END AS \"{n}\" FROM pondra.settings WHERE name = '{n}'"));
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
    let name = crate::text::object(&name);
    let kept = crate::temp::peek(&crate::temp::current()?, |s| s.prepared.get(&name).cloned())?; // (read: a session isn't made for it)
    match crate::parsed::once(&kept).ok()?.pop()? {
        Statement::Prepare { statement, .. } => Some(crate::text::sql(&statement)),
        _ => None,
    }
}

/// The statement an `EXECUTE p(…)` runs, for an EXPLAIN of it on the Postgres door: one this session prepared, or the one a
/// Parse gave the name (`parsed`; to Postgres the two are one: sqlx's `query!` explains what it parsed). A value that is NULL
/// leaves its `$n`, as Postgres's generic plan does: a filter on NULL would be planned away with all it filters, and a
/// driver that wants only the plan fills every parameter with it.
#[cfg(feature = "doors")]
pub fn explains(sql: &str, parsed: impl FnOnce(&str) -> Option<String>) -> Result<String> {
    let Some(Statement::Execute { name: Some(name), parameters, .. }) = crate::parsed::once(sql)?.pop() else {
        return Err(crate::codes::coded("42601", "EXPLAIN EXECUTE takes a prepared statement's name, and its values: EXPLAIN EXECUTE p(1)"));
    };
    let name = crate::text::object(&name);
    let kept = crate::temp::current().and_then(|s| crate::temp::peek(&s, |s| s.prepared.get(&name).cloned()));
    let kept = kept.or_else(|| parsed(&name).map(|text| format!("PREPARE p AS {text}")));
    filled(&name, &kept.ok_or_else(|| crate::codes::coded("26000", format!("Prepared statement '{name}' does not exist")))?, parameters, true)
}

/// The statement `EXECUTE name(values)` runs: that of `kept`, its PREPARE, each `$1`, `$2`… the value given it (`open`: but
/// a NULL).
fn filled(name: &str, kept: &str, values: Vec<Expr>, open: bool) -> Result<String> {
    let Some(Statement::Prepare { data_types, statement, .. }) = crate::parsed::once(kept)?.pop() else { bail!("{name}: not a prepared statement (PREPARE {name} AS … makes one)") };
    let mut statement = *statement;
    let mut args = Arguments { values, types: data_types, open, wrong: None };
    let _ = crate::walk::visit_mut(&mut statement, &mut args);
    if let Some(e) = args.wrong {
        bail!(e);
    }
    Ok(crate::text::sql(&statement)) // (`text::sql`: a value's `''` and `\'` read back as written)
}

/// Did this session PREPARE a statement `name` (as SQL reads it, `text::ident`, which PREPARE keeps it by)? The Postgres door asks it of a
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
pub fn shown(n: &str) -> Option<String> { as_shown(n, crate::temp::mine(|x| x.settings.get(&*key(n)).cloned())) }

/// A setting session `s` of `at` set (`shown`), read where it isn't the current session (a statement's end: `txn::Busy`).
/// (A peek: reading a setting makes no session.)
pub fn shown_by(at: &crate::temp::Sessions, s: &str, n: &str) -> Option<String> { as_shown(n, at.peek(s, |x| x.settings.get(&*key(n)).cloned())) }

/// What a session keeps of the setting `n`, as it is said: Postgres's time zone as a client can set it again (`zones::shown`), and
/// by DataFusion's own name as it is kept.
fn as_shown(n: &str, kept: Option<String>) -> Option<String> {
    let v = kept.filter(|v| !v.eq_ignore_ascii_case("default"))?;
    Some(if !n.eq_ignore_ascii_case(ZONE) && &*key(n) == ZONE { crate::zones::shown(v) } else { v })
}

/// `EXECUTE`'s arguments put where `$1`, `$2`, … are.
struct Arguments {
    values: Vec<Expr>,
    types: Vec<ast::DataType>,
    open: bool, // (a NULL leaves its placeholder: `explains`)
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
        let stays = self.open && matches!(&value, Expr::Value(v) if v.value == Value::Null);
        let value = if stays { e.clone() } else { value };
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
            Ok(Some(Upkeep::Analyze(tables))) => format!("ANALYZE {}", tables.len()),
            Ok(None) => "none".into(),
            Err(e) => format!("{}: {}", crate::codes::of(&e), crate::codes::words(&e)),
        };
        for sql in ["VACUUM", "vacuum analyze pgbench_branches", "VACUUM FULL t;", "VACUUM FULL FREEZE VERBOSE ANALYZE s.t (a, b), u",
                    "VACUUM (ANALYZE, VERBOSE false, INDEX_CLEANUP auto, BUFFER_USAGE_LIMIT '256kB', PARALLEL 2) t", "vacuum (full) \"T\"(\"c\")"] {
            assert!(is(sql), "{sql}");
            assert_eq!(tag(sql), "VACUUM", "{sql}");
        }
        for (sql, tables) in [("ANALYZE t", 1), ("analyze;", 0), ("ANALYZE VERBOSE t (a, b), s.u;", 2), ("ANALYZE (VERBOSE, SKIP_LOCKED) t", 1), ("ANALYZE TABLE t COMPUTE STATISTICS", 0)] {
            assert_eq!(tag(sql), format!("ANALYZE {tables}"), "{sql}");
        }
        assert_eq!(tag("VACUUM (nosuch) t"), "42601: unrecognized \"vacuum\" option \"nosuch\"");
        for sql in ["VACUUM t u", "VACUUM ANALYZE FULL t", "VACUUM (FULL t", "VACUUM t (", "VACUUM t, "] {
            assert!(tag(sql).starts_with("42601"), "{sql}: {}", tag(sql));
        }
    }

    /// A VACUUM's and an ANALYZE's tables are looked up as their asker reads them: one that isn't there is refused as
    /// Postgres refuses it (42P01), alone or in a list; the lake's own, none named and a quoted name that is there pass
    /// (12-20 audit L9).
    #[tokio::test]
    async fn a_vacuum_of_a_table_that_isnt_there_is_refused() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-vacuum-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["id", "Int64"]]}"#).await?;
        let scope = crate::rights::Scope::everything();
        for sql in ["VACUUM", "VACUUM t", "vacuum analyze \"t\" (id)", "VACUUM (VERBOSE) t", "ANALYZE", "ANALYZE t", "ANALYZE TABLE nosuch COMPUTE STATISTICS"] {
            statement(&lake, sql, &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        }
        for sql in ["VACUUM nosuch", "VACUUM FULL t, nosuch", "VACUUM \"T\"", "ANALYZE nosuch", "ANALYZE t, nosuch"] {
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
        for (n, v, what) in [("statement_timeout", "soon", "a number and its unit"), ("lock_timeout", "-1", "a number and its unit"), ("idle_in_transaction_session_timeout", "a while", "a number and its unit"), ("idle_session_timeout", "soon", "a number and its unit"), ("default_transaction_read_only", "maybe", "on or off")] {
            let (c, why) = code(n, v).unwrap_or_else(|| panic!("{n} = {v} is refused"));
            assert!(c == "22023" && why.starts_with(&format!("invalid value for parameter \"{n}\": \"{v}\": it takes")) && why.contains(what), "{why}");
        }
        for (n, v, c) in [("client_encoding", "LATIN1", "22023"), ("standard_conforming_strings", "off", "22023"), ("autocommit", "off", "22023"), ("default_transaction_isolation", "serializable", "0A000"), ("transaction_isolation", "SERIALIZABLE", "0A000"), ("DateStyle", "SQL, DMY", "22023")] {
            assert_eq!(code(n, v).map(|c| c.0), Some(c), "{n} = {v}");
        }
        for (n, v) in [("statement_timeout", "1.5s"), ("lock_timeout", "200ms"), ("idle_in_transaction_session_timeout", "5min"), ("idle_session_timeout", "10min"), ("default_transaction_read_only", "ON"), ("client_encoding", "utf8"), ("autocommit", "yes"), ("search_path", "crm, public"),
            ("default_transaction_isolation", "repeatable read"), ("DateStyle", "ISO, DMY"), ("extra_float_digits", "3"), ("application_name", "psql"), ("statement_timeout", "DEFAULT")] {
            assert!(code(n, v).is_none(), "{n} = {v} keeps");
        }
        assert_eq!((name("TIME ZONE"), name("Worker_Threads"), name("Search_Path")), ("datafusion.execution.time_zone".into(), "datafusion.execution.target_partitions".into(), "search_path".into()));
    }

    /// A name is a setting's or refused as Postgres refuses it: one no setting has (42704), one a server has and no session
    /// sets (55P02), one of the client's own that isn't written as names with dots are (42602). Each of Postgres's a session
    /// sets is taken, in any case, and a client's own.
    #[test]
    fn a_name_no_setting_has_is_refused() {
        for (n, c) in [("nosuch", "42704"), ("spark.sql.shuffle.partitions", "42704"), ("shared_buffers", "55P02"), ("server_version", "55P02"), ("a b.c", "42602"), ("my.", "42602"), ("my.1", "42602")] {
            assert_eq!(refused(n, "1").map(|c| c.0), Some(c), "{n}");
            assert_eq!(refused(n, "default").map(|c| c.0), Some(c), "RESET {n}");
        }
        for n in ["extra_float_digits", "GEQO", "work_mem", "synchronous_commit", "my.tenant", "App.Current_User$1", "a.b.c"] {
            assert!(refused(n, "1").is_none(), "{n}");
        }
        assert!(refused("session_replication_role", "Replica").is_none() && refused("session_replication_role", "1").is_some_and(|c| c.0 == "22023"), "the one of Postgres's that does something here");
        assert!(known("Work_Mem") && known("server_version") && known("search_path") && known("cores") && !known("nosuch") && !known("my.tenant"));
    }

    /// A value is kept by the one spelling Postgres tells a client, whatever it was given; one it doesn't take is refused.
    #[test]
    fn a_value_is_kept_as_postgres_says_it() {
        for (n, v, kept) in [("client_encoding", "'utf-8'", "UTF8"), ("client_encoding", "unicode", "UTF8"), ("client_encoding", "sql_ascii", "SQL_ASCII"), ("datestyle", "iso", "ISO, MDY"), ("datestyle", "ISO, European", "ISO, DMY"), ("datestyle", "ymd", "ISO, YMD"),
            ("intervalstyle", "POSTGRES", "postgres"), ("intervalstyle", "ISO_8601", "iso_8601"), ("intervalstyle", "Sql_Standard", "sql_standard"), ("intervalstyle", "postgres_verbose", "postgres_verbose"), ("default_transaction_read_only", "TRUE", "on"), ("standard_conforming_strings", "1", "on"), ("application_name", "My App", "My App"), ("extra_float_digits", "3", "3")] {
            assert_eq!(spelled(n, v.into()), kept, "{n} = {v}");
            assert!(refused(n, kept).is_none(), "{n} = {kept}");
        }
        for (n, v) in [("client_encoding", "LATIN1"), ("datestyle", "german"), ("datestyle", "nosuch"), ("intervalstyle", "iso"), ("intervalstyle", " iso_8601 "), ("default_transaction_read_only", "maybe")] {
            assert_eq!(refused(n, &spelled(n, v.into())).map(|c| c.0), Some("22023"), "{n} = {v}");
        }
    }

    /// A session's queries keep to its node, and out of the result cache, only for a setting that changes how they are
    /// planned: a time zone (which drivers send on every connection, and which goes with its queries: `zone`), a client's own
    /// setting and Postgres's that do nothing here don't, and one put back stops doing so.
    #[tokio::test]
    async fn only_a_setting_that_changes_a_plan_keeps_queries_to_their_node() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            for (n, v) in [("TimeZone", "UTC"), ("timezone", "Etc/UTC"), ("extra_float_digits", "2"), ("search_path", "crm"), ("my.tenant", "7")] {
                set(&s, n, v.into(), false).unwrap();
                assert_eq!((any(), zone()), (false, None), "{n} = {v}");
            }
            for (v, kept, said) in [("Europe/Rome", "Europe/Rome", "Europe/Rome"), ("GMT-02:00", "+02:00", "Etc/GMT-2"), ("-3.5", "-03:30", "GMT+03:30")] {
                set(&s, "TimeZone", v.into(), false).unwrap();
                assert_eq!((any(), zone().as_deref()), (false, Some(kept)), "TimeZone = {v}");
                assert_eq!((now("TimeZone").as_deref(), now(ZONE).as_deref()), (Some(said), Some(kept)), "TimeZone = {v}, as it reads back");
            }
            set(&s, "datafusion.execution.batch_size", "100".into(), false).unwrap();
            assert_eq!((any(), zone().as_deref()), (true, Some("-03:30")), "beside another setting, which keeps them here");
            reset(&s, Some("datafusion.execution.batch_size"), false).unwrap();
            assert!(!any(), "RESET datafusion.execution.batch_size");
            reset(&s, Some("TimeZone"), false).unwrap();
            assert_eq!(zone(), None, "RESET TimeZone");
        });
        at.end(&s);
    }

    /// The zone a query is planned in is its session's, or the one it was sent with (`in_zone`: a spread query's part, on a
    /// member that has no such session), its functions told of it; and a view's rows are the node's, whoever writes them, by none
    /// of the writer's other settings either (`of_node`).
    #[tokio::test]
    async fn a_query_is_planned_in_its_sessions_zone_or_the_one_it_was_sent_with() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        let day = || async {
            let ctx = apply(crate::engine::session(Default::default(), Default::default())).await.unwrap();
            let rows = ctx.sql("SELECT CAST(CAST(TIMESTAMPTZ '2024-01-01 22:30:00+00' AS TIMESTAMP) AS VARCHAR) AS wall, CAST(date_trunc('day', TIMESTAMPTZ '2024-01-01 22:30:00+00') AS VARCHAR) AS day").await.unwrap().collect().await.unwrap();
            let said = |c: usize| datafusion::arrow::util::display::array_value_to_string(rows[0].column(c), 0).unwrap();
            (said(0), said(1))
        };
        let (utc, karachi) = (("2024-01-01 22:30:00".to_string(), "2024-01-01 00:00:00+00".to_string()), ("2024-01-02 03:30:00".to_string(), "2024-01-02 00:00:00+05".to_string()));
        assert_eq!(day().await, utc, "no session");
        assert_eq!(in_zone(Some("Asia/Karachi".into()), day()).await, karachi, "a part sent to a member");
        let here = Some(crate::temp::Named::new(s.clone(), at.clone()));
        crate::temp::SESSION.sync_scope(here.clone(), || set(&s, "TimeZone", "Asia/Karachi".into(), false)).unwrap();
        assert_eq!(crate::temp::SESSION.scope(here.clone(), day()).await, karachi, "the session's own");
        assert_eq!(crate::temp::SESSION.scope(here.clone(), of_node(day())).await, utc, "a view's rows its write brings");
        let nulls = || async { (any(), apply(crate::engine::session(Default::default(), Default::default())).await.unwrap().copied_config().options().sql_parser.default_null_ordering.clone()) };
        let nodes = nulls().await;
        crate::temp::SESSION.sync_scope(here.clone(), || set(&s, "datafusion.sql_parser.default_null_ordering", "nulls_min".into(), false)).unwrap();
        assert_eq!(crate::temp::SESSION.scope(here.clone(), nulls()).await, (true, "nulls_min".to_string()), "the session's own");
        assert_eq!(crate::temp::SESSION.scope(here, of_node(nulls())).await, nodes, "a view's rows its write brings");
        at.end(&s);
    }

    /// Every option of DataFusion's is one that can change what a statement writes, which a change says to its leader (`sent`), or
    /// one of how it runs or is shown, which stays: these are the first, by name, and a section DataFusion adds is looked at here.
    #[test]
    fn only_the_options_that_change_what_a_statement_writes_go_with_a_change() {
        let all: Vec<String> = datafusion::config::ConfigOptions::new().entries().into_iter().map(|e| e.key).collect();
        for k in &all {
            let of = k.split('.').nth(1).unwrap_or_default();
            assert!(["catalog", "execution", "optimizer", "sql_parser", "explain", "format", "spark"].contains(&of), "{k}: a section this doesn't know (`writes`)");
        }
        for n in RUN_AND_WRITE {
            let k = format!("datafusion.execution.{n}");
            assert!(writes(&k) && all.contains(&k), "{k}: DataFusion has no such option now");
        }
        for k in ["datafusion.sql_parser.default_null_ordering", "datafusion.sql_parser.parse_float_as_decimal", "datafusion.catalog.default_schema", "datafusion.spark.map_key_dedup_policy"] {
            assert!(writes(k) && all.iter().any(|a| a == k), "{k}");
        }
        for k in [ZONE, DIALECT, "datafusion.execution.batch_size", "datafusion.optimizer.prefer_hash_join"] {
            assert!(!writes(k) && all.iter().any(|a| a == k), "{k}");
        }
    }

    /// What a setting is now: what the session set, else the node's for one a session may set over it, else its default;
    /// none for a node's own. SHOW says the same, and SHOW ALL lists every setting with it.
    #[tokio::test]
    async fn a_setting_is_now_the_sessions_else_the_nodes_else_its_default() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            for (n, v) in [("search_path", "public"), ("lock_timeout", "0"), ("statement_timeout", "0"), ("default_transaction_read_only", "off"), ("timezone", "UTC"), ("client_encoding", "UTF8")] {
                assert_eq!(now(n).as_deref(), Some(v), "{n} unset");
            }
            assert_eq!((now("memory_gb"), now("threads"), now("extra_float_digits")), (None, None, None), "a node's own; the node's own count; one of Postgres's not set");
            set(&s, "lock_timeout", "2s".into(), false).unwrap();
            set(&s, "Search_Path", "crm".into(), false).unwrap();
            set(&s, "worker_threads", "3".into(), false).unwrap();
            set(&s, "statement_timeout", "default".into(), false).unwrap();
            assert_eq!((now("lock_timeout"), now("search_path"), now("threads"), now("statement_timeout")), (Some("2s".into()), Some("crm".into()), Some("3".into()), Some("0".into())));
            assert_eq!(show("SHOW lock_timeout").as_deref(), Some("SELECT '2s' AS lock_timeout"));
            assert_eq!(crate::locks::lock_wait(), Some(std::time::Duration::from_secs(2)));
            let e = set(&s, "lock_timeout", "a while".into(), false).unwrap_err();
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
        assert!(row("memory_gb")["value"].is_null() && row("admin_token")["value"].is_null(), "a node's own shows no value where no node says it");
        assert_eq!(row("statement_timeout")["variable"].as_str(), Some("PONDRA_STATEMENT_TIMEOUT"));
    }

    /// What a node's own setting is on it: what that node was given, else its default, said to anyone; one that names a place, a
    /// host or a command only to whoever runs the node, given or not; and a secret to nobody.
    #[test]
    fn a_nodes_own_setting_is_what_it_was_given() {
        let own = crate::settings::Values::of(&[("PONDRA_AUDIT_DAYS", "7"), ("PONDRA_CONFIG_DIR", "/etc/lake"), ("PONDRA_KMS_COMMAND", "unwrap --key k"), ("PONDRA_ADMIN_TOKEN", "hush")]);
        let on = |n: &str, process| on_node(&own, crate::settings::named(n).unwrap(), process).map_err(|e| (crate::codes::of(&e), e.to_string()));
        for process in [false, true] {
            assert_eq!((on("audit_days", process), on("broadcast_mb", process), on("admin_token", process)), (Ok(Some("7".into())), Ok(Some("64".into())), Ok(None)));
        }
        assert_eq!((on("config_dir", true), on("kms_command", true), on("audit", true)), (Ok(Some("/etc/lake".into())), Ok(Some("unwrap --key k".into())), Ok(Some("role,ddl,function".into()))));
        for n in ["config_dir", "kms_command", "audit", "spill_dir"] {
            assert_eq!(on(n, false), Err(("42501", format!("permission denied to examine \"{n}\""))));
        }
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
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            assert_eq!((language(), own_language()), ("pondra", None));
            set(&s, "language", " Spark".into(), false).unwrap();
            assert_eq!((language(), own_language()), ("spark", Some("spark")));
            set(&s, DIALECT, "mysql".into(), false).unwrap();
            assert_eq!((language(), dialect().is_some()), ("pondra", true), "another dialect: Pondra's SQL read so");
            set(&s, DIALECT, "databricks".into(), false).unwrap();
            assert_eq!((language(), dialect().is_none()), ("spark", true), "a dialect that names a language is the language's alone");
            set(&s, "LANGUAGE", "pondra".into(), false).unwrap();
            assert_eq!((language(), own_language()), ("pondra", Some("pondra")));
            let refused = set(&s, "language", "cobol".into(), false).unwrap_err();
            assert_eq!(crate::codes::of(&refused), "22023");
            assert!(refused.to_string().contains("(the languages are pondra (Pondra's SQL) or spark (Spark SQL))"), "{refused}");
        });
        at.end(&s);
    }

    /// A write with placeholders is taken where the session's dialect begins a name with `$` (MySQL, Hive), as in one that
    /// doesn't (`read_in`): refused with words about its quotes before, though it has none. What those dialects do read
    /// otherwise beside one is refused still. Postgres's ONLY before the table is no table named `only` in any of them.
    #[tokio::test]
    async fn a_write_s_placeholders_are_placeholders_in_every_dialect() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            for d in ["mysql", "hive", "postgresql"] {
                set(&s, DIALECT, d.into(), false).unwrap();
                for sql in ["DELETE FROM t WHERE name = $1", "UPDATE t SET name = $1 WHERE name IN ($2, 'a')", "INSERT INTO t VALUES ($1, 'a')", "DELETE FROM t WHERE name < $top", "UPDATE ONLY t SET name = $1", "DELETE FROM ONLY (t) WHERE name = 'a'"] {
                    written_as_read(sql).unwrap_or_else(|e| panic!("{d}, {sql}: {e:#}"));
                }
            }
            set(&s, DIALECT, "mysql".into(), false).unwrap();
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
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            set(&s, DIALECT, "mysql".into(), false).unwrap();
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
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            crate::temp::with(&s, false, |x| Ok(x.prepared.insert("put".into(), "PREPARE put AS INSERT INTO t VALUES ($1)".into()))).unwrap();
            assert_eq!(executed("EXECUTE put(6)").as_deref(), Some("INSERT INTO t VALUES ($1)"));
            assert_eq!(executed("  execute PUT (6);").as_deref(), Some("INSERT INTO t VALUES ($1)"), "its name in any case");
            assert_eq!(executed("EXEC put(6)").as_deref(), Some("INSERT INTO t VALUES ($1)"), "EXEC runs it too, as the parser reads it");
            assert_eq!(executed("EXECUTE other(6)"), None, "not prepared");
            assert_eq!(executed("SELECT 1"), None);
        });
        #[cfg(feature = "doors")]
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            // (an EXPLAIN's, on the Postgres door: a NULL leaves its placeholder, and a name may be a Parse's)
            let parsed = |name: &str| (name == "sqlx_s_1").then(|| "SELECT a FROM t WHERE a = $1 AND b < $2".to_string());
            assert_eq!(explains("EXECUTE put(6)", parsed).unwrap(), "INSERT INTO t VALUES ((6))");
            assert_eq!(explains("EXECUTE sqlx_s_1(NULL, 5);", parsed).unwrap(), "SELECT a FROM t WHERE a = ($1) AND b < (5)");
            assert_eq!(crate::codes::of(&explains("EXECUTE other(6)", parsed).unwrap_err()), "26000");
        });
        at.end(&s);
        assert_eq!(executed("EXECUTE put(6)"), None, "no session");
    }

    /// A prepared statement's name is read as SQL reads names: folded unless quoted, in PREPARE, EXECUTE and DEALLOCATE alike,
    /// and `"all"` in quotes is a name (Postgres 16's answers).
    #[tokio::test]
    async fn a_prepared_statements_name_is_read_as_a_name() {
        let lake = Lake::open(&format!("memory://prepared-names-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.scope(Some(crate::temp::Named::new(s.clone(), at.clone())), async {
            let scope = crate::auth::Principal::node().scope;
            let runs = async |sql: &str| match statement(&lake, sql, &scope).await {
                Ok(Done::Run(run)) => run,
                Ok(Done::Said(kind)) => kind.words().to_string(),
                Ok(Done::Lock { .. } | Done::Constraints { .. } | Done::Triggers { .. }) => unreachable!("a prepared statement's words alone"),
                Err(e) => crate::codes::of(&e).to_string(),
            };
            for (sql, does) in [
                (r#"PREPARE "P" AS SELECT 1"#, "PREPARE"), ("EXECUTE P", "26000"), ("EXECUTE p", "26000"), (r#"EXECUTE "P""#, "SELECT 1"), ("DEALLOCATE P", "26000"),
                (r#"DEALLOCATE "P""#, "DEALLOCATE"), (r#"EXECUTE "P""#, "26000"), ("PREPARE Q AS SELECT 2", "PREPARE"), (r#"EXECUTE "q""#, "SELECT 2"), ("EXECUTE Q", "SELECT 2"),
                (r#"DEALLOCATE "all""#, "26000"), ("EXECUTE q", "SELECT 2"), ("DEALLOCATE ALL", "DEALLOCATE ALL"), ("EXECUTE q", "26000"),
            ] {
                assert_eq!(runs(sql).await, does, "{sql}");
            }
        }).await;
        at.end(&s);
    }

    /// An EXECUTE's values are put into its statement, which runs as printed the way the parse reads it back (`text::sql`): a
    /// value's `\'` and `''` stay in its string, so `x\' OR true --` written the standard way can't end it (12-18 audit H4).
    #[tokio::test]
    async fn an_executes_values_stay_in_their_strings() {
        let lake = Lake::open(&format!("memory://execute-values-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.scope(Some(crate::temp::Named::new(s.clone(), at.clone())), async {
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
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            let kept = |f: fn(&crate::temp::Session) -> bool| crate::temp::peek(&s, |x| Some(f(x))).unwrap_or(false);
            let fill = || {
                set(&s, "language", "spark".into(), false).unwrap();
                crate::seq::Moved { db: None, sequence: "s".into(), id: Default::default(), value: 1, set: false }.kept(&crate::temp::here().unwrap());
            };
            fill();
            discard(&s, ast::DiscardObject::SEQUENCES).unwrap();
            assert!(kept(|x| x.moved.is_empty() && !x.settings.is_empty()), "SEQUENCES: currval alone");
            discard(&s, ast::DiscardObject::PLANS).unwrap();
            discard(&s, ast::DiscardObject::TEMP).unwrap();
            assert_eq!(own_language(), Some("spark"), "PLANS and TEMP keep the settings");
            fill();
            discard(&s, ast::DiscardObject::ALL).unwrap();
            assert_eq!((own_language(), kept(|x| !x.moved.is_empty())), (None, false), "ALL: the session starts again");
            // (among statements sent as one: an error after it undoes what they set since, and brings back nothing it let go)
            let sent = crate::txn::Opened::new(&at, &s);
            crate::temp::SESSION.sync_scope(Some(sent.named()), || {
                fill();
                discard(&s, ast::DiscardObject::ALL).unwrap();
                set(&s, "lock_timeout", "2s".into(), false).unwrap();
            });
            sent.end(false);
            assert_eq!((own_language(), now("lock_timeout").as_deref()), (None, Some("0")));
            // (an extension's setting its client's startup gave counts on: the session's queries keep to its node)
            config("h3.resolution", Some("9".into()), false).unwrap();
            at.set(&s, |x| x.start = x.settings.clone());
            discard(&s, ast::DiscardObject::ALL).unwrap();
            assert_eq!((now("h3.resolution").as_deref(), any()), (Some("9"), true));
        });
        at.end(&s);
        for form in ["DISCARD ALL", "discard temp;", "/* a pooler's */ DISCARD  ALL"] {
            assert!(is(form), "{form}");
        }
        assert!(!is("-- DISCARD ALL\nSELECT 1"));
    }

    /// A session's door looks at its settings again once they changed (`pg::Backend::report`), by what their end put back too,
    /// and never for what another session set.
    #[cfg(feature = "doors")]
    #[tokio::test]
    async fn a_door_looks_again_for_its_own_sessions_settings_alone() {
        let at = std::sync::Arc::new(crate::temp::Sessions::default());
        let (a, b) = (crate::txn::Opened::watching(&at, "ann~a"), crate::txn::Opened::watching(&at, "ann~b"));
        crate::temp::SESSION.sync_scope(Some(a.named()), || set("ann~a", "lock_timeout", "2s".into(), false)).unwrap();
        let set = a.changes();
        a.end(false);
        assert_eq!((set > 0, a.changes() > set, b.changes()), (true, true, 0));
        at.end("ann~a");
    }

    /// A session may ask for durable acks alone (`SET ack = 'durable'`), each of its writes then answered once it is in the
    /// bucket (`statement::run`), whatever its node's `--ack`: `SHOW ack` says so, the other modes are refused saying what
    /// a session may ask, and RESET leaves it to the node's again (`SHOW ack` then reads the node's metric).
    #[tokio::test]
    async fn a_session_may_ask_for_durable_acks_alone() {
        let (s, at) = ("pg-set".to_string(), std::sync::Arc::new(crate::temp::Sessions::default()));
        crate::temp::SESSION.sync_scope(Some(crate::temp::Named::new(s.clone(), at.clone())), || {
            let node_s = show("SHOW ack").expect("SHOW ack");
            assert!(!durable() && node_s.contains("FROM pondra.metrics WHERE name = 'ack_copies'"), "the node's: {node_s}");
            for v in ["replicated", "auto", "Fast"] {
                let e = set(&s, "ack", v.into(), false).unwrap_err();
                assert_eq!(crate::codes::of(&e), "22023", "{v}");
                assert!(e.to_string().starts_with(&format!("ack = '{v}': a session may ask for durable acks alone")) && e.to_string().contains("RESET ack"), "{e}");
            }
            assert!(!durable(), "a refused value sets nothing");
            set(&s, "ACK", " Durable".into(), false).unwrap();
            assert!(durable());
            assert_eq!(show("show ack").as_deref(), Some("SELECT 'durable: a write is acknowledged once it is in the bucket (this session: SET ack = ''durable''; RESET ack for the node''s)' AS ack"));
            reset(&s, Some("ack"), false).unwrap();
            assert!(!durable() && show("SHOW ack").as_deref() == Some(node_s.as_str()), "RESET: the node's again");
            set(&s, "ack", "durable".into(), false).unwrap();
            set(&s, "ack", "DEFAULT".into(), false).unwrap();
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
