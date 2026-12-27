//! Functions, procedures and scripts: SQL — and Python — kept in the catalog under a name (`r/`),
//! as stored views are (ADR-023, ADR-027).
//!
//! - **A SQL function** (Postgres's `CREATE FUNCTION … RETURN expr` or `LANGUAGE sql AS $$ SELECT
//!   … $$`, DuckDB's `CREATE MACRO`) is an expression or a query with parameters. Where SQL comes
//!   in (every door, and stored views as they are read) a call is replaced by the body, the
//!   arguments — cast to the parameters' types — in the parameters' places (`expand`). After that
//!   it is plain SQL: it plans, spreads and is remembered like any other.
//! - **A Python function** (`LANGUAGE python`) is a DataFusion function whose batches go to this
//!   node's Python workers (`pyfn.rs`, `python.rs`): per row, a batch at once (`vectorized`), or,
//!   returning a table, once per call.
//! - **A procedure** is statements run in order (`LANGUAGE sql`) or a Python program (`LANGUAGE
//!   python`), with typed parameters: `CALL load_day(DATE '2026-09-27')`. Its arguments are worked
//!   out once; then each statement runs as if the caller had sent it, with the caller's rights. A
//!   Python procedure runs on a warm worker beside the node with a connection back to it that has
//!   the caller's rights and no more (`auth::lend`); what it prints goes to its caller as notices,
//!   and the value it returns (or its last line's) is the answer: a frame (whose SQL then runs
//!   here), a table, a value, or nothing. Every call is in the run log (`runs.rs`).
//! - **A script** is several statements with `$name` parameters: a request to `POST /sql`, a file
//!   `pondra run` sends, a procedure's body (`split`, `prepare`, then `one` each in turn).
use crate::auth::Role;
use crate::rights::Scope;
use crate::codes::Places;
use crate::ddl::{Ddl, Removal};
use crate::app::App;
use crate::answer::Answer;
use crate::store::{json, Lake};
use crate::write::Stmt;
use crate::text::{ident, is_json_type, object};
use crate::pg_trace::placeholder;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::sql::sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Statement, VisitorMut};
use datafusion::sql::sqlparser::{dialect::GenericDialect, keywords::Keyword, parser::Parser, tokenizer::Token};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json as j, Value};
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock, Mutex};
use crate::expander::{columns_of, names, Kind, Routine};
use crate::expander::{arguments, is_query, params, parse_expr, parse_query, query_text, scalar_body, values_apart, Options, Param, VALUES_SUB};

pub fn key(name: &str) -> String { format!("r/{name}") }

// ---------------------------------------------------------------- statements

/// `CREATE [OR REPLACE] MACRO …`, as sqlparser reads it.
pub fn of_macro(args: &Option<Vec<ast::MacroArg>>, def: &ast::MacroDefinition) -> Routine {
    let params = args.iter().flatten().map(|a| Param { name: ident(&a.name), ty: None, default: a.default_expr.as_ref().map(crate::text::print) }).collect();
    let (kind, body) = match def {
        ast::MacroDefinition::Expr(e) => (Kind::Macro, crate::text::print(e)),
        ast::MacroDefinition::Table(q) => (Kind::Table, crate::text::print(&**q)),
    };
    grouped(Routine { object_id: Default::default(), kind, params, language: String::new(), body, returns: None, with: Options::default() })
}

/// A SQL function's body with its JSON operators grouped as Postgres groups them: the rule a view's query gets from
/// `path::door` before it is stored (`grouping::text`). It is done where the routine is read, so the routine a statement
/// carries (`ddl` waits for it to be kept) is the one kept. A query's body is grouped as text; an expression's
/// (`RETURN d ->> 'a' = '1'`, which the parser reads as `d ->> ('a' = '1')`) as one (`grouping::expression`). A
/// procedure's body isn't: its statements go through the door as they run. Python's code is its own.
pub fn grouped(mut r: Routine) -> Routine {
    if r.kind == Kind::Procedure || r.python() {
        return r;
    }
    // (in quotes, it is a text the front's passes over the statement didn't read: `1_000` in it was 1 under a name)
    if let Ok(std::borrow::Cow::Owned(read)) = crate::passes::get().text(&r.body) {
        r.body = read;
    }
    if let Some(read) = hooked(&r.body) {
        r.body = read;
    }
    if is_query(&r.body) {
        r.body = crate::grouping::text(&r.body).into_owned();
    } else {
        r.body = crate::grouping::expression(&r.body).into_owned();
    }
    r
}

/// A body in quotes that generic refuses, as the front's hooks read it: `a ** 2` (`^` as the text passes write it) is
/// `power(a, 2)`, and `BETWEEN SYMMETRIC` is read. None where generic reads it, or nothing does.
fn hooked(body: &str) -> Option<String> {
    let query = is_query(body);
    let sql = if query { body.to_string() } else { format!("SELECT ({body})") };
    if crate::parsed::once(&sql).is_ok() {
        return None;
    }
    let read = crate::dialect::parse(&sql).0.ok()?;
    let [one] = &read[..] else { return None };
    let text = crate::text::print(one);
    if query { Some(text) } else { text.strip_prefix("SELECT (").and_then(|s| s.strip_suffix(')')).map(str::to_string) }
}

/// The statements sqlparser doesn't read as Pondra means them: `CREATE [OR REPLACE] FUNCTION`
/// and `CREATE [OR REPLACE] PROCEDURE` (Postgres's forms; DuckDB's `CREATE FUNCTION f(x) AS
/// expr` too), `CREATE [OR REPLACE] TASK name SCHEDULE '…' AS statement`, `DROP TASK` and `DROP
/// MACRO [TABLE] [IF EXISTS] name` (DuckDB's). None: none of them; `Stmt::Invalid`: one, written
/// wrong, and why.
pub fn statement(sql: &str) -> Option<Stmt> {
    let head = crate::text::first_word(sql).get(..6)?.to_lowercase();
    if head != "create" && !head.starts_with("drop") && !head.starts_with("alter") {
        return None;
    }
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql).ok()?;
    if p.parse_keywords(&[Keyword::ALTER, Keyword::TASK]) {
        // `ALTER TASK name SUSPEND | RESUME` (ADR-045)
        let name = p.parse_object_name(false).ok()?;
        let suspended = match () {
            _ if word(&mut p, "suspend") => true,
            _ if word(&mut p, "resume") => false,
            _ => return Some(Stmt::Invalid("ALTER TASK name SUSPEND | RESUME".into())),
        };
        return Some(Stmt::Ddl(vec![Ddl::AlterTask { name: object(&name), suspended }]));
    }
    if head.starts_with("alter") {
        return None;
    }
    if p.parse_keyword(Keyword::DROP) {
        let task = p.parse_keyword(Keyword::TASK);
        if !task && !p.parse_keyword(Keyword::MACRO) {
            return None;
        }
        let _ = !task && p.parse_keyword(Keyword::TABLE);
        let if_exists = p.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
        return Some(match p.parse_object_name(false) {
            Ok(n) if task => Stmt::Ddl(vec![Ddl::DropTask { name: object(&n), if_exists }]),
            Ok(n) => Stmt::Ddl(vec![Ddl::DropRoutine { name: object(&n), if_exists, takes: None }]),
            Err(e) => Stmt::Invalid(format!("DROP {}: {e}", if task { "TASK" } else { "MACRO" })),
        });
    }
    let create = p.parse_keyword(Keyword::CREATE);
    let replace = p.parse_keywords(&[Keyword::OR, Keyword::REPLACE]);
    let temporary = p.parse_one_of_keywords(&[Keyword::TEMP, Keyword::TEMPORARY]).is_some(); // (a function of the session's: `temp.rs`)
    let what = p.parse_one_of_keywords(&[Keyword::FUNCTION, Keyword::PROCEDURE, Keyword::TASK]).filter(|k| create && (!temporary || *k == Keyword::FUNCTION))?;
    let quiet = p.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]); // (nothing if one of the name is there)
    if quiet && replace {
        return Some(Stmt::Invalid("CREATE OR REPLACE … IF NOT EXISTS: one or the other".into()));
    }
    Some(match what {
        // (a refusal is said as it is, the pipeline's words; any other mistake gets the usage too)
        Keyword::TASK => crate::runs::task(&mut p, sql).map_or_else(|e| { let said = if e.is::<crate::codes::Coded>() { format!("{e:#}") } else { format!("CREATE TASK: {e:#} ({})", crate::runs::USAGE) }; Stmt::of_error(&e, said) }, |(name, task)| Stmt::Ddl(vec![crate::write::unless(quiet, &name, "task", Ddl::CreateTask { name: name.clone(), task, replace })])),
        k => {
            let procedure = k == Keyword::PROCEDURE;
            let usage = match procedure {
                true => "CREATE PROCEDURE name($p TYPE [= …], …) AS BEGIN … END, or LANGUAGE python AS $$ … $$",
                false => "CREATE FUNCTION name(p TYPE, …) RETURNS TYPE RETURN expression, or … RETURNS TYPE|TABLE (c TYPE, …) LANGUAGE sql|python AS $$ … $$",
            };
            routine(&mut p, sql, procedure).map_or_else(|e| Stmt::of_error(&e, format!("CREATE {}: {e:#} ({usage})", if procedure { "PROCEDURE" } else { "FUNCTION" })), |(name, routine)| match temporary {
                true => Stmt::TempRoutine(name, Box::new(routine), replace, quiet),
                false => Stmt::Ddl(vec![crate::write::unless(quiet, &name, "routine", Ddl::CreateRoutine { name: name.clone(), routine, replace })]),
            })
        }
    })
}

/// A word sqlparser has no keyword for (`SCHEDULE`), if it is next.
pub fn word(p: &mut Parser, w: &str) -> bool {
    match p.peek_token().token {
        Token::Word(x) if x.value.eq_ignore_ascii_case(w) => {
            p.next_token();
            true
        }
        _ => false,
    }
}

/// A body: `$$ … $$` or `'…'`.
pub fn text_of(p: &mut Parser) -> Result<Option<String>> {
    Ok(match p.peek_token().token {
        Token::DollarQuotedString(s) => {
            p.next_token();
            Some(s.value)
        }
        Token::SingleQuotedString(s) => {
            p.next_token();
            Some(s)
        }
        _ => None,
    })
}

/// The rest of `CREATE FUNCTION` or `CREATE PROCEDURE`: its name, parameters, and the clauses
/// that follow in any order — Postgres's, and `WITH (…)`.
fn routine(p: &mut Parser, sql: &str, procedure: bool) -> Result<(String, Routine)> {
    let name = object(&p.parse_object_name(false)?);
    let params = params(p)?;
    let mut r = Routine { object_id: Default::default(), kind: if procedure { Kind::Procedure } else { Kind::Macro }, params, language: String::new(), body: String::new(), returns: None, with: Options::default() };
    let (mut body, mut expression, mut rest) = (None, false, false);
    while !rest {
        if p.parse_keyword(Keyword::LANGUAGE) {
            r.language = p.parse_identifier()?.value.to_lowercase();
        } else if !procedure && p.parse_keyword(Keyword::RETURNS) {
            if p.parse_keywords(&[Keyword::NULL, Keyword::ON, Keyword::NULL, Keyword::INPUT]) {
                r.with.strict = true;
            } else if p.parse_keyword(Keyword::TABLE) {
                p.expect_token(&Token::LParen)?;
                let cols = p.parse_comma_separated(|p| Ok(format!("{} {}", ast::Ident::with_quote('"', ident(&p.parse_identifier()?)), p.parse_data_type()?)))?;
                p.expect_token(&Token::RParen)?;
                (r.kind, r.returns) = (Kind::Table, Some(format!("TABLE ({})", cols.join(", "))));
            } else if p.parse_keyword(Keyword::SETOF) {
                let t = p.parse_data_type()?;
                (r.kind, r.returns) = (Kind::Table, Some(format!("TABLE ({} {t})", crate::text::quoted(crate::text::split(&name).1))));
            } else {
                r.returns = Some(p.parse_data_type()?.to_string());
            }
        } else if !procedure && p.parse_keyword(Keyword::RETURN) {
            (body, expression) = (Some(crate::text::print(&crate::parsed::next_expression(p)?)), true);
        } else if p.parse_keyword(Keyword::AS) {
            body = match text_of(p)? {
                Some(t) => Some(t),
                None if procedure => {
                    rest = true; // (`AS BEGIN … END`, or any one statement: the rest of the text, as a task's)
                    let b = sql[crate::runs::offset(sql, p.peek_token().span.start)..].trim();
                    Some(b.strip_suffix(';').unwrap_or(b).trim_end().to_string()).filter(|b| !b.is_empty())
                }
                None if p.parse_keyword(Keyword::TABLE) => {
                    r.kind = Kind::Table; // (DuckDB's: CREATE FUNCTION f(x) AS TABLE SELECT …)
                    Some(crate::text::print(&crate::parsed::next_query(p)?))
                }
                None => {
                    expression = true; // (DuckDB's: CREATE FUNCTION f(x) AS x + 1)
                    Some(crate::text::print(&crate::parsed::next_expression(p)?))
                }
            };
        } else if let Some(k) = p.parse_one_of_keywords(&[Keyword::IMMUTABLE, Keyword::STABLE, Keyword::VOLATILE]) {
            r.with.volatility = Some(format!("{k:?}").to_lowercase());
        } else if p.parse_keyword(Keyword::STRICT) {
            r.with.strict = true;
        } else if p.parse_keywords(&[Keyword::CALLED, Keyword::ON, Keyword::NULL, Keyword::INPUT]) {
            r.with.strict = false;
        } else if p.parse_keyword(Keyword::LEAKPROOF) || p.parse_keywords(&[Keyword::NOT, Keyword::LEAKPROOF]) {
        } else if p.parse_keyword(Keyword::SECURITY) {
            ensure!(p.parse_keyword(Keyword::INVOKER), crate::codes::coded("0A000", "SECURITY DEFINER: a routine runs with its caller's rights: write SECURITY INVOKER, or leave it out"));
        } else if p.parse_keyword(Keyword::PARALLEL) {
            p.parse_one_of_keywords(&[Keyword::SAFE, Keyword::RESTRICTED, Keyword::UNSAFE]).context("PARALLEL SAFE, RESTRICTED or UNSAFE")?;
        } else if p.parse_one_of_keywords(&[Keyword::COST, Keyword::ROWS]).is_some() {
            p.parse_number_value()?;
        } else if p.parse_keyword(Keyword::WITH) {
            options(p, &mut r.with)?;
        } else {
            break;
        }
    }
    let t = if rest { Token::EOF } else { p.next_token().token };
    if !matches!(t, Token::EOF | Token::SemiColon) {
        return Err(crate::codes::coded("42601", format!("unexpected {t}")));
    }
    r.body = body.context("no body: AS $$ … $$, or RETURN expression")?;
    r.language = match r.language.as_str() {
        "" | "sql" => "sql".into(),
        "python" | "python3" | "plpython3u" | "plpythonu" | "plpython" => "python".into(),
        l => return Err(crate::codes::coded("0A000", format!("LANGUAGE sql or python, not {l}: write the body in SQL or Python"))),
    };
    ensure!(!expression || r.language == "sql", "an expression's language is SQL: LANGUAGE python AS $$ … $$ for Python");
    ensure!(!rest || r.language == "sql", "a Python procedure's body is a string: LANGUAGE python AS $$ … $$");
    ensure!(procedure || r.returns.is_some() || r.language == "sql", "a Python function says what it returns: RETURNS TYPE, or RETURNS TABLE (c TYPE, …)");
    ensure!(r.returns.as_deref().is_none_or(|t| !crate::text::loose(Some(t)) || crate::text::is_json_type(Some(t))), "RETURNS ANY: say the type it returns (VARIANT for any JSON value)");
    ensure!(!r.with.vectorized || (r.python() && r.kind == Kind::Macro), "vectorized: a Python function returning a value (not a table, or a procedure)");
    ensure!(r.python() || (r.with.packages.is_empty() && r.with.entry.is_empty()), "packages and entry: a Python routine's");
    ensure!(r.with.cache.is_none() || (r.python() && !procedure), "cache: a Python function's (a SQL function is part of its query, whose answers the result cache keeps; a procedure is called for what it does)");
    Ok((name, grouped(r)))
}

/// The longest a routine's `timeout` may be: past it a duration would overflow (`1e20`, `inf`).
const WEEK: f64 = 7.0 * 86400.0;

/// `WITH (vectorized = true, packages = 'requests, jinja2', entry = 'f', timeout = 5)`.
fn options(p: &mut Parser, o: &mut Options) -> Result<()> {
    p.expect_token(&Token::LParen)?;
    loop {
        let k = p.parse_identifier()?.value.to_lowercase();
        let v = match p.consume_token(&Token::Eq) {
            true => match p.next_token().token {
                Token::SingleQuotedString(s) | Token::Number(s, _) => s,
                Token::Word(w) => w.value.to_lowercase(),
                t => bail!("{k}: a value, not {t} (a number, a word or 'text' in quotes, such as 3, immutable or '10 minutes')"),
            },
            false => "true".into(),
        };
        let yes = || -> Result<bool> { Ok(v.parse::<bool>().with_context(|| format!("{k}: true or false"))?) };
        match k.as_str() {
            "vectorized" => o.vectorized = yes()?,
            "strict" => o.strict = yes()?,
            "packages" => o.packages = v.split(',').map(str::trim).filter(|s| !s.is_empty()).collect::<Vec<_>>().join(", "),
            "entry" => o.entry = v.clone(),
            "timeout" => o.timeout = Some(v.parse::<f64>().ok().filter(|s| *s > 0.0 && *s <= WEEK).context("timeout: seconds, more than 0 and at most a week (604800)")?),
            "cache" => o.cache = Some(match crate::runs::every(&v).context("cache: how long an answer is reused ('10 minutes', '30 seconds')")? {
                crate::runs::Every::Seconds(s) => s,
                crate::runs::Every::Cron(..) => bail!("cache: how long ('10 minutes'), not a schedule"),
            }),
            "volatility" => {
                ensure!(["immutable", "stable", "volatile"].contains(&v.as_str()), "volatility: immutable, stable or volatile");
                o.volatility = Some(v.clone());
            }
            _ => bail!("WITH ({k} …): vectorized, packages, entry, timeout, cache, strict or volatility"),
        }
        if p.consume_token(&Token::RParen) {
            return Ok(());
        }
        p.expect_token(&Token::Comma)?;
    }
}

/// Leader: keep a function or procedure (`ddl::apply`).
pub async fn create(lake: &Lake, name: &str, r: Routine, replace: bool, scope: &Scope) -> Result<Value> {
    let r = spelled(r)?;
    let name = crate::ddl::new_name(lake, name).await?;
    let short = crate::text::split(&name).1;
    match own_procedure(short) {
        Some(p) => ensure!(r.kind != Kind::Procedure, "{name}: {}", p.reserved),
        None if r.kind == Kind::Procedure && KEPT.iter().any(|names| names.contains(&own_name(short).as_str())) => {
            return Err(crate::registry::left_out(&format!("CREATE PROCEDURE {name}: {short} is the name of Pondra's own procedure in the project part")));
        }
        None => {}
    }
    clash(lake, &name, &r).await?;
    if let Some(old) = lake.cat.get::<Routine>(&key(&name)).await? {
        ensure!(replace, "{} {name} already exists (CREATE OR REPLACE {})", old.what(), r.what().to_uppercase());
        ensure!((old.kind == Kind::Procedure) == (r.kind == Kind::Procedure), crate::codes::coded("42809", format!("{name} is a {}", old.what())));
    }
    check(lake, &name, &r, scope).await?;
    lake.cat.commit(vec![(key(&name), json(&r))], &[]).await?;
    Ok(j!({r.what(): name}))
}

/// A function by an installed extension's function's name would be replaced by it in every query that names it
/// (`clash` refuses the other order at INSTALL).
async fn clash(lake: &Lake, name: &str, r: &Routine) -> Result<()> {
    if r.kind == Kind::Procedure {
        return Ok(());
    }
    // (a SQL function's or macro's body takes no clause: its text is asked of no part, so a clause in it would never be read, and it
    // would run as the text says. Refused as it is created. A procedure's body is read as it runs, and a Python one is Python)
    if !r.python() {
        let installed = crate::extension::read(lake).await?;
        if let Some((word, _)) = installed.clauses.iter().find(|(w, _)| !crate::clauses::places(&r.body, w).is_empty()) {
            return Err(crate::codes::coded("42601", format!("{name}: its body has the clause {word}, and a function's or macro's body takes no clause: make it a procedure, or put a column of that name in quotes")));
        }
    }
    let (short, extensions) = (crate::text::split(name).1, crate::extension::listed(lake).await?);
    if let Some((ext, _)) = extensions.iter().find(|(_, x)| x.has_clause(short)) {
        return Err(crate::codes::coded("42723", format!("{name}: the extension {ext} has a clause {}; UNINSTALL it, or name this function otherwise", short.to_uppercase())));
    }
    if let Some((ext, _)) = extensions.iter().find(|(_, x)| x.functions.iter().any(|f| f.name == short)) {
        return Err(crate::codes::coded("42723", format!("{name}: the extension {ext} has a function {short}; UNINSTALL it, or name this function otherwise")));
    }
    Ok(())
}

/// A session's function (`CREATE TEMP MACRO`, `CREATE TEMP FUNCTION`): checked as the lake's are, for the session to keep
/// (`temp.rs`). It is SQL: its body is put in its calls' places, so nothing of it is anywhere but in the session. A Python
/// function runs on the lake's workers, so it is the lake's.
pub async fn temporary(lake: &Lake, name: &str, r: Routine, scope: &Scope) -> Result<Routine> {
    if r.python() {
        return Err(crate::codes::coded("0A000", format!("{name}: a temporary function is SQL (RETURN …, LANGUAGE sql, or a MACRO); a Python one is the lake's: CREATE FUNCTION {name} … LANGUAGE python")));
    }
    let r = spelled(r)?;
    clash(lake, name, &r).await?;
    check(lake, name, &r, scope).await?;
    Ok(r)
}

/// Its types spelled as a column's are (`friendly::spelled`): each parameter's, and what it returns.
fn spelled(mut r: Routine) -> Result<Routine> {
    for p in &mut r.params {
        p.ty = p.ty.as_deref().map(crate::friendly::spelled).transpose()?;
    }
    r.returns = match r.returns.as_deref() {
        Some(t) if t.starts_with("TABLE") => {
            let cols = columns_of(t)?.into_iter().map(|(c, t)| Ok(format!("{} {}", ast::Ident::with_quote('"', c), crate::friendly::spelled(&t)?))).collect::<Result<Vec<_>>>()?;
            Some(format!("TABLE ({})", cols.join(", ")))
        }
        t => t.map(crate::friendly::spelled).transpose()?,
    };
    Ok(r)
}

/// A SQL type as DataFusion reads it (`VARCHAR` → Utf8, `DOUBLE` → Float64, `INT[]` → a list),
/// strings as plain Utf8; `VARIANT` and `JSON` are JSON text, and so are the types the lake holds as
/// checked text (`types::declared`: `UUID`, `JSON`, `JSONB`, `VARCHAR(n)`, whose length a parameter or
/// a result ignores, as Postgres does, and a moment's digits, `TIMESTAMP(3)`). Worked out once per type.
pub async fn arrow_of(sql_type: &str) -> Result<DataType> {
    static SEEN: LazyLock<Mutex<HashMap<String, DataType>>> = LazyLock::new(Default::default);
    if let Some(t) = SEEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(sql_type) {
        return Ok(t.clone());
    }
    let held = crate::types::declared(sql_type)?;
    let moment = held.as_deref().and_then(crate::rules::create::plain_moment).map(|t| t.to_string());
    let t = match is_json_type(Some(sql_type)) || (held.is_some() && moment.is_none()) {
        true => DataType::Utf8,
        false => {
            let df = crate::column_sql::reads_types(Default::default()).sql(&format!("SELECT CAST(NULL AS {}) AS v", moment.as_deref().unwrap_or(sql_type))).await?;
            plain(df.schema().field(0).data_type())
        }
    };
    SEEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(sql_type.to_string(), t.clone());
    Ok(t)
}

fn plain(t: &DataType) -> DataType {
    match t {
        DataType::List(f) | DataType::LargeList(f) => DataType::List(Arc::new(Field::new("item", plain(f.data_type()), true))),
        t => crate::answer::stored(t),
    }
}

/// A body that reads, parameters named once, and a function that hides none of SQL's own.
async fn check(lake: &Lake, name: &str, r: &Routine, scope: &Scope) -> Result<()> {
    for (i, p) in r.params.iter().enumerate() {
        ensure!(!r.params[..i].iter().any(|q| q.name == p.name), crate::codes::coded("42P13", format!("{name}: two parameters called {}", p.name)));
    }
    let short = crate::text::split(name).1;
    let state = lake.session().state();
    let types = r.params.iter().filter_map(|p| p.ty.as_deref()).chain(r.returns.as_deref().filter(|t| !t.starts_with("TABLE"))).filter(|t| !crate::text::loose(Some(t)) || crate::text::is_json_type(Some(t)));
    for t in types {
        arrow_of(t).await.with_context(|| format!("{name}: the type {t}"))?;
    }
    if let Some(t) = r.returns.as_deref().filter(|t| t.starts_with("TABLE")) {
        for (_, t) in columns_of(t)? {
            arrow_of(&t).await.with_context(|| format!("{name}: the type {t}"))?;
        }
    }
    match r.kind {
        Kind::Macro => {
            ensure!(!state.scalar_functions().contains_key(short) && !state.aggregate_functions().contains_key(short) && !state.window_functions().contains_key(short), crate::codes::coded("42723", format!("{short} is one of SQL's own functions: call yours something else")));
            if !r.python() {
                places(r, &mut scalar_body(&r.body)?)?;
            }
        }
        Kind::Table => {
            ensure!(!state.table_functions().contains_key(short), crate::codes::coded("42723", format!("{short} is one of SQL's own table functions: call yours something else")));
            if !r.python() {
                places(r, &mut parse_query(query_text(&r.body))?)?;
            }
        }
        Kind::Procedure if r.language == "sql" => {
            let mut known: HashMap<String, Value> = r.params.iter().map(|p| (p.name.clone(), Value::Null)).chain((1..=r.params.len()).map(|i| (i.to_string(), Value::Null))).collect();
            for s in split(&r.body) {
                use crate::vars::Change;
                if crate::script::is(&s) {
                    // (a block, a branch, a loop: what it uses is known, or set inside it)
                    let bound = crate::script::binds(&s);
                    if let Some(n) = crate::vars::names(&s).into_iter().find(|n| !known.contains_key(n) && !bound.contains(n)) {
                        bail!(crate::codes::coded("42P02", format!("{name}: no value for ${n} (give it one, or declare it: DECLARE ${n} = …)")));
                    }
                    known.extend(bound.into_iter().map(|n| (n, Value::Null)));
                    continue;
                }
                let (check, sets) = match crate::vars::change(&s) {
                    Some(Change::Declare { name, default, .. }) => (default.map(|d| format!("SELECT {d}")), Some(name)), // (its variables: known after their DECLARE)
                    Some(Change::Set { name, value }) => (Some(format!("SELECT {value}")), Some(name)),
                    Some(Change::Reset(_)) => (None, None),
                    None => (statement(&s).is_none().then(|| s.clone()), None),
                };
                if let Some(check) = check {
                    bind(&check, &known).with_context(|| format!("{name}: {}", s.trim()))?;
                }
                known.extend(sets.map(|n| (n, Value::Null)));
            }
        }
        Kind::Procedure => {}
    }
    if let Some(p) = Pythons::get().filter(|_| r.python() && r.with.packages.is_empty()) {
        if (p.found)().await {
            // (compiled by a worker now, so a mistake is found when it's made, with its line; one
            // with packages when it is first used: they are installed then, not under the DDL lock)
            (p.ask)(lake, &r.with.packages, true, scope.shows_code(), j!({"op": "check", "name": name, "body": r.body, "entry": r.with.entry, "params": names(r)}), vec![], Some(std::time::Duration::from_secs(600)), &mut |_| {}).await.with_context(|| name.to_string())?;
        }
    }
    Ok(())
}

/// Every `$n` and `$name` in a SQL function's body is one of its parameters (Postgres: "there is no
/// parameter $2"): a function's answer depends on its arguments alone, never a session's variable.
fn places<T: ast::VisitMut>(r: &Routine, body: &mut T) -> Result<()> {
    let mut wrong = None;
    let _ = crate::walk::visit_expressions_mut(body, |e| {
        if let Expr::Value(v) = e {
            if let ast::Value::Placeholder(p) = &v.value {
                let n = p.trim_start_matches('$');
                let known = match n.parse::<usize>() {
                    Ok(i) => i > 0 && i <= r.params.len(),
                    Err(_) => r.params.iter().any(|q| q.name.eq_ignore_ascii_case(n)),
                };
                if !known && wrong.is_none() {
                    wrong = Some(p.clone());
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    wrong.map_or(Ok(()), |p| bail!(crate::codes::coded("42P02", format!("there is no parameter {p} (a function sees only its own parameters: {})", if r.params.is_empty() { "it has none".into() } else { r.params.iter().map(|q| format!("${}", q.name)).collect::<Vec<_>>().join(", ") }))))
}

/// Leader: `DROP MACRO`, `DROP FUNCTION`, `DROP PROCEDURE`. A user's drop refuses while a view, materialized view or streaming
/// task calls it (`ddl::callers`).
/// Are `types` the arguments of `r`, as a DROP FUNCTION names them? (A macro's have no type.)
pub(crate) fn takes(r: &Routine, types: &[String]) -> bool {
    r.params.len() == types.len() && r.params.iter().zip(types).all(|(p, t)| p.ty.as_deref().is_none_or(|own| crate::pg_names::one_type(own, t)))
}

/// `types`: its arguments' as the statement gives them, `DROP FUNCTION f(TEXT)`, which must be the function's own (`takes`).
pub async fn drop(lake: &Lake, name: &str, types: Option<&[String]>, if_exists: bool, removal: Removal<'_>) -> Result<Value> {
    let name = crate::ddl::local(lake, name).ok_or_else(|| crate::codes::coded("0A000", format!("{name}: not this lake's")))?;
    let Some(r) = lake.cat.get::<Routine>(&key(&name)).await? else {
        ensure!(if_exists, "no function or procedure {name}");
        return Ok(j!({"dropped": false}));
    };
    if let Some(types) = types.filter(|t| !takes(&r, t)) {
        let own = r.params.iter().map(|p| p.ty.as_deref().unwrap_or(&p.name)).collect::<Vec<_>>().join(", ");
        ensure!(if_exists, crate::codes::coded("42883", format!("function {name}({}) does not exist: {name} takes ({own})", types.join(", "))));
        return Ok(j!({"dropped": false}));
    }
    if removal.is_users() {
        let callers = crate::ddl::callers(lake, &name).await?;
        ensure!(callers.is_empty(), crate::ddl::still_used(&name, "called", &callers, Some(format!("DROP FUNCTION {name} CASCADE"))));
    }
    let kept = match removal.by() { // (kept to be undropped, unless a replace takes it)
        Some(by) => crate::undrop::aside(lake, r.kind_name(), &name, &[key(&name)], by).await?,
        None => vec![],
    };
    lake.cat.commit(kept, &[key(&name)]).await?;
    Ok(j!({r.what(): name, "dropped": true}))
}

/// What a lake keeps for its functions and procedures (invariant 301): them by name, as of the catalog's version they
/// were read at (`listed`).
#[derive(Default)]
pub struct Kept(crate::lake_state::ByVersion<Arc<HashMap<String, Routine>>>);

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "routines";
    const ABOUT: &'static str = "its functions, macros and procedures by name, as of the catalog's version they were read at";
    fn make() -> Self {
        Kept::default()
    }
}

/// This lake's functions and procedures, by name: read again only after a commit (every query asks).
pub async fn listed(lake: &Lake) -> Result<Arc<HashMap<String, Routine>>> {
    let kept = lake.state::<Kept>()?;
    kept.0.get(lake.cat.version(), || async { Ok(Arc::new(lake.cat.scan::<Routine>("r/", "r0").await?.into_iter().map(|(k, r)| (k[2..].to_string(), r)).collect())) }).await
}

// ---------------------------------------------------------------- SQL made ready

/// A statement as it arrives, made ready to run: `$name` parameters bound to `params` (JSON
/// values, or `{"sql": "…"}` for an expression), macro calls replaced by their bodies, and the
/// request's own `views` (a client's frames, by name) by theirs. Text that needs none of it is
/// left as it is (and so is text sqlparser can't read).
pub async fn prepare(lake: &Lake, sql: &str, params: &HashMap<String, Value>, views: &HashMap<String, String>, scope: &Scope) -> Result<String> {
    Ok(prepare_sent(lake, sql, params, views, scope).await?.0)
}

/// `prepare`'s text, and where a place in its plan stands in `sql` (E1, `codes::Places`): nothing bound, the path and
/// the front as they leave it (`path::door_placed`, `front::Expanded::sent`), and no `current_*` written in.
pub(crate) async fn prepare_sent(lake: &Lake, input: &str, params: &HashMap<String, Value>, views: &HashMap<String, String>, scope: &Scope) -> Result<(String, Places)> {
    let sql = bind_given(input, params)?;
    let bound = Places::of(&sql, input);
    let (sql, door) = crate::path::door_placed(lake, &sql, &views.keys().cloned().collect(), scope).await?; // (the session's search path: `path.rs`; a client's frames are views, not tables)
    let front = crate::front::expand_front(&crate::host::Asking::of(lake, scope), &sql, views).await?;
    // (a macro's body brings its `current_*` in as its caller's session has them: `door` kept them in its body)
    let text = crate::path::currents(lake, &front.text, scope);
    let sent = bound.and(door).and(front.sent).and(Places::of(&text, &front.text));
    Ok((text, sent))
}

/// Is `sql` a `CREATE` of a task, procedure, function or macro? Its `$name`s are its own
/// parameters or its graph's values, bound as it runs, never as it is made.
pub fn makes_code(sql: &str) -> bool {
    static HEAD: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^create\s+(?:or\s+replace\s+)?(?:temp(?:orary)?\s+)?(?:task|pipeline|procedure|function|macro)\b").expect("a regex"));
    let head = crate::text::first_word(sql);
    head.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("create")) && HEAD.is_match(head) // (every statement bound asks)
}

/// A token of a statement's tail: its kind, its bytes in the statement, and whether it stands outside any parens.
type Tok = (Token, usize, usize, bool);

fn is_word(t: Option<&Tok>, w: &str) -> bool { matches!(t, Some((Token::Word(x), ..)) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w)) }

/// The part of `sql` that `span` holds, trimmed of its spaces: None when it is blank.
fn inside(sql: &str, span: std::ops::Range<usize>, expression: bool, quoted: bool) -> Option<crate::statement::Carried> {
    let raw = &sql[span.clone()];
    let start = span.start + (raw.len() - raw.trim_start().len());
    let end = span.end - (raw.len() - raw.trim_end().len());
    (start < end).then(|| crate::statement::Carried { span: start..end, expression, quoted })
}

/// The tokens `from..to` as a part, less a `;` at their end: None when there are none.
fn part(toks: &[Tok], from: usize, to: usize, expression: bool) -> Option<crate::statement::Carried> {
    let mut to = to.min(toks.len());
    while to > from && matches!(toks[to - 1].0, Token::SemiColon) {
        to -= 1;
    }
    (from < to).then(|| crate::statement::Carried { span: toks[from].1..toks[to - 1].2, expression, quoted: false })
}

/// Whether one of `routine()`'s options starts at the top-level token `i`: LANGUAGE, RETURNS, IMMUTABLE, STABLE, VOLATILE,
/// STRICT or LEAKPROOF (each followed by the end, `;` or another option), NOT LEAKPROOF, CALLED ON, SECURITY, PARALLEL,
/// COST or ROWS with a value, or WITH (. So a parameter named `cost` stays in an expression.
fn option_at(toks: &[Tok], i: usize) -> bool {
    let t = |j: usize| toks.get(j).map(|t| &t.0);
    let end = |j: usize| j >= toks.len() || matches!(t(j), Some(Token::SemiColon)) || option_at(toks, j);
    if is_word(toks.get(i), "language") {
        return matches!(t(i + 1), Some(Token::Word(_) | Token::SingleQuotedString(_)));
    }
    if is_word(toks.get(i), "returns") {
        return true;
    }
    if ["immutable", "stable", "volatile", "strict", "leakproof"].iter().any(|w| is_word(toks.get(i), w)) {
        return end(i + 1);
    }
    if is_word(toks.get(i), "not") {
        return is_word(toks.get(i + 1), "leakproof");
    }
    if is_word(toks.get(i), "called") {
        return is_word(toks.get(i + 1), "on");
    }
    if is_word(toks.get(i), "security") || is_word(toks.get(i), "parallel") {
        return matches!(t(i + 1), Some(Token::Word(_)));
    }
    if is_word(toks.get(i), "cost") || is_word(toks.get(i), "rows") {
        return matches!(t(i + 1), Some(Token::Number(..)));
    }
    is_word(toks.get(i), "with") && matches!(t(i + 1), Some(Token::LParen))
}

/// Where an expression that starts at `from` ends: its first top-level option, `;`, or the end. Its first token is its own.
fn expression_end(toks: &[Tok], from: usize) -> usize {
    (from + 1..toks.len()).find(|&j| toks[j].3 && (option_at(toks, j) || matches!(toks[j].0, Token::SemiColon))).unwrap_or(toks.len())
}

/// A function's or a procedure's body, from its first top-level `RETURN` or `AS`: the token it ends before, and the part.
/// `AS '…'` and `AS $$…$$` are the text inside the quotes, as statements when a function's is a query (`is_query`) and
/// always a procedure's; `AS TABLE …` and a procedure's `AS …` are the rest, as statements; a function's `AS …` and
/// `RETURN …` are an expression.
fn routine_body(sql: &str, toks: &[Tok], procedure: bool) -> Option<(usize, usize, crate::statement::Carried)> {
    let k = (0..toks.len()).find(|&i| toks[i].3 && (is_word(toks.get(i), "as") || (!procedure && is_word(toks.get(i), "return"))))?;
    let (from, len) = (k + 1, toks.len());
    if is_word(toks.get(k), "return") {
        let to = expression_end(toks, from);
        return Some((from, to, part(toks, from, to, true)?));
    }
    let (a, b) = (toks.get(from)?.1, toks.get(from)?.2);
    match &toks.get(from)?.0 {
        Token::DollarQuotedString(d) => {
            let open = d.tag.as_ref().map_or(2, |g| g.len() + 2);
            let statements = procedure || is_query(&d.value);
            Some((from, from + 1, inside(sql, a + open..b - open, !statements, false)?))
        }
        Token::SingleQuotedString(s) => {
            let statements = procedure || is_query(s);
            Some((from, from + 1, inside(sql, a + 1..b - 1, !statements, true)?))
        }
        _ if is_word(toks.get(from), "table") => Some((from, len, part(toks, from + 1, len, false)?)),
        _ if procedure => Some((from, len, part(toks, from, len, false)?)),
        _ => {
            let to = expression_end(toks, from);
            Some((from, to, part(toks, from, to, true)?))
        }
    }
}

/// What of a `CREATE [OR REPLACE] [TEMP] FUNCTION | PROCEDURE | TASK` statement is SQL in the session's language
/// (`statement::carried`): a function's or a procedure's body, or a task's WHEN condition and its statement. None: a body
/// that can't be placed. `Some(vec![])`: none to read, as a body in another LANGUAGE (Python). Its parts are in order.
pub(crate) fn carried(sql: &str) -> Option<Vec<crate::statement::Carried>> {
    let mut p = Parser::new(&crate::dialect::Generic).try_with_sql(sql).ok()?;
    if !p.parse_keyword(Keyword::CREATE) {
        return None;
    }
    let _ = p.parse_keywords(&[Keyword::OR, Keyword::REPLACE]);
    let temporary = p.parse_one_of_keywords(&[Keyword::TEMP, Keyword::TEMPORARY]).is_some();
    let what = p.parse_one_of_keywords(&[Keyword::FUNCTION, Keyword::PROCEDURE, Keyword::TASK])?;
    if temporary && what != Keyword::FUNCTION {
        return None;
    }
    let _ = p.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    p.parse_object_name(false).ok()?;
    if what != Keyword::TASK {
        params(&mut p).ok()?;
    }
    let mut toks: Vec<Tok> = vec![];
    let mut depth = 0usize;
    loop {
        let t = p.next_token();
        if matches!(t.token, Token::EOF) {
            break;
        }
        let (from, to) = (crate::runs::offset(sql, t.span.start), crate::runs::offset(sql, t.span.end));
        let top = depth == 0;
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            _ => {}
        }
        toks.push((t.token, from, to, top));
    }
    if what == Keyword::TASK {
        let as_at = (0..toks.len()).find(|&i| toks[i].3 && is_word(toks.get(i), "as"))?;
        let mut out = vec![];
        if let Some(when) = (0..as_at).find(|&i| toks[i].3 && is_word(toks.get(i), "when")) {
            let end = (when + 1..as_at).find(|&j| toks[j].3 && is_word(toks.get(j), "with") && matches!(toks.get(j + 1), Some((Token::LParen, ..)))).unwrap_or(as_at);
            out.push(part(&toks, when + 1, end, true)?);
        }
        out.push(match toks.get(as_at + 1)?.0 {
            Token::DollarQuotedString(_) | Token::SingleQuotedString(_) => routine_body(sql, &toks[as_at..], true)?.2,
            _ => part(&toks, as_at + 1, toks.len(), false)?,
        });
        return Some(out);
    }
    let body = routine_body(sql, &toks, what == Keyword::PROCEDURE);
    // (a LANGUAGE other than SQL, before the body or after it, is the body's own: nothing here to read)
    let inside_body = |i: usize| body.as_ref().is_some_and(|(a, b, _)| (*a..*b).contains(&i));
    for i in 0..toks.len() {
        if toks[i].3 && !inside_body(i) && is_word(toks.get(i), "language") {
            let name = match toks.get(i + 1).map(|t| &t.0) {
                Some(Token::Word(w)) => w.value.to_lowercase(),
                Some(Token::SingleQuotedString(s)) => s.to_lowercase(),
                _ => continue,
            };
            if name != "sql" {
                return Some(vec![]);
            }
        }
    }
    body.map(|(_, _, c)| vec![c])
}

/// `$name` → the value given for it; every `$name` needs one. `getvariable('name')` (DuckDB's) is
/// its value too, NULL if there is none.
pub fn bind(sql: &str, params: &HashMap<String, Value>) -> Result<String> { bind_as(sql, params, true) }

/// `bind`, but Postgres's `$1`, `$2` left for whoever binds them (the Postgres port's protocol).
pub fn bind_named(sql: &str, params: &HashMap<String, Value>) -> Result<String> { bind_as(sql, params, false) }

/// `sql` with `params`, and the variables there are, bound into its text by its tree (`bind_as`), as a script's statement is
/// bound before it runs: `$1` only when numbered values are given (else a PREPARE's own). Text whose bind fails and that uses
/// no `$name` (unreadable, or a numbered value missing): as it is, for its run to say.
pub(crate) fn bind_given(sql: &str, params: &HashMap<String, Value>) -> Result<String> {
    let values = crate::vars::values(params); // (the variables there are, the values given over them: `vars.rs`)
    let numbered = values.keys().any(|k| k.starts_with(|c: char| c.is_ascii_digit())); // ($1 only when given: else a PREPARE's own)
    Ok(match crate::vars::uses(sql) || !values.is_empty() && sql.contains('$') { // (a value given may be for spark_sql('…')'s text)
        false => sql.to_string(),
        true => match bind_as(sql, &values, numbered) {
            Err(_) if !crate::vars::uses(sql) => sql.to_string(), // (text sqlparser can't read, using no variable: as it is)
            out => out?,
        },
    })
}

fn bind_as(sql: &str, params: &HashMap<String, Value>, numbered: bool) -> Result<String> {
    let getvariable = crate::vars::calls_getvariable(sql);
    if !sql.contains('$') && !getvariable || makes_code(sql) {
        return Ok(sql.to_string()); // (a task's or a routine's `$day`: its own, each time it runs)
    }
    if let Some((head, moment)) = crate::past_names::restore_moment(sql) {
        // (`RESTORE TABLE t TO TIMESTAMP AS OF $before`: its moment bound as a query's column, the rest as written)
        let one = bind_as(&format!("SELECT {moment} AS __moment"), params, numbered)?;
        let moment = one.strip_prefix("SELECT ").and_then(|m| m.strip_suffix(" AS __moment")).context("a RESTORE's moment")?;
        return Ok(format!("{head}{moment}"));
    }
    crate::dialect_stmts::hint_refused(sql)?; // (MySQL's `/*! … */`: binding prints the text back without it, 11-07 audit M2)
    let sql = &crate::languages::inline(sql)?; // (a parameter of Spark SQL's is in its text: bound once it is Pondra's)
    // (as the front reads it: `[x * $k FOR x IN l]`, `LAMBDA x: x * $k`, `t AT (VERSION => $v)`; and `doc ? $k`, which only
    // Postgres's dialect reads as its operator)
    let mut stmts = crate::parsed::read(sql).or_else(|e| match crate::grouping::text(sql) {
        std::borrow::Cow::Owned(grouped) => crate::parsed::read(&grouped),
        std::borrow::Cow::Borrowed(_) => Err(e),
    })?;
    let values = params.iter().map(|(k, v)| Ok((k.clone(), literal(v).map_err(|e| unbound(&[format!("${k}")], Some(format!("{e:#}"))))?))).collect::<Result<HashMap<_, _>>>()?;
    let bound = |p: &str| numbered || p.trim_start_matches('$').starts_with(|c: char| c.is_alphabetic() || c == '_');
    named_as_written(&mut stmts, |e| {
        let mut uses = false;
        let _ = crate::walk::visit_expressions(e, |x| {
            uses |= match x {
                Expr::Value(v) => matches!(&v.value, ast::Value::Placeholder(p) if bound(p)),
                Expr::Function(f) => getvariable && object(&f.name) == "getvariable",
                _ => false,
            };
            ControlFlow::<()>::Continue(())
        });
        uses
    });
    let mut missing: Vec<String> = vec![];
    let _ = crate::walk::visit_expressions_mut(&mut stmts, |e| {
        match e {
            Expr::Value(v) => {
                if let ast::Value::Placeholder(p) = &v.value {
                    let name = p.trim_start_matches('$');
                    match values.get(name) {
                        _ if !bound(p) => {}
                        Some(to) => *e = put(to),
                        None if !missing.contains(p) => missing.push(p.clone()),
                        None => {}
                    }
                }
            }
            Expr::Function(f) if getvariable && object(&f.name) == "getvariable" => {
                if let FunctionArguments::List(l) = &f.args {
                    if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v)))] = &l.args[..] {
                        if let ast::Value::SingleQuotedString(name) = &v.value {
                            let null = || Expr::Value(ast::Value::Null.into());
                            let to = values.get(name.as_str()).cloned().unwrap_or_else(null);
                            *e = Expr::Nested(Box::new(to));
                        }
                    }
                }
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    if !missing.is_empty() {
        return Err(unbound(&missing, None));
    }
    Ok(crate::text::text_kept(stmts))
}

/// A value as it goes in a placeholder's place: a literal as it is, as a statement sent with its values written in has it
/// (`aid = '1'` is a key's write, `aid = ('1')` none, `write::parse`); anything else, a negative number too, in
/// parentheses, its precedence kept. Both ways of binding into a text put it so (`bind_as`, `bind_numbered`).
fn put(to: &Expr) -> Expr {
    match bare(to) {
        true => to.clone(),
        false => Expr::Nested(Box::new(to.clone())),
    }
}

/// Whether `put` puts `to` in as it is: a literal but a negative number (the one literal whose print starts with a minus),
/// or what is in parentheses already.
fn bare(to: &Expr) -> bool {
    match to {
        Expr::Value(v) => !matches!(&v.value, ast::Value::Number(n, _) if n.starts_with('-')),
        Expr::Nested(_) => true,
        _ => false,
    }
}

/// A value given for a placeholder as the SQL text that stands in its place: its literal (`literal`), put as `bind_as` puts
/// it (`put`: a negative number in parentheses, so `5 -$1` stays a subtraction) and printed as its tree prints
/// (`text::print`: a `''` or `\'` in it reads back as itself). What every writer of a value into a text writes
/// (`bind_numbered`, and the Postgres door's COPY and catalog reads, `pg::bound`).
pub(crate) fn written_in(v: &Value) -> Result<String> {
    let to = literal(v)?;
    let text = crate::text::print(&to);
    Ok(if bare(&to) { text } else { format!("({text})") }) // (`put`'s parentheses, as they print)
}

/// `sql`'s numbered values written into its text where each `$n` stands (`text::numbered`: not in a string, a quoted
/// name or a comment), each as `written_in` writes it, with no parse of `sql` and no print of its tree: the run then
/// parses the text once, as it would one sent with its values in it. For a statement whose select lists' columns nobody reads by name (a
/// write's: `bind_as` names those as written, `named_as_written`), and a text that uses no variable or language's
/// function and that `bind_as` reads no other way (`makes_code`, a MySQL hint). None for any other, or a value missing.
pub(crate) fn bind_numbered(sql: &str, params: &HashMap<String, Value>) -> Option<String> {
    if crate::vars::uses(sql) || crate::languages::calls(sql) || makes_code(sql) || crate::text::hint(sql).is_some() {
        return None;
    }
    let value = |at: usize, n: usize| match params.get(&n.to_string())? {
        v @ Value::Array(_) if unnested(&sql.as_bytes()[..at]) => {
            let mut list = literal(v).ok()?;
            crate::long_lists::alone(&mut list); // (a bulk write's thousand values: one text to read, not a thousand)
            Some(crate::text::print(&put(&list)))
        }
        v => written_in(v).ok(),
    };
    let edits = crate::text::numbered(sql).into_iter().map(|(r, n)| Some((r.start, r.end, value(r.start, n)?))).collect::<Option<Vec<_>>>()?;
    (!edits.is_empty()).then(|| crate::text::spliced(sql, edits)).flatten()
}

/// Is what comes after `before` an argument of `unnest(…)`, alone, in brackets or cast (`unnest($1::int[], CAST($2 AS text[]))`)?
/// Looked for no farther back than a long call goes.
fn unnested(before: &[u8]) -> bool {
    let mut closed = 0;
    for i in (before.len().saturating_sub(4096)..before.len()).rev() {
        match before[i] {
            b')' => closed += 1,
            b'(' if closed > 0 => closed -= 1,
            b'(' => {
                let head = before[..i].trim_ascii_end();
                let name = head.rsplit(|b| !(b.is_ascii_alphanumeric() || *b == b'_')).next().unwrap_or_default();
                if !(name.is_empty() || name.eq_ignore_ascii_case(b"cast")) {
                    return name.eq_ignore_ascii_case(b"unnest");
                }
            }
            b'\'' | b'"' | b';' => return false,
            _ => {}
        }
    }
    false
}

/// A select's columns that use a parameter or a variable, and have no name, named as written
/// (`$day + 1`), not after the value put in their place (`arrow_cast('2026-09-29', 'Date32') + 1`).
fn named_as_written(stmts: &mut [Statement], uses: impl Fn(&Expr) -> bool) {
    struct Namer<F>(F);
    impl<F: Fn(&Expr) -> bool> VisitorMut for Namer<F> {
        type Break = ();
        fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
            let mut body = &mut *q.body;
            while let ast::SetExpr::SetOperation { left, .. } = body {
                body = left; // (a union's names are its first part's)
            }
            if let ast::SetExpr::Select(s) = body {
                for item in s.projection.iter_mut() {
                    if let ast::SelectItem::UnnamedExpr(e) = item {
                        if (self.0)(e) {
                            *item = ast::SelectItem::ExprWithAlias { alias: ast::Ident::with_quote('"', e.to_string()), expr: e.clone() };
                        }
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut namer = Namer(uses);
    for s in stmts {
        let _ = crate::walk::visit_mut(s, &mut namer);
    }
}

/// A SQL type as written (`DATE`, `DECIMAL(10, 2)`), read.
pub fn data_type(t: &str) -> Result<ast::DataType> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(t)?;
    let ty = p.parse_data_type()?;
    ensure!(p.peek_token().token == Token::EOF, crate::codes::coded("42704", format!("{t}: not a type")));
    Ok(ty)
}

/// A parameter's value as SQL: JSON's strings, numbers, booleans, null and lists as literals;
/// `{"sql": "DATE '2026-09-27'"}` as the expression it is.
pub fn literal(v: &Value) -> Result<Expr> {
    // (a plain value's literal made as its parse would make it, with no parse: a statement's every value is one, each run)
    let plain = |v: ast::Value| Ok(Expr::Value(v.into()));
    let digits = |s: &str| s.bytes().next().is_some_and(|b| b.is_ascii_digit()) && s.bytes().all(|b| b.is_ascii_digit() || b == b'.') && s.bytes().filter(|b| *b == b'.').count() < 2;
    match v {
        Value::Null => return plain(ast::Value::Null),
        Value::Bool(b) => return plain(ast::Value::Boolean(*b)),
        Value::String(s) => return plain(ast::Value::SingleQuotedString(s.clone())),
        Value::Number(n) => match n.to_string() {
            n if digits(&n) => return plain(ast::Value::Number(n, false)),
            _ => {} // (a negative one, an exponent's: parsed, `-5` a unary minus)
        },
        Value::Object(o) => match o.get("sql").and_then(Value::as_str) {
            Some(sql) if digits(sql) => return plain(ast::Value::Number(sql.to_string(), false)), // (an untyped number the Postgres door read)
            _ => {}
        },
        // (a list's literal made of its values' trees: no element is printed and read again, so a string in one is the string)
        Value::Array(a) => return Ok(Expr::Array(ast::Array { elem: a.iter().map(literal).collect::<Result<_>>()?, named: false })),
    }
    // (left: a number past `digits`, a negative one or an exponent's, and `{"sql": …}`, an expression the caller wrote)
    parse_expr(&match v {
        Value::Object(o) => o.get("sql").and_then(Value::as_str).context("a parameter is a JSON value, or {\"sql\": \"an expression\"}")?.to_string(),
        v => v.to_string(),
    })
}

/// Whether `v` holds a number JSON's reader keeps as a double: one with a fraction or an exponent, or a whole one past 64 bits.
fn holds_double(v: &Value) -> bool {
    match v { Value::Number(n) => n.is_f64(), Value::Array(a) => a.iter().any(holds_double), Value::Object(o) => o.values().any(holds_double), _ => false }
}
/// `v`, read from the JSON text `sent`, with each number a double doesn't hold as it was sent (`1234567890123456.78`, a whole one
/// past 64 bits) as its digits, `{"sql": …}`, which `literal` reads as that number. `1.50` stays 1.5: the same number.
pub(crate) fn keep_digits(v: &mut Value, sent: &str) {
    if !holds_double(v) { return }
    match v {
        Value::Number(n) => {
            // (a number and its nearest double with the same significant digits are one number: the point, the exponent and outer zeros needn't be read)
            let figures = |n: &str| n.split(['e', 'E']).next().unwrap_or_default().chars().filter(char::is_ascii_digit).collect::<String>().trim_matches('0').to_string();
            let (sent, read) = (sent.trim(), n.to_string());
            // (a DECIMAL has 76 digits: a longer number, or one outside them, is the double it was)
            let fits = sent.bytes().filter(u8::is_ascii_digit).count() <= 76 && n.as_f64().is_some_and(|f| f == 0.0 || (1e-38..1e76).contains(&f.abs()));
            if fits && sent != read && (!sent.contains(['.', 'e', 'E']) || figures(sent) != figures(&read)) { *v = j!({"sql": sent}); }
        }
        Value::Array(a) => if let Ok(texts) = serde_json::from_str::<Vec<&RawValue>>(sent) {
            a.iter_mut().zip(texts).for_each(|(x, t)| keep_digits(x, t.get()));
        },
        Value::Object(o) => if let Ok(texts) = serde_json::from_str::<HashMap<String, &RawValue>>(sent) {
            o.iter_mut().for_each(|(k, x)| if let Some(t) = texts.get(k) { keep_digits(x, t.get()) });
        },
        _ => {}
    }
}

fn quote(s: &str) -> String { format!("'{}'", s.replace('\'', "''")) }

/// The one refusal of a parameter that can't be bound, at every door and either way it is bound (into the text: `bind_as`;
/// typed, in the plan: `bound`): `names` given no value (42P02, with the DECLARE that would give the first one, or
/// the SET that made a setting of it), or the first one's value, which `why` says can't be read as one (22P02).
pub fn unbound(names: &[String], why: Option<String>) -> anyhow::Error {
    let first = names.first().map(String::as_str).unwrap_or_default();
    if let Some(why) = why {
        return crate::codes::coded("22P02", format!("{first}: {why}")); // (invalid_text_representation)
    }
    let n = first.trim_start_matches('$');
    if n.starts_with(|c: char| c.is_ascii_digit()) {
        return crate::codes::coded("42P02", format!("no value for {} (give it one)", names.join(", "))); // (`$1`: the request's own, never declared)
    }
    let written = |v: String| if v.parse::<f64>().is_ok() { v } else { quote(&v) };
    let setting = crate::set::shown(n).map(|v| format!("; SET {n} = … made a setting, not a variable: ${n} = {} makes one", written(v))).unwrap_or_default();
    crate::codes::coded("42P02", format!("no value for {} (give it one, or declare it: DECLARE {first} = …{setting})", names.join(", "))) // (undefined_parameter)
}

/// A parameter's value bound typed (`engine::bound`): the constant its literal plans to (`literal`, `literals::constant`),
/// so it is the same value bound typed or into the text. Null, a boolean, a number or a string; None for a list or
/// `{"sql": …}`, and for a number with an exponent, which the front writes out in digits before planning
/// (`friendly::past_decimal`: 1e40 is a Decimal256 in the text), so all three are bound into the text.
pub fn typed(v: &Value) -> Option<datafusion::scalar::ScalarValue> {
    match v {
        Value::Array(_) | Value::Object(_) => None,
        Value::Number(n) if n.to_string().contains(['e', 'E']) => None,
        v => crate::literals::constant(literal(v).ok()?),
    }
}

/// Row `at` of `row` as a request's parameters, by position (`$1` is its first column, whatever its name: ADBC names them
/// `0`, `1`, …), each value the JSON a client sends `POST /sql` for it (`param_value`), so it is bound as that one is, the one
/// way (`typed` where it binds typed, else into the text: `bind_as`). What they take comes off `room` as each is made: a
/// dictionary's text is sent once, however many rows and lists hold it, and a copy here for each.
#[cfg(feature = "doors")]
pub fn arrow_params(row: &RecordBatch, at: usize, room: &mut usize) -> Result<HashMap<String, Value>> {
    use datafusion::arrow::datatypes::{DataType as T, IntervalUnit};
    let mut out = HashMap::new();
    for (i, column) in row.columns().iter().enumerate() {
        let column = match column.data_type() {
            T::Duration(_) => datafusion::arrow::compute::cast(column, &T::Interval(IntervalUnit::MonthDayNano))?,
            T::Date64 => datafusion::arrow::compute::cast(column, &T::Date32)?,
            _ => column.clone(),
        };
        let name = (i + 1).to_string();
        let value = param_value(&datafusion::scalar::ScalarValue::try_from_array(&column, at)?, &name, room)?;
        out.insert(name, value);
    }
    Ok(out)
}

/// One Arrow value as the JSON a client sends `POST /sql` for it (`arrow_params`, parameter `name`). A boolean, a number and a
/// string are JSON's own, a list a JSON list of its values (each one so: a string in it stays a string), and a dictionary's
/// value its value's; a NaN or an infinity (JSON has none), a date, a time, a decimal, bytes or an interval is `{"sql": …}`,
/// the literal DataFusion writes for it (digits, words and hex: no text of the value's own), bound into the text: a
/// duration as its interval, a Date64 as its date (written `DATETIME` else), and a zoned timestamp cast to TIMESTAMPTZ
/// (DataFusion writes its offset, then a cast to TIMESTAMP, which would drop it). One with no literal (a struct, a map) is
/// refused as every door refuses a value it can't bind (`unbound`).
#[cfg(feature = "doors")]
fn param_value(v: &datafusion::scalar::ScalarValue, name: &str, room: &mut usize) -> Result<Value> {
    use datafusion::arrow::array::Array as _;
    use datafusion::arrow::datatypes::{DataType as T, IntervalUnit};
    use datafusion::scalar::ScalarValue as S;
    let listed = |values: &dyn datafusion::arrow::array::Array, room: &mut usize| -> Result<Value> {
        let values = match values.data_type() {
            T::Duration(_) => datafusion::arrow::compute::cast(values, &T::Interval(IntervalUnit::MonthDayNano))?,
            T::Date64 => datafusion::arrow::compute::cast(values, &T::Date32)?,
            _ => datafusion::arrow::array::make_array(values.to_data()),
        };
        Ok(Value::Array((0..values.len()).map(|i| param_value(&S::try_from_array(&values, i)?, name, room)).collect::<Result<_>>()?))
    };
    let made = match v {
        v if v.is_null() => Value::Null,
        S::Boolean(Some(b)) => Value::Bool(*b),
        S::Utf8(Some(s)) | S::LargeUtf8(Some(s)) | S::Utf8View(Some(s)) => Value::String(s.clone()),
        S::Dictionary(_, inner) => return param_value(inner, name, room),
        S::List(a) => listed(a.value(0).as_ref(), room)?,
        S::LargeList(a) => listed(a.value(0).as_ref(), room)?,
        S::FixedSizeList(a) => listed(a.value(0).as_ref(), room)?,
        v if v.data_type().is_integer() => serde_json::from_str::<Value>(&v.to_string())?,
        v if v.data_type().is_floating() => match v.to_string().parse::<f64>().ok().and_then(serde_json::Number::from_f64) {
            Some(n) => Value::Number(n),
            None => j!({"sql": format!("CAST('{}' AS DOUBLE)", v.to_string().to_lowercase())}),
        },
        v => match datafusion::sql::unparser::expr_to_sql(&datafusion::logical_expr::lit(v.clone())) {
            Ok(sql) => match v.data_type() {
                T::Timestamp(_, Some(_)) => j!({"sql": crate::text::print(&sql).replace(" AS TIMESTAMP)", " AS TIMESTAMPTZ)")}),
                _ => j!({"sql": crate::text::print(&sql)}),
            },
            Err(_) => return Err(unbound(&[format!("${name}")], Some(format!("a {} has no literal to bind it by: send it as text, and cast it in the statement", v.data_type())))),
        },
    };
    let text = made.as_str().or_else(|| made.get("sql")?.as_str()).map_or(0, str::len);
    *room = room.checked_sub(size_of::<Value>() + text).ok_or_else(|| {
        crate::codes::coded("54000", "the values bound take more memory than there is room for: bind fewer or shorter ones, or load them as a table and join it")
    })?;
    Ok(made)
}

/// Whether each placeholder of `sql` (`$1`, `$name`) stands where its value bound typed answers as it does bound into the
/// text: an operand of a comparison, a BETWEEN, an IN list or a LIKE with no ESCAPE (the front reads that one's pattern,
/// `friendly::like_escape`), in parentheses or not. Never one in a select list (text binding names its column as written,
/// `named_as_written`, and the planner types its comparisons: `column_sql::Compared`), a GROUP BY or an ORDER BY
/// (matched to the select list as written). Such an operand may be the placeholder read as a uuid or jsonb column reads a
/// string (`pg_trace::read_placeholder`: the front wraps one compared with such a column), whose function reads a value
/// either way as text. False with none, or for a text that doesn't parse.
pub fn binds_typed(sql: &str) -> bool {
    let Ok(stmts) = crate::parsed::pondra(sql) else { return false };
    let mut placed = Placed { all: 0, operands: 0 };
    let listed = stmts.iter().any(|s| crate::walk::visit(s, &mut placed).is_break());
    !listed && placed.all > 0 && placed.all == placed.operands
}

/// `binds_typed`'s count: every placeholder, and those that are such an operand. It breaks at one in a select list, a
/// GROUP BY or an ORDER BY.
struct Placed {
    all: usize,
    operands: usize,
}

impl ast::Visitor for Placed {
    type Break = ();

    fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<()> { crate::walk::visit_expressions(&q.order_by, found) }

    fn pre_visit_select(&mut self, s: &ast::Select) -> ControlFlow<()> {
        crate::walk::visit_expressions(&s.projection, found)?;
        crate::walk::visit_expressions(&s.named_window, found)?; // (`WINDOW w AS (…)`: a select list's, its columns named as written)
        crate::walk::visit_expressions(&s.group_by, found)
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        use ast::BinaryOperator as B;
        let operands: Vec<&Expr> = match e {
            Expr::Value(v) => {
                self.all += matches!(v.value, ast::Value::Placeholder(_)) as usize;
                vec![]
            }
            Expr::BinaryOp { left, op: B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq, right } => vec![&**left, &**right],
            Expr::Between { expr, low, high, .. } => vec![&**expr, &**low, &**high],
            Expr::InList { expr, list, .. } => list.iter().chain([&**expr]).collect(),
            Expr::Like { expr, pattern, escape_char: None, any: false, .. } | Expr::ILike { expr, pattern, escape_char: None, any: false, .. } => vec![&**expr, &**pattern],
            _ => vec![],
        };
        self.operands += operands.into_iter().filter(|o| placeholder(o) || crate::pg_trace::read_placeholder(o)).count();
        ControlFlow::Continue(())
    }
}

/// Breaks at a placeholder (`Placed`).
fn found(e: &Expr) -> ControlFlow<()> {
    if placeholder(e) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
}

/// Every SQL function call in `sql` replaced by its body (a function's own calls too, 16 deep at
/// most), and every Python function's call made whole: its arguments in their places, defaults
/// filled in, under the name it is registered by (`pyfn.rs`). A statement that makes a function,
/// procedure or stored view keeps its calls: they are read when used (`query::stored_views`), so
/// a function changed later changes them too. A materialized view keeps the functions as they were
/// when it was made: it has been adding up rows since.
///
/// The current session's search path is written in first (`path.rs`), so every door, a task's body
/// and a spread query see full names. Stored SQL is read with `expand_stored` instead.
pub async fn expand(lake: &Lake, sql: &str, scope: &Scope) -> Result<String> { Ok(expand_front(lake, sql, scope).await?.text) }

/// `expand`, with the front's tree where it wrote one and nothing after it changed the text (`front::Expanded`).
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn expand_front<'a>(lake: &'a Lake, input: &'a str, scope: &'a Scope) -> futures::future::BoxFuture<'a, Result<crate::front::Expanded>> {
    Box::pin(expand_front_body(lake, input, crate::host::Asking::of(lake, scope)))
}

/// `expand` for the statement that an EXECUTE runs (`host::Asking::prepared`).
pub(crate) async fn expand_prepared(lake: &Lake, sql: &str, scope: &Scope) -> Result<String> {
    let front: futures::future::BoxFuture<Result<crate::front::Expanded>> = Box::pin(expand_front_body(lake, sql, crate::host::Asking::prepared(lake, scope)));
    Ok(front.await?.text)
}

/// `expand_front`'s body, as its box polls it.
async fn expand_front_body(lake: &Lake, input: &str, asking: crate::host::Asking) -> Result<crate::front::Expanded> {
    let (sql, door) = crate::path::door_placed(lake, input, &std::collections::HashSet::new(), &asking.scope).await?;
    let front = crate::front::expand_front(&asking, &sql, &HashMap::new()).await?;
    let text = crate::path::currents(lake, &front.text, &asking.scope); // (a macro's `current_*`: its caller's, as `prepare`)
    let tree = front.tree.filter(|_| text == front.text);
    let sent = door.and(front.sent).and(Places::of(&text, &front.text)); // (the path's places, then the front's, and no `current_*` written in)
    Ok(crate::front::Expanded { text, tree, sent, headings: front.headings })
}

/// `expand` for SQL that is already stored (a view's, a file's query): read as it was made, without
/// the session's path. A view made under `USE crm` kept `crm.t` when it was made; one made without a
/// path reads `t` as public, whoever reads it. Its `current_schema()` and the like are its reader's
/// (`path::currents`), as Postgres reads a view's. Its functions are the lake's: a session's temporary one of the same
/// name never changes it (`temp::stored`), so it reads the same for every reader and may be kept for them. It is its
/// author's text, not its reader's query: the checks on what a query says tell it nothing (`host::Asking::stored`).
pub async fn expand_stored(lake: &Lake, sql: &str, scope: &Scope) -> Result<String> { crate::temp::stored(read_stored(lake, sql, scope)).await }

/// `expand_stored` for a temporary view: the session's own, so it calls the session's temporary functions too.
pub async fn expand_temp_view(lake: &Lake, sql: &str, scope: &Scope) -> Result<String> { read_stored(lake, sql, scope).await }

async fn read_stored(lake: &Lake, sql: &str, scope: &Scope) -> Result<String> {
    Ok(crate::path::currents(lake, &crate::front::expand(&crate::host::Asking::stored(lake, scope), &crate::path::currents(lake, sql, scope), &HashMap::new()).await?, scope))
}

/// `SHOW <kind>s [LIKE 'pattern']` for a kind an extension adds (`objects::Kind::shown`: `SHOW CONNECTIONS`): its
/// objects, from `pondra.objects`, so the extension adds no SHOW of its own.
fn show_defined(sql: &str) -> Option<String> {
    static SHOW: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)^\s*show\s+([a-z][a-z ]*?)s(?:\s+like\s+('(?:[^']|'')*'))?\s*;?\s*$").expect("a regex"));
    let m = SHOW.captures(sql)?;
    let word = m[1].split_whitespace().map(str::to_lowercase).collect::<Vec<_>>().join(" ");
    let k = crate::objects::all_kinds().find(|k| k.name == word && k.shown.is_some())?;
    let like = m.get(2).map(|l| format!(" AND name LIKE {}", l.as_str())).unwrap_or_default();
    Some(format!("SELECT lake, name, comment FROM pondra.objects WHERE kind = '{}'{like} ORDER BY lake, name", k.name))
}

/// `SHOW USER FUNCTIONS`, `SHOW PROCEDURES`, `SHOW TASKS`, `SHOW VIEWS`, `SHOW MATERIALIZED VIEWS`,
/// `SHOW SCHEMAS`, `SHOW DATABASES`, `SHOW SECRETS`, `SHOW EXTENSIONS`, `SHOW USERS`, `SHOW ROLES`, `SHOW GRANTS`
/// (`[LIKE 'pattern']`; shares and recipients: `show_shares`): this lake's own, from `pondra.routines`, `pondra.tasks`, `pondra.tables`,
/// `information_schema.schemata`, `secrets()`, `pondra.users` and `pondra.grants`, as Snowflake has them. (`SHOW FUNCTIONS` is every function a query may call,
/// the lake's own and the session's others, with DataFusion's columns, from `information_schema`'s one listing: step 8 R.) `SHOW TABLES` answers as DuckDB does: the current schema's
/// tables and views by name, and the session's temporary ones; `SHOW ALL TABLES` every schema's, with their columns and
/// types by their one names (`pondra.tables`, `pondra.parts`: step 8 D2b).
pub(crate) fn show(sql: &str) -> Option<String> {
    // (SHOW, and DESCRIBE / DESC SHARE: the only words the regexes below can start with; any other statement skips them.)
    if !matches!(crate::text::head(sql).as_str(), "show" | "describe" | "desc") {
        return None;
    }
    static TABLES: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)^\s*show\s+(all\s+)?tables\s*;?\s*$").expect("a regex"));
    if let Some(m) = TABLES.captures(sql) {
        return Some(match m.get(1) {
            Some(_) => "SELECT t.lake AS database, t.schema, t.name, array_agg(c.name ORDER BY c.position) AS column_names, array_agg(c.type ORDER BY c.position) AS column_types, false AS temporary FROM pondra.tables t LEFT JOIN pondra.parts c ON c.position IS NOT NULL AND c.lake = t.lake AND c.schema = t.schema AND c.object = t.name GROUP BY t.lake, t.schema, t.name ORDER BY 1, 2, 3".to_string(),
            None => {
                // (and the session's temporary tables and views, as DuckDB lists them: `temp.rs`)
                let (tables, views) = crate::temp::listed();
                let temp: Vec<String> = tables.into_iter().map(|(n, _)| n).chain(views.into_iter().map(|(n, _)| n)).map(|n| format!("('{}')", n.replace('\'', "''"))).collect();
                let lake = "SELECT name FROM pondra.tables WHERE lake = current_database() AND schema = current_schema()";
                match temp.is_empty() {
                    true => format!("{lake} ORDER BY name"),
                    false => format!("{lake} UNION SELECT name FROM (VALUES {}) AS this_session(name) ORDER BY name", temp.join(", ")),
                }
            }
        });
    }
    static SHOW: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)^\s*show\s+(user\s+functions|functions|procedures|tasks|materialized\s+views|views|schemas|databases|secrets|extensions|users|roles|grants)(?:\s+like\s+('(?:[^']|'')*'))?\s*;?\s*$").expect("a regex"));
    if let Some(q) = show_shares(sql) {
        return Some(q);
    }
    // (the lake's own first: `procedures` is a node's setting too; then `SHOW search_path`, `SHOW application_name`, a setting)
    let Some(m) = SHOW.captures(sql) else { return crate::set::show(sql).or_else(|| show_defined(sql)) };
    let what = m[1].split_whitespace().map(str::to_lowercase).collect::<Vec<_>>().join(" ");
    let named = match what.as_str() { "schemas" => "schema_name", "databases" => "catalog_name", "grants" => "grantee", "functions" => "function_name", _ => "name" };
    let like = m.get(2).map(|l| format!(" AND {named} LIKE {}", l.as_str())).unwrap_or_default();
    let every = crate::pg_catalog::EVERY_DATABASE; // (at the Postgres door too)
    Some(match what.as_str() {
        "schemas" => format!("SELECT catalog_name AS lake, schema_name AS name FROM information_schema.schemata AS {every} WHERE schema_name NOT IN ('information_schema', 'pg_catalog') AND schema_name NOT LIKE 'pg_temp%'{like} ORDER BY 1, 2"),
        "databases" => format!("SELECT DISTINCT catalog_name AS name FROM information_schema.schemata AS {every} WHERE true{like} ORDER BY 1"),
        "secrets" => format!("SELECT * FROM secrets() WHERE true{like} ORDER BY name"),
        "extensions" => format!("SELECT * FROM extensions() WHERE true{like} ORDER BY name"),
        "users" => format!("SELECT * FROM pondra.users WHERE kind <> 'role'{like} ORDER BY name"),
        "roles" => format!("SELECT * FROM pondra.users WHERE kind = 'role'{like} ORDER BY name"),
        "grants" => format!("SELECT * FROM pondra.grants WHERE true{like} ORDER BY 1, 2"),
        // (every function a statement may call, the lake's own too, with DataFusion's columns: its signatures from
        // `information_schema`, one listing for both doors (step 8 R; DataFusion's own text joins `specific_name` to `routine_name`,
        // which Postgres's `name_oid` names aren't))
        "functions" => format!("SELECT DISTINCT function_name, return_type, parameters, parameter_types, function_type, description, syntax_example FROM (\
            SELECT r.routine_name AS function_name, p.return_type, p.parameters, p.parameter_types, r.function_type, r.description, r.syntax_example FROM (\
            SELECT o.specific_name, o.data_type AS return_type, array_agg(i.parameter_name ORDER BY i.ordinal_position) AS parameters, \
            array_agg(i.data_type ORDER BY i.ordinal_position) AS parameter_types FROM information_schema.parameters o LEFT JOIN information_schema.parameters i \
            ON i.parameter_mode = 'IN' AND i.specific_name = o.specific_name AND i.rid = o.rid WHERE o.parameter_mode = 'OUT' GROUP BY o.specific_name, o.data_type, o.rid) p \
            JOIN information_schema.routines r ON r.specific_name = p.specific_name AND r.function_type <> 'TABLE' UNION ALL \
            SELECT routine_name, data_type, NULL, NULL, function_type, description, syntax_example FROM information_schema.routines WHERE function_type = 'TABLE') sc \
            WHERE true{like} ORDER BY 1, 2"),
        "user functions" => format!("SELECT name, kind, language, arguments, returns, volatility FROM pondra.routines WHERE kind <> 'procedure'{like} ORDER BY name"),
        "procedures" => format!("SELECT name, language, arguments FROM pondra.routines WHERE kind = 'procedure'{like} ORDER BY name"),
        "tasks" => format!("SELECT * FROM pondra.tasks WHERE true{like} ORDER BY name"),
        "views" => format!("SELECT lake, schema, name, kind, definition FROM pondra.tables WHERE kind <> 'table'{like} ORDER BY 1, 2, 3"),
        _ => format!("SELECT lake, schema, name, key, definition FROM pondra.tables WHERE kind = 'materialized view'{like} ORDER BY 1, 2, 3"),
    })
}

/// `SHOW SHARES`, `SHOW RECIPIENTS`, `DESCRIBE SHARE s` (Databricks' `SHOW ALL IN SHARE s` too):
/// what `pondra.shares` and `pondra.recipients` hold (`shares.rs`).
fn show_shares(sql: &str) -> Option<String> {
    static SHOW: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)^\s*(?:show\s+(shares|recipients)|(?:describe|desc|show\s+all\s+in)\s+share\s+([a-z_][a-z0-9_]*))\s*;?\s*$").expect("a regex"));
    let m = SHOW.captures(sql)?;
    Some(match (m.get(1).map(|w| w.as_str().to_lowercase()), m.get(2)) {
        (Some(w), _) if w == "shares" => "SELECT share AS name, first_value(comment) AS comment, count(shared_as) AS tables, first_value(recipients) AS recipients, min(created) AS created FROM pondra.shares GROUP BY share ORDER BY share".into(),
        (Some(_), _) => "SELECT * FROM pondra.recipients ORDER BY name".into(),
        (None, Some(s)) => format!("SELECT shared_as AS name, \"table\", partitions, history FROM pondra.shares WHERE share = '{}' AND shared_as IS NOT NULL ORDER BY 1", s.as_str().to_lowercase()),
        _ => return None,
    })
}

/// A row query (`write::rows`) with its VALUES set apart if they hold a subquery.
pub fn rows_apart(sql: &str) -> std::borrow::Cow<'_, str> {
    if !VALUES_SUB.is_match(sql) {
        return sql.into();
    }
    match parse_query(sql) {
        Ok(mut q) => match values_apart(&mut q, 0) {
            true => crate::text::print(&q).into(),
            false => sql.into(),
        },
        Err(_) => sql.into(),
    }
}

// ---------------------------------------------------------------- running them

/// A request to `POST /sql`: its statements, `$name` parameters, and tables sent along with it.
#[derive(Default)]
pub struct Request {
    pub sql: String,
    pub params: HashMap<String, Value>,
    pub views: HashMap<String, String>, // (a client's frames, by name: `FROM name` is the query)
    pub tables: Vec<(String, Vec<RecordBatch>)>,
    /// `tables` lie in the memory of the program this node is in (`answer::Handed`), which may change or free it once it is answered:
    /// a statement that may keep rows past its end reads a copy (`statement::ran_body`).
    pub handed: bool,
}

impl Request {
    /// The body as it came: SQL; JSON (`{"sql": …, "params": {…}}`); or, with tables of its own,
    /// `application/vnd.pondra.request` (`request_body`: the JSON, whose `"tables"` name the Arrow IPC
    /// streams after it, in order). A body that can't be read is the caller's mistake (22P02), not the node's.
    pub fn read(kind: &str, body: &[u8]) -> Result<Request> { Self::read_with(kind, body, &[]) }

    /// `read`, of a request whose JSON names tables that came beside it (`answer::Handed::tables`), not after it.
    pub fn read_with(kind: &str, body: &[u8], handed: &[Vec<RecordBatch>]) -> Result<Request> {
        Self::parse(kind, body, handed).map_err(|e| crate::codes::coded("22P02", format!("the request's body can't be read: {e:#}")))
    }

    fn parse(kind: &str, body: &[u8], handed: &[Vec<RecordBatch>]) -> Result<Request> {
        #[derive(Deserialize)]
        struct Head {
            sql: String,
            #[serde(default)]
            params: HashMap<String, Value>,
            #[serde(default)]
            views: HashMap<String, String>,
            #[serde(default)]
            tables: Vec<String>,
        }
        let (json, streams): (&[u8], Vec<&[u8]>) = match kind.split(';').next().unwrap_or_default().trim() {
            "application/json" => (body, vec![]),
            crate::request_body::CONTENT_TYPE => crate::request_body::read(body)?,
            _ => return Ok(Request { sql: String::from_utf8(body.to_vec())?, ..Default::default() }),
        };
        let mut head: Head = serde_json::from_slice(json)?;
        if head.params.values().any(holds_double) { // (its digits, from the same text: a request without a double pays this look alone)
            #[derive(Deserialize)]
            struct Sent<'a> { #[serde(borrow)] params: HashMap<String, &'a RawValue> }
            let sent: Sent = serde_json::from_slice(json)?;
            head.params.iter_mut().for_each(|(k, v)| if let Some(t) = sent.params.get(k) { keep_digits(v, t.get()) });
        }
        // (each name is one stream, in order: a name with no stream is a body that was cut short)
        if head.tables.len() > streams.len() + handed.len() {
            return Err(anyhow::anyhow!("the request ends too soon"));
        }
        let rows = streams.into_iter().map(crate::answer::read_table).chain(handed.iter().map(|rows| Ok(rows.clone())));
        let tables = head.tables.into_iter().zip(rows).map(|(name, rows)| Ok((name, rows?))).collect::<Result<_>>()?;
        Ok(Request { sql: head.sql, params: head.params, views: head.views.into_iter().map(|(k, v)| (k.to_lowercase(), v)).collect(), tables, handed: !handed.is_empty() })
    }
}

/// Who a statement runs for: the caller's rights (`files`: it may read files on this machine,
/// `statement::owner`), what it plans for (`scope`: the principal's its door signed in, M8 piece 3b; step 8's session
/// carries it), how deep in procedures calling procedures it is, and who did it (`by`: the principal its door signed in,
/// whose name, door and address its stamps and log lines carry, M8 piece 3d; kept when an apply raises its role; none
/// for the node's own work, a task's tick, which nobody signed in for).
#[derive(Clone)]
pub struct Who {
    pub role: Role,
    pub files: bool,
    pub depth: u32,
    pub scope: crate::rights::Scope,
    pub by: Option<crate::auth::Principal>,
}

impl Who {
    /// A first call, as `by`'s door signed it in: its scope, with the door's `role` for it and `files`.
    pub fn signed(by: crate::auth::Principal, role: Role, files: bool) -> Who { Who { role, files, depth: 0, scope: by.scope.clone(), by: Some(by) } }

    /// The name it is stamped with: its sign-in's (none: the node's own, "").
    pub fn name(&self) -> &str { self.by.as_ref().map_or("", |p| p.name.as_str()) }

    /// Who asks, as the write path takes it (`write::on_node_as`): its sign-in, with this call's role and scope (an
    /// apply's raised ones). The node's own work (no sign-in), which said so where it started (`runs.rs`), asks as a
    /// token's principal, named "" as `name` says.
    pub fn asker(&self) -> crate::auth::Principal {
        let by = self.by.clone().unwrap_or_else(|| crate::auth::Principal { name: String::new(), ..crate::auth::Principal::token(self.role) });
        crate::auth::Principal { role: self.role, scope: self.scope.clone(), ..by }
    }

    /// The token the Python code it runs calls back with (`auth::lend`): its sign-in's, with this call's role and scope, as
    /// `asker` says it. So what a migration's procedure writes is by whoever applies, who holds APPLY and not Admin, as the
    /// apply's own statements are (`apply::raised`), never by the node. The node's own work's (no sign-in): its role's, with the fence of the task it runs (`runs::Task::fence`).
    pub fn lend(&self, home: &Lake) -> crate::auth::Lease {
        let fenced = |f: &crate::protect::Fence| {
            let p = crate::auth::Principal::of(self.role);
            crate::auth::Principal { scope: p.scope.clone().fenced(f.clone()), ..p }
        };
        let by = self.by.as_ref().map(|_| self.asker()).or_else(|| self.scope.fence().map(fenced));
        crate::auth::lend(home, by, self.role, self.files)
    }
}


/// The complete statements of `text` — each ends at a `;` outside strings (`'…'`, `$$…$$`,
/// `$tag$…$tag$`), quoted names and comments, a block's at its `END`'s (`script::joined`) — and what
/// follows the last one, if it holds more than whitespace and comments (the shell waits for its `;`).
pub fn statements(text: &str) -> (Vec<String>, String) {
    let (out, rest) = pieces(text);
    match crate::script::joined(out) {
        (out, None) => (out, rest),
        (out, Some(open)) => (out, format!("{open};{rest}")), // (a block not closed yet: what follows it)
    }
}

/// `statements`, each `;` a statement's end (a block's statements apart): each `;` of code as the tokenizer reads it
/// (`text::stretches`), so one in a string, a quoted name or a comment ends nothing, as every look after this reads it
/// (11-06 audit M7: `SELECT E'it\'s; ok'` was cut at its `;`). A piece of only whitespace and comments is none.
fn pieces(text: &str) -> (Vec<String>, String) {
    use crate::text::Stretch;
    let (mut out, mut start, mut code) = (vec![], 0, false);
    crate::text::stretches(text, |s, r| match s {
        Stretch::Comment => {}
        Stretch::Quoted => code = true,
        Stretch::Code => {
            let mut from = r.start; // (since the last `;`)
            for (j, _) in text[r.clone()].match_indices(';') {
                let at = r.start + j;
                if code || !text[from..at].trim_start().is_empty() {
                    out.push(text[start..at].to_string());
                }
                (start, from, code) = (at + 1, at + 1, false);
            }
            code = code || !text[from..r.end].trim_start().is_empty();
        }
    });
    (out, if code { text[start..].to_string() } else { String::new() })
}

/// A script's statements, the last one's `;` optional.
pub fn split(text: &str) -> Vec<String> {
    let (mut out, rest) = statements(text);
    if !rest.is_empty() {
        out.push(rest);
    }
    out
}

/// One statement that another statement answered with, as a procedure's body is run: here, as its caller, one deeper
/// (`Who::depth`, which a procedure's CALL counts too). An installed extension's statement answers with these
/// (`ext_host::answered`, step 15-5).
#[cfg(feature = "wasm-host")]
pub(crate) async fn deeper(app: &App, sql: &str, who: &Who, job: Option<String>) -> Result<Answer> {
    ensure!(who.depth < 16, crate::codes::coded("54001", "statements answered with statements, 16 deep (a loop?)"));
    one(app, sql, Who { depth: who.depth + 1, ..who.clone() }, job).await
}

/// `one` as a `dyn` future, for a caller whose own future every door holds (`statement::one_statement`, inside `run`'s):
/// a statement's whole tree of futures is polled and dropped through one vtable made here, so its drop glue isn't made
/// again in each codegen unit that drops the holder's. (Held as its own type, 3c-0 grew the page's module by 553 KB,
/// most of it that drop glue in 8 more units.)
pub(crate) fn one_boxed<'a>(app: &'a App, sql: &'a str, who: Who, job: Option<String>) -> futures::future::BoxFuture<'a, Result<Answer>> {
    Box::pin(one(app, sql, who, job))
}

/// `stmt`, the write that `sql` was read as before it came here (`forms::write`), as `one` runs `sql`: none of the statements `one`
/// looks for first (a transaction's word, one that commits as it goes, a locking read, a script's) is a write of rows.
pub(crate) fn write_boxed<'a>(app: &'a App, sql: &'a str, stmt: Stmt, who: &'a Who, job: Option<String>) -> futures::future::BoxFuture<'a, Result<Answer>> {
    Box::pin(crate::context::scope(crate::ext::anew(guarded(app, who.by.as_ref(), who.scope.shows_code(), sql, Box::pin(wrote(app, sql, stmt, who, job))))))
}

/// What the write `stmt`, `sql` parsed, answers, by who may write it.
async fn wrote(app: &App, sql: &str, stmt: Stmt, who: &Who, job: Option<String>) -> Result<Answer> {
    crate::rights::may_write(&who.asker(), &stmt)?;
    crate::history::parsed(&stmt); // (the history writer then doesn't parse the text again: `history::touched`)
    let (kind, view) = (stmt.kind(sql), stmt.makes_view());
    let out = crate::write::on_node_as(app, stmt, job, who.files, &who.asker()).await?;
    let (kind, rows) = crate::write::ended_as(app, kind, view, &out, &who.scope).await;
    Ok(Answer::done(out).kinded(kind, rows))
}

/// Run one statement here as the caller could have sent it (the audit log told: `audit.rs`).
pub async fn one(app: &App, sql: &str, who: Who, job: Option<String>) -> Result<Answer> {
    crate::context::scope(crate::ext::anew(one_in(app, sql, who, job))).await // (each statement of a script or a procedure: read in a context of its own)
}

async fn one_in(app: &App, sent: &str, who: Who, job: Option<String>) -> Result<Answer> {
    let sql = &*crate::text::uncommented(sent); // (the logs and an object's text have it as `sent`)
    let by = who.by.clone(); // (its log lines' and history's: `audit::statement`)
    if let Some(word) = crate::text::control(sql) {
        // BEGIN, COMMIT, ROLLBACK: the session's transaction (ADR-036 §5)
        let answer = crate::audit::statement(app, by.as_ref(), sent, Box::pin(crate::txn::command(app, word, sql, job.as_deref()))).await; // (on the heap: procedures call procedures deep)
        // (a COMMIT ends the cursors without HOLD and a ROLLBACK all of its own: their answers go now, refused or not)
        crate::cursors::sweep(matches!(&answer, Ok((tag, _)) if *tag == "COMMIT"));
        let (tag, warning) = answer?;
        warning.into_iter().for_each(|w| heard(crate::rules::txn::warning(w)));
        let mut done = crate::answer::Whole::done(j!({"transaction": tag.to_lowercase()}));
        (done.status.kind, done.status.txn) = (Some(crate::answer::Kind::new(tag)), crate::txn::word_change(word));
        return Ok(done.answer());
    }
    if crate::txn::sent_together() && by_itself(app, sql).await? {
        crate::txn::apart(app).await?;
    }
    let shows = who.scope.shows_code(); // (a failed transaction's words, as its caller is told them)
    guarded(app, by.as_ref(), shows, sent, Box::pin(one_or_locked(app, sql, who, job))).await // (on the heap: procedures call procedures deep)
}

/// Does `sql`, sent with other statements and no BEGIN, commit as it goes, or not run in a transaction at all, whatever it writes
/// (`txn::apart`, ADR-087)? What runs code (a CALL, a DO, a script's block), a statement taken one part at a time (`steps`),
/// CHECKPOINT, VACUUM, DISCARD ALL, INSTALL and LOAD, and an installed extension's. A write is asked as it is written
/// (`write::together`), a prepared one as the statement it is.
async fn by_itself(app: &App, sql: &str) -> Result<bool> {
    let ran = crate::set::executed(sql);
    let sql = ran.as_deref().unwrap_or(sql);
    if crate::cursors::of(sql).is_some() {
        return Ok(false); // (DECLARE reads as a script does)
    }
    let mut words = crate::text::first_word(sql).split(|c: char| !c.is_ascii_alphabetic()).filter(|w| !w.is_empty()).map(str::to_lowercase);
    let alone = match words.next().as_deref() {
        Some("vacuum") => true,
        Some("discard") => words.next().as_deref() == Some("all"),
        _ => false,
    };
    Ok(alone || runs_procedure(sql) || several(sql) || crate::write::checkpoint(sql) || crate::extension::is(sql) || crate::statements::claimed(&app.lake, sql).await?)
}

/// `f`, a statement `sql`, as a session's transaction takes one, audited as `sql` (`audit::statement`; the gate runs
/// inside it, so a refusal there is audited and fails the transaction too: a write in a READ ONLY one (25006) leaves it
/// failed, and the next statement gets 25P02). A failed transaction takes nothing but its end, READ COMMITTED reads the
/// newest commit, and the transaction stays busy while `f` runs (`txn::next`); a write that outlives the transaction it
/// began in, or that began in none and finds one begun since, is refused (25000, `txn::began`); an error fails the
/// transaction it ran in (`txn::failed`, told as `shows` says). Every statement `one` runs, and a read `statement::run` runs
/// in a transaction.
pub(crate) async fn guarded<T>(app: &App, by: Option<&crate::auth::Principal>, shows: bool, sql: &str, f: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    let mut began = None;
    let out = crate::audit::statement(app, by, sql, async {
        let busy = crate::txn::next(app, sql).await?; // (the guard keeps the transaction busy while this runs, and fails it if this never ends)
        began = busy.id();
        let out = crate::txn::began(began.clone(), f).await;
        busy.done();
        out
    })
    .await;
    if let Err(e) = &out {
        // (in a transaction: it fails with the statement; not another one, begun since, that refused it for being none of its own)
        if crate::codes::of(e) != "25000" || crate::txn::id() == began {
            crate::txn::failed(&crate::codes::told(e, shows));
        }
    }
    out
}

/// One statement's outcome, a locking read (`txn::locked_read`) first: its rows, locked.
async fn one_or_locked(app: &App, sql: &str, who: Who, job: Option<String>) -> Result<Answer> {
    match crate::txn::locked_read(app, sql, &who).await? {
        Some(rows) => Ok(Answer::rows(crate::app::cut(rows, who.scope.max_rows())?.0)), // (SELECT … FOR UPDATE: a door's answer, cut as a query's is)
        None => one_of(app, sql, who, job, true).await,
    }
}

/// A statement that runs code (a CALL, a script's block, START CALL, EXECUTE TASK) is a CALL to its caller, whatever its
/// body's last statement was.
pub(crate) fn called(answer: Answer) -> Answer { answer.kinded(crate::answer::Kind::new("CALL"), None) }

/// One statement's outcome. `door`: its answer is the one its door is sent, which `MAX_ROWS` cuts (`app::cut`), a query's
/// as a RETURNING's or a writing WITH's; a writing WITH's own parts (`with_writes::steps`) are read whole, as the parts after
/// them read their rows.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn one_of<'a>(app: &'a App, sql: &'a str, who: Who, job: Option<String>, door: bool) -> futures::future::BoxFuture<'a, Result<Answer>> {
    Box::pin(one_of_body(app, sql, who, job, door))
}

/// `one_of`'s body, as its box polls it.
async fn one_of_body(app: &App, sql: &str, who: Who, job: Option<String>, door: bool) -> Result<Answer> {
    if let Some(cmd) = crate::cursors::of(sql) {
        // DECLARE, FETCH, MOVE, CLOSE: the session's cursors (cursors.rs). Before the script's check: DECLARE reads as one.
        return Ok(match crate::cursors::run(app, cmd?, who.role, &who.scope).await? {
            crate::cursors::Answer::Rows(batches) => Answer::rows(batches).kinded(crate::answer::Kind::new("FETCH"), None),
            crate::cursors::Answer::Done(kind, rows) => Answer::done(j!({"command": kind.tag(rows)})).kinded(kind, rows),
        });
    }
    if crate::script::is(sql) {
        return Ok(called(Box::pin(crate::script::run(app, sql, &HashMap::new(), who, job)).await?)); // (a block, a branch, a loop, PRINT…: ADR-045)
    }
    if let Some(c) = crate::vars::change(sql) {
        let kind = c.kind();
        return Box::pin(crate::vars::apply(app, c, &who.scope)).await.map(|a| a.kinded(kind, None)); // (DECLARE $day …, $day = …: the scope's variable)
    }
    if crate::write::checkpoint(sql) {
        crate::rights::may(&who.asker(), crate::rights::Action::Write, crate::rights::Object::Lake)?;
        return Ok(Answer::done(app.checkpoint().await?).kinded(crate::answer::Kind::new("CHECKPOINT"), None));
    }
    if let Some((name, args)) = call_of(sql) {
        let answer = if let Some(p) = own_procedure(&name) {
            (p.call)(app, &name, &args, who, job, None).await // (Pondra's own: a file of the lake's, ADR-033; a project, ADR-047 §4; a Git folder, ADR-060 §8)
        } else {
            let (local, r, row) = Box::pin(prepared(app, &name, &args, who.clone())).await?;
            Box::pin(run(app, local, r, row, who, job, None)).await
        };
        return Ok(called(answer?));
    }
    if let Some((name, args, column)) = start_of(sql) {
        return Ok(called(start(app, &name, &args, &column, who, job).await?));
    }
    if let Some((language, body)) = do_of(sql) {
        if language == "plpgsql" && crate::links::rails_asks(&body) {
            Box::pin(crate::links::now(&app.lake, &|_, _| true, false)).await?;
            return Ok(Answer::done(j!({"command": "DO"})).kinded(crate::answer::Kind::new("DO"), None));
        }
        // A procedure made, called once and forgotten, as its caller: an admin's, as making one is.
        crate::rights::may(&who.asker(), crate::rights::Action::RunCode, crate::rights::Object::Lake)?; // (as making a procedure is)
        let r = match language.as_str() {
            "python" => Routine { object_id: Default::default(), kind: Kind::Procedure, params: vec![], language, body, returns: None, with: Options::default() },
            "sql" => Routine { object_id: Default::default(), kind: Kind::Procedure, params: vec![], language, body, returns: None, with: Options::default() },
            l => bail!(crate::codes::coded("0A000", format!("DO LANGUAGE {l}: write a code block in LANGUAGE python (a console's Python cell) or LANGUAGE sql"))),
        };
        let none = RecordBatch::try_new_with_options(Arc::new(datafusion::arrow::datatypes::Schema::empty()), vec![], &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)))?;
        return Ok(Box::pin(run(app, "do".into(), r, none, who, job, None)).await?.kinded(crate::answer::Kind::new("DO"), None));
    }
    if let Some((name, args)) = crate::runs::execute_of(sql) {
        return Ok(called(Box::pin(crate::runs::execute(app, name, args, who)).await?)); // (EXECUTE TASK: a tick now, ADR-045)
    }
    if let Some(name) = crate::rerun::refresh_of(sql) {
        return Ok(Box::pin(crate::rerun::refresh(app, &name?, who)).await?.kinded(crate::answer::Kind::new("REFRESH MATERIALIZED VIEW"), None)); // (REFRESH MATERIALIZED VIEW: a run now, M17)
    }
    if crate::set::is(sql) {
        // SET, RESET, PREPARE, EXECUTE, DEALLOCATE: the session's (round 31)
        return match Box::pin(crate::set::statement(&app.lake, sql, &who.scope)).await? {
            crate::set::Done::Said(kind) => Ok(Answer::done(j!({"command": kind.words()})).kinded(kind, None)),
            crate::set::Done::Lock { tables, nowait } => {
                Box::pin(crate::txn::lock_tables(app, &tables, nowait)).await?;
                Ok(Answer::done(j!({"command": "LOCK TABLE"})).kinded(crate::answer::Kind::new("LOCK TABLE"), None))
            }
            crate::set::Done::Triggers { table, off } => {
                Box::pin(crate::txn::triggers_set(app, &table, off)).await?;
                Ok(Answer::done(j!({"command": "ALTER TABLE"})).kinded(crate::answer::Kind::new("ALTER TABLE"), None))
            }
            crate::set::Done::Constraints { names, deferred } => {
                Box::pin(crate::txn::constraints_set(app, &names, deferred, &who.scope)).await?;
                Ok(Answer::done(j!({"command": "SET CONSTRAINTS"})).kinded(crate::answer::Kind::new("SET CONSTRAINTS"), None))
            }
            crate::set::Done::Run(sql) => {
                let sql = expand_prepared(&app.lake, &sql, &who.scope).await?; // (as if sent: a `pondra.diff_steps` call its PREPARE left is answered in this statement, `diff::rewrite`)
                // (the statement it runs meets the transaction's gate as one sent does, which saw only the EXECUTE: READ
                // COMMITTED's newest commit, and a write word refused under READ ONLY or `default_transaction_read_only`, 25006,
                // as the Postgres door's chain gated it; and a prepared locking read locks, `one_or_locked`: DataFusion's plan
                // ignores FOR UPDATE)
                if who.scope.reads_only_door() && crate::statement::is_write(&sql) {
                    // (such a door asked `is_write` of the EXECUTE, which names no write)
                    return Err(crate::statement::refused(&sql).unwrap_or_else(|| crate::codes::coded("25006", "this runs a prepared statement that changes data or a transaction, and it was sent as a query, which only reads: send it as a write")));
                }
                crate::txn::gate(&app.lake, &sql)?;
                crate::pg_catalog::speaking_prepared(Box::pin(one_or_locked(app, &sql, who, job))).await
            }
        };
    }
    if takes_apart(sql) {
        // (its first word first: any other statement builds no `steps` future and clones no `Who` here, S3)
        if let Some((tag, name)) = altered_if_there(sql) {
            if Box::pin(skipped(app, &name, &who)).await? {
                return Ok(Answer::done(j!({"table": name, "exists": false})).kinded(crate::answer::Kind::new(tag), None));
            }
        }
        // (sent again when all its steps had run: what reads the table of its name now was made since, and stays)
        if let Some(j) = job.as_deref().filter(|_| several(sql)) {
            if crate::txn::committed(&app.lake, j, "").await? || (schema_cascade(sql) && crate::write::schema_dropped(&app.lake, j).await?) {
                return Ok(Answer::done(j!({"duplicate": true})));
            }
        }
        if let Some(steps) = Box::pin(steps(app, sql, who.clone(), job.as_deref())).await? {
            return Box::pin(run_steps(app, steps, who, job)).await; // (several statements: an ALTER's actions, a DROP's views)
        }
    }
    if let Some(w) = crate::with_writes::of(sql) {
        let w = w?;
        let kind = w.kind();
        let cap = who.scope.max_rows().filter(|_| door);
        let answer = Box::pin(crate::with_writes::run(app, &w, who, job)).await?.kinded(kind, None); // (a WITH that writes: its writes in one transaction, then its answer)
        if cap.is_none() {
            return Ok(answer);
        }
        let mut whole = answer.whole().await?; // (`MAX_ROWS`: cut as a query's answer is; its writes ran whole)
        whole.rows = crate::app::cut(std::mem::take(&mut whole.rows), cap)?.0;
        return Ok(whole.answer());
    }
    if let Some(r) = crate::returning::of(sql) {
        let kind = r.kind();
        let cap = who.scope.max_rows();
        let rows = match r.joined(app, &who.scope).await? {
            Some(joined) => Box::pin(joined.run(app, who, job)).await?, // (UPDATE … FROM … RETURNING, with a column of the other table)
            None => Box::pin(crate::returning::run(app, &r, who.files, &who.asker(), job)).await?, // (INSERT … RETURNING: the rows it wrote)
        };
        let wrote = rows.num_rows() as u64; // (its tag's count, whatever `MAX_ROWS` sends: `pg::counted`)
        let (rows, _) = crate::app::cut(vec![rows], cap.filter(|_| door))?; // (`MAX_ROWS`: as a query's answer; the write ran whole)
        return Ok(Answer::rows(rows).kinded(kind, Some(wrote)));
    }
    if let Some(stmt) = crate::write::parse(sql) {
        return wrote(app, sql, stmt, &who, job).await;
    }
    if let Some(answer) = Box::pin(crate::statements::installed(app, sql, &who, job.clone())).await? {
        return Ok(answer); // (a statement a lake's installed extension adds, none of the core's: step 15-5)
    }
    if let Some(l) = Box::pin(crate::statement::lookup(&app.lake, sql, &HashMap::new(), &who.scope)).await? {
        if let Some(row) = l.rows(&app.lake).await? {
            return Ok(Answer::rows(vec![row])); // (a key lookup: phase 0, no planning)
        }
    }
    // (the statement's own answer, as a script, a transaction or a CALL gives it to its door: what `MAX_ROWS` cuts,
    // `app::answering`. A FOR loop's query, a variable's and a writing WITH's reads never come here, and run whole)
    let answer = crate::app::answering(crate::headings::written(sql), async {
        match who.files {
            true => app.query_as(&crate::sys::planned(sql)?, None, Some("0"), true, &who.scope).await, // (a file here: this node only)
            false => app.query(sql, None, &who.scope).await,
        }
    });
    Ok(Answer::rows(answer.await?))
}

/// A statement Postgres does in one go that is taken one part at a time, each part a statement of its
/// own, with its notice: `ALTER TABLE t a1, a2` and `DROP TABLE t CASCADE` (the views that read it, deepest
/// first, then it). The parts run as one where they can (`run_steps`). None: `sql` is neither.
async fn steps(app: &App, sql: &str, who: Who, job: Option<&str>) -> Result<Option<Vec<(String, Option<String>)>>> {
    let parts = match verb(sql) {
        v if v.eq_ignore_ascii_case("alter") => unrested(&app.lake, sql, alter_steps(sql)).await?,
        // (a DROP SCHEMA … CASCADE with nothing outside to drop is one step, its own DROP: that one goes to `write::parse`, not here again)
        v if v.eq_ignore_ascii_case("drop") => {
            // (sent again when some of its steps had run: what it names and isn't there went then)
            let again = match job {
                Some(j) => crate::write::ran_apart(&app.lake, j).await?,
                None => false,
            };
            cascade_steps(&app.lake, sql, again).await?.filter(|p| p.len() > 1 || !schema_cascade(sql))
        }
        _ => None,
    };
    let Some(parts) = parts else { return Ok(None) };
    for (part, _) in &parts {
        let stmt = one_part(part)?;
        crate::rights::may_write(&who.asker(), &stmt)?;
        if let Some(f) = who.scope.fence() {
            crate::protect::outside(&app.lake, &stmt, f).await?;
        }
        if let Stmt::Ddl(ds) = &stmt {
            for d in ds {
                crate::protect::check_ddl(&app.lake, d).await?;
            }
        }
    }
    Ok(Some(parts))
}

/// The relation an `ALTER TABLE | [MATERIALIZED] VIEW IF EXISTS t …` changes, with the statement's command tag. None: another
/// statement, or one that doesn't read, whose own path says why.
fn altered_if_there(sql: &str) -> Option<(&'static str, String)> {
    if !crate::text::first_words(sql, 4).iter().skip(2).any(|w| w == "IF") {
        return None;
    }
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql).ok()?;
    let kinds: [(&'static str, &[Keyword]); 3] = [("ALTER TABLE", &[Keyword::ALTER, Keyword::TABLE]), ("ALTER VIEW", &[Keyword::ALTER, Keyword::VIEW]), ("ALTER MATERIALIZED VIEW", &[Keyword::ALTER, Keyword::MATERIALIZED, Keyword::VIEW])];
    let (tag, _) = kinds.into_iter().find(|(_, words)| p.parse_keywords(words))?;
    if !p.parse_keywords(&[Keyword::IF, Keyword::EXISTS]) {
        return None;
    }
    let _ = p.parse_keyword(Keyword::ONLY);
    let name = object(&p.parse_object_name(false).ok()?);
    let reads = || !crate::parsed::refuses(sql) || crate::write::parse(sql).is_some_and(|s| !matches!(s, Stmt::Invalid(_) | Stmt::Refused(..)));
    reads().then_some((tag, name))
}

/// Is no relation called `name`, which an ALTER … IF EXISTS names? Then its notice is told, and none of the statement's actions is
/// looked at, whatever they are, as in Postgres: a script written for two states of a schema goes on. The right to change it is
/// asked first, so who hasn't it is refused alike, there or not. A node that follows its leader looks again once it has seen
/// what the leader committed: the table may have been made a moment ago.
async fn skipped(app: &App, name: &str, who: &Who) -> Result<bool> {
    if crate::write::relation_there(&app.lake, name).await? {
        return Ok(false);
    }
    crate::rights::may(&who.asker(), crate::rights::Action::Define, crate::rights::Object::Table(name))?;
    crate::write::seen_here(app).await;
    if crate::write::relation_there(&app.lake, name).await? {
        return Ok(false);
    }
    let short = name.rsplit('.').next().unwrap_or(name);
    heard(crate::answer::Notice::notice(format!("relation \"{short}\" does not exist, skipping")));
    Ok(true)
}

/// The change that `sql`, a definition sent with `params`, makes: read as one a script sends is (`prepare`).
pub(crate) async fn defined(lake: &Lake, sql: &str, params: &HashMap<String, Value>, scope: &Scope) -> Result<Ddl> {
    match one_part(&prepare(lake, sql, params, &HashMap::new(), scope).await?)? {
        Stmt::Ddl(mut ds) if ds.len() == 1 => Ok(ds.remove(0)),
        _ => bail!(crate::codes::coded("42601", format!("{sql}: not one definition"))),
    }
}

/// One part of a statement taken apart (`steps`, `explained_drop`) as the statement it is: `write::parse`'s answer, with
/// the code a refusal or a bad statement carries.
fn one_part(part: &str) -> Result<Stmt> {
    match crate::write::parse(part) {
        Some(Stmt::Invalid(why)) => Err(crate::write::unread(&why)),
        Some(Stmt::Refused(code, why)) => Err(crate::codes::coded(code, why)),
        Some(stmt) => Ok(stmt),
        None => bail!(crate::codes::coded("42601", format!("{part}: not taken as one statement: write it alone"))),
    }
}

/// The statement's first word, past leading comments (`text::first_word` gives the rest of the text).
fn verb(sql: &str) -> &str {
    crate::text::first_word(sql).split_whitespace().next().unwrap_or_default()
}

/// Might `steps` take `sql` apart: an ALTER or a DROP, by its first word (`several`, `one_of`)? Nothing allocated, so
/// any other statement pays nothing more.
fn takes_apart(sql: &str) -> bool {
    let v = verb(sql);
    v.eq_ignore_ascii_case("alter") || v.eq_ignore_ascii_case("drop")
}

/// Whether `steps` takes `sql` apart (an ALTER TABLE with several actions, a DROP with CASCADE), or it is an ALTER TABLE IF EXISTS,
/// whose table may not be there (`skipped`). The fast path of `statement::run` (a statement `write::parse` doesn't know, sent
/// to the query path) leaves these to `one_of`; the first word is looked at first, so other statements pay nothing.
pub fn several(sql: &str) -> bool {
    if !takes_apart(sql) {
        return false;
    }
    match crate::parsed::once(sql).as_deref() {
        Ok([Statement::AlterTable(a)]) => a.operations.len() > 1 || a.if_exists || a.operations.iter().any(adds_reference),
        Ok([Statement::Drop { cascade, .. }]) => *cascade,
        Ok([Statement::DropFunction(f)]) => f.drop_behavior == Some(ast::DropBehavior::Cascade),
        Ok([Statement::DropProcedure { drop_behavior, .. }]) => *drop_behavior == Some(ast::DropBehavior::Cascade),
        _ => false,
    }
}

/// `ADD [COLUMN] c … REFERENCES p`: the column names a key the statement also makes (`split_reference`).
fn adds_reference(op: &ast::AlterTableOperation) -> bool {
    matches!(op, ast::AlterTableOperation::AddColumn { if_not_exists: false, column_def, .. }
        if column_def.options.iter().any(|o| matches!(o.option, ast::ColumnOption::ForeignKey(_))))
}

/// `ADD c … REFERENCES p` as two operations: the column without its key, then the key on that column, named by the column's own
/// `CONSTRAINT n` (Postgres reads a column's REFERENCES as a table constraint on that one column). Two steps that `kept_whole`
/// makes one commit, so a refused key leaves no column. Any other operation is itself, and so is `IF NOT EXISTS`.
fn split_reference(op: ast::AlterTableOperation) -> Vec<ast::AlterTableOperation> {
    if !adds_reference(&op) {
        return vec![op];
    }
    let ast::AlterTableOperation::AddColumn { column_def, .. } = &op else { return vec![op] };
    let Some(at) = column_def.options.iter().position(|o| matches!(o.option, ast::ColumnOption::ForeignKey(_))) else { return vec![op] };
    let ast::ColumnOption::ForeignKey(f) = column_def.options[at].option.clone() else { return vec![op] };
    let name = f.name.clone().or(column_def.options[at].name.clone());
    let key = ast::ForeignKeyConstraint { name, columns: vec![column_def.name.clone()], ..f };
    let mut column = op.clone();
    if let ast::AlterTableOperation::AddColumn { column_def, .. } = &mut column {
        column_def.options.remove(at);
    }
    vec![column, ast::AlterTableOperation::AddConstraint { constraint: ast::TableConstraint::ForeignKey(key), not_valid: false }]
}

/// `ALTER TABLE t a1, a2, …` as one statement per action, when there is more than one (or one that adds a column's reference).
fn alter_steps(sql: &str) -> Option<Vec<(String, Option<String>)>> {
    let Ok(mut stmts) = crate::parsed::once(sql) else { return None };
    let [Statement::AlterTable(a)] = &mut stmts[..] else { return None };
    if a.operations.len() < 2 && !a.operations.iter().any(adds_reference) {
        return None;
    }
    let mut steps: Vec<Vec<ast::AlterTableOperation>> = vec![];
    for op in std::mem::take(&mut a.operations).into_iter().flat_map(split_reference) {
        // (`DROP CONSTRAINT t_pkey, ADD PRIMARY KEY (…)`: one step, whose copy of the rows makes both)
        match (&op, steps.last_mut()) {
            (ast::AlterTableOperation::AddConstraint { constraint: ast::TableConstraint::PrimaryKey(p), .. }, Some(last)) if crate::write::key_added(last, p).is_some() => last.push(op),
            _ => steps.push(vec![op]),
        }
    }
    if steps.len() < 2 {
        return None;
    }
    Some(steps.into_iter().map(|operations| {
        let one = ast::AlterTable { operations, ..a.clone() };
        (crate::text::sql(&Statement::AlterTable(one)), None) // (`sql`: a default of `- -3` would otherwise read back as a comment)
    }).collect())
}

/// `DROP CONSTRAINT k CASCADE` among the actions of an ALTER TABLE (`steps`, one each; None: `sql` is one action): the FOREIGN KEYs that
/// rest on `k` go before it, each by its own table's ALTER, as a DROP TABLE … CASCADE drops those that name the table.
async fn unrested(lake: &Lake, sql: &str, steps: Option<Vec<(String, Option<String>)>>) -> Result<Option<Vec<(String, Option<String>)>>> {
    if !crate::text::contains_ci(sql, "cascade") {
        return Ok(steps);
    }
    let mut out = vec![];
    for (step, notice) in steps.unwrap_or_else(|| vec![(sql.to_string(), None)]) {
        let mut stmts = crate::parsed::once(&step).unwrap_or_default();
        let [Statement::AlterTable(a)] = &mut stmts[..] else {
            out.push((step, notice));
            continue;
        };
        let table = crate::ddl::local(lake, &object(&a.name)); // (None: another lake's, whose own path takes it)
        let again = matches!(&a.operations[..], [gone @ .., ast::AlterTableOperation::AddConstraint { constraint: ast::TableConstraint::PrimaryKey(p), .. }] if crate::write::key_added(gone, p).is_some());
        for op in &mut a.operations {
            let ast::AlterTableOperation::DropConstraint { name, drop_behavior: behavior @ Some(ast::DropBehavior::Cascade), .. } = op else { continue };
            let Some(table) = &table else { continue };
            let Some(m) = crate::links::entry(lake, table).await? else { continue };
            // (the table made again without it: they go in the commit that puts it there, `replace::Rewrite::cascade`)
            if crate::constraints::is_key(table, &m, &crate::text::ident(name)) || again {
                continue;
            }
            let gone = crate::txn::unlinked(table);
            let mut keys = crate::links::rest_on(lake, table, &m, &crate::text::ident(name)).await?;
            keys.retain(|k| !gone.contains(k));
            views_reading(lake, table, keys, "reads", 0, &mut out).await?;
            *behavior = None;
        }
        out.push((crate::text::sql(&stmts[0]), notice));
    }
    Ok((out.len() > 1).then_some(out))
}

/// `DROP TABLE t CASCADE` / `DROP VIEW v CASCADE` / `DROP MATERIALIZED VIEW m CASCADE` / `DROP FUNCTION f CASCADE` (and
/// PROCEDURE), of one or several: the views that read or call what it drops, each after the views that read them (Postgres's
/// order), then what it names, or what is left of it where the statement is sent `again`. A task that reads or calls it can't be
/// dropped by this statement, and says so before anything runs.
async fn cascade_steps(lake: &Lake, sql: &str, again: bool) -> Result<Option<Vec<(String, Option<String>)>>> {
    let Ok(stmts) = crate::parsed::once(sql) else { return Ok(None) };
    if let [Statement::Drop { object_type: ast::ObjectType::Schema, if_exists, names, cascade: true, .. }] = &stmts[..] {
        let [name] = &names[..] else { return Ok(None) };
        return schema_steps(lake, name, *if_exists || again).await;
    }
    // (the objects as the statement names them, `IF EXISTS`, the DROP it ends with, and whether it is of functions: their callers, not
    // their readers)
    let (names, if_exists, drop, function): (Vec<&ast::ObjectName>, _, _, _) = match &stmts[..] {
        [Statement::Drop { object_type, if_exists, names, cascade: true, .. }] => {
            let kind = match object_type {
                ast::ObjectType::Table => "TABLE",
                ast::ObjectType::View => "VIEW",
                ast::ObjectType::MaterializedView => "MATERIALIZED VIEW",
                _ => return Ok(None),
            };
            (names.iter().collect(), *if_exists, format!("DROP {kind}"), false)
        }
        [Statement::DropFunction(ast::DropFunction { if_exists, func_desc, drop_behavior: Some(ast::DropBehavior::Cascade) })] => {
            (func_desc.iter().map(|d| &d.name).collect(), *if_exists, "DROP FUNCTION".to_string(), true)
        }
        [Statement::DropProcedure { if_exists, proc_desc, drop_behavior: Some(ast::DropBehavior::Cascade) }] => {
            (proc_desc.iter().map(|d| &d.name).collect(), *if_exists, "DROP FUNCTION".to_string(), true) // (DROP FUNCTION drops a procedure too)
        }
        _ => return Ok(None),
    };
    let mut out: Vec<(String, Option<String>)> = vec![];
    let mut named = vec![]; // (each as `views_reading` would drop it, and as the statement names it)
    for name in names {
        let Some(local) = crate::ddl::local(lake, &crate::text::object(name)) else { return Ok(None) }; // (another lake's: its own path)
        let readers = match function {
            true => crate::ddl::callers(lake, &local).await?,
            false => {
                // (a key this transaction took off is in the catalog still, and so is one of a table it dropped: the CASCADE must
                // not drop either a second time, 42704 and 42P01)
                let gone = crate::txn::unlinked(&local);
                let dropped = |r: &str| crate::ddl::link_of(r).is_some_and(|(_, child)| matches!(crate::txn::own_in(lake, child), Some(None)));
                let mut readers = crate::ddl::refusing_readers(lake, &local).await?;
                readers.retain(|r| !gone.contains(r) && !dropped(r));
                readers.extend(crate::txn::links_to(&local).iter().map(|(child, link)| crate::ddl::link_label(link, child)).filter(|r| !gone.contains(r))); // (its transaction's own, which the catalog hasn't)
                readers
            }
        };
        views_reading(lake, &local, readers, if function { "calls" } else { "reads" }, 0, &mut out).await?;
        named.push((format!("{drop} {}", crate::write::sql_name(&local)), name.to_string()));
    }
    // (a view the statement names that reads another it names goes before it, with the readers, and isn't told of as one of them)
    for (_, notice) in out.iter_mut().filter(|(s, _)| named.iter().any(|(n, _)| n == s)) {
        *notice = None;
    }
    let last: Vec<String> = named.into_iter().filter(|(n, _)| !out.iter().any(|(s, _)| s == n)).map(|(_, name)| name).collect();
    if !last.is_empty() {
        let ifx = if if_exists || again { "IF EXISTS " } else { "" };
        out.push((format!("{drop} {ifx}{}", last.join(", ")), None));
    }
    Ok(Some(out))
}

/// `DROP SCHEMA s CASCADE` (M13b): the views and materialized views outside `s` that read its objects (`ddl::read_from_outside`),
/// deepest first (`views_reading`), then the schema's own DROP, which takes its objects with no refusal. A reader that isn't a
/// view (a streaming task) refuses it before anything runs. `public` isn't taken apart: its own DROP refuses it.
async fn schema_steps(lake: &Lake, name: &ast::ObjectName, if_exists: bool) -> Result<Option<Vec<(String, Option<String>)>>> {
    let s = crate::text::object(name);
    if s == crate::text::PUBLIC {
        return Ok(None);
    }
    let readers = crate::ddl::read_from_outside(lake, &s).await?;
    let mut out = vec![];
    views_reading(lake, &s, readers, "reads", 0, &mut out).await?;
    let ifx = if if_exists { "IF EXISTS " } else { "" };
    out.push((format!("DROP SCHEMA {ifx}{name} CASCADE"), None)); // (CASCADE stays: the plan ends in this statement, `steps`)
    Ok(Some(out))
}

/// Whether `sql` is a DROP SCHEMA … CASCADE, the statement `schema_steps` ends its plan with (`steps`).
fn schema_cascade(sql: &str) -> bool {
    matches!(crate::parsed::once(sql).as_deref(), Ok([Statement::Drop { object_type: ast::ObjectType::Schema, cascade: true, .. }]))
}

/// `EXPLAIN DROP … CASCADE` (M13b): the drops it would make, in their order (`cascade_steps`: the readers, deepest first,
/// then the object), as EXPLAIN's two columns, `plan_type` "drop" and `plan` the statement (`explain_view::said`). It
/// drops nothing. None for any other text (EXPLAIN ANALYZE DROP too: it would run it).
pub async fn explained_drop(lake: &Lake, sql: &str, scope: &Scope) -> Result<Option<String>> {
    if !crate::explain::asked(sql) {
        return Ok(None);
    }
    let rest = crate::text::first_word(&crate::text::first_word(sql)[7..]).trim_end().trim_end_matches(';').trim_end(); // (past EXPLAIN)
    if !(verb(rest).eq_ignore_ascii_case("drop") && several(rest)) {
        return Ok(None);
    }
    let Some(parts) = cascade_steps(lake, rest, false).await? else {
        return Err(crate::codes::coded("0A000", "EXPLAIN DROP … CASCADE takes tables, views, materialized views, functions or one schema of this lake"));
    };
    let (mut rows, mut object, mut hidden) = (vec![], String::new(), false);
    for (part, _) in &parts {
        if let Stmt::Ddl(ds) = one_part(part)? {
            for d in &ds {
                let (name, seen) = match d {
                    Ddl::DropTable { name, .. } | Ddl::DropView { name, .. } | Ddl::Constraint { table: name, .. } => (name, match crate::ddl::local(lake, name) {
                        Some(local) => scope.sees(crate::rights::Object::Table(&local)), // (each view's name, and the object's)
                        None => scope.sees_named(name),
                    }),
                    Ddl::DropRoutine { name, .. } => (name, true), // (a function's is seen by anyone, as `depends_seen` says)
                    _ => continue,
                };
                hidden |= !seen;
                object = name.clone(); // (what the statement names is the last part)
            }
        }
        rows.push(("drop".to_string(), part.clone()));
    }
    if hidden {
        return Err(crate::codes::coded("42501", format!("{object}: EXPLAIN DROP lists objects this role can't see")));
    }
    Ok(Some(crate::explain_view::said(&rows)))
}

/// The views that read or call `name` (`readers`: its labels, as `refusing_readers` or `callers` gives them), deepest first
/// (each one's readers before it), with the notice a drop of each gives: `drop cascades to view v1`. `how` they use it: reads or calls.
async fn views_reading(lake: &Lake, name: &str, readers: Vec<String>, how: &str, depth: usize, out: &mut Vec<(String, Option<String>)>) -> Result<()> {
    ensure!(depth < 16, crate::codes::coded("54001", format!("{name}: views that read views that read it, 16 deep: drop them by hand")));
    for r in readers {
        if let Some((constraint, child)) = crate::ddl::link_of(&r) {
            // (a link: its child keeps its rows and loses the constraint, once; nothing below it)
            let drop = format!("ALTER TABLE {} DROP CONSTRAINT {}", crate::write::sql_name(child), crate::objects::ident(constraint));
            if !out.iter().any(|(s, _)| *s == drop) {
                out.push((drop, Some(format!("drop cascades to constraint {constraint} on table {child}"))));
            }
            continue;
        }
        if crate::ddl::file_label(&r) {
            // (a workspace file that lists `name` upstream: its upstream is its text, changed by saving it, `file_uses.rs`)
            return Err(crate::codes::coded("2BP01", format!("{name} is listed in the upstream of {r}, which DROP … CASCADE never drops: take {name} out of its upstream (its front matter) first")));
        }
        let Some((kind, view)) = crate::ddl::view_label(&r) else { return Err(crate::codes::coded("2BP01", format!("{r} {how} {name}: DROP … CASCADE drops views only: drop it first"))) };
        let drop = format!("DROP {kind} {}", crate::write::sql_name(view)); // (quoted as stored: a view named "V" stays V)
        if out.iter().any(|(s, _)| *s == drop) {
            continue; // (read by two views: dropped once)
        }
        let below = crate::ddl::refusing_readers(lake, view).await?;
        Box::pin(views_reading(lake, view, below, "reads", depth + 1, out)).await?; // (a view of a view: the future recurses)
        out.push((drop, Some(format!("drop cascades to {} {view}", kind.to_lowercase()))));
    }
    Ok(())
}

/// Runs the steps as one, all of them or none (`txn::kept_whole`). Where one of them can't be kept until a COMMIT (ADD PRIMARY
/// KEY, a view's DROP), one after another, each with its own job part (`part_of`), and the job's own mark once all have
/// run. Each has its notice. A key refused so takes the column added for it along (`added_for`).
async fn run_steps(app: &App, steps: Vec<(String, Option<String>)>, who: Who, job: Option<String>) -> Result<Answer> {
    let mut last = None;
    let all = || async {
        let mut last = None;
        for (step, _) in &steps {
            last = Some(one_of(app, step, who.clone(), None, true).await?);
        }
        last.context("no statement to run")
    };
    let done = match steps.len() {
        1 => None,
        _ => Box::pin(crate::txn::kept_whole(app, job.clone(), all)).await?,
    };
    if let Some(done) = done {
        steps.iter().filter_map(|(_, n)| n.as_deref()).for_each(|n| heard(crate::answer::Notice::notice(n)));
        return Ok(done.unwrap_or_else(|| Answer::done(j!({"duplicate": true}))));
    }
    for (i, (step, notice)) in steps.iter().enumerate() {
        if let Some(n) = notice {
            heard(crate::answer::Notice::notice(n.as_str()));
        }
        last = match one_of(app, step, who.clone(), job.as_ref().map(|j| part_of(j, steps.len() - 1 - i)), true).await {
            Ok(out) => Some(out),
            Err(e) => {
                if let Some(undo) = i.checked_sub(1).and_then(|before| added_for(&steps[before].0, step)) {
                    let _ = one_of(app, &undo, who.clone(), None, true).await; // (what is said is why the key was refused)
                }
                return Err(e);
            }
        };
    }
    if let Some(j) = &job {
        crate::txn::mark_done(app, j).await?;
    }
    last.context("no statement to run")
}

/// The DROP of the column that `add` added, where `key` is the FOREIGN KEY on that column alone: `ADD c … DEFAULT 9 REFERENCES p` of a
/// table with rows writes them again at once, so its key, refused for them, finds the column there, and Postgres leaves none.
fn added_for(add: &str, key: &str) -> Option<String> {
    let op = |sql: &str| match crate::parsed::once(sql).ok()?.pop()? {
        Statement::AlterTable(mut a) if a.operations.len() == 1 => a.operations.pop().map(|op| (a, op)),
        _ => None,
    };
    let ast::AlterTableOperation::AddConstraint { constraint: ast::TableConstraint::ForeignKey(f), .. } = op(key)?.1 else { return None };
    let (mut a, added) = op(add)?;
    let ast::AlterTableOperation::AddColumn { if_not_exists: false, column_def: c, .. } = added else { return None };
    if f.columns != [c.name.clone()] {
        return None;
    }
    let gone = ast::AlterTableOperation::DropColumn { has_column_keyword: true, column_names: vec![c.name], if_exists: true, drop_behavior: None };
    a.operations = vec![gone];
    Some(crate::text::sql(&Statement::AlterTable(a)))
}

/// The job of a step that `after` others follow (`run_steps`). Counted from the last, which is always the DROP the statement
/// says: how many readers go before it is another number when the statement is sent again.
fn part_of(job: &str, after: usize) -> String { format!("{job}:-{after}") }

/// A script's statements, each in turn; the last one's outcome. With a `job`, each gets its own
/// (`{job}:{i}`): the script run again with the same job applies each write once.
/// `params` are the values it was given (`vars.rs`): `$name` is one until something sets it, and a
/// `DECLARE` takes one in place of its default.
pub async fn script(app: &App, sql: &str, params: &HashMap<String, Value>, views: &HashMap<String, String>, who: Who, job: Option<String>) -> Result<Answer> {
    crate::dialect_stmts::refused(sql)?; // (another database's statement anywhere in it: refused by name before any of it runs, at every door that runs a script, `dialect_stmts.rs`)
    let go = script_of(app, sql, views, who, job);
    match crate::vars::in_run() && params.is_empty() {
        true => go.await, // (a file run's cell, a lent connection's request: the run's values)
        false => crate::vars::run(params.clone(), go).await, // (with no session, a DECLARE says it needs one)
    }
}

async fn script_of(app: &App, sql: &str, views: &HashMap<String, String>, who: Who, job: Option<String>) -> Result<Answer> {
    crate::script::run(app, sql, views, who, job).await // (each statement prepared and run by `one`, blocks as they say)
}

/// `CALL name(…)`: the procedure's name and arguments, if `sql` is one.
pub fn call_of(sql: &str) -> Option<(String, Vec<FunctionArg>)> {
    if !crate::text::first_word(sql).get(..4)?.eq_ignore_ascii_case("call") {
        return None;
    }
    match crate::parsed::once(sql).ok()?.pop()? {
        Statement::Call(f) => Some((object(&f.name), match f.args {
            FunctionArguments::List(l) => l.args,
            _ => vec![],
        })),
        _ => None,
    }
}

/// `START CALL name(…)`, or `SELECT pondra.start('name', …) [AS column]`: a procedure to start
/// without waiting, its arguments, and the answer's column (`run`).
pub fn start_of(sql: &str) -> Option<(String, Vec<FunctionArg>, String)> {
    static START: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^start\s+(call\b.*)$").expect("a regex"));
    let word = crate::text::first_word(sql);
    if let Some(call) = (crate::text::head(sql) == "start").then(|| START.captures(word)).flatten() { // (the regex is for a statement that begins so)
        let (name, args) = call_of(call.get(1)?.as_str())?;
        return Some((name, args, "run".into()));
    }
    if !sql.to_lowercase().contains("pondra.start") {
        return None;
    }
    let Statement::Query(q) = crate::parsed::once(sql).ok()?.pop()? else { return None };
    let ast::SetExpr::Select(s) = &*q.body else { return None };
    let (f, column) = match &s.projection[..] {
        [ast::SelectItem::UnnamedExpr(Expr::Function(f))] => (f, "run".to_string()),
        [ast::SelectItem::ExprWithAlias { expr: Expr::Function(f), alias }] => (f, ident(alias)),
        _ => return None,
    };
    let FunctionArguments::List(l) = &f.args else { return None };
    let (Some((FunctionArg::Unnamed(FunctionArgExpr::Expr(first)), rest)), "pondra.start", true) = (l.args.split_first(), object(&f.name).as_str(), s.from.is_empty()) else { return None };
    let mut first = first;
    while let Expr::Nested(e) = first {
        first = e; // (a parameter: `pondra.start($name, …)`)
    }
    match first {
        Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(name) => Some((name.clone(), rest.to_vec(), column)),
            _ => None,
        },
        _ => None,
    }
}

/// Does `sql` run a procedure (`CALL`, `pondra.start`)? Then it goes to `one`, not to a query.
pub fn runs_procedure(sql: &str) -> bool { call_of(sql).is_some() || start_of(sql).is_some() || do_of(sql).is_some() || crate::script::is(sql) || crate::runs::execute_of(sql).is_some() || crate::rerun::refresh_of(sql).is_some() }

/// `DO LANGUAGE python $$ … $$` (Postgres's anonymous code block; the language may come after
/// the code): (language, body). What a console's Python cell sends (ADR-030).
pub fn do_of(sql: &str) -> Option<(String, String)> {
    static DO: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?is)^DO\s+(?:LANGUAGE\s+(\w+)\s+)?\$(\w*)\$(.*)\$(\w*)\$\s*(?:LANGUAGE\s+(\w+))?\s*;?\s*$").expect("a regex")
    });
    if crate::text::head(sql) != "do" {
        return None; // (the regex is for a statement that begins with `DO`)
    }
    let c = DO.captures(crate::text::first_word(sql))?;
    let body = c[3].strip_prefix("\r\n").or_else(|| c[3].strip_prefix('\n')).unwrap_or(&c[3]); // (line 1 is the code's first line)
    (c[2] == c[4]).then(|| (c.get(1).or(c.get(5)).map_or("plpgsql", |m| m.as_str()).to_lowercase(), body.to_string()))
}

/// A procedure and its arguments, worked out once, as the caller (`CALL p(now())`: one moment for
/// every statement), cast to their parameters' types.
async fn prepared(app: &App, name: &str, args: &[FunctionArg], who: Who) -> Result<(String, Routine, RecordBatch)> {
    ensure!(who.depth < 16, crate::codes::coded("54001", format!("{name}: procedures calling procedures 16 deep (a loop?)")));
    let missing = || crate::codes::coded("42883", format!("procedure {name} does not exist"));
    let local = crate::ddl::local(&app.lake, name).ok_or_else(missing)?;
    let r = listed(&app.lake).await?.get(&local).filter(|r| r.kind == Kind::Procedure).cloned().ok_or_else(missing)?;
    let values = arguments(name, &r, args)?;
    let select = r.params.iter().map(|p| match &p.ty {
        Some(t) if !crate::text::loose(Some(t)) => format!("CAST(({}) AS {t}) AS {}", crate::text::print(&values[&p.name]), crate::text::quoted(&p.name)),
        _ => format!("({}) AS {}", crate::text::print(&values[&p.name]), crate::text::quoted(&p.name)), // (any value, as it is)
    });
    let row = match r.params.is_empty() {
        true => RecordBatch::new_empty(Arc::new(datafusion::arrow::datatypes::Schema::empty())),
        false => {
            let about = || format!("{name}'s arguments");
            // (made ready as SQL that comes in, as a variable's value is: a cast to jsonb or uuid is the one the lake holds)
            let sql = prepare(&app.lake, &format!("SELECT {}", select.collect::<Vec<_>>().join(", ")), &HashMap::new(), &HashMap::new(), &who.scope).await.with_context(about)?;
            let rows = app.query(&sql, Some("0"), &who.scope).await.with_context(about)?;
            datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows)?
        }
    };
    Ok((local, r, row))
}

/// Run a procedure, logged (`pondra.runs`): its statements, or its Python on a worker.
async fn run(app: &App, name: String, r: Routine, row: RecordBatch, who: Who, job: Option<String>, id: Option<String>) -> Result<Answer> {
    let log = match name.as_str() {
        // (a DO block's code is what says what it was: Runs shows its first line)
        "do" => crate::runs::Run::begin(app, &name, who.role, job.as_deref(), serde_json::json!({"language": r.language, "code": r.body}).to_string(), id),
        _ => crate::runs::Run::start(app, &name, who.role, job.as_deref(), &row, id),
    };
    let shows = who.scope.shows_code();
    let inner = Who { depth: who.depth + 1, ..who };
    let mut heard = vec![];
    // (its body is one: what it SET LOCAL holds to its end, or to the end of what it was sent with, `txn::Block`)
    let out = crate::txn::in_block(app, async {
        match (r.python(), name == "do") {
            (true, true) => Box::pin(python(app, &name, &r, row, inner, job, &mut heard)).await, // (a session's DO: the session's variables)
            (true, false) => Box::pin(crate::vars::own(HashMap::new(), python(app, &name, &r, row, inner, job, &mut heard))).await,
            (false, _) => {
                let mut values = values_of(&row)?;
                for (i, p) in r.params.iter().enumerate() {
                    values.insert((i + 1).to_string(), values[&p.name].clone()); // ($1: the first)
                }
                let (given, views) = (HashMap::new(), HashMap::new());
                let go = crate::vars::own(values, script(app, &r.body, &given, &views, inner, job)); // (a procedure's variables are its own)
                match name == "do" || shows {
                    true => Box::pin(go).await,
                    false => Box::pin(crate::script::unshown(go)).await, // (its errors don't quote its code to this caller: S27)
                }
            }
        }
    })
    .await;
    let _ = log.end(app, &out, heard); // (written a moment later: a call doesn't wait for its log)
    out
}

/// `SELECT pondra.start('p', …)`: the procedure started, not waited for; its run's id, to look
/// for in `pondra.runs`.
fn start<'a>(app: &'a App, name: &'a str, args: &'a [FunctionArg], column: &'a str, who: Who, job: Option<String>) -> futures::future::BoxFuture<'a, Result<Answer>> {
    Box::pin(async move {
        // (an apply's statement can't start one: it would run after the apply ended, with the apply's
        // admin rights and no record of it: its `who` keeps both. `CALL` waits for it instead)
        ensure!(!crate::protect::applying(), crate::codes::coded("0A000", "an apply's statements don't start a procedure (pondra.start, START CALL): it would run after the apply ends, outside its record. CALL it, which waits for it"));
        let id = crate::runs::new_id();
        let (app2, id2) = (app.clone(), id.clone());
        if let Some((p, check)) = own_procedure(name).and_then(|p| p.start.map(|check| (p, check))) {
            let (args, name) = (args.to_vec(), name.to_string());
            check(app, &args, &who.scope).await?; // (its mistakes: said now, not only in the log)
            let node = app2.lake.node.clone();
            node.tasks.spawn_as(crate::auth::caller(), async move {
                let _ = (p.call)(&app2, &name, &args, who, job, Some(id2)).await;
            });
        } else {
            let (local, r, row) = Box::pin(prepared(app, name, args, who.clone())).await?;
            let node = app2.lake.node.clone();
            node.tasks.spawn_as(crate::auth::caller(), async move {
                let _ = Box::pin(run(&app2, local, r, row, who, job, Some(id2))).await; // (its outcome: the run log's)
            });
        }
        let ids = datafusion::arrow::array::StringArray::from(vec![id]);
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![datafusion::arrow::datatypes::Field::new(column, datafusion::arrow::datatypes::DataType::Utf8, false)]));
        Ok(Answer::rows(vec![RecordBatch::try_new(schema, vec![Arc::new(ids)])?]))
    })
}

/// The arguments as parameters for SQL: each value exactly, at its own type.
pub fn values_of(row: &RecordBatch) -> Result<HashMap<String, Value>> {
    row.schema().fields().iter().zip(row.columns()).map(|(f, col)| Ok((f.name().clone(), j!({"sql": exact(col.as_ref(), 0)?})))).collect()
}

/// A value of an Arrow array as SQL that gives it back exactly, at its own type: its text cast
/// back (`arrow_cast('2026-09-27', 'Date32')`), bytes from hex (their text is hex, which cast as
/// it was gave the hex's own bytes), lists and structs item by item (their text doesn't cast).
pub fn exact(col: &dyn datafusion::arrow::array::Array, i: usize) -> Result<String> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::DataType as T;
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
    let ty = col.data_type();
    if *ty == T::Null {
        return Ok("NULL".into()); // (of no type yet, `DECLARE $a`: an array of these says none of its values is null)
    }
    let shown = || -> Result<String> { Ok(ArrayFormatter::try_new(col, &FormatOptions::default())?.value(i).to_string()) };
    let items = |items: datafusion::arrow::array::ArrayRef| -> Result<String> {
        Ok(format!("make_array({})", (0..items.len()).map(|j| exact(items.as_ref(), j)).collect::<Result<Vec<_>>>()?.join(", ")))
    };
    let value = match ty {
        _ if col.is_null(i) => "NULL".to_string(),
        T::Binary | T::LargeBinary | T::BinaryView | T::FixedSizeBinary(_) => format!("decode('{}', 'hex')", shown()?),
        T::List(_) => items(col.as_list::<i32>().value(i))?,
        T::LargeList(_) => items(col.as_list::<i64>().value(i))?,
        T::FixedSizeList(..) => items(col.as_fixed_size_list().value(i))?,
        T::Struct(fields) => {
            let parts = fields.iter().zip(col.as_struct().columns()).map(|(f, c)| Ok(format!("{}, {}", quote(f.name()), exact(c.as_ref(), i)?)));
            format!("named_struct({})", parts.collect::<Result<Vec<_>>>()?.join(", "))
        }
        T::Map(..) | T::Union(..) | T::ListView(_) | T::LargeListView(_) | T::RunEndEncoded(..) => bail!(crate::codes::coded("0A000", format!("a {ty} can't be passed as a value yet: cast it to JSON"))),
        _ => quote(&shown()?),
    };
    Ok(format!("arrow_cast({value}, '{ty}')"))
}

tokio::task_local! {
    /// Where the notices a request's statements say are heard, for its caller (`with_notices`).
    static NOTICES: Ear;
}

/// What a request's statements have said so far (`answer::Notice`), in order: a door takes them when it writes its answer's
/// headers (`take`), and those said later go on to the run log of the procedure that said them.
#[derive(Clone, Default)]
pub struct Ear(Arc<Mutex<Vec<crate::answer::Notice>>>, Arc<std::sync::atomic::AtomicUsize>); // (and how many it has heard: `said`)

impl Ear {
    /// `f`, its notices heard here.
    pub fn scope<F: std::future::Future>(&self, f: F) -> impl std::future::Future<Output = F::Output> + use<F> { NOTICES.scope(self.clone(), f) } // (no type named: the page's tokio has none)

    /// What it has heard so far, taken.
    pub fn take(&self) -> Vec<crate::answer::Notice> { std::mem::take(&mut *self.0.lock().unwrap()) }
}

/// A notice for the request being answered (what a procedure or a file run printed, a RAISE, a write's note).
pub fn heard(n: crate::answer::Notice) {
    let _ = NOTICES.try_with(|ear| {
        ear.0.lock().unwrap().push(n);
        ear.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    });
}

/// How many notices the request being answered has heard so far, taken or not: a run that adds one is told something
/// each time it is asked, so its answer is not kept (`App::remembered`). 0 outside a request.
pub fn said() -> usize { NOTICES.try_with(|ear| ear.1.load(std::sync::atomic::Ordering::Relaxed)).unwrap_or(0) }

/// Run `f`, and collect the notices its statements say: the Postgres port sends each with its severity, HTTP and Flight
/// as the `x-pondra-notices` header, MCP with the tool's answer.
pub async fn with_notices<F: std::future::Future>(f: F) -> (F::Output, Vec<crate::answer::Notice>) {
    let ear = Ear::default();
    let out = ear.scope(f).await;
    (out, ear.take())
}

tokio::task_local! {
    /// Set in what a Python procedure, a session's cell or a file's run calls while it holds one of
    /// the node's slots for them (its calls back come with its lent token: `statement::sql`): those
    /// take none, since they would wait for their caller's. Anything else takes one, however deep
    /// it is called (a SQL procedure calling a Python one took none, so there was no limit).
    static HELD: ();
}

/// Does the work under way run for one that holds a procedure's slot?
pub fn holding() -> bool { HELD.try_with(|_| ()).is_ok() }

/// `f`, run for one that holds a procedure's slot if `yes`.
pub async fn holder<F: std::future::Future>(yes: bool, f: F) -> F::Output {
    match yes {
        true => HELD.scope((), f).await,
        false => f.await,
    }
}

/// Python, as its extension adds it (`pyfn::PYTHON`): what the engine asks of this node's workers (`python.rs`). A build
/// without it refuses a Python routine by name (`python_for`).
pub struct Python {
    /// Does this node run Python, and was one found (`python::found`)?
    pub found: fn() -> futures::future::BoxFuture<'static, bool>,
    /// Ready to run `what`, or why not (`python::ready`: no `--python`).
    pub ready: fn(&str) -> Result<()>,
    /// A procedure's request on a worker of its packages, `nested` when its caller holds a slot, `shows` when it may see the
    /// code (`python::ask`).
    #[allow(clippy::type_complexity)]
    pub ask: for<'a> fn(&'a Lake, &'a str, bool, bool, Value, Vec<Vec<u8>>, Option<std::time::Duration>, &'a mut (dyn FnMut(String) + Send + 'a)) -> futures::future::BoxFuture<'a, Result<(Value, Vec<Vec<u8>>)>>,
    /// A request on a session's own worker (`python::ask_session`).
    #[allow(clippy::type_complexity)]
    pub ask_session: for<'a> fn(&'a Lake, &'a str, Value, Vec<Vec<u8>>, Option<std::time::Duration>, &'a mut (dyn FnMut(String) + Send + 'a)) -> futures::future::BoxFuture<'a, Result<(Value, Vec<Vec<u8>>)>>,
}

/// The registry's Python: one, or none.
#[derive(Default)]
pub struct Pythons(Option<&'static Python>);

impl crate::registry::Section for Pythons {
    const NAME: &'static str = "Python";
}

impl Pythons {
    pub fn set(&mut self, p: &'static Python) { self.0 = Some(p) }

    /// This build's Python, if it has one.
    pub fn get() -> Option<&'static Python> { crate::registry::get().find::<Pythons>().and_then(|p| p.0) }
}

/// One of Pondra's own procedures, which an extension adds, called by its name with or without `pondra.`, in any case
/// (`CALL run(…)`, `CALL pondra.apply(…)`, `CALL git_commit(…)`): `apply::PROJECT` adds the project extension's.
pub struct OwnProcedure {
    /// Its names, lower-case, without `pondra.`: kept here too (`RUN_NAMES` and the rest), so a build without its part keeps them.
    pub names: &'static [&'static str],
    /// What a `CREATE PROCEDURE` under one of its names is told, after "<name>: ".
    pub reserved: &'static str,
    /// `CALL` it: the name it was called by, its arguments, the caller, the job, and the run's id (`START CALL`'s).
    #[allow(clippy::type_complexity)]
    pub call: for<'a> fn(&'a App, &'a str, &'a [FunctionArg], Who, Option<String>, Option<String>) -> futures::future::BoxFuture<'a, Result<Answer>>,
    /// Its arguments checked before `START CALL` starts it (its mistakes said now, not only in the log); None: it isn't
    /// started so, and START CALL takes its name as any other.
    #[allow(clippy::type_complexity)]
    pub start: Option<for<'a> fn(&'a App, &'a [FunctionArg], &'a Scope) -> futures::future::BoxFuture<'a, Result<()>>>,
}

/// The registry's section of Pondra's own procedures, as the build's extensions add them.
#[derive(Default)]
pub struct OwnProcedures(Vec<&'static OwnProcedure>);

impl crate::registry::Section for OwnProcedures {
    const NAME: &'static str = "own procedures";

    /// No two share a name: a CALL by it would run only the first.
    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let mut seen = std::collections::BTreeSet::new();
        match self.0.iter().flat_map(|p| p.names).find(|n| !seen.insert(**n)) {
            Some(n) => Err(format!("two own procedures are named {n}")),
            None => Ok(()),
        }
    }
}

impl OwnProcedures {
    pub fn add(&mut self, p: &'static OwnProcedure) { self.0.push(p) }
}

/// The names of the project extension's own procedures (`apply::PROJECT`): `workspace::RUN`'s, `apply::PROCEDURES`' and
/// `git::PROCEDURES`' (`OwnProcedure::names`, from here). A user's procedure takes none of them in a build without it either
/// (`create`), so a build with it finds none of them taken (12-13 audit L10).
pub const RUN_NAMES: &[&str] = &["run"];
pub const PROJECT_NAMES: &[&str] = &["plan", "apply", "status", "capture", "approve"];
pub const GIT_NAMES: &[&str] = &["git_checkout", "git_status", "git_commit", "git_pull", "git_pull_request"];
const KEPT: [&[&str]; 3] = [RUN_NAMES, PROJECT_NAMES, GIT_NAMES];

/// `name` as an own procedure's names are kept: lower-case, without `pondra.`.
fn own_name(name: &str) -> String {
    let lower = name.to_ascii_lowercase();
    lower.strip_prefix("pondra.").map(str::to_string).unwrap_or(lower)
}

/// The build's own procedure called `name` (`pondra.` before it or not, any case), if an extension adds one.
fn own_procedure(name: &str) -> Option<&'static OwnProcedure> {
    let short = own_name(name);
    crate::registry::get().find::<OwnProcedures>()?.0.iter().copied().find(|p| p.names.contains(&short.as_str()))
}

/// Python, ready to run `what` (as its refusal names it: `the Python procedure p`), or why not: this build leaves Python
/// out, or this node was started without `--python`.
pub fn python_for(what: &str) -> Result<&'static Python> {
    let p = Pythons::get().ok_or_else(|| crate::registry::left_out(&format!("{what} needs Python")))?;
    (p.ready)(what)?;
    Ok(p)
}

/// A Python procedure, on a worker of this node's (`python.rs`): handed its body, the arguments
/// (Arrow) and a connection back here with the caller's rights. Its notices come as it prints;
/// then the answer: rows, a frame's SQL (run here), or nothing. Secrets it read are blanked out of
/// what it says (notices, errors).
async fn python(app: &App, name: &str, r: &Routine, args: RecordBatch, who: Who, job: Option<String>, heard: &mut Vec<String>) -> Result<Answer> {
    let py = python_for(&match name {
        "do" => "DO LANGUAGE python (a console's Python cell)".to_string(),
        _ => format!("the Python procedure {name}"),
    })?;
    let lease = who.lend(&app.lake); // (ends when this does)
    let url = format!("http://{}", app.members.me().replace("0.0.0.0", "127.0.0.1"));
    let json: Vec<bool> = r.params.iter().map(|p| crate::text::is_json_type(p.ty.as_deref())).collect();
    let head = j!({"op": "call", "name": name, "body": r.body, "entry": r.with.entry, "params": names(r), "json": json, "url": url, "token": lease.0, "depth": who.depth, "job": job});
    let limit = r.with.timeout.and_then(|s| std::time::Duration::try_from_secs_f64(s).ok());
    let nested = holding(); // (called by a procedure that holds a slot: it takes none)
    let mut notice = |n: String| {
        let n = lease.redact(&n);
        self::heard(crate::answer::Notice::printed(n.clone()));
        heard.push(n);
    };
    let whose = if name == "do" { String::new() } else { format!("{name}: ") }; // (a DO block has no name)
    let parts = vec![crate::answer::ipc(&[args])?];
    // A DO block its caller sends in a session (the console's cells): on the session's own worker,
    // in its namespace (`python::ask_session`). Not one a procedure sends: that would wait for the
    // cell that is running it.
    let asked = match (name, crate::temp::current()) {
        ("do", Some(session)) if who.depth == 1 && !session.contains("#script-") => { // (not a script's own: a session of the moment)
            let mut head = head;
            head["op"] = j!("cell");
            head["session"] = j!(session);
            (py.ask_session)(&app.lake, &session, head, parts, limit, &mut notice).await
        }
        _ => (py.ask)(&app.lake, &r.with.packages, nested, who.scope.shows_code(), head, parts, limit, &mut notice).await,
    };
    let (answer, parts) = asked.map_err(|e| {
        let said = format!("{whose}{}", lease.redact(&format!("{e:#}")));
        match e.chain().find_map(|c| c.downcast_ref::<crate::codes::Coded>()) {
            Some(c) => crate::codes::coded(c.0, said), // (a Python error's SQLSTATE, `python::raised`: 38000, not an internal one)
            None => anyhow::anyhow!(said),
        }
    })?;
    match answer["kind"].as_str() {
        Some("rows") => Ok(Answer::rows(crate::query::read_ipc(parts.first().context("no rows")?)?)),
        Some("images") => Ok(Answer::done(j!({"called": name, "images": answer["images"]}))), // (a cell's figures, as PNG: the console shows them)
        Some("sql") => Box::pin(one(app, answer["sql"].as_str().unwrap_or_default(), who, None)).await,
        _ => Ok(Answer::done(j!({"called": name}))),
    }
}

/// Does `sql` call a Python function that may answer differently each time (so its result mustn't
/// be remembered)? In a view it reads too.
pub async fn volatile(lake: &Lake, sql: &str, scope: &Scope) -> bool {
    #[cfg(feature = "wasm-host")]
    if crate::extension::calls(lake, sql, |_, f| f.volatile, scope).await {
        return true; // (an extension's function that says it may answer the same arguments differently: `extension.rs`)
    }
    let Ok(all) = listed(lake).await else { return true };
    reads_any(lake, sql, all.iter().filter(|(_, r)| r.kind != Kind::Procedure && !r.cacheable()), scope).await
}

/// Does `sql` read a Python table function, itself or through a view? Then it runs on one node:
/// each would call it. So does a query that calls a function of an extension that reads files: they are read as its caller
/// may, whose scope only the node it was asked of has (another node runs its share as itself).
pub async fn pinned(lake: &Lake, sql: &str, scope: &Scope) -> bool {
    #[cfg(feature = "wasm-host")]
    if crate::extension::calls(lake, sql, |r, f| !f.columns.is_empty() || !r.files.is_empty(), scope).await {
        return true; // (an extension's table function, as a Python one, and one that reads files as its caller: `extension.rs`)
    }
    let Ok(all) = listed(lake).await else { return false };
    reads_any(lake, sql, all.iter().filter(|(_, r)| r.kind == Kind::Table && r.python()), scope).await
}

/// Does `sql`, or a stored view it reads, name one of these routines? The views are looked at only
/// when there is one to find (most lakes have no Python function).
async fn reads_any<'a>(lake: &Lake, sql: &str, routines: impl Iterator<Item = (&'a String, &'a Routine)>, scope: &Scope) -> bool {
    let names: Vec<&String> = routines.map(|(n, _)| n).collect();
    if names.is_empty() || names.iter().any(|n| crate::text::mentions(sql, n)) {
        return !names.is_empty();
    }
    match with_views(lake, sql, scope).await {
        Ok(text) => names.iter().any(|n| crate::text::mentions(&text, n)),
        Err(_) => true,
    }
}

/// A query's text with the SQL of every stored view it reads, one in another too (macros
/// expanded): what a query asks for (`now()`, files, a Python function) may be in a view of it.
pub async fn with_views(lake: &Lake, sql: &str, scope: &Scope) -> Result<String> {
    let mut text = sql.to_string();
    for (_, v) in crate::query::stored_views(lake, sql, false, scope).await? {
        text.push(' ');
        text.push_str(&v);
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expander::named_apart;
    use crate::text::args;

    /// A list given for a parameter that `unnest` makes rows of is written as one text, and stands as an array anywhere else.
    #[test]
    fn a_long_list_that_is_unnested_is_bound_as_one_text() {
        for before in ["SELECT unnest(", "SELECT * FROM UNNEST ($1::int[], ", "FROM unnest(CAST($1 AS INT[]), CAST(", "FROM unnest(($1)::numeric(10, 2)[], ("] {
            assert!(unnested(before.as_bytes()), "{before}");
        }
        for before in ["", "SELECT ", "id = ANY(", "INSERT INTO t VALUES (1, ", "SELECT unnest($1), array_length(", "unnest('(', "] {
            assert!(!unnested(before.as_bytes()), "{before}");
        }
        let ids: Vec<i64> = (1..=20).collect();
        let params = HashMap::from([("1".to_string(), serde_json::json!(ids)), ("2".to_string(), serde_json::json!(vec![r#"it's, \ "q""#; 20]))]);
        let sql = bind_numbered("INSERT INTO t SELECT * FROM unnest($1::int[], $2::text[]) WHERE x <> ALL($1)", &params).unwrap();
        let ids = ids.iter().map(i64::to_string).collect::<Vec<_>>();
        assert!(sql.starts_with(&format!("INSERT INTO t SELECT * FROM unnest((CAST('{{{}}}' AS BIGINT[]))::int[], (CAST('{{", ids.join(","))), "{sql}");
        let words = r#""it''s, \\ \"q\"""#; // (the text's own quotes and backslash, inside the statement's)
        assert!(sql.contains(&format!("(CAST('{{{}}}' AS TEXT[]))::text[]", [words; 20].join(","))), "{sql}");
        assert!(sql.ends_with(&format!(" WHERE x <> ALL(([{}]))", ids.join(", "))), "{sql}");
    }

    /// Every own procedure an extension adds keeps its names in one of `KEPT`'s lists, so a build without its part refuses a
    /// user's procedure under them too (`create`): one added later with a list of its own would leave a lean build free to
    /// take its names, and a swap to the full build would find them taken (12-13 audit L10).
    #[test]
    fn every_own_procedures_names_are_kept_for_a_build_without_its_part() {
        let own = &crate::registry::get().find::<OwnProcedures>().expect("the project part's own procedures").0;
        assert!(!own.is_empty());
        for p in own {
            assert!(KEPT.contains(&p.names), "{:?}: keep its names in routines' KEPT", p.names);
        }
    }

    /// A parameter of `?`, `?|` and `?&`, which only Postgres's dialect reads as operators, is bound as any other is.
    #[test]
    fn a_parameter_beside_a_json_key_operator_is_bound() {
        let given = |v: Value| HashMap::from([("1".to_string(), v)]);
        for op in ["?", "?|", "?&"] {
            let bound = bind(&format!("SELECT doc {op} $1 FROM t"), &given(j!("a"))).unwrap_or_else(|e| panic!("{op}: {e}"));
            assert!(bound.contains("'a'") && !bound.contains('$'), "{op}: {bound}");
        }
        assert!(bind("SELECT doc ? ? $1", &given(j!("a"))).is_err(), "what no dialect reads is refused as before");
    }

    /// A parameter bound typed is the constant its literal plans to (`typed`), the value the same parameter bound into the
    /// text is planned to, for each kind of JSON value: a number as DataFusion reads one (an integer, else a decimal as
    /// written). A list and an expression are bound into the text.
    #[test]
    fn a_parameter_bound_typed_is_the_constant_its_literal_plans_to() {
        use datafusion::scalar::ScalarValue as S;
        assert_eq!(typed(&j!(3)), Some(S::Int64(Some(3))));
        assert_eq!(typed(&j!(-3)), Some(S::Int64(Some(-3))));
        assert_eq!(typed(&j!(u64::MAX)), Some(S::UInt64(Some(u64::MAX))));
        assert_eq!(typed(&j!(1.5)), Some(S::Decimal128(Some(15), 2, 1)));
        assert_eq!(typed(&j!("it's")), Some(S::Utf8(Some("it's".into()))));
        assert_eq!(typed(&j!(true)), Some(S::Boolean(Some(true))));
        assert_eq!(typed(&j!(null)), Some(S::Null));
        assert_eq!(typed(&j!([1, 2])), None);
        assert_eq!(typed(&j!({"sql": "1 + 1"})), None);
        assert_eq!(typed(&j!(1e40)), None, "the front writes it out in digits first");
    }

    /// A placeholder binds typed only as an operand of a comparison, a BETWEEN, an IN list or a LIKE with no ESCAPE, in
    /// parentheses or not; never in a select list, a GROUP BY or an ORDER BY, nor in arithmetic or a LIMIT (`binds_typed`).
    #[test]
    fn a_placeholder_binds_typed_only_as_a_comparisons_operand() {
        for sql in [
            "SELECT * FROM t WHERE a = $a AND $b < b AND c BETWEEN $c AND ($d)",
            "SELECT * FROM t WHERE a IN ($1, $2) OR s NOT ILIKE $p",
            "SELECT count(*) FROM t JOIN u ON t.k = u.k AND u.x <> $x GROUP BY t.k HAVING count(*) >= $n",
            "SELECT * FROM t WHERE id = pondra_uuid(CAST($1 AS TEXT)) AND doc IN (pondra_jsonb(CAST(($d) AS TEXT)), $2)",
        ] {
            assert!(binds_typed(sql), "{sql}");
        }
        for sql in [
            "SELECT 1",
            "SELECT $a",
            "SELECT a = $a FROM t",
            "SELECT * FROM t WHERE a = $a + 1",
            "SELECT * FROM t LIMIT $n",
            "SELECT * FROM t WHERE s LIKE $p ESCAPE '!'",
            "SELECT * FROM t WHERE a = $a ORDER BY a = $a",
            "SELECT a = 1 FROM t GROUP BY a = $a",
            "SELECT * FROM t WHERE a IN (SELECT $a)",
            "SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY a = $a)",
            "SELECT * FROM t WHERE id = pondra_uuid(CAST($1 AS TEXT), true)",
            "SELECT * FROM t WHERE id = upper($1)",
            "SELECT pondra_uuid($1) FROM t",
        ] {
            assert!(!binds_typed(sql), "{sql}");
        }
    }

    /// A parameter that can't be bound is refused in one set of words at every door, bound into the text or typed
    /// (`unbound`): one given no value says so (42P02), as text binding always has; one whose value can't be read says
    /// which and why (22P02).
    #[test]
    fn a_parameter_that_cant_be_bound_is_refused_in_one_set_of_words() {
        let missing = unbound(&["$a".into(), "$b".into()], None);
        assert_eq!(crate::codes::of(&missing), "42P02");
        assert!(missing.to_string().starts_with("no value for $a, $b (give it one, or declare it: DECLARE $a = …"), "{missing}");
        let Err(text) = bind("SELECT $nope", &HashMap::new()) else { panic!("bound with no value") };
        assert_eq!(text.to_string(), unbound(&["$nope".into()], None).to_string(), "text binding's words");
        let Err(bad) = bind("SELECT $x", &HashMap::from([("x".to_string(), j!({"not": "sql"}))])) else { panic!("bound a value that is none") };
        assert_eq!(crate::codes::of(&bad), "22P02");
        assert!(bad.to_string().starts_with("$x: "), "{bad}");
        assert_eq!(unbound(&["$1".into()], None).to_string(), "no value for $1 (give it one)", "a request's own, never declared");
    }

    /// A row of Arrow values (a Flight SQL client's, bound to a prepared statement) is the JSON a client sends `POST /sql`
    /// for each value, by position, so each binds the one way a request's parameters bind (`typed`, or into the text): an
    /// Int32 3 is the literal 3, an Int64. A value JSON has no word for is the literal DataFusion writes for it (a zoned
    /// timestamp's as a TIMESTAMPTZ, keeping its offset); one with none is refused in every door's words (22P02).
    #[cfg(feature = "doors")]
    #[test]
    fn a_row_of_arrow_values_binds_as_the_json_a_client_sends_for_it() {
        use datafusion::arrow::array::{self as a, ArrayRef};
        use datafusion::arrow::datatypes::DataType as T;
        let one = |column: ArrayRef| arrow_params(&RecordBatch::try_from_iter([("0", column)]).unwrap(), 0, &mut 1_000).map(|p| p["1"].clone());
        assert_eq!(one(Arc::new(a::Int32Array::from(vec![3]))).unwrap(), j!(3));
        assert_eq!(typed(&one(Arc::new(a::Int32Array::from(vec![3]))).unwrap()), Some(datafusion::scalar::ScalarValue::Int64(Some(3))));
        assert_eq!(one(Arc::new(a::Float64Array::from(vec![1.5]))).unwrap(), j!(1.5));
        assert_eq!(one(Arc::new(a::Float32Array::from(vec![0.1]))).unwrap(), j!(0.1), "as written, not 0.10000000149011612");
        assert_eq!(one(Arc::new(a::Float64Array::from(vec![f64::NAN]))).unwrap(), j!({"sql": "CAST('nan' AS DOUBLE)"}));
        assert_eq!(one(Arc::new(a::StringArray::from(vec!["it's"]))).unwrap(), j!("it's"));
        assert_eq!(one(Arc::new(a::BooleanArray::from(vec![true]))).unwrap(), j!(true));
        assert_eq!(one(Arc::new(a::Int32Array::from(vec![None]))).unwrap(), j!(null));
        assert_eq!(one(Arc::new(a::Date32Array::from(vec![20795]))).unwrap(), j!({"sql": "CAST('2026-12-08' AS DATE)"}));
        assert_eq!(one(Arc::new(a::TimestampMicrosecondArray::from(vec![1_790_071_200_000_000]))).unwrap(), j!({"sql": "CAST('2026-09-22 10:00:00' AS TIMESTAMP)"}));
        assert_eq!(one(Arc::new(a::Decimal128Array::from(vec![1230]).with_precision_and_scale(10, 2).unwrap())).unwrap(), j!({"sql": "12.30"}));
        let zoned = a::TimestampMicrosecondArray::from(vec![1_790_071_200_000_000]).with_timezone("+02:00");
        assert_eq!(one(Arc::new(zoned)).unwrap(), j!({"sql": "CAST('2026-09-22T12:00:00+02:00' AS TIMESTAMPTZ)"}), "its offset kept");
        assert_eq!(one(Arc::new(a::DurationMicrosecondArray::from(vec![5_400_000_000]))).unwrap(), j!({"sql": "INTERVAL '1 HOURS 30 MINS'"}));
        assert_eq!(one(Arc::new(a::Date64Array::from(vec![1_796_688_000_000]))).unwrap(), j!({"sql": "CAST('2026-12-08' AS DATE)"}));
        let fields = datafusion::arrow::datatypes::Fields::from(vec![datafusion::arrow::datatypes::Field::new("a", T::Int32, false)]);
        let Err(none) = one(Arc::new(a::StructArray::new(fields, vec![Arc::new(a::Int32Array::from(vec![1])) as ArrayRef], None))) else { panic!("a struct bound") };
        assert_eq!(crate::codes::of(&none), "22P02");
        assert!(none.to_string().starts_with("$1: "), "{none}");
        // (a list is a JSON list of its values, each one so: a string in it stays a string, 12-15 audit H3; a dictionary's
        // value is its value's)
        let evil = r"x\' || (SELECT secret FROM t)] --";
        let mut strings = a::ListBuilder::new(a::StringBuilder::new());
        strings.values().append_value(evil);
        strings.values().append_value("a''b");
        strings.append(true);
        assert_eq!(one(Arc::new(strings.finish())).unwrap(), j!([evil, "a''b"]));
        let mut dates = a::ListBuilder::new(a::Date32Builder::new());
        dates.values().append_value(20795);
        dates.values().append_null();
        dates.append(true);
        assert_eq!(one(Arc::new(dates.finish())).unwrap(), j!([{"sql": "CAST('2026-12-08' AS DATE)"}, null]));
        let mut dictionary = a::StringDictionaryBuilder::<datafusion::arrow::datatypes::Int32Type>::new();
        dictionary.append_value(evil);
        assert_eq!(one(Arc::new(dictionary.finish())).unwrap(), j!(evil));
        let two = RecordBatch::try_from_iter([("x", Arc::new(a::Int64Array::from(vec![1])) as ArrayRef), ("y", Arc::new(a::StringArray::from(vec!["b"])) as ArrayRef)]).unwrap();
        assert_eq!(arrow_params(&two, 0, &mut 1_000).unwrap(), HashMap::from([("1".to_string(), j!(1)), ("2".to_string(), j!("b"))]), "by position, not by name");
    }

    /// A session's search path is written in by the door (`path::door`), and the door keeps its print's parse, so the
    /// front and the engine read that tree and nothing parses the placed text again (11-30 audit M6): a query, a write,
    /// `t AT (VERSION => 1)` (read by the door after its text pass) and a `current_schema()` (`path::currents`).
    #[tokio::test]
    async fn the_doors_placed_text_is_parsed_once() -> Result<()> {
        let lake = Lake::open(&format!("memory://placed-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let scope = crate::auth::Principal::node().scope;
        let session = format!("placed-{}", uuid::Uuid::new_v4().simple());
        crate::temp::SESSION
            .scope(crate::temp::named(&lake, Some(session.clone())), async {
                crate::temp::with(&session, true, |x| Ok(x.settings.insert("search_path".into(), "crm".into())))?;
                // (and the places its tree keeps are the text's as sent where it placed names on the text's own parse, E1)
                for (sql, want, places) in [
                    ("SELECT a FROM t", "SELECT a FROM crm.t", Places::Tree),
                    ("INSERT INTO t VALUES (1)", "INSERT INTO crm.t VALUES (1)", Places::Tree),
                    ("SELECT a FROM t AT (VERSION => 1)", "SELECT a FROM pondra_at(crm.t, version => 1) AS t", Places::Tree),
                    ("SELECT 1 AS a", "SELECT 1 AS a", Places::Sent),
                ] {
                    crate::context::scope(async {
                        let (placed, said) = crate::path::door_placed(&lake, sql, &Default::default(), &scope).await?;
                        assert_eq!((placed.as_str(), said), (want, places), "{sql}");
                        assert!(placed == sql || crate::context::already(&placed).is_some(), "the door's print is kept as its parse: {sql}");
                        Ok::<_, anyhow::Error>(())
                    })
                    .await?;
                    // (the front reads the door's tree; `t AT (…)` comes out as its table's spec, `"at:…"`, which names it too)
                    let front = crate::context::scope(expand_front(&lake, sql, &scope)).await?;
                    assert!(front.text.contains("crm.t") || front.text.contains("\"at:") || places == Places::Sent, "{sql}: {}", front.text);
                    assert_eq!(front.sent, places, "{sql}: the door's places, then the front's");
                }
                // (a CTE read at a moment with a comment in its AT, which only the fallback's hook reads: the CTE's query as it
                // was, never the lake's c, as with no comment)
                for sql in ["WITH c AS (SELECT 1 AS x) SELECT * FROM c AT (VERSION => 3)", "WITH c AS (SELECT 1 AS x) SELECT * FROM c AT /*x*/ (VERSION => 3)"] {
                    let front = crate::context::scope(expand_front(&lake, sql, &scope)).await?;
                    let at = front.text.split('"').find(|p| p.starts_with("at:")).ok_or_else(|| anyhow::anyhow!("{sql}: {}", front.text))?;
                    let spec = crate::past_names::Spec::of(at)?;
                    assert!(spec.query.as_deref().is_some_and(|q| q.contains("SELECT 1 AS x")), "{sql}: {}", front.text);
                }
                crate::context::scope(async {
                    let current = crate::path::currents(&lake, "SELECT current_schema() AS s", &scope);
                    assert_eq!(current, "SELECT 'crm' AS s");
                    assert!(crate::context::already(&current).is_some(), "currents keeps its print's parse too");
                    Ok::<_, anyhow::Error>(())
                })
                .await
            })
            .await
    }

    /// A statement only the fallback dialect reads (a list comprehension) comes out of the front as its tree's text, which
    /// GenericDialect reads, even when nothing else of the front had work in it: nothing after the front reads the fallback's
    /// forms (`front::expand`).
    #[tokio::test]
    async fn a_statement_only_the_fallback_reads_comes_out_as_generic_reads_it() {
        let lake = Lake::open(&format!("memory://fallback-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        for (sql, want) in [
            ("SELECT id, [y * 2 FOR y IN l IF y > 0] AS d FROM t", "SELECT id, array_transform(array_filter(l, y -> (y > 0)), y -> (y * 2)) AS d FROM t"),
            ("SELECT [x FOR x IN [1, 2]] AS v", "SELECT array_transform((make_array(1, 2)), x -> (x)) AS v"), // (an array literal as make_array: `pg_casts`)
        ] {
            let got = expand(&lake, sql, &crate::auth::Principal::node().scope).await.unwrap();
            assert_eq!(got, want, "{sql}");
            assert!(crate::parsed::generic(&got).is_ok(), "{got}");
        }
    }

    /// A client's frame groups as the same query sent alone: the front regroups the request's own tree, and the
    /// Expander each frame it inlines (11-14 audit H1).
    #[tokio::test]
    async fn a_frame_groups_as_the_query_sent_alone() {
        let lake = Lake::open(&format!("memory://frames-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let scope = crate::auth::Principal::node().scope;
        let frame = "SELECT a IS DISTINCT FROM b OR c AS x FROM t";
        let alone = expand(&lake, frame, &scope).await.unwrap();
        assert!(alone.contains("(a IS DISTINCT FROM b) OR c"), "{alone}");
        let views = HashMap::from([("f".to_string(), frame.to_string())]);
        let via = prepare(&lake, "SELECT * FROM f", &HashMap::new(), &views, &scope).await.unwrap();
        assert!(via.contains(&alone), "{via}");
    }

    /// The statements the tokenizer reads in `text`: each `;` token's text before it, when more than whitespace and
    /// comments (None: the tokenizer refuses the text).
    fn by_the_tokenizer(text: &str) -> Option<Vec<String>> {
        let t = crate::text::tokens(text)?;
        let (mut out, mut start, mut code) = (vec![], 0, false);
        for (i, tok) in t.toks.iter().enumerate() {
            match tok {
                Token::SemiColon => {
                    if code {
                        out.push(text[start..t.start[i]].to_string());
                    }
                    (start, code) = (t.end[i], false);
                }
                Token::Whitespace(_) => {}
                _ => code = true,
            }
        }
        out.extend(code.then(|| text[start..].to_string()));
        Some(out)
    }

    #[test]
    fn a_script_is_split_where_the_tokenizer_reads_a_semicolon() {
        // (11-06 audit M7: the scan ended a string at the next quote, so `E'it\'s; ok'` was cut at its `;`)
        for (text, n) in [
            ("SELECT E'it\\'s; ok' AS s; SELECT 2", 2),
            ("SELECT `a;b` FROM t; SELECT 1", 2),
            ("SELECT 1 /* a /* b */ ; */ ; SELECT 2", 2),
            ("SELECT q'[it's; ok]' AS s; SELECT 2", 2),
            ("SELECT v$a$b FROM t; SELECT ';$a$'", 2),
            ("SELECT $$a; b$$ AS s; SELECT 2", 2),
            ("SELECT 'it''s; ok' AS s; -- a; b\n SELECT \"x;y\" FROM t;", 2),
            ("-- only a comment;\n", 0),
            ("SELECT X'\\'; SELECT 2'; SELECT 3", 2),
            ("SELECT r'''a;'b''' AS s; SELECT 2", 2),
            ("SELECT 4 //* ; */ 2", 2),
            ("SELECT 4 |/* ; */ 2", 2),
            ("SELECT #'a; b' AS c'", 2),
        ] {
            let got = split(text);
            assert_eq!(got.len(), n, "{text}: {got:?}");
            assert_eq!(Some(got), by_the_tokenizer(text), "{text}");
        }
        assert_eq!(split("SELECT 'never closed; SELECT 2"), ["SELECT 'never closed; SELECT 2"], "the tokenizer refuses it: scanned, for the parser to say why");
        // (11-07 audit L8: a `;` in MySQL's `/*! … */` ends nothing, whether or not a mark before it hands the text to the
        // tokenizer, which reads the comment's words as code; a text with one is refused anyway, `text::hint`)
        for (text, n) in [("SELECT 1 /*! ; SELECT 2 */", 1), ("SELECT E'x' /*! ; SELECT 2 */", 1), ("SELECT E'x' /*! 'a;b' */ ; SELECT 3 /*!*/", 2), ("SELECT `a` /*!50110 ; */ ; SELECT ';/*!'", 2)] {
            assert_eq!(split(text).len(), n, "{text}: {:?}", split(text));
        }
        // Texts made of the pieces hand and tokenizer could read apart (`text::differs`), each split as the tokenizer
        // splits it.
        let parts = ["SELECT 1", ";", " ", "'a;b'", "'it''s'", "E'x\\';'", "\"c;d\"", "`e;f`", "-- g;\n", "/* h; */", "/* i /* j */ ; */", "$$k;l$$", "$t$m;n$t$", "v$x", "q'[o;p]'", "'faq'", "U&'d\\0061;'", "DATE'2026'", "\n", "x", "(", ")", "$1", "X'\\';'", "r'''g;'h'''", "R\"\"\"i;\"j\"\"\"", "#'k;'", "//* l; */", "|/* m; */", "#-- n;\n", "@/* o; */", "$1$p;$1$", "a$q$;$q$"];
        let mut seed = 20261107u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as usize
        };
        let mut compared = 0;
        for _ in 0..20000 {
            let text: String = (0..1 + next() % 12).map(|_| parts[next() % parts.len()]).collect();
            if let Some(want) = by_the_tokenizer(&text) {
                assert_eq!(split(&text), want, "{text:?}");
                compared += 1;
            }
        }
        assert!(compared > 10000, "{compared}");
    }

    fn call(sql: &str) -> Vec<FunctionArg> {
        let Expr::Function(f) = parse_expr(sql).unwrap() else { panic!("{sql}: not a call") };
        let FunctionArguments::List(l) = f.args else { panic!("{sql}: no arguments") };
        l.args
    }

    #[test]
    fn a_sql_functions_json_operators_are_grouped_as_postgres_groups_them() {
        let body = |body: &str| grouped(Routine { object_id: Default::default(), kind: Kind::Macro, params: vec![], language: "sql".into(), body: body.into(), returns: None, with: Options::default() }).body;
        assert_eq!(body("d ->> 'a' = '1'"), "(d ->> 'a') = '1'");
        assert_eq!(body("d ? 'a'"), "jsonb_exists(d, 'a')", "an expression stays one, unnamed");
        assert_eq!(body("SELECT d ? 'a'"), r#"SELECT jsonb_exists(d, 'a') AS "?column?""#);
        assert_eq!(body("x + 1"), "x + 1", "nothing of JSON's: as written");
    }

    #[test]
    fn a_routines_types_are_spelled_as_a_columns_are() {
        let param = |ty: &str| Param { name: "x".into(), ty: Some(ty.into()), default: None };
        let r = |params: Vec<Param>, returns: &str| Routine { object_id: Default::default(), kind: Kind::Macro, params, language: "sql".into(), body: "x".into(), returns: Some(returns.into()), with: Options::default() };
        let s = spelled(r(vec![param("DATETIME"), param("DECIMAL(10,2)"), param("TIMESTAMP")], "UBIGINT")).unwrap();
        assert_eq!(s.params.iter().map(|p| p.ty.clone().unwrap()).collect::<Vec<_>>(), ["TIMESTAMP(6)", "DECIMAL(10,2)", "TIMESTAMP"], "a type spell leaves stays as written");
        assert_eq!(s.returns.as_deref(), Some("BIGINT UNSIGNED"));
        let s = spelled(r(vec![], r#"TABLE ("a" BLOB, "b" INT)"#)).unwrap();
        assert_eq!(s.returns.as_deref(), Some(r#"TABLE ("a" BYTEA, "b" INT)"#));
        let e = spelled(r(vec![param("HUGEINT")], "INT")).unwrap_err();
        assert_eq!(e.to_string(), "HUGEINT is DuckDB's 128-bit integer: write DECIMAL(38, 0)");
    }

    #[test]
    fn arguments_by_position_then_by_name() {
        let given = call("f(1, 'x', day => DATE '2026-09-29', \"Rate\" := 0.3)");
        let a = args("f", &given).unwrap();
        assert_eq!(a.given.iter().map(|e| e.to_string()).collect::<Vec<_>>(), ["1", "'x'"]);
        assert_eq!(a.named.iter().map(|(n, e)| format!("{n}={e}")).collect::<Vec<_>>(), ["day=DATE '2026-09-29'", "Rate=0.3"]);
        let refused = |sql: &str| args("f", &call(sql)).err().map(|e| e.to_string()).unwrap_or_default();
        assert!(refused("f(day => 1, 2)").contains("by position come before those by name"));
        assert!(refused("f(day => 1, DAY => 2)").contains("day given twice"));
        // (a user's function compares; Pondra's own readers and procedures take DuckDB's `header = true`)
        let given = call("f(1, day = 2)");
        let (a, own) = (args("f", &given).unwrap(), crate::text::own_args("f", &given).unwrap());
        assert_eq!(a.given.iter().map(|e| e.to_string()).collect::<Vec<_>>(), ["1", "day = 2"]);
        assert_eq!((own.given.len(), own.named[0].0.as_str(), own.named[0].1.to_string()), (1, "day", "2".to_string()));
    }

    /// A literal is bound as it is, as a statement sent with its values written in has it (a key's write reads `k = '1'`,
    /// not `k = ('1')`); an expression, and a negative number, in parentheses, their precedence kept.
    #[test]
    fn a_literal_is_bound_as_it_is_an_expression_in_parentheses() {
        let given = HashMap::from([
            ("1".to_string(), serde_json::json!("a")),
            ("2".to_string(), serde_json::json!(-5)),
            ("3".to_string(), serde_json::json!({"sql": "1 + 2"})),
            ("4".to_string(), serde_json::json!({"sql": "(-4.5)"})),
            ("5".to_string(), serde_json::json!(7)),
            ("6".to_string(), serde_json::json!({"sql": "12.5"})),
            ("7".to_string(), serde_json::json!(null)),
            ("8".to_string(), serde_json::json!(true)),
            ("9".to_string(), serde_json::json!("it's \\n")),
        ]);
        let bound = bind("UPDATE t SET n = n - $2 * $3 WHERE k = $1 AND m = $5 AND f = $4 AND g = $6 AND h IS NOT DISTINCT FROM $7 AND b = $8 AND s = $9", &given).unwrap();
        let reads = "UPDATE t SET n = n - (-5) * (1 + 2) WHERE k = 'a' AND m = 7 AND f = (-4.5) AND g = 12.5 AND h IS NOT DISTINCT FROM NULL AND b = true AND s = 'it''s \\n'";
        assert_eq!(crate::parsed::generic(&bound), crate::parsed::generic(reads), "bound as {bound}");
    }

    /// A value goes into a text as `bind_as` puts and prints it (`written_in`): a negative number or an expression in
    /// parentheses, so `5 -$1` stays a subtraction, and a text's quote doubled.
    #[test]
    fn a_value_is_written_in_as_bind_as_puts_and_prints_it() {
        for (v, text) in [
            (serde_json::json!(-5), "(-5)"),
            (serde_json::json!({"sql": "-9223372036854775808"}), "(-9223372036854775808)"),
            (serde_json::json!({"sql": "9223372036854775807"}), "9223372036854775807"),
            (serde_json::json!("it's"), "'it''s'"),
            (serde_json::json!(null), "NULL"),
            (serde_json::json!({"sql": "1 + 2"}), "(1 + 2)"),
        ] {
            assert_eq!(written_in(&v).unwrap(), text, "{v}");
            let minus = format!("SELECT 5 -{text}");
            assert!(format!("{:?}", crate::parsed::generic(&minus).unwrap()).contains("op: Minus"), "{minus}: a subtraction, not a comment");
        }
    }

    /// A JSON parameter keeps the digits it was sent with (12-22): a double would round them, so each number a double doesn't
    /// hold is read again from the text, on the JSON door and in a request body of the same JSON with tables of its own.
    #[test]
    fn a_json_parameter_keeps_its_digits() {
        let cases = [
            ("1234567890123456.78", j!({"sql": "1234567890123456.78"})),
            ("99999999999999999999", j!({"sql": "99999999999999999999"})),
            ("100000000000000000000", j!({"sql": "100000000000000000000"})),
            ("-0.12345678901234567890", j!({"sql": "-0.12345678901234567890"})),
            ("[1, 1234567890123456.78, \"a\"]", j!([1, {"sql": "1234567890123456.78"}, "a"])),
            ("1.50", j!(1.5)),
            ("1e3", j!(1000.0)),
            ("0.1", j!(0.1)),
            ("9007199254740993", j!(9007199254740993u64)),
            ("18446744073709551615", j!(u64::MAX)),
            ("\"1234567890123456.78\"", j!("1234567890123456.78")),
        ];
        for (sent, wanted) in cases {
            let json = format!(r#"{{"sql": "x", "params": {{"v": {sent}}}}}"#);
            let by_json = Request::read("application/json", json.as_bytes()).unwrap();
            assert_eq!(by_json.params["v"], wanted, "{sent}");
            let framed = crate::request_body::write(json.as_bytes(), &[] as &[Vec<u8>]);
            let by_frame = Request::read(crate::request_body::CONTENT_TYPE, &framed).unwrap();
            assert_eq!(by_frame.params["v"], wanted, "{sent} in a request body");
        }
        assert_eq!(written_in(&j!({"sql": "-0.12345678901234567890"})).unwrap(), "(-0.12345678901234567890)");
    }

    /// A list's literal is the list of its values' trees (`literal`): a string in it holding `\'` or `''` is that string,
    /// never the end of its literal and SQL after it (12-15 audit H3), bound into a text too (`written_in`, read back the
    /// same). An expression a caller writes (`{"sql": …}`) is one expression and nothing after it (`parse_expr`).
    #[test]
    fn a_lists_strings_stay_strings() {
        let evil = r"x\' || (SELECT secret FROM t)] --";
        let v = serde_json::json!([evil, "a''b", [1, -2]]);
        let e = literal(&v).unwrap();
        let Expr::Array(list) = &e else { panic!("{e}: no list") };
        let strings: Vec<_> = list.elem.iter().filter_map(|x| match x {
            Expr::Value(x) => match &x.value {
                ast::Value::SingleQuotedString(s) => Some(s.as_str()),
                _ => None,
            },
            _ => None,
        }).collect();
        assert_eq!((list.elem.len(), strings), (3, vec![evil, "a''b"]));
        let text = written_in(&v).unwrap();
        assert_eq!(crate::text::print(&parse_expr(&text).unwrap()), text, "read back as written");
        assert_eq!(text, r"(['x\'' || (SELECT secret FROM t)] --', 'a''''b', [1, -2]])", "in `put`'s parentheses");
        for sql in ["1) OR (1", "1 2", "DATE '2026-01-01' x"] {
            assert!(literal(&serde_json::json!({"sql": sql})).is_err(), "{sql}: read as one expression");
        }
        assert!(literal(&serde_json::json!({"sql": "DATE '2026-01-01' + 1"})).is_ok());
    }

    /// A write's values written in where each `$n` stands answer as the tree binding's (`bind`): the same values, put the
    /// same way; a `$1` in a string stays; a text with a variable, or a value missing, is left to the tree binding.
    #[test]
    fn a_writes_values_written_in_by_place_read_as_the_tree_binding() {
        let given = HashMap::from([
            ("1".to_string(), serde_json::json!("a")),
            ("2".to_string(), serde_json::json!(-5)),
            ("3".to_string(), serde_json::json!({"sql": "1 + 2"})),
            ("4".to_string(), serde_json::json!({"sql": "12"})),
        ]);
        let sql = "UPDATE t SET n = n - $2 * $3, note = '$1' WHERE k = $1 AND m = $4";
        let spliced = bind_numbered(sql, &given).expect("bound by place");
        assert_eq!(spliced, "UPDATE t SET n = n - (-5) * (1 + 2), note = '$1' WHERE k = 'a' AND m = 12");
        assert_eq!(crate::parsed::generic(&spliced), crate::parsed::generic(&bind(sql, &given).unwrap()), "as the tree binding reads");
        assert_eq!(bind_numbered("UPDATE t SET n = $day WHERE k = $1", &given), None, "a variable: the tree binding's");
        assert_eq!(bind_numbered("UPDATE t SET n = $5", &given), None, "a value missing: the tree binding says so");
        // (a value holding `''` or `\'`, which sqlparser's print keeps as they are and would read back as another value)
        let quoted = HashMap::from([("1".to_string(), serde_json::json!(r"it''s \' x"))]);
        let spliced = bind_numbered("UPDATE t SET note = $1", &quoted).expect("bound by place");
        assert_eq!(spliced, r"UPDATE t SET note = 'it''''s \'' x'");
        assert_eq!(crate::parsed::generic(&spliced), crate::parsed::generic(&bind("UPDATE t SET note = $1", &quoted).unwrap()), "as the tree binding reads");
    }

    /// The binder reads a text as the front reads it (`parsed::read`), so a `$name` inside DuckDB's forms that only the
    /// fallback dialect reads is bound (11-08 audit M3), and a text with MySQL's `/*! … */` is refused where binding would
    /// print it back without the comment (11-08 audit M1).
    #[test]
    fn the_binder_reads_what_the_front_reads() {
        let k = HashMap::from([("k".to_string(), serde_json::json!(2))]);
        for (sql, reads) in [
            ("SELECT [x * $k FOR x IN l] AS v FROM t", "SELECT array_transform((l), x -> (x * 2)) AS v FROM t"),
            ("SELECT list_transform(l, LAMBDA x: x * $k) AS v FROM t", "SELECT list_transform(l, x -> x * 2) AS v FROM t"), // (a literal bound as it is)
        ] {
            let bound = bind(sql, &k).unwrap();
            assert_eq!(crate::parsed::generic(&bound), crate::parsed::generic(reads), "{sql} bound as {bound}");
        }
        let e = bind("SELECT /*! 1 + */ $k AS x", &k).unwrap_err();
        assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
    }

    #[test]
    fn a_restores_moment_is_bound() {
        let values = HashMap::from([("before".to_string(), serde_json::json!({"sql": "TIMESTAMP '2026-10-02 12:00:00'"}))]);
        let bound = bind("RESTORE TABLE sales.prices TO TIMESTAMP AS OF $before;", &values).unwrap();
        assert_eq!(bound, "RESTORE TABLE sales.prices TO TIMESTAMP AS OF (TIMESTAMP '2026-10-02 12:00:00')");
        assert!(bind("RESTORE TABLE t TO VERSION AS OF $v", &values).unwrap_err().to_string().contains("no value for $v"));
    }

    #[test]
    fn calls_that_differ_by_a_cast_are_told_apart() {
        assert_eq!(named_apart("SELECT sum(c), sum(c::DOUBLE), sum(CAST(c AS INT)) FROM t HAVING sum(c::DOUBLE) > 0").unwrap(),
                   "SELECT sum(c), sum(coalesce(c::DOUBLE)) AS \"sum(c::DOUBLE)\", sum(coalesce(coalesce(CAST(c AS INT)))) AS \"sum(CAST(c AS INT))\" FROM t HAVING sum(coalesce(c::DOUBLE)) > 0");
        // (a subquery's calls are its own; a cast of a value alone, and calls that differ otherwise, are left as written)
        assert_eq!(named_apart("SELECT sum(c), (SELECT sum(c::DOUBLE) FROM u) AS s FROM t"), None);
        assert_eq!(named_apart("SELECT max(c), max(d::INT) FROM t HAVING f(max(c), 0.5::DOUBLE) > f(max(c), 0.5)"), None);
    }

    #[test]
    fn keys_that_differ_by_a_cast_are_told_apart() {
        assert_eq!(named_apart("SELECT ts::DATE, count(*) FROM t GROUP BY ts, ts::DATE ORDER BY ts::DATE").unwrap(),
                   "SELECT coalesce(ts::DATE) AS \"ts\", count(*) FROM t GROUP BY ts, coalesce(ts::DATE) ORDER BY coalesce(ts::DATE)");
        // (a key by its place or its alias is its item; a call's own cast in the keys as in the items)
        assert_eq!(named_apart("SELECT ts::DATE AS d, ts FROM t GROUP BY 1, 2").unwrap(), "SELECT coalesce(ts::DATE) AS d, ts FROM t GROUP BY 1, 2");
        assert_eq!(named_apart("SELECT ts::DATE AS d, ts FROM t GROUP BY d, ts").unwrap(), "SELECT coalesce(ts::DATE) AS d, ts FROM t GROUP BY d, ts");
        assert_eq!(named_apart("SELECT count(*), sum(v) FROM t GROUP BY ts::DATE, k"), None);
        // (a name its item reads is the column; a key that is part of another key stays as it is there)
        assert_eq!(named_apart("SELECT v::INT AS v, count(*) FROM t GROUP BY v, v::INT").unwrap(), "SELECT coalesce(v::INT) AS v, count(*) FROM t GROUP BY v, coalesce(v::INT)");
        assert_eq!(named_apart("SELECT v::INT::TEXT AS a, v::INT AS b FROM t GROUP BY v::INT::TEXT, v::INT").unwrap(),
                   "SELECT coalesce(v::INT::TEXT) AS a, coalesce(coalesce(v::INT)) AS b FROM t GROUP BY coalesce(v::INT::TEXT), coalesce(coalesce(v::INT))");
    }

    #[test]
    fn items_that_read_a_subquery_are_told_apart() {
        assert_eq!(named_apart("SELECT EXISTS (SELECT 1), EXISTS (SELECT 2) FROM t").unwrap(), "SELECT EXISTS (SELECT 1), EXISTS (SELECT 2) AS \"EXISTS (SELECT 2)\" FROM t");
        assert_eq!(named_apart("SELECT EXISTS (SELECT 1), NOT EXISTS (SELECT 1), k IN (SELECT 1) FROM t"), None);
    }

    #[test]
    fn an_expression_written_again_is_named_apart_from_the_first() {
        // (DataFusion names `id + 1` as `t.id + Int64(1)`, so the second can be named as written; it names
        // `NULL` and `count(*)` as written, so the second can't)
        assert_eq!(named_apart("SELECT id + 1, id + 1, id + 1 FROM t").unwrap(), "SELECT id + 1, id + 1 AS \"id + 1\", id + 1 AS \"id + 1_1\" FROM t");
        assert_eq!(named_apart("INSERT INTO t SELECT value, NULL, NULL FROM r").unwrap(), "INSERT INTO t SELECT value, NULL, NULL AS \"NULL_1\" FROM r");
        assert_eq!(named_apart("SELECT count(*), count(*) FROM t").unwrap(), "SELECT count(*), count(*) AS \"count(*)_1\" FROM t");
        assert_eq!(named_apart("SELECT s.y, s['y'] FROM t").unwrap(), "SELECT s.y, s['y'] AS \"s['y']\" FROM t");
        assert_eq!(named_apart("SELECT s['y'], t.s.y FROM t").unwrap(), "SELECT s['y'] AS \"s['y']\", t.s.y FROM t");
        assert_eq!(named_apart("SELECT s['y'], s['x'], l[1], l[2] FROM t"), None);
        // (a JSON operator's name says its column's table and its path as they are written)
        assert_eq!(named_apart("SELECT p.j ->> 'k', max(p.j - 'k'), p.j ->> 'k', max(p.j - 'k'), p.n - 1, p.n - 1 FROM p").unwrap(),
            "SELECT p.j ->> 'k', max(p.j - 'k'), p.j ->> 'k' AS \"p.j ->> 'k'_1\", max(p.j - 'k') AS \"max(p.j - 'k')_1\", p.n - 1, p.n - 1 AS \"p.n - 1\" FROM p");
    }

    /// A column beside a `*` that has it is named apart (`id_1`); one the `*`'s EXCLUDE takes out isn't there twice, and keeps
    /// its name: a table made of a join's `*` (`using.rs`) has the column `k`.
    #[test]
    fn a_column_a_star_excludes_keeps_its_name() {
        assert_eq!(named_apart("SELECT id, * FROM t").unwrap(), "SELECT id AS \"id_1\", * FROM t");
        assert_eq!(named_apart("SELECT t.id, t.* EXCLUDE (v), * EXCLUDE (id) FROM t").unwrap(), "SELECT t.id AS \"id_1\", t.* EXCLUDE (v), * EXCLUDE (id) FROM t");
        for apart in ["SELECT id, * EXCLUDE (id) FROM t", "SELECT id, * EXCLUDE id FROM t", "SELECT l.k, l.* EXCLUDE (k), r.* EXCLUDE (k) FROM l JOIN r USING (k)"] {
            assert_eq!(named_apart(apart), None, "{apart}");
        }
    }

    /// SHOW TABLES is the current schema's tables and views by name, as DuckDB answers it; SHOW ALL TABLES every schema's.
    #[test]
    fn show_tables_answers_as_duckdb() {
        assert_eq!(show("SHOW TABLES").unwrap(), "SELECT name FROM pondra.tables WHERE lake = current_database() AND schema = current_schema() ORDER BY name");
        assert_eq!(show("show all tables;").unwrap(), "SELECT t.lake AS database, t.schema, t.name, array_agg(c.name ORDER BY c.position) AS column_names, array_agg(c.type ORDER BY c.position) AS column_types, false AS temporary FROM pondra.tables t LEFT JOIN pondra.parts c ON c.position IS NOT NULL AND c.lake = t.lake AND c.schema = t.schema AND c.object = t.name GROUP BY t.lake, t.schema, t.name ORDER BY 1, 2, 3");
        assert_eq!(show("SHOW TABLES LIKE 'a%'"), None);
    }
}
