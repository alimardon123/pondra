//! The clauses of a view's statement that the parser doesn't take, read in one place:
//!
//! - its list's key facts, `(PRIMARY KEY (id) NOT ENFORCED, …)` (ADR-065 §2, `facts.rs`), and a materialized view's key and
//!   checks, `(PRIMARY KEY (id), CONSTRAINT c CHECK (…) ON VIOLATION DROP ROW, EXPECT (…))` (M10, ADR-036 §2);
//! - when a materialized view moves (M17), between its name (its list and `WITH`) and `AS`: `SCHEDULE '1 minute'`, `SCHEDULE
//!   'cron 0 2 * * * Asia/Samarkand'`, or `AFTER load_orders [, …]`, the words tasks take;
//! - `EMIT FINAL` at its query's end: each group once, when it's over (`once.rs`).
//!
//! A hook of the fallback dialect (`dialect::Fallback`) reads them from the statement's tokens and writes them as one option
//! of its `WITH (…)`, `CARRIED`, which the parser takes. So the statement is a tree like any other for all that reads one: the
//! session's path places its names, the front expands its query's macros, functions, `AT` and FROM first, and `write::parse`
//! takes the clauses back as the view's options (`taken`). (Read apart by `write::parse` alone, as they were, such a view was
//! made in `public` and read its tables there whatever the session's search_path said, and its query kept none of the
//! front's forms.)

use crate::codes::coded;
use crate::dialect::{spliced, Piece, Rest, Splice};
use crate::views::{Expect, OnViolation};
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use datafusion::sql::sqlparser::ast::{self, CreateTableOptions, SqlOption, Statement};
use datafusion::sql::sqlparser::dialect::{Dialect, GenericDialect};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::Token;
use std::collections::BTreeMap;

/// The option a view's statement carries its clauses in, as the parser takes them: base64url of their JSON, a map of a
/// view's options (`views::options`: `schedule`, `after`, `emit`, `expect`, `views::KEY`) and `facts`.
const CARRIED: &str = "pondra_clauses";

const MOVES: &str = "CREATE MATERIALIZED VIEW v [WITH (…)] SCHEDULE '1 minute' | 'cron 0 2 * * * UTC' | AFTER task [, …] AS SELECT …";

/// The front's pass of this module (`passes.rs`): the hook, looked at in a text that names a view.
pub(crate) fn pass() -> crate::passes::Pass {
    use crate::passes::{Hook, Parse, Pass, Run};
    let reads = &[
        "CREATE MATERIALIZED VIEW v SCHEDULE '1 hour' AS SELECT 1 AS a",
        "CREATE OR REPLACE MATERIALIZED VIEW s.v WITH (lateness = '1 minute') AFTER load, nightly.prep AS FROM t",
        "CREATE MATERIALIZED VIEW v (PRIMARY KEY (id), CONSTRAINT c CHECK (id > 0) ON VIOLATION DROP ROW) WITH (scd = 2, sequence_by = at) AS SELECT * FROM t",
        "CREATE VIEW v (PRIMARY KEY (id) NOT ENFORCED) AS SELECT id FROM t",
        "CREATE MATERIALIZED VIEW v AS SELECT date_trunc('minute', ts) AS m, count(*) AS n FROM t GROUP BY 1 EMIT FINAL",
    ];
    Pass { name: "view_clauses.read", order: 0, words: vec!["view"], marks: vec![], literals: false, run: Run::Parse(Parse { claims: "view schedule", reads, hook: Hook::Statement(read) }) }
}

/// The hook: the statement with its clauses carried (`CARRIED`), if it has any. One whose clauses are wrong is left as it
/// is, so the text's error is generic's and `write::parse` refuses it in their words (`refused`).
fn read(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let edits = carried(&Rest::of(p)).ok()?;
    spliced(d, p, edits)
}

/// Why `sql`, which no dialect reads, is no view's statement as its clauses have it: None when they aren't why. A clause that
/// can't be read is a syntax error (42601), unless its refusal says otherwise.
pub(crate) fn refused(sql: &str) -> Option<anyhow::Error> {
    let generic = GenericDialect {};
    let p = Parser::new(&generic).try_with_sql(sql).ok()?;
    let e = carried(&Rest::of(&p)).err()?;
    Some(if e.chain().any(|c| c.is::<crate::codes::Coded>()) { e } else { coded("42601", format!("{e:#}")) })
}

/// The clauses `v` carries, taken out of its options: none for a view with none.
pub(crate) fn taken(v: &mut ast::CreateView) -> Result<BTreeMap<String, String>> {
    let (CreateTableOptions::With(options) | CreateTableOptions::Options(options)) = &mut v.options else { return Ok(BTreeMap::new()) };
    let Some(at) = options.iter().position(is_carried) else { return Ok(BTreeMap::new()) };
    let clauses = decoded(&options.remove(at))?;
    if options.is_empty() {
        v.options = CreateTableOptions::None;
    }
    Ok(clauses)
}

/// Whether `v` ends EMIT FINAL: it keeps its query's MATCH_RECOGNIZE as it is (`matches.rs`).
pub(crate) fn emits_final(v: &ast::CreateView) -> bool {
    let (CreateTableOptions::With(options) | CreateTableOptions::Options(options)) = &v.options else { return false };
    options.iter().find(|o| is_carried(o)).and_then(|o| decoded(o).ok()).is_some_and(|c| c.contains_key("emit"))
}

/// What `v`'s clauses name, for `change` to write otherwise.
pub(crate) fn placed(v: &mut ast::CreateView, change: impl FnOnce(&mut Named)) {
    let (CreateTableOptions::With(options) | CreateTableOptions::Options(options)) = &mut v.options else { return };
    let Some(option) = options.iter_mut().find(|o| is_carried(o)) else { return };
    let Ok(mut clauses) = decoded(option) else { return };
    let said = |clause: &str| clauses.get(clause).map_or("", String::as_str);
    let mut named = Named {
        after: crate::text::names(said("after")),
        key: crate::text::names(said(crate::views::KEY)),
        expect: crate::from_json::read(said("expect")).unwrap_or_default(),
        facts: crate::from_json::read(said("facts")).unwrap_or_default(),
    };
    change(&mut named);
    let json = |all: serde_json::Result<String>| all.unwrap_or_default();
    let now = [("after", crate::text::list_of(&named.after)), (crate::views::KEY, crate::text::list_of(&named.key)), ("expect", json(serde_json::to_string(&named.expect))), ("facts", json(serde_json::to_string(&named.facts)))];
    for (clause, now) in now {
        clauses.entry(clause.into()).and_modify(|c| *c = now);
    }
    *option = SqlOption::KeyValue { key: ast::Ident::new(CARRIED), value: ast::Expr::value(ast::Value::SingleQuotedString(encoded(&clauses))) };
}

/// The names in a view's clauses (`placed`), none for a clause it hasn't: the tasks it follows (AFTER), its PRIMARY KEY's columns, its
/// checks, and its key facts, whose FOREIGN KEYs refer to tables.
pub(crate) struct Named {
    pub after: Vec<String>,
    pub key: Vec<String>,
    pub expect: Vec<Expect>,
    pub facts: Vec<crate::constraints::Constraint>,
}

/// Whether `o` is the option Pondra's own clauses are carried in, no option of the statement's.
pub(crate) fn is_carried(o: &SqlOption) -> bool { matches!(o, SqlOption::KeyValue { key, .. } if key.value.eq_ignore_ascii_case(CARRIED)) }

fn encoded(clauses: &BTreeMap<String, String>) -> String { B64.encode(serde_json::to_vec(clauses).unwrap_or_default()) }

fn decoded(o: &SqlOption) -> Result<BTreeMap<String, String>> {
    let text = match o {
        SqlOption::KeyValue { value: ast::Expr::Value(v), .. } => match &v.value {
            ast::Value::SingleQuotedString(s) => Some(s),
            _ => None,
        },
        _ => None,
    };
    text.and_then(|t| serde_json::from_slice(&B64.decode(t).ok()?).ok()).with_context(|| format!("{CARRIED} is no option of a view's: its clauses are written before AS, SCHEDULE '1 hour' or a list (PRIMARY KEY (id))"))
}

/// The start of a view's statement, by its tokens' places: `CREATE [OR REPLACE] [TEMP] [MATERIALIZED] VIEW [IF NOT EXISTS]
/// name`, where its list (or what stands in its place) starts, and its query's AS.
struct Head {
    temporary: bool,
    materialized: bool,
    name: usize,
    list: usize,
    query: usize,
}

impl Head {
    fn of(r: &Rest) -> Option<Head> {
        let mut i = 0;
        // (words that stand together, or not at all: a view may be named `if`, `after` or `schedule`)
        let mut words = |all: &[Keyword]| {
            let here = all.iter().enumerate().all(|(k, w)| r.is(i + k, *w));
            i += if here { all.len() } else { 0 };
            here
        };
        if !words(&[Keyword::CREATE]) {
            return None;
        }
        words(&[Keyword::OR, Keyword::REPLACE]);
        let temporary = words(&[Keyword::TEMP]) || words(&[Keyword::TEMPORARY]);
        let materialized = words(&[Keyword::MATERIALIZED]);
        if !words(&[Keyword::VIEW]) {
            return None;
        }
        words(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
        let word = |k: usize| matches!(r.token(k), Token::Word(_));
        let (name, mut list) = (i, i + 1);
        while matches!(r.token(list), Token::Period) && word(list + 1) {
            list += 2;
        }
        let query = r.level(list).find(|&k| r.is(k, Keyword::AS))?;
        word(name).then_some(Head { temporary, materialized, name, list, query })
    }
}

/// The edits that carry a view's clauses in its `WITH (…)` (`CARRIED`): none for a statement that has none, or that is no
/// view's.
fn carried(r: &Rest) -> Result<Vec<Splice>> {
    let Some(v) = Head::of(r) else { return Ok(vec![]) };
    let (mut clauses, mut edits, mut options) = (BTreeMap::new(), vec![], v.list);
    if let (Token::LParen, Some(close)) = (r.token(v.list), r.close_of(v.list)) {
        let columns = listed(r, &v, close, &mut clauses)?;
        options = close + 1;
        if !clauses.is_empty() {
            // (what is left of it names the view's columns)
            let mut left = vec![];
            for (n, (from, to)) in columns.into_iter().enumerate() {
                left.extend([Piece::Text(if n == 0 { "(" } else { "," }.into()), Piece::Same(from, to)]);
            }
            if !left.is_empty() {
                left.push(Piece::Text(")".into()));
            }
            edits.push(r.splice(v.list, options, left));
        }
    }
    if v.materialized {
        if let Some(at) = moves(r, options, v.query, &mut clauses)? {
            edits.push(r.splice(at, v.query, vec![]));
        }
        let end = r.len().saturating_sub(2);
        if end > v.query && r.named(end, "emit") && r.is(end + 1, Keyword::FINAL) {
            // (a subquery before MATCH_RECOGNIZE, which a hook would read as a CTE: refused in the view's words)
            if crate::views::Matchings::get().and_then(|m| (m.under_emit_final)(&r.text(0, end))) == Some(true) {
                return Err(coded("0A000", "EMIT FINAL over a MATCH_RECOGNIZE of a subquery or a join isn't supported: the view reads a lake table by its name: write CREATE MATERIALIZED VIEW v AS SELECT … FROM t MATCH_RECOGNIZE (…) EMIT FINAL"));
            }
            clauses.insert("emit".into(), "final".into());
            edits.push(r.splice(end, end + 2, vec![]));
        }
    }
    if clauses.is_empty() {
        return Ok(vec![]);
    }
    let carried = format!("{CARRIED} = '{}'", encoded(&clauses));
    let with = r.level(options).take_while(|&k| k < v.query).find(|&k| r.is(k, Keyword::WITH) && matches!(r.token(k + 1), Token::LParen)).and_then(|k| r.close_of(k + 1));
    edits.push(match with {
        Some(close) => r.splice(close, close, vec![Piece::Text(format!(", {carried}"))]),
        None => r.splice(options, options, vec![Piece::Text(format!("WITH ({carried})"))]),
    });
    Ok(edits)
}

/// Reads the list of view `v`, which `close` closes, into its `clauses`: its facts, and a materialized view's key and checks.
/// Answers the items that name its columns.
fn listed(r: &Rest, v: &Head, close: usize, clauses: &mut BTreeMap<String, String>) -> Result<Vec<(usize, usize)>> {
    let (mut columns, mut facts, mut expect, mut key) = (vec![], vec![], Vec::<Expect>::new(), None::<Vec<String>>);
    let named = r.text(v.name, v.list);
    // (its own name, the last part: what a check given no name is named after, `check_name`)
    let short = crate::text::parts(&named).pop().unwrap_or_default();
    for (from, to) in items(r, v.list, close) {
        let k = if r.is(from, Keyword::CONSTRAINT) { from + 2 } else { from };
        let is_key = r.is(k, Keyword::PRIMARY) && r.is(k + 1, Keyword::KEY);
        // (a materialized view's PRIMARY KEY is the key it keeps its rows by, its SCD type in WITH (scd = …): M10. Said NOT
        // ENFORCED, it is a fact about its rows instead)
        if is_key && v.materialized && !(k..to).any(|i| r.is(i, Keyword::NOT) && r.is(i + 1, Keyword::ENFORCED)) {
            let columns = Some(k + 2).filter(|&open| matches!(r.token(open), Token::LParen) && r.close_of(open) == Some(to - 1)).map(|open| items(r, open, to - 1)).filter(|c| !c.is_empty());
            let columns = columns.context("PRIMARY KEY (…): the key's columns in parentheses")?;
            ensure!(key.is_none(), "a materialized view has one PRIMARY KEY");
            key = Some(columns.into_iter().map(|(a, b)| crate::text::object_of(r.text(a, b).trim())).collect());
            continue;
        }
        // (a CHECK is a materialized view's check of its rows; a stored view's is refused as a fact)
        let fact = is_key || r.is(k, Keyword::UNIQUE) || (r.is(k, Keyword::FOREIGN) && r.is(k + 1, Keyword::KEY)) || (r.is(k, Keyword::CHECK) && !v.materialized);
        if fact && to > k + 1 {
            if v.temporary {
                return Err(coded("0A000", "a temporary view keeps no facts: make it a view (CREATE VIEW …)"));
            }
            facts.push(crate::facts::item(&named, &r.text(from, to))?);
            continue;
        }
        match if v.materialized { check(r, from, to, &short, &expect)? } else { None } {
            Some(e) => expect.push(e),
            None => columns.push((from, to)),
        }
    }
    if !facts.is_empty() {
        clauses.insert("facts".into(), serde_json::to_string(&facts)?);
    }
    if !expect.is_empty() {
        clauses.insert("expect".into(), serde_json::to_string(&expect)?);
    }
    if let Some(key) = key {
        clauses.insert(crate::views::KEY.into(), crate::text::list_of(&key));
    }
    Ok(columns)
}

/// The items between `open` and `close` (a list's brackets, or AFTER and AS), by their tokens' places.
fn items(r: &Rest, open: usize, close: usize) -> Vec<(usize, usize)> {
    let (mut all, mut from) = (vec![], open + 1);
    for k in r.level(open + 1).take_while(|&k| k < close).filter(|&k| matches!(r.token(k), Token::Comma)).chain([close]) {
        if from < k {
            all.push((from, k));
        }
        from = k + 1;
    }
    all
}

/// An item of a materialized view's list as a check of its rows, `[CONSTRAINT c] CHECK (…) [ON VIOLATION DROP ROW | FAIL]` or
/// `EXPECT (…)` (Databricks' word): None for a column's name. `view` and the checks `before` it name one given no name.
fn check(r: &Rest, from: usize, to: usize, view: &str, before: &[Expect]) -> Result<Option<Expect>> {
    let (mut k, mut name) = (from, None);
    if r.is(k, Keyword::CONSTRAINT) {
        name = Some(match r.token(k + 1) {
            Token::Word(w) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
            Token::Word(w) => w.value.clone(),
            _ => bail!("CONSTRAINT <name> CHECK (…)"),
        });
        k += 2;
    }
    let (word, on) = match () {
        _ if r.is(k, Keyword::CHECK) => ("CHECK", OnViolation::Fail),
        _ if r.named(k, "expect") => ("EXPECT", OnViolation::Keep),
        _ if name.is_none() => return Ok(None),
        _ => bail!("CONSTRAINT {}: CHECK (…) or EXPECT (…), then ON VIOLATION DROP ROW or FAIL if you like", name.unwrap_or_default()),
    };
    ensure!(matches!(r.token(k + 1), Token::LParen), "{word} (…): the condition in parentheses");
    let close = r.close_of(k + 1).filter(|&c| c > k + 2 && c < to).with_context(|| format!("{word} (…): a condition"))?;
    let rest: Vec<String> = (close + 1..to).map(|i| r.token(i).to_string().to_uppercase()).collect();
    // (EXPECT should hold: its row is kept and counted, nothing else. Leaving the row out or failing the write is CHECK's,
    // which must hold: M19, his yes 12-02)
    if !rest.is_empty() && on == OnViolation::Keep {
        return Err(coded("42601", "EXPECT (…) should hold: a row that breaks it is kept and counted, and takes no ON VIOLATION. CHECK (…) must hold: write CHECK (…) ON VIOLATION DROP ROW to leave such a row out, or CHECK (…) to fail its write"));
    }
    let on = match rest.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [] => on,
        ["ON", "VIOLATION", "DROP", "ROW"] => OnViolation::Drop,
        ["ON", "VIOLATION", "FAIL"] | ["ON", "VIOLATION", "FAIL", "UPDATE"] => OnViolation::Fail,
        _ => bail!("after {word} (…): ON VIOLATION DROP ROW, or ON VIOLATION FAIL"),
    };
    let check = crate::grouping::expression(&r.text(k + 2, close)).into_owned(); // (grouped once, here: every write runs it)
    let name = name.unwrap_or_else(|| crate::rules::check_name(view, &check, on, &|n| before.iter().any(|e| e.name == n)));
    Ok(Some(Expect { name, check, on, id: String::new() }))
}

/// Reads when a materialized view moves, from `from` (past its list) to its query's AS at `query`, into its `clauses`.
/// Answers where `SCHEDULE` or `AFTER` stands: what follows it, up to AS, is its own.
fn moves(r: &Rest, from: usize, query: usize, clauses: &mut BTreeMap<String, String>) -> Result<Option<usize>> {
    let mut said = r.level(from).take_while(|&k| k < query).filter(|&k| r.named(k, "schedule") || r.is(k, Keyword::AFTER));
    let Some(at) = said.next() else { return Ok(None) };
    if said.next().is_some() {
        return Err(coded("42601", format!("SCHEDULE or AFTER, once: {MOVES}")));
    }
    let wrong = |what: &str| coded("42601", format!("{what}: {MOVES}"));
    if r.named(at, "schedule") {
        match r.token(at + 1) {
            Token::SingleQuotedString(t) if at + 2 == query => clauses.insert("schedule".into(), t.clone()),
            _ => return Err(wrong("SCHEDULE takes how often, in quotes, then AS")),
        };
        return Ok(Some(at));
    }
    let tasks = items(r, at, query).into_iter().map(|(a, b)| task(&r.text(a, b))).collect::<Option<Vec<_>>>().filter(|t| !t.is_empty());
    clauses.insert("after".into(), crate::text::list_of(&tasks.ok_or_else(|| wrong("AFTER names the tasks it follows"))?));
    Ok(Some(at))
}

/// A task's name as the catalog has it (`sales.load`, `"Load"`), if `text` is one and nothing more.
fn task(text: &str) -> Option<String> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(text).ok()?;
    let n = p.parse_object_name(false).ok()?;
    (p.peek_token().token == Token::EOF).then(|| crate::text::object(&n))
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::ddl::Ddl;
    use crate::write::Stmt;

    /// The view `sql` makes, as `write::parse` reads it: its name, its query and its options.
    fn made(sql: &str) -> (String, String, BTreeMap<String, String>) {
        match crate::write::parse(sql) {
            Some(Stmt::Ddl(mut d)) if d.len() == 1 => match d.remove(0) {
                Ddl::CreateMaterialized { name, sql, options, .. } => (name, sql, options),
                Ddl::Replacing { then, .. } | Ddl::Unless { then, .. } => match *then {
                    Ddl::CreateMaterialized { name, sql, options, .. } => (name, sql, options),
                    _ => panic!("{sql}: no materialized view"),
                },
                _ => panic!("{sql}: no materialized view"),
            },
            Some(Stmt::Invalid(e) | Stmt::Refused(_, e)) => panic!("{sql}: {e}"),
            _ => panic!("{sql}: not one DDL statement"),
        }
    }

    /// What `sql` is refused with: its code and its words.
    fn refusal(sql: &str) -> (String, String) {
        match crate::write::parse(sql) {
            Some(Stmt::Invalid(e)) => (String::new(), e),
            Some(Stmt::Refused(c, e)) => (c.to_string(), e),
            _ => panic!("{sql}: not refused"),
        }
    }

    fn checks(sql: &str) -> Vec<Expect> { serde_json::from_str(&made(sql).2["expect"]).unwrap() }

    /// SCHEDULE and AFTER (M17), between the view's name (its list and WITH) and AS, are the view's options; a view, a column
    /// or an alias of those names is a name.
    #[test]
    fn when_a_view_moves_is_an_option() {
        let (name, query, o) = made("CREATE MATERIALIZED VIEW s.top WITH (lateness = '1 minute') SCHEDULE '1 minute' AS SELECT 1 AS a");
        assert_eq!((name.as_str(), query.as_str(), o["schedule"].as_str(), o["lateness"].as_str(), o.len()), ("s.top", "SELECT 1 AS a", "1 minute", "1 minute", 2));
        let (_, query, o) = made("create materialized view r (PRIMARY KEY (a)) AFTER load_orders, nightly.\"Load\" AS SELECT 1 AS a");
        assert_eq!((query.as_str(), o["after"].as_str(), o[crate::views::KEY].as_str()), ("SELECT 1 AS a", "load_orders, nightly.Load", "a"));
        for (sql, name, schedule) in [
            ("CREATE MATERIALIZED VIEW s.schedule SCHEDULE '1 hour' AS SELECT 1 AS a", "s.schedule", Some("1 hour")),
            ("CREATE MATERIALIZED VIEW IF NOT EXISTS \"schedule\" SCHEDULE '1 hour' AS SELECT 1 AS a", "schedule", Some("1 hour")),
            ("CREATE OR REPLACE MATERIALIZED VIEW v SCHEDULE '1 hour' AS SELECT 1 AS a", "v", Some("1 hour")),
            ("CREATE MATERIALIZED VIEW after AS SELECT 1 AS schedule", "after", None),
        ] {
            let (n, _, o) = made(sql);
            assert_eq!((n.as_str(), o.get("schedule").map(String::as_str), o.contains_key("after")), (name, schedule, false), "{sql}");
        }
        assert_eq!(made("CREATE MATERIALIZED VIEW after AFTER t AS SELECT 1 AS a").2["after"], "t");
        for sql in ["CREATE MATERIALIZED VIEW v SCHEDULE 1 minute AS SELECT 1", "CREATE MATERIALIZED VIEW v SCHEDULE '1 minute' AFTER t AS SELECT 1", "CREATE MATERIALIZED VIEW v AFTER AS SELECT 1", "CREATE MATERIALIZED VIEW v (PRIMARY KEY id) AS SELECT 1 AS id", "CREATE MATERIALIZED VIEW v (CHECK a > 0) AS SELECT 1 AS a", "CREATE MATERIALIZED VIEW v AFTER a b AS SELECT 1", "CREATE MATERIALIZED VIEW v WITH (schedule = '1 hour') SCHEDULE '1 minute' AS SELECT 1 AS a"] {
            assert_eq!(refusal(sql).0, "42601", "{sql}");
        }
        for sql in ["CREATE VIEW v (PRIMARY KEY (a)) AS SELECT 1 AS a", "CREATE TEMP VIEW v (PRIMARY KEY (a) NOT ENFORCED) AS SELECT 1 AS a"] {
            assert_eq!(refusal(sql).0, "0A000", "{sql}");
        }
    }

    /// M1: a check given no name is named as Postgres names one, from the view and its condition's first column, with a
    /// number after it when taken; M19: EXPECT takes no ON VIOLATION, which names the CHECK form.
    #[test]
    fn checks_are_named_from_their_condition_and_expect_takes_no_on_violation() {
        let got = checks("CREATE MATERIALIZED VIEW sales.silver (CHECK (amount > 0) ON VIOLATION DROP ROW, EXPECT (o.buyer IS NOT NULL), CHECK (amount < 1000), CONSTRAINT mine CHECK (1 = 1)) AS SELECT * FROM t");
        let named: Vec<(&str, OnViolation)> = got.iter().map(|e| (e.name.as_str(), e.on)).collect();
        assert_eq!(named, [("silver_amount_check", OnViolation::Drop), ("silver_buyer_expect", OnViolation::Keep), ("silver_amount_check1", OnViolation::Fail), ("mine", OnViolation::Fail)]);
        assert_eq!(checks("CREATE MATERIALIZED VIEW v (CHECK (1 = 1)) AS SELECT 1 AS a")[0].name, "v_check", "a condition with no column");
        let (code, said) = refusal("CREATE MATERIALIZED VIEW v (CONSTRAINT c EXPECT (x > 0) ON VIOLATION DROP ROW) AS SELECT 1 AS x");
        assert!(code == "42601" && said.contains("CHECK (…) ON VIOLATION DROP ROW"), "{code}: {said}");
        for (sql, words) in [
            ("CREATE MATERIALIZED VIEW v (CHECK x > 0) AS SELECT 1 AS x", "the condition in parentheses"),
            ("CREATE MATERIALIZED VIEW v (CHECK ()) AS SELECT 1 AS x", "CHECK (…): a condition"),
            ("CREATE MATERIALIZED VIEW v (CHECK (x > 0) ON VIOLATION SKIP) AS SELECT 1 AS x", "ON VIOLATION DROP ROW, or ON VIOLATION FAIL"),
            ("CREATE MATERIALIZED VIEW v (CONSTRAINT c UNIQUE (x)) AS SELECT 1 AS x", "write CONSTRAINT c UNIQUE (x) NOT ENFORCED"),
        ] {
            assert!(refusal(sql).1.contains(words), "{sql}: {}", refusal(sql).1);
        }
    }

    /// M10: a view's PRIMARY KEY comes out of its list beside its checks and its columns' names, each as the text has it: a
    /// string's doubled quote, a backslash and a quoted name's too.
    #[test]
    fn a_list_gives_the_key_the_checks_and_the_columns() {
        let sql = "CREATE MATERIALIZED VIEW c (id, \"Region\", PRIMARY KEY (id, \"Region\"), CHECK (s <> 'it''s' AND s <> 'a\\b' AND \"q\"\"x\" > 0)) WITH (scd = 2, sequence_by = at, delete_when = 'op = ''D''') AS SELECT 'a''b' AS a, 2 AS b";
        let (_, query, o) = made(sql);
        assert_eq!((o[crate::views::KEY].as_str(), o["delete_when"].as_str(), o["scd"].as_str()), ("id, Region", "op = 'D'", "2"));
        assert_eq!(query, "SELECT 'a''b' AS id, 2 AS \"Region\"");
        assert_eq!(checks(sql)[0].check, "s <> 'it''s' AND s <> 'a\\b' AND \"q\"\"x\" > 0");
        for sql in ["CREATE MATERIALIZED VIEW c (PRIMARY KEY (a), PRIMARY KEY (b)) AS SELECT 1 AS a", "CREATE MATERIALIZED VIEW c (PRIMARY KEY a) AS SELECT 1 AS a", "CREATE MATERIALIZED VIEW c (PRIMARY KEY ()) AS SELECT 1 AS a"] {
            assert!(refusal(sql).1.contains("PRIMARY KEY"), "{sql}");
        }
        assert!(refusal("CREATE MATERIALIZED VIEW c WITH (pondra_clauses = 'x') AS SELECT 1 AS a").1.contains("is no option of a view's"));
    }

    /// Whatever its clauses, a view's statement is a tree: the session's path places its name, the tables its query and its
    /// FOREIGN KEYs read and the tasks it follows, and the front reads its query's macros, `AT` and FROM first (12-21: such a
    /// view was made in `public` and read its tables there under another search_path, and none of those forms was read).
    #[tokio::test]
    async fn every_clause_leaves_the_query_to_the_path_and_the_front() -> Result<()> {
        let lake = crate::store::Lake::open(&format!("memory://clauses-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let scope = crate::auth::Principal::node().scope;
        for sql in ["CREATE MACRO twice(x) AS x * 2", "CREATE SCHEMA s", "CREATE TABLE s.t (id INT, ts TIMESTAMP)", "CREATE TABLE t (id INT, ts TIMESTAMP)"] {
            for d in match crate::write::parse(sql) { Some(Stmt::Ddl(d)) => d, _ => vec![] } {
                crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
            }
        }
        let front = |sql: String| { let (lake, scope) = (lake.clone(), scope.clone()); async move { crate::context::scope(crate::front::expand(&crate::host::Asking::of(&lake, &scope), &sql, &std::collections::HashMap::new())).await } };
        for (clauses, tail) in [("", ""), (" SCHEDULE '1 hour'", ""), (" AFTER load", ""), (" (PRIMARY KEY (id))", ""), (" (PRIMARY KEY (id) NOT ENFORCED)", ""), (" (CHECK (id > 0) ON VIOLATION DROP ROW) SCHEDULE '1 hour'", ""), ("", " EMIT FINAL")] {
            let view = |q: &str| format!("CREATE MATERIALIZED VIEW v{clauses} AS {q}{tail}");
            assert_eq!(made(&front(view("SELECT twice(id) AS d FROM t")).await?).1, made(&front("CREATE MATERIALIZED VIEW v AS SELECT twice(id) AS d FROM t".into()).await?).1, "{clauses}{tail}: a macro");
            assert_eq!(made(&front(view("FROM t")).await?).1, "SELECT * FROM t", "{clauses}{tail}: FROM first");
            assert!(made(&front(view("SELECT * FROM t AT (VERSION => 1)")).await?).1.contains("\"at:"), "{clauses}{tail}: a table as it was");
            // (a typo in the query is said where it stands, whatever stands before it)
            let e = crate::parsed::read(&view("SELECT id FROM t WHERE id > )")).expect_err("a typo");
            assert!(e.to_string().contains("found: )"), "{clauses}{tail}: {e}");
        }
        Ok(())
    }
}
