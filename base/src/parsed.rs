//! A statement's text parsed once for the front's looks at it. `write::parse` (what kind of statement it is), `front::expand`
//! (what to expand in it) and `expander::named_apart` (its answer's column names) each parsed the same text with sqlparser's
//! generic dialect: about 0.4M instructions each for a TPC-H query, where a copy of what one parse made is a fifteenth of that.
//! So a statement's texts are kept with what they parsed to, in its context (`context.rs`), and each look takes its own
//! copy, to change as it likes. A text's tokens are kept the same way (`text::tokens`).
use crate::dialect::Generic;
use datafusion::sql::sqlparser::ast::{self, Expr, Query, Statement};
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use std::ops::ControlFlow;
use std::sync::Arc;

/// The longest text a statement keeps the parse and tokens of for its looks (`keeps`): a longer one (a bulk INSERT's rows) is
/// parsed and tokenized each time it is asked for, as keeping its tree would hold its rows several times over. (12-14: kept up
/// to 64 KB only, a 100-row upsert's 124 KB text was parsed three or four times for its looks, 7.5% of its instructions.)
pub const LONGEST: usize = 1 << 20;

/// A text up to 64 KB is always kept: its tokens and tree, however dense, are about 11 MB at most.
pub const SHORT: usize = 64 << 10;

/// The most tokens a text past `SHORT` is kept with (`text::tokens`): 64K, about 4.6 MB of tokens and about twice that of tree,
/// so a kept text holds about 15 MB at most however its bytes go. Its bytes don't say: a 100-row upsert of 122 KB is 835 tokens
/// (0.6 MB of tokens and tree), a dense 1.1 MB VALUES 825K (186 MB: L6's review of #1765).
pub const MOST_TOKENS: usize = 64 << 10;

/// The most expressions a tree past `SHORT` is kept with as its print's parse (`keep`) when nothing tokenized the print (the
/// front's text, an upsert's rows): 32K `Expr`s of 328 B, about 10 MB, as `MOST_TOKENS` bounds a text that was tokenized. A
/// walk counts them and stops past it, so a dense tree costs no more than the bound to look at (L6's, 12-14).
pub const MOST_EXPRESSIONS: usize = 32 << 10;

/// Whether the running statement keeps `sql`'s parse for its looks: a text up to `SHORT` always; one up to `LONGEST` once its
/// tokens are kept (`text::tokens` keeps them when they are at most `MOST_TOKENS`) or its tree is (`keep`, when it has at most
/// `MOST_EXPRESSIONS`), asked of its context only, never tokenized or parsed here; a longer or denser one never. What is kept
/// is kept per statement in flight (its context), for its life.
pub fn keeps(sql: &str) -> bool { sql.len() <= SHORT || (sql.len() <= LONGEST && (crate::text::kept_tokens(sql) || already(sql).is_some())) }

type Parsed = crate::context::Parsed;

/// `sql` parsed as `Parser::parse_sql(&GenericDialect {}, sql)` parses it, the same statements or the same error. Under the
/// one-parse check (`checked`) each query is held to its print: it reads back as it means (`reads_back`).
pub fn generic(sql: &str) -> Result<Vec<Statement>, ParserError> {
    Arc::try_unwrap(shared(sql)).unwrap_or_else(|kept| (*kept).clone()) // (a kept parse copied outside the lock: another statement's look waits for no copy)
}

/// `sql` parsed as `generic` parses it, and kept nowhere: for a text that isn't one the running statement asks for again.
pub fn once(sql: &str) -> Result<Vec<Statement>, ParserError> { settled_parse(sql, whole(Parser::new(&Generic).try_with_sql(sql)?)?) }

/// Every statement of a parser's text. sqlparser stops at an END past a statement, as if the statement stood in a block, and says
/// nothing of what follows: `SELECT 1, end FROM t` answered 1 with no look at `t`, and `DELETE FROM t END WHERE id = 1` read no WHERE.
pub fn whole(mut p: Parser) -> Result<Vec<Statement>, ParserError> {
    let stmts = p.parse_statements()?;
    match p.peek_token_ref() {
        t if t.token == Token::EOF => Ok(stmts),
        more => p.expected_ref("end of statement", more),
    }
}

/// One expression, and one query, read from a text as `once` reads statements.
pub fn expression(sql: &str) -> Result<Expr, ParserError> { next_expression(&mut part(sql)?) }

/// (All of the text is the query: what stands after it was dropped, a function's second statement among it.)
pub fn query(sql: &str) -> Result<Box<Query>, ParserError> {
    let mut p = part(sql)?;
    let q = next_query(&mut p)?;
    while p.consume_token(&Token::SemiColon) {}
    match &p.peek_token_ref().token {
        Token::EOF => Ok(q),
        more => Err(ParserError::ParserError(format!("one query ends before {more}: only one is read here"))),
    }
}

/// A parser at the start of a function's body or another part of a statement kept as its text: the front's hooks never see it,
/// so Postgres's `ONLY t` is taken off here.
pub fn part(sql: &str) -> Result<Parser<'static>, ParserError> {
    let mut toks = Tokenizer::new(&Generic, sql).tokenize_with_location()?;
    crate::dialect::without_only(&mut toks);
    Ok(Parser::new(&Generic).with_tokens_with_locations(toks))
}

/// The expression, or the query, a statement of Pondra's own has next, as `settled` holds one.
pub fn next_expression(p: &mut Parser) -> Result<Expr, ParserError> {
    let mut e = p.parse_expr()?;
    crate::balanced::settle(&mut e)?;
    Ok(e)
}

pub fn next_query(p: &mut Parser) -> Result<Box<Query>, ParserError> {
    let mut q = p.parse_query()?;
    crate::balanced::settle(&mut *q)?;
    Ok(q)
}

/// The options in brackets a statement of Pondra's own has next (`(FORMAT JSON)`), their values as `next_expression` reads one.
pub fn next_options(p: &mut Parser) -> Result<Vec<ast::UtilityOption>, ParserError> {
    let mut options = p.parse_utility_options()?;
    crate::balanced::settle(&mut options)?;
    Ok(options)
}

/// `generic`'s parse of `sql`, kept as `generic` keeps it and not copied: for a caller that hands it on as it is (a door's
/// query: `engine::handed_query`) or copies it only to change it (`sys::planned_front`).
pub fn shared(sql: &str) -> Parsed { kept_generic(sql) }

/// Whether GenericDialect refuses `sql`: `generic`'s parse, kept as it keeps it, without a copy of its statements (a
/// hook's trigger fired, `passes::Wants`).
pub fn refuses(sql: &str) -> bool { kept_generic(sql).is_err() }

/// `generic`'s parse of `sql`, kept in the statement's context when `keeps` takes the text. A text past `SHORT` is parsed from
/// its tokens (`made`), which are kept when `MOST_TOKENS` bounds them: its parse is then kept with them. (12-15: a 124 KB
/// upsert was kept only once a look had tokenized it, so a look that stopped tokenizing it had it parsed again by each look
/// after it, the cost moved and not cut.)
fn kept_generic(sql: &str) -> Parsed {
    if keeps(sql) {
        return crate::context::parse(sql, made);
    }
    let parsed = made(sql);
    if keeps(sql) {
        crate::context::keep_parsed(sql, parsed.clone());
    }
    parsed
}

/// `sql` parsed by GenericDialect from its tokens (`text::tokens`: one tokenize of a text serves its parse and every look
/// at its words, the statement's fingerprint among them, `history::prints`), read by `dialect::Generic`, which takes a
/// literal without first trying it as a type; a text the tokenizer refuses is parsed for the refusal `parse_sql` gives.
/// A text with Postgres's `ONLY t`, or `x ISNULL`, is refused, for the fallback dialect's hook to read: GenericDialect reads a table
/// named `only` in it, and a column named `isnull`. Under the one-parse check (`checked`) each query is held to its print.
fn made(sql: &str) -> Parsed {
    let parsed = match crate::text::tokens(sql) {
        Some(t) if t.only && crate::dialect::names_only(&t.solid_refs()) => Err(ParserError::ParserError("ONLY before a table".into())),
        Some(t) => whole(Parser::new(&crate::dialect::Generic).with_tokens_with_locations(Arc::try_unwrap(t).map_or_else(|t| t.spanned(), crate::text::Tokens::into_spanned))),
        None => Parser::new(&Generic).try_with_sql(sql).and_then(whole),
    }
    .and_then(|s| settled_parse(sql, s));
    if let (Ok(stmts), true) = (&parsed, checked()) {
        // (a panic: a request's is answered as an error, so a gate's run names the text)
        for s in stmts.iter().filter(|s| matches!(s, Statement::Query(_))) {
            assert!(reads_back(s), "one parse: a query prints as a text that reads otherwise, for {sql}\nits print: {s}");
        }
    }
    Arc::new(parsed)
}

/// What a text parsed to, as the front holds it: a long chain balanced and a tree too deep refused (`balanced::settle`).
pub fn settled(mut stmts: Vec<Statement>) -> Result<Vec<Statement>, ParserError> { settle(&mut stmts).map(|()| stmts) }

/// `settled` on statements where they stand.
pub fn settle(stmts: &mut [Statement]) -> Result<(), ParserError> { stmts.iter_mut().try_for_each(|s| crate::balanced::settle(s)) }

/// `settled` on what `sql` parsed to, when there may be a long chain to balance: a short text has none.
fn settled_parse(sql: &str, stmts: Vec<Statement>) -> Result<Vec<Statement>, ParserError> { if crate::balanced::may_be_long(sql) { settled(stmts) } else { Ok(stmts) } }

/// Whether `s` prints as a text that reads back as it means: one statement, `s` again (as `generic` parses it), or one
/// that prints as the same text (a print sqlparser reads back to another tree of the same text). A print that a comment
/// or a quote cut short reads back as less, or not at all.
pub fn reads_back(s: &Statement) -> bool {
    let printed = s.to_string(); // (the print as it reads back: sqlparser's copy writes it so)
    // (parsed here, not by `generic`: its check would ask this of the print again)
    match Parser::parse_sql(&Generic, &printed).and_then(settled).as_deref() {
        Ok([back]) => back == s || back.to_string() == printed,
        _ => false,
    }
}

/// `sql` read as the front reads it: as `generic` parses it, and a text generic refuses parsed again with the fallback
/// dialect's hooks (`dialect.rs`), which read only texts generic refuses. When both refuse, the error of the one that
/// read further into the text (a typo inside a hook's form points there), generic's on a tie. Not kept: generic's own
/// answer for the text is its refusal.
pub fn read(sql: &str) -> Result<Vec<Statement>, ParserError> {
    let refused = match generic(sql) {
        Ok(stmts) => return Ok(stmts),
        Err(e) => e,
    };
    let (theirs, used) = crate::dialect::parse(sql);
    if crate::passes::checked() && theirs.is_ok() {
        // (a panic: a request's is answered as an error, so a gate's run names the hook whose trigger is short)
        if let Err(e) = crate::passes::get().hooks_fired(sql, &used) {
            panic!("{e}");
        }
    }
    match theirs {
        Ok(stmts) => settled_parse(sql, stmts),
        // (one too deep is no typo: what it read is right, and its error says no place)
        Err(e) if e.to_string().contains(crate::balanced::REFUSED) || reached(&e) > reached(&refused) => Err(e),
        Err(_) => Err(refused),
    }
}

/// Pondra's SQL, a language of the registry's (`languages.rs`): the core's, read as the front reads a statement (`pondra`).
pub static LANGUAGE: crate::languages::Language = crate::languages::Language { name: "pondra", names: &["generic", "postgresql", "postgres", "ansi", "duckdb"], parse: statements, settled: None, inline: None, expr: None, about: "Pondra's SQL", type_name: None };

fn statements(sql: &str) -> anyhow::Result<Vec<Statement>> {
    Ok(pondra(sql)?)
}

/// `sql` as Pondra's SQL: as `read` reads it (DuckDB's FROM first with a WHERE and no SELECT is a hook's,
/// `friendly::from_first`).
pub fn pondra(sql: &str) -> Result<Vec<Statement>, ParserError> { read(sql) }

/// Where in the text a parse error stood, as sqlparser says it (`at Line: l, Column: c`; the text's end for `found:
/// EOF`), to compare two errors: (0, 0) when it says nowhere.
fn reached(e: &ParserError) -> (u64, u64) {
    match crate::codes::stopped(&e.to_string()) {
        Some(Some(place)) => place,
        Some(None) => (u64::MAX, u64::MAX),
        None => (0, 0),
    }
}

/// `e` with the spot it stood at in `sql`, the text its caller sent (`codes::At`), when it is the parser's error and a
/// parse of `sql` itself stops there with the same words (generic's, as the engine parses, or the front's, `pondra`).
/// So a spot is said only in the caller's own text: never in one a text pass rewrote, a language translated or a
/// script cut into statements (each statement's parse counts from its own start, the whole text's from the script's).
/// Else `e` as it is. On an error's way out only, so no statement that runs pays for it.
pub fn located(sql: &str, e: anyhow::Error) -> anyhow::Error {
    // (the parser's words without their place: `Expected: …, found: x` of `… at Line: 1, Column: 8`)
    fn unplaced(said: &str) -> Option<&str> {
        match said.rsplit_once(" at Line: ") {
            Some((words, _)) => Some(words),
            None => said.contains("found: EOF").then_some(said),
        }
    }
    if crate::codes::at(&e).is_some() {
        return e;
    }
    let words = crate::codes::words(&e);
    let Some(said) = words.split_once("syntax error: ").and_then(|(_, said)| unplaced(said)) else { return e };
    let stood = [generic(sql).err(), pondra(sql).err()].into_iter().flatten().find_map(|theirs| {
        let theirs = theirs.to_string();
        let theirs = theirs.strip_prefix("sql parser error: ").unwrap_or(&theirs);
        (unplaced(theirs) == Some(said)).then(|| crate::codes::stopped(theirs)).flatten()
    });
    match stood.and_then(|place| crate::codes::position(sql, place)) {
        Some(position) => crate::codes::At::on(e, position),
        None => e,
    }
}

/// `sql`'s parse when one of the statement's looks made it (`generic`), and None when none did: nothing is parsed here.
/// The engine plans a query from it rather than parse the text again (`engine::planned`).
pub fn already(sql: &str) -> Option<Parsed> { crate::context::already(sql) }

/// `stmts` kept as `sql`'s parse, for a tree that `sql` is its text of (`text::text_kept`): a look or the engine that then
/// asks for `sql`'s parse takes them, and the text is not parsed again. It parses back to the same statements (sqlparser's
/// `Display`). A text `keeps` doesn't take yet (past `SHORT`, and nothing tokenized it: a print) is kept by its tree's size,
/// at most `MOST_EXPRESSIONS`, up to `LONGEST`. Under the one-parse check (`checked`) each tree kept is held to the text's own
/// parse here, and the one the engine plans from to DataFusion's parse of the text too (`engine::datafusions_parse`).
pub(crate) fn keep(sql: &str, mut stmts: Vec<Statement>) {
    if !keeps(sql) && !(sql.len() <= LONGEST && small(&stmts)) {
        return;
    }
    if crate::balanced::may_be_long(sql) && crate::balanced::settle(&mut stmts).is_err() {
        return; // (too deep, with what a pass put in: the text's parse says so)
    }
    if checked() {
        holds(sql, &stmts);
    }
    crate::context::keep(sql, stmts);
}

/// Whether `stmts` hold at most `MOST_EXPRESSIONS` expressions, counted by a walk that stops past it.
fn small(stmts: &[Statement]) -> bool {
    let mut left = MOST_EXPRESSIONS;
    stmts.iter().all(|s| {
        crate::walk::visit_expressions(s, |_| match left.checked_sub(1) {
            Some(l) => {
                left = l;
                ControlFlow::Continue(())
            }
            None => ControlFlow::Break(()),
        })
        .is_continue()
    })
}

/// Under the one-parse check (`checked`), that `stmts` is `sql`'s own parse: a tree kept as its text's (`keep`), or handed
/// down as a value with the text that the nodes a query spreads to are sent (`text::text_held`), is the tree they plan.
/// A text the statement doesn't keep (`keeps`) is neither kept nor held.
pub(crate) fn held(sql: &str, stmts: &[Statement]) {
    if checked() && keeps(sql) {
        holds(sql, stmts);
    }
}

/// That `stmts` is `sql`'s own parse (`held`, `keep`).
fn holds(sql: &str, stmts: &[Statement]) {
    let theirs = Parser::parse_sql(&Generic, sql).and_then(settled);
    // (a panic: a request's is answered as an error, so a gate's run names the text; neither caller says anything back)
    assert!(theirs.as_deref().is_ok_and(|t| t == stmts), "one parse: a tree kept is not its text's parse, for {sql}\nthe tree: {stmts:?}\nthe text's: {theirs:?}");
}

/// Whether the front's trees are checked against the parse of their text (`keep`, `engine::datafusions_parse`):
/// `env::front_checked`.
pub fn checked() -> bool { crate::env::front_checked() }

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::GenericDialect;

    /// One query is all of its text: what stood after it was left out without a word.
    #[test]
    fn a_text_of_one_query_holds_no_other() {
        assert!(query("SELECT 1").is_ok() && query("SELECT 1 ;; ").is_ok());
        assert!(query("SELECT 1; SELECT 2").is_err() && query("SELECT 1 AS a b").is_err());
    }

    /// An END past a statement ends no text (`whole`): what follows was dropped, a DELETE's WHERE among it. A block's END is its own.
    #[test]
    fn a_text_goes_on_past_an_end() {
        for sql in ["SELECT 1, end FROM t", "SELECT 1 END", "SELECT 1 END; SELECT 2", "DELETE FROM t END WHERE id = 1"] {
            for read in [generic(sql), once(sql)] {
                assert!(read.as_ref().is_err_and(|e| e.to_string().contains("end of statement, found: ")), "{sql}: {read:?}");
            }
        }
        for (sql, n) in [("SELECT 1; END", 2), ("BEGIN; SELECT 1; END;", 3), ("SELECT CASE WHEN a THEN 1 END FROM t", 1), ("SELECT 1 AS end", 1)] {
            assert_eq!(generic(sql).map(|s| s.len()), Ok(n), "{sql}");
        }
    }

    #[test]
    fn a_text_parses_as_sqlparser_parses_it_again_and_again() {
        for sql in ["SELECT a, b FROM t WHERE c = 'x'", "SELECT 1; SELECT 2", "SELECT FROM WHERE", "INSERT INTO t VALUES (1)"] {
            let want = Parser::parse_sql(&GenericDialect {}, sql);
            for _ in 0..3 {
                assert_eq!(generic(sql), want, "{sql}");
            }
        }
        // (more texts than are kept: each still parses as it does, the first one too, parsed again)
        for i in 0..10 {
            let sql = format!("SELECT {i}");
            assert_eq!(generic(&sql), Parser::parse_sql(&GenericDialect {}, &sql));
        }
        assert_eq!(generic("SELECT 0"), Parser::parse_sql(&GenericDialect {}, "SELECT 0"));
        let long = format!("SELECT '{}'", "x".repeat(LONGEST));
        assert_eq!(generic(&long), Parser::parse_sql(&GenericDialect {}, &long), "a text past LONGEST is parsed, not kept");
    }

    /// A text past `SHORT` is kept by its tokens, not its bytes (L6's review of #1765): 200 KB of rows with long strings, few
    /// tokens, keeps its tokens and its parse for the statement's looks; a dense VALUES of the same order of bytes, past
    /// `MOST_TOKENS`, keeps neither (each look tokenizes and parses it again, as one past `LONGEST`), and parses as it parses.
    #[test]
    fn a_long_text_is_kept_by_its_tokens_not_its_bytes() {
        let strings = format!("INSERT INTO t VALUES {}", (0..100).map(|i| format!("({i}, '{}')", "x".repeat(2000))).collect::<Vec<_>>().join(", "));
        let dense = format!("INSERT INTO t VALUES {}", (0..40_000).map(|i| format!("({i},{i})")).collect::<Vec<_>>().join(","));
        assert!([&strings, &dense].iter().all(|t| t.len() > SHORT && t.len() <= LONGEST));
        crate::context::sync_scope(|| {
            assert!(!keeps(&strings), "its tokens not asked yet: nothing kept, none tokenized to say");
            let t = crate::text::tokens(&strings).expect("tokenized");
            assert!(t.toks.len() <= MOST_TOKENS, "{}", t.toks.len());
            assert!(Arc::ptr_eq(&t, &crate::text::tokens(&strings).expect("kept")), "its tokens kept");
            assert!(keeps(&strings));
            assert!(Arc::ptr_eq(&shared(&strings), &shared(&strings)), "and its parse");
            let d = crate::text::tokens(&dense).expect("tokenized");
            assert!(d.toks.len() > MOST_TOKENS, "{}", d.toks.len());
            assert!(!Arc::ptr_eq(&d, &crate::text::tokens(&dense).expect("tokenized again")), "a dense text's tokens: made each time");
            assert!(!keeps(&dense));
            assert!(!Arc::ptr_eq(&shared(&dense), &shared(&dense)), "and its parse");
            assert_eq!(generic(&dense), Parser::parse_sql(&GenericDialect {}, &dense).and_then(settled), "parsed as it parses");
        });
    }

    /// A long text nothing tokenized (a door's upsert that no look tokenized before its parse) keeps its parse with the tokens
    /// it is parsed from: the looks after the first take both, where each parsed it again (12-15); a refusal is kept too; a
    /// dense text's parse is made each time, as before.
    #[test]
    fn a_long_text_nothing_tokenized_keeps_its_parse_with_its_tokens() {
        let strings = format!("INSERT INTO t VALUES {}", (0..100).map(|i| format!("({i}, '{}')", "x".repeat(2000))).collect::<Vec<_>>().join(", "));
        let refused = format!("{strings} WHERE");
        let dense = format!("INSERT INTO t VALUES {}", (0..40_000).map(|i| format!("({i},{i})")).collect::<Vec<_>>().join(","));
        crate::context::sync_scope(|| {
            assert!(!keeps(&strings), "nothing asked of it yet");
            assert!(!refuses(&strings));
            assert!(keeps(&strings) && already(&strings).is_some(), "parsed once: kept");
            assert!(crate::text::kept_tokens(&strings), "with the tokens it was parsed from");
            assert!(Arc::ptr_eq(&shared(&strings), &shared(&strings)), "its looks take the one parse");
            assert!(refuses(&refused) && already(&refused).is_some_and(|p| p.is_err()), "a refusal: kept as one");
            assert!(!refuses(&dense));
            assert!(!keeps(&dense) && already(&dense).is_none(), "80,000 expressions: not kept");
            assert!(!Arc::ptr_eq(&shared(&dense), &shared(&dense)), "parsed each time");
        });
    }

    /// A long print of a tree nothing tokenized (the front's text, an upsert's rows) is kept by the tree's size: its looks then
    /// take the tree, where they parsed the print each time; a dense tree's print is parsed each time, as before.
    #[test]
    fn a_long_print_is_kept_by_its_trees_size() {
        let strings = format!("INSERT INTO t VALUES {}", (0..100).map(|i| format!("({i}, '{}')", "x".repeat(2000))).collect::<Vec<_>>().join(", "));
        let dense = format!("INSERT INTO t VALUES {}", (0..40_000).map(|i| format!("({i},{i})")).collect::<Vec<_>>().join(","));
        let tree = |t: &str| Parser::parse_sql(&GenericDialect {}, t).and_then(settled).unwrap();
        crate::context::sync_scope(|| {
            assert!(!keeps(&strings), "a print: nothing tokenized it");
            keep(&strings, tree(&strings));
            assert!(keeps(&strings) && already(&strings).is_some(), "200 expressions: kept");
            assert!(Arc::ptr_eq(&shared(&strings), &shared(&strings)), "its looks take the tree");
            assert!(!refuses(&strings));
            keep(&dense, tree(&dense));
            assert!(!keeps(&dense) && already(&dense).is_none(), "80,000 expressions: not kept");
            assert!(!Arc::ptr_eq(&shared(&dense), &shared(&dense)), "parsed each time");
        });
    }

    /// The random queries' texts (`tools/random_sql.py --texts`, the nightly run's generator: its `(- -3)` was one) each
    /// print as a text that reads back as they mean (`reads_back`), a few thousand a run (`PONDRA_RANDOM_TEXTS`, seed
    /// `PONDRA_RANDOM_SEED`). The nightly run's nodes hold every query they read to the same (`generic`, `checked`).
    #[test]
    fn random_queries_print_as_they_mean() {
        let n = std::env::var("PONDRA_RANDOM_TEXTS").unwrap_or_else(|_| "3000".into());
        let seed = std::env::var("PONDRA_RANDOM_SEED").unwrap_or_else(|_| "1".into());
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).parent().expect("the checkout").join("tools/random_sql.py");
        let out = std::process::Command::new("python3").arg(&script).args(["--texts", &n, "--seed", &seed]).output().expect("python3 runs tools/random_sql.py");
        assert!(out.status.success(), "random_sql.py --texts: {}", String::from_utf8_lossy(&out.stderr));
        let texts: Vec<String> = String::from_utf8(out.stdout).unwrap().lines().map(|l| serde_json::from_str(l).expect("a text a line, as JSON")).collect();
        assert_eq!(texts.len(), n.parse::<usize>().unwrap());
        assert!(texts.len() < 1000 || texts.iter().any(|t| t.contains("- -")), "a minus before a minus, as the generator writes: none among {}", texts.len());
        let mut differ = vec![];
        for sql in &texts {
            let stmts = match Parser::parse_sql(&GenericDialect {}, sql) {
                Err(_) if sql.contains(" IN ((SELECT ") => continue, // (a list whose first is a subquery: only the front's hook reads it, `friendly.rs`)
                read => read.unwrap_or_else(|e| panic!("{sql}: {e}")),
            };
            for s in settled(stmts).unwrap() {
                if !reads_back(&s) {
                    differ.push(format!("{sql}\n  prints {s}"));
                }
            }
        }
        assert!(differ.is_empty(), "{} of {} print as a text that reads otherwise:\n{}", differ.len(), texts.len(), differ[..differ.len().min(5)].join("\n"));
    }

    #[test]
    fn reads_back_holds_the_print_of_held_literals_to_their_text() {
        let sql = r"SELECT 'a''''b' AS x, 'it\''s' AS y, N'p''''q' AS z, 'it''s' AS v, 'plain' AS w";
        assert!(reads_back(&generic(sql).unwrap()[0]));
        let sql = r"SELECT * FROM spark_sql('SELECT ''it\''s'' AS j, locate('''', ''abc'', 9) AS k')";
        assert!(reads_back(&generic(sql).unwrap()[0]));
    }

    /// A text without a long chain parses as sqlparser reads it, and `- -3` and `~ ~5` read back as they mean (glued, a
    /// comment and a LIKE).
    #[test]
    fn a_text_without_a_long_chain_parses_as_the_parser_reads_it() {
        assert_eq!(generic("SELECT 1 + 2").unwrap(), Parser::parse_sql(&GenericDialect {}, "SELECT 1 + 2").unwrap());
        for sql in ["SELECT - -3", "SELECT ~ ~5"] {
            let stmts = generic(sql).unwrap();
            assert!(reads_back(&stmts[0]), "{}", stmts[0]);
        }
    }
}
