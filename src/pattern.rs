//! `MATCH_RECOGNIZE` (ADR-073), rewritten where SQL comes in into plain SQL around the window functions `pondra_match`,
//! `pondra_matches` and `pondra_nav` (`matcher.rs`), so the query after it is ordinary SQL: the result cache, a spread
//! query, a view's stored SQL and history see nothing new. The clause becomes a derived table of layers, each reading
//! the one before it:
//!
//! - L1: the table's rows, with each symbol's DEFINE as a Boolean column, the ORDER BY keys, and the PREV and NEXT
//!   columns (`lag` and `lead` over the partition);
//! - L2: `pondra_match` over the partition (`pondra_matches` where matches may share rows): each row's match, its
//!   symbol and its place in the match;
//! - L3: the rows that are in a match (all of them, WITH UNMATCHED ROWS), with those as columns (an UNNEST first where
//!   matches may share rows);
//! - L4: ONE ROW PER MATCH groups them into one row per match; ALL ROWS PER MATCH keeps each row, with its measures as
//!   window columns over its match (RUNNING, or FINAL over the whole match);
//! - L5 (ALL ROWS only): the partition and ORDER BY columns, the measures, then the input's other columns, without the
//!   rows a `{- … -}` leaves out and the internal columns.
//!
//! Two hooks of the fallback dialect read what sqlparser refuses, from the statement's own tokens: `spelled` writes FINAL
//! and RUNNING before a call as calls, a WITHIN as a DEFINE, and the PATTERN forms sqlparser refuses as forms it reads;
//! `hoist` writes a subquery before a clause as a CTE in a derived table, since sqlparser reads the clause only after a
//! table's name. `matcher::read` reads sqlparser's own text of the pattern. What isn't taken is refused by name.
use pondra_base::sorts::Sorts;
use crate::codes::coded;
use crate::matcher::Pattern;
use crate::text::{ident, object, ROW_ID};
use anyhow::{bail, Result};
use datafusion::sql::sqlparser::ast::*;
use datafusion::common::{DataFusionError, SchemaError};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::Volatility;
use datafusion::sql::sqlparser::{dialect::{Dialect, GenericDialect}, keywords::Keyword, parser::{Parser, ParserError}, tokenizer::Token};
use pondra_base::dialect::{spliced, Piece, Rest, Splice};
use regex::Regex;
use serde_json::json;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::fmt::Display;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// The aggregates a measure may take over the rows of a variable (their FILTER).
const AGGREGATES: &[&str] = &[
    "count", "sum", "avg", "min", "max", "array_agg", "string_agg", "bool_and", "bool_or", "every", "stddev", "stddev_pop",
    "stddev_samp", "variance", "var_pop", "var_samp", "median", "approx_distinct", "approx_median",
];

/// The functions that navigate the match: they are refused where a navigation can't be taken.
const NAVIGATIONS: &[&str] = &["first", "last", "prev", "next", "classifier", "match_number"];

/// The refusal of CLASSIFIER() inside a navigation of a DEFINE, with the way to write it.
const CLASSIFIER_IN_NAV: &str = "CLASSIFIER() inside a navigation isn't supported in a DEFINE yet: test CLASSIFIER() on its own, as CLASSIFIER() = 'b'";

/// The front's passes of this module (`passes.rs`): `refused`, the hooks `hoist` and `spelled`, and `wanted`, each
/// triggered by `MATCH_RECOGNIZE`.
pub(crate) fn passes() -> Vec<crate::passes::Pass> {
    use crate::passes::{Pass, Run};
    vec![
        Pass { name: "pattern.refused", order: 30, words: vec!["match_recognize"], marks: vec![], literals: true, run: Run::Refuse(refused) },
        Pass {
            name: "pattern.hoist",
            order: 6,
            words: vec!["match_recognize"],
            marks: vec![],
            literals: true,
            run: Run::Parse(crate::passes::Parse {
                claims: "match_recognize",
                reads: &[
                    "SELECT * FROM (SELECT * FROM t) MATCH_RECOGNIZE (ORDER BY ts PATTERN (a+) DEFINE a AS true)",
                    "SELECT m.* FROM (SELECT * FROM t WHERE k > 0) AS x MATCH_RECOGNIZE (PARTITION BY k ORDER BY ts MEASURES count(*) AS n PATTERN (a b) DEFINE b AS b.v > a.v) AS m",
                ],
                hook: crate::passes::Hook::Statement(hoist),
            }),
        },
        Pass {
            name: "pattern.spelled",
            order: 8,
            words: vec!["match_recognize"],
            marks: vec![],
            literals: true,
            run: Run::Parse(crate::passes::Parse {
                claims: "pattern",
                reads: &[
                    "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES FINAL last(b.x) AS y PATTERN (a b+) DEFINE b AS true)",
                    "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a {- b c+ -} d) DEFINE b AS true)",
                    "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a {- b -} c) DEFINE b AS true)",
                    "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (PERMUTE(a | b, c)) DEFINE b AS true)",
                    "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a b+) WITHIN INTERVAL '1' HOUR DEFINE b AS true)",
                ],
                hook: crate::passes::Hook::Statement(spelled),
            }),
        },
        Pass { name: "pattern.wanted", order: 70, words: vec!["match_recognize"], marks: vec![], literals: true, run: Run::Wants(wanted) },
    ]
}

/// Whether `sql` may hold a `MATCH_RECOGNIZE`: a look before anything is parsed.
pub fn wanted(sql: &str) -> bool {
    static WORD: crate::text::Look = crate::text::Look::new(&["match_recognize"], || Regex::new(r"(?i)\bmatch_recognize\b").expect("a regex"));
    WORD.is_match(sql)
}

/// The front's tree pass (`front::Trees`): MATCH_RECOGNIZE as SQL around one window, where the text has one.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "pattern.rewrite", order: 40, looks: &["pattern.wanted"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move { Ok((facts.expands() || wanted(facts.sql)) && rewrite(front, stmts).await?) })
}

/// Refuses, by name and with what to write, a MATCH_RECOGNIZE the front can't take: SUBSET, which sqlparser doesn't read,
/// and a materialized view over one of a subquery or a CTE, which reads a lake table by its name (an EMIT FINAL one is refused in
/// its own words, `view_clauses::carried`). `front::expand` asks first, at every door.
pub fn refused(sql: &str) -> Result<()> {
    static SUBSET: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bsubset\s+[a-z_][a-z0-9_]*\s*=").expect("a regex"));
    static VIEW: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)^\s*create\s+(?:or\s+replace\s+)?materialized\s+view\b").expect("a regex"));
    if !wanted(sql) {
        return Ok(());
    }
    let code = crate::text::code_mask(sql);
    if SUBSET.find_iter(sql).any(|m| code[m.start()]) {
        return Err(coded("0A000", "MATCH_RECOGNIZE: SUBSET isn't supported yet: write a measure per symbol, as LAST(b.price) and LAST(c.price), or one symbol whose DEFINE ORs the two conditions"));
    }
    if VIEW.is_match(sql) && crate::once::emit_final(sql).is_none() {
        let what = if hoistable(sql) {
            "subquery"
        } else if reads_cte(sql, &code) {
            "CTE"
        } else {
            return Ok(());
        };
        return Err(coded("0A000", format!("a materialized view over a MATCH_RECOGNIZE of a {what} isn't supported yet: the view reads a lake table by its name, CREATE MATERIALIZED VIEW v AS SELECT … FROM t MATCH_RECOGNIZE (…); a query or a plain view takes the {what}")));
    }
    Ok(())
}

/// Whether a MATCH_RECOGNIZE in `sql` reads a CTE of it by name (`WITH t AS (…) … FROM t [AS x] MATCH_RECOGNIZE`): a
/// materialized view follows a lake table, and `views::written_in` leaves a query with MATCH_RECOGNIZE as written.
fn reads_cte(sql: &str, code: &[bool]) -> bool {
    static INPUT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(?:from|join)\s+([^\W\d]\w*)\s+(?:as\s+)?(?:[^\W\d]\w*\s+)?match_recognize\b").expect("a regex")
    });
    static CTE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)(?:\bwith(?:\s+recursive)?|,)\s*([^\W\d]\w*)\s*(?:\([^()]*\)\s*)?as\s*(?:(?:not\s+)?materialized\s*)?\(").expect("a regex")
    });
    let names = |re: &Regex| re.captures_iter(sql).filter(|c| code[c.get(0).expect("a match").start()]).map(|c| c[1].to_ascii_lowercase()).collect::<Vec<_>>();
    let ctes = names(&CTE);
    names(&INPUT).iter().any(|n| ctes.contains(n))
}

/// The reverse of the hooks, for showing a stored view as it was written: each `pondra_final(…)` and `pondra_running(…)`
/// reads `FINAL …` and `RUNNING …`, and a DEFINE of `__mr_within` reads as the WITHIN it was, before the DEFINE. A
/// subquery written as a CTE for a clause (`hoist`) reads as the subquery it was, with the text between it and the clause
/// as written. A pattern an earlier build kept as a name, `PATTERN ("__mr_pattern_<hex>")`, reads `PATTERN (<text>)`, with
/// its WITHIN after the `)` when the name carries one. Text with none of these is borrowed.
pub fn shown(sql: &str) -> Cow<'_, str> {
    static NAMED: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)\bpattern\s*\(\s*"__mr_pattern_([0-9a-f]*)(?:__within_([0-9a-f]*))?"\s*\)"#).expect("a regex")
    });
    static CALL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bpondra_(final|running)\(").expect("a regex"));
    // the hoisted subquery's head, and what follows its CTE: the input's name, then the clause (as sqlparser or `text` wrote it)
    static HOIST: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\(with\s+__mr_input\s+as\s*\(").expect("a regex"));
    static READ: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)^\s*select\s+\*\s+from\s+__mr_input(?P<between>(?:\s+(?:as\s+)?[^\W\d]\w*)?\s+)(?P<clause>match_recognize\b)").expect("a regex")
    });
    static WITHIN_DEFINE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bdefine\s+__mr_within\s+as\s+").expect("a regex"));
    if !sql.contains("__mr_") && !sql.contains("pondra_") {
        return Cow::Borrowed(sql);
    }
    let code = crate::text::code_mask(sql);
    let mut edits: Vec<(usize, usize, String)> = vec![];
    for c in NAMED.captures_iter(sql) {
        let whole = c.get(0).expect("a whole match");
        if !code[whole.start()] {
            continue;
        }
        match (unhex(&c[1]), c.get(2).map(|w| unhex(w.as_str()))) {
            (Some(p), None) => edits.push((whole.start(), whole.end(), format!("PATTERN ({p})"))),
            (Some(p), Some(Some(w))) => edits.push((whole.start(), whole.end(), format!("PATTERN ({p}) WITHIN {w}"))),
            _ => {}
        }
    }
    for m in WITHIN_DEFINE.find_iter(sql) {
        if !code[m.start()] {
            continue;
        }
        // (the interval runs to the comma at its own depth, before the next DEFINE)
        let mut depth = 0i32;
        let end = (m.end()..sql.len()).find(|&i| {
            if code[i] {
                match sql.as_bytes()[i] {
                    b'(' | b'[' | b'{' => depth += 1,
                    b')' | b']' | b'}' => depth -= 1,
                    b',' => return depth == 0,
                    _ => {}
                }
            }
            depth < 0
        });
        let Some(comma) = end.filter(|&i| sql.as_bytes()[i] == b',') else { continue };
        let after = comma + 1 + (sql[comma + 1..].len() - sql[comma + 1..].trim_start().len());
        edits.push((m.start(), after, format!("WITHIN {} DEFINE ", sql[m.end()..comma].trim())));
    }
    for c in CALL.captures_iter(sql) {
        let whole = c.get(0).expect("a whole match");
        if !code[whole.start()] {
            continue;
        }
        let open = whole.end() - 1;
        let Some(close) = crate::text::close_of(sql, &code, open) else { continue };
        edits.push((whole.start(), close + 1, format!("{} {}", c[1].to_uppercase(), &sql[open + 1..close])));
    }
    for h in HOIST.find_iter(sql) {
        let (open, inner_open) = (h.start(), h.end() - 1);
        if !code[open] {
            continue;
        }
        let (Some(inner_close), Some(outer_close)) = (crate::text::close_of(sql, &code, inner_open), crate::text::close_of(sql, &code, open)) else { continue };
        if inner_close >= outer_close {
            continue;
        }
        let rest = &sql[inner_close + 1..outer_close];
        let Some(read) = READ.captures(rest) else { continue };
        let (between, clause) = (read.name("between").expect("the text between"), read.name("clause").expect("the clause"));
        let subquery = shown(&sql[inner_open + 1..inner_close]);
        edits.push((open, outer_close + 1, format!("({subquery}){}{}", between.as_str(), shown(&rest[clause.start()..]))));
    }
    if edits.is_empty() {
        return Cow::Borrowed(sql);
    }
    edits.order_by_key(|e| e.0);
    let mut out = String::new();
    let mut last = 0;
    for (start, end, new) in edits {
        if start < last {
            continue;
        }
        out.push_str(&sql[last..start]);
        out.push_str(&new);
        last = end;
    }
    out.push_str(&sql[last..]);
    Cow::Owned(out)
}

/// An EMIT FINAL view's statement without its EMIT FINAL (`view_clauses::carried`): None with no MATCH_RECOGNIZE, else whether a
/// subquery stands before one (`hoistable`), which the view refuses in its own words where `hoist` would read it as a CTE.
pub(crate) fn under_emit_final(sql: &str) -> Option<bool> { wanted(sql).then(|| hoistable(sql)) }

/// Whether a subquery stands before a MATCH_RECOGNIZE in `sql`'s first statement, where `hoist` finds one (`subqueries`,
/// from the same tokens): a materialized view over one is refused (`refused`, and `under_emit_final`).
fn hoistable(sql: &str) -> bool { Parser::new(&GenericDialect {}).try_with_sql(sql).is_ok_and(|p| !subqueries(&Rest::of(&p)).is_empty()) }

/// A subquery before a MATCH_RECOGNIZE, `(SELECT …) [AS] [x] MATCH_RECOGNIZE (…)`, read as a CTE in a derived table,
/// `(WITH __mr_input AS (SELECT …) SELECT * FROM __mr_input [AS] [x] MATCH_RECOGNIZE (…))`, so the clause reads it as a
/// table: sqlparser takes MATCH_RECOGNIZE after a table's name only. A hook of the fallback dialect, from the statement's
/// tokens (`dialect::spliced`); a subquery in the subquery is read when the statement is read again. An EMIT FINAL view's
/// stays as it is: it is refused in its words (`view_clauses::carried`).
fn hoist(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    if emit_final(&r) {
        return None;
    }
    let edits = subqueries(&r).into_iter().map(|(open, close, clause)| {
        r.splice(open, clause + 1, vec![
            Piece::Text("(WITH __mr_input AS (".into()),
            Piece::Same(open + 1, close),
            Piece::Text(") SELECT * FROM __mr_input".into()),
            Piece::Same(close + 1, clause + 1),
            Piece::Text(")".into()),
        ])
    });
    spliced(d, p, edits.collect())
}

/// Whether a statement's tokens are `CREATE [OR REPLACE] MATERIALIZED VIEW … EMIT FINAL`: a hook reads it without its last two
/// words (`view_clauses.rs`), and these then, unless it refuses it. These leave such a one be, so the text's error is
/// generic's, and the front hands the text on (`front::expand_front`) to be refused in its words.
fn emit_final(r: &Rest) -> bool {
    let n = r.len();
    let view = r.is(0, Keyword::CREATE) && (r.is(1, Keyword::MATERIALIZED) || r.is(1, Keyword::OR) && r.is(2, Keyword::REPLACE) && r.is(3, Keyword::MATERIALIZED));
    view && n >= 2 && r.named(n - 2, "emit") && r.is(n - 1, Keyword::FINAL)
}

/// Each subquery before a MATCH_RECOGNIZE in a statement's tokens, `(SELECT …) [AS] [x] MATCH_RECOGNIZE (…)`: where it
/// opens and closes, and where the clause closes.
fn subqueries(r: &Rest) -> Vec<(usize, usize, usize)> {
    // (a query's `(`: SELECT, WITH or VALUES after it, or another `(` that is one, as `((SELECT 1) UNION (SELECT 2))`)
    let query = |mut open: usize| loop {
        match r.token(open + 1) {
            Token::LParen => open += 1,
            _ => return r.is(open + 1, Keyword::SELECT) || r.is(open + 1, Keyword::WITH) || r.is(open + 1, Keyword::VALUES),
        }
    };
    let alias = |k: usize| matches!(r.token(k), Token::Word(w) if w.quote_style.is_none() && w.keyword != Keyword::AS);
    let clauses = (1..r.len()).filter(|&m| r.is(m, Keyword::MATCH_RECOGNIZE) && matches!(r.token(m + 1), Token::LParen));
    clauses
        .filter_map(|m| {
            // (the subquery's `)`, then nothing, an alias, or AS and an alias)
            let close = match () {
                _ if matches!(r.token(m - 1), Token::RParen) => m - 1,
                _ if m >= 2 && alias(m - 1) && matches!(r.token(m - 2), Token::RParen) => m - 2,
                _ if m >= 3 && alias(m - 1) && r.is(m - 2, Keyword::AS) && matches!(r.token(m - 3), Token::RParen) => m - 3,
                _ => return None,
            };
            let (open, clause) = (r.open_of(close)?, r.close_of(m + 1)?);
            query(open).then_some((open, close, clause))
        })
        .collect()
}

/// The forms of a MATCH_RECOGNIZE sqlparser refuses, written from the statement's tokens as forms it reads (a hook of the
/// fallback dialect, `dialect::spliced`), so the tree holds them and every door reads them once:
///
/// - FINAL and RUNNING before a call, as `pondra_final(…)` and `pondra_running(…)` (the rewrite takes the wrapper away,
///   since ONE ROW PER MATCH reads at the last row, where both agree);
/// - WITHIN after the PATTERN, as the first DEFINE, of `__mr_within` (`clause_of` takes it out);
/// - in the PATTERN, `{- … -}` of more than a symbol, or after another part (sqlparser reads its `{` as a count), as each
///   of its symbols excluded and grouped, `{- a b+ -}` as `(({- a -}) ({- b -})+)`; and PERMUTE of more than symbols,
///   as the alternation of its orders, in the standard's order (`matcher::next_order`). The matcher compiles both as it
///   compiled the forms they stand for: an exclusion marks each symbol in it, and PERMUTE is that alternation.
///
/// A pattern its reader (`Spelled`) can't read is left to sqlparser's error, in the text.
fn spelled(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    if emit_final(&r) {
        return None; // (read without its EMIT FINAL, `view_clauses.rs`: here then)
    }
    let mut edits = vec![];
    let clauses = (0..r.len()).filter(|&m| r.is(m, Keyword::MATCH_RECOGNIZE) && matches!(r.token(m + 1), Token::LParen));
    for (m, end) in clauses.filter_map(|m| Some((m, r.close_of(m + 1)?))).collect::<Vec<_>>() {
        // (the PATTERN's brackets: a word in it is a symbol's)
        let pattern = r.level(m + 2).find(|&k| r.is(k, Keyword::PATTERN) && matches!(r.token(k + 1), Token::LParen)).and_then(|k| Some((k + 1, r.close_of(k + 1)?)));
        // (a measure named final or running before the PATTERN, `AS final PATTERN (`, is a name: the one word after a
        // measure's name that a `(` follows; a DEFINE's `b AS FINAL last(…)` is a call, which `layer` refuses in its words)
        let named = |k: usize| r.is(k + 1, Keyword::PATTERN);
        for k in (m + 2..end).filter(|&k| !pattern.is_some_and(|(open, close)| (open..close).contains(&k)) && !named(k)) {
            let wrap = match () {
                _ if r.named(k, "final") => "pondra_final(",
                _ if r.named(k, "running") => "pondra_running(",
                _ => continue,
            };
            if let (Token::Word(_), Token::LParen, Some(close)) = (r.token(k + 1), r.token(k + 2), r.close_of(k + 2)) {
                edits.push(r.splice(k, close + 1, vec![Piece::Text(wrap.into()), Piece::Same(k + 1, close + 1), Piece::Text(")".into())]));
            }
        }
        let Some((open, close)) = pattern else { continue };
        let mut read = Spelled { r: &r, at: open + 1 };
        if let Some(alts) = read.alts().filter(|_| read.at == close) {
            respelled(&r, &alts, &mut edits);
        }
        if r.is(close + 1, Keyword::WITHIN) {
            if let Some(define) = r.level(close + 2).find(|&k| r.is(k, Keyword::DEFINE)).filter(|&k| k > close + 2) {
                let with = vec![Piece::Text(format!("DEFINE {WITHIN} AS")), Piece::Same(close + 2, define), Piece::Text(",".into())];
                edits.push(r.splice(close + 1, define + 1, with));
            }
        }
    }
    spliced(d, p, edits)
}

/// A PATTERN's parts as its tokens read: alternatives of sequences of terms, each a part and its quantifier's tokens.
type Alts = Vec<Vec<Term>>;

struct Term {
    part: Part,
    /// Its quantifier's tokens, `+?` or `{2,3}`: none when `.0 == .1`.
    quantifier: (usize, usize),
}

enum Part {
    /// A symbol or an anchor: its token.
    One(usize),
    Group(Alts),
    /// `{- … -}`, from its `{` to past its `}`.
    Excluded(Alts, usize, usize),
    /// PERMUTE(…, …), from the word to past its `)`.
    Permute(Vec<Alts>, usize, usize),
}

/// The reader of a PATTERN's tokens, as `matcher::read` reads its text: `at` is the next token's place in `r`.
struct Spelled<'r, 'p, 'd> {
    r: &'r Rest<'p, 'd>,
    at: usize,
}

impl Spelled<'_, '_, '_> {
    fn alts(&mut self) -> Option<Alts> {
        let mut alts = vec![self.seq()?];
        while matches!(self.r.token(self.at), Token::Pipe) {
            self.at += 1;
            alts.push(self.seq()?);
        }
        Some(alts)
    }

    fn seq(&mut self) -> Option<Vec<Term>> {
        let mut terms = vec![];
        while !matches!(self.r.token(self.at), Token::Pipe | Token::RParen | Token::Comma | Token::EOF) && !self.ends_exclusion() {
            terms.push(self.term()?);
        }
        Some(terms)
    }

    fn ends_exclusion(&self) -> bool { matches!(self.r.token(self.at), Token::Minus) && matches!(self.r.token(self.at + 1), Token::RBrace) }

    fn term(&mut self) -> Option<Term> {
        let part = self.part()?;
        let from = self.at;
        loop {
            match self.r.token(self.at) {
                Token::Mul | Token::Plus => self.at += 1,
                Token::Placeholder(q) if q.chars().all(|c| c == '?') => self.at += 1,
                Token::LBrace if matches!(self.r.token(self.at + 1), Token::Number(..) | Token::Comma) => self.at = self.r.close_of(self.at)? + 1,
                _ => break,
            }
        }
        Some(Term { part, quantifier: (from, self.at) })
    }

    fn part(&mut self) -> Option<Part> {
        let k = self.at;
        let r = self.r;
        match r.token(k) {
            Token::Caret | Token::Word(_) if !r.named(k, "permute") || !matches!(r.token(k + 1), Token::LParen) => {
                self.at += 1;
                Some(Part::One(k))
            }
            Token::Placeholder(s) if s == "$" => {
                self.at += 1;
                Some(Part::One(k))
            }
            Token::Word(_) => {
                self.at += 2;
                let mut items = vec![self.alts()?];
                while matches!(r.token(self.at), Token::Comma) {
                    self.at += 1;
                    items.push(self.alts()?);
                }
                matches!(r.token(self.at), Token::RParen).then(|| self.at += 1)?;
                Some(Part::Permute(items, k, self.at))
            }
            Token::LParen => {
                self.at += 1;
                let alts = self.alts()?;
                matches!(r.token(self.at), Token::RParen).then(|| self.at += 1)?;
                Some(Part::Group(alts))
            }
            Token::LBrace if matches!(r.token(k + 1), Token::Minus) => {
                self.at += 2;
                let alts = self.alts()?;
                self.ends_exclusion().then(|| self.at += 2)?;
                Some(Part::Excluded(alts, k, self.at))
            }
            _ => None,
        }
    }
}

/// The symbol `alts` is alone, unquantified: its token.
fn one_symbol(r: &Rest, alts: &Alts) -> Option<usize> {
    match alts.as_slice() {
        [seq] => match seq.as_slice() {
            [Term { part: Part::One(k), quantifier: (a, b) }] if a == b && matches!(r.token(*k), Token::Word(_)) => Some(*k),
            _ => None,
        },
        _ => None,
    }
}

/// The edits of a pattern's forms sqlparser refuses (`spelled`): each written whole, from its tokens (`pieces`).
fn respelled(r: &Rest, alts: &Alts, edits: &mut Vec<Splice>) {
    for seq in alts {
        for (i, t) in seq.iter().enumerate() {
            match &t.part {
                Part::One(_) => {}
                Part::Group(inner) => respelled(r, inner, edits),
                Part::Excluded(inner, from, to) => match one_symbol(r, inner) {
                    Some(_) if i == 0 => {}
                    Some(_) => edits.push(r.splice(*from, *to, vec![Piece::Text("(".into()), Piece::Same(*from, *to), Piece::Text(")".into())])),
                    None if weight(&t.part) <= STATES => {
                        let mut with = vec![Piece::Text("(".into())];
                        pieces(r, inner, true, &mut with);
                        with.push(Piece::Text(")".into()));
                        edits.push(r.splice(*from, *to, with));
                    }
                    None => {}
                },
                Part::Permute(items, from, to) => {
                    if items.iter().any(|item| one_symbol(r, item).is_none()) && weight(&t.part) <= STATES {
                        let mut with = vec![];
                        permuted(r, items, false, &mut with);
                        edits.push(r.splice(*from, *to, with));
                    }
                }
            }
        }
    }
}

/// The matcher's most states: a part written with more symbols than this (`weight`) is left to sqlparser's error, as the
/// matcher would refuse it.
const STATES: u64 = crate::matcher::STATES as u64;

/// How many symbols a part is written with (`pieces`): PERMUTE's items once per order.
fn weight(part: &Part) -> u64 {
    let all = |alts: &Alts| alts.iter().flatten().map(|t| weight(&t.part)).fold(0, u64::saturating_add);
    match part {
        Part::One(_) => 1,
        Part::Group(inner) | Part::Excluded(inner, ..) => all(inner),
        Part::Permute(items, ..) => (1..=items.len() as u64).fold(1, u64::saturating_mul).saturating_mul(items.iter().map(all).fold(0, u64::saturating_add)),
    }
}

/// `alts` as sqlparser reads it, from its tokens: each symbol excluded where `excluded` (its own group, `({- a -})`), an
/// anchor as it is (it marks no row), and PERMUTE of more than symbols, or in an exclusion, as its orders (`permuted`).
fn pieces(r: &Rest, alts: &Alts, excluded: bool, with: &mut Vec<Piece>) {
    for (j, seq) in alts.iter().enumerate() {
        if j > 0 {
            with.push(Piece::Text("|".into()));
        }
        for t in seq {
            match &t.part {
                Part::One(k) if excluded && matches!(r.token(*k), Token::Word(_)) => {
                    with.extend([Piece::Text("({-".into()), Piece::Same(*k, k + 1), Piece::Text("-})".into())]);
                }
                Part::One(k) => with.push(Piece::Same(*k, k + 1)),
                Part::Group(inner) | Part::Excluded(inner, ..) => {
                    with.push(Piece::Text("(".into()));
                    pieces(r, inner, excluded || matches!(t.part, Part::Excluded(..)), with);
                    with.push(Piece::Text(")".into()));
                }
                Part::Permute(items, from, to) if !excluded && items.iter().all(|item| one_symbol(r, item).is_some()) => with.push(Piece::Same(*from, *to)),
                Part::Permute(items, ..) => permuted(r, items, excluded, with),
            }
            if t.quantifier.0 < t.quantifier.1 {
                with.push(Piece::Same(t.quantifier.0, t.quantifier.1));
            }
        }
    }
}

/// PERMUTE's items as the alternation of their orders, each item its own group: `((a | b) (c) | (c) (a | b))`.
fn permuted(r: &Rest, items: &[Alts], excluded: bool, with: &mut Vec<Piece>) {
    let mut order: Vec<usize> = (0..items.len()).collect();
    with.push(Piece::Text("(".into()));
    loop {
        for &i in &order {
            with.push(Piece::Text("(".into()));
            pieces(r, &items[i], excluded, with);
            with.push(Piece::Text(")".into()));
        }
        if !crate::matcher::next_order(&mut order) {
            break;
        }
        with.push(Piece::Text("|".into()));
    }
    with.push(Piece::Text(")".into()));
}

/// WITHIN's interval as SQL: one interval literal (`INTERVAL '1' HOUR`), written into the call as parsed. Anything else (a
/// number or a subquery) is refused, so the text can't change the query's shape.
fn within_interval(e: &Expr) -> Result<String> {
    match e {
        Expr::Interval(Interval { value, .. })
            if matches!(value.as_ref(), Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(_) | Value::Number(..), .. })) =>
        {
            Ok(crate::text::print(e))
        }
        _ => Err(coded("42601", "MATCH_RECOGNIZE: WITHIN takes an interval, as INTERVAL '1' HOUR")),
    }
}

/// The text `text::hex` wrote, or None when `s` is not hex.
fn unhex(s: &str) -> Option<String> {
    let bytes: Vec<u8> = (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

/// The DEFINE `spelled` writes a clause's WITHIN as, first: `DEFINE __mr_within AS INTERVAL '1' HOUR, …`.
const WITHIN: &str = "__mr_within";

/// A clause's PATTERN as the text `matcher::read` reads (sqlparser's own: one reading at every door), its WITHIN's interval
/// when it has one, and its other DEFINEs. A view an earlier build made holds its pattern as one quoted name (`earlier`).
fn clause_of<'a>(pattern: &MatchRecognizePattern, symbols: &'a [SymbolDefinition]) -> Result<(String, Option<Cow<'a, Expr>>, &'a [SymbolDefinition])> {
    if let MatchRecognizePattern::Symbol(MatchRecognizeSymbol::Named(id)) = pattern {
        if let Some(hex) = id.value.strip_prefix("__mr_pattern_") {
            let (text, within) = earlier(hex)?;
            return Ok((text, within.map(Cow::Owned), symbols));
        }
    }
    Ok(match symbols.split_first() {
        Some((w, rest)) if w.symbol.quote_style.is_none() && w.symbol.value == WITHIN => (crate::text::print(pattern), Some(Cow::Borrowed(&w.definition)), rest),
        _ => (crate::text::print(pattern), None, symbols),
    })
}

/// A pattern a view an earlier build made keeps as one quoted name: `__mr_pattern_<hex>` of its text as written, then
/// `__within_<hex>` of its WITHIN's interval when it had one (`shown` writes both back). Read as this build reads that
/// text, through the hooks (`spelled`): its text as sqlparser's, and its interval, so the view reads as it did.
fn earlier(hex: &str) -> Result<(String, Option<Expr>)> {
    let (p, w) = hex.split_once("__within_").map_or((hex, None), |(p, w)| (p, Some(w)));
    let text = |h: &str| unhex(h).ok_or_else(|| coded("0A000", format!("MATCH_RECOGNIZE: PATTERN (\"__mr_pattern_{hex}\") is no pattern a view kept: make the view again")));
    let within = w.map(|w| text(w).map(|w| format!(" WITHIN {w}"))).transpose()?.unwrap_or_default();
    let sql = format!("SELECT * FROM t MATCH_RECOGNIZE (PATTERN ({}){within} DEFINE __mr_earlier AS true)", text(p)?);
    let read = crate::parsed::read(&sql)?.pop();
    let Some(Statement::Query(q)) = read else { bail!("MATCH_RECOGNIZE: an earlier build's pattern reads as no query") };
    let SetExpr::Select(s) = *q.body else { bail!("MATCH_RECOGNIZE: an earlier build's pattern reads as no select") };
    let Some(TableFactor::MatchRecognize { pattern, symbols, .. }) = s.from.into_iter().next().map(|f| f.relation) else {
        bail!("MATCH_RECOGNIZE: an earlier build's pattern reads as no clause")
    };
    let (text, within, _) = clause_of(&pattern, &symbols)?;
    Ok((text, within.map(Cow::into_owned)))
}

/// Every `MATCH_RECOGNIZE` in `stmts`, as the derived table it stands for; whether any was. A stored view keeps its
/// clause (it is read again, as its functions are), and so does a macro (expanded where it is called).
pub async fn rewrite<H: crate::front::Host + ?Sized>(host: &H, stmts: &mut [Statement]) -> Result<bool> {
    // (an EMIT FINAL view keeps its clause too: its matches are worked out as they end, `matches.rs`)
    let kept = |s: &Statement| matches!(s, Statement::CreateMacro { .. } | Statement::CreateView(CreateView { materialized: false, .. })) || matches!(s, Statement::CreateView(v) if crate::view_clauses::emits_final(v));
    let mut scan = Scan::default();
    for s in stmts.iter().filter(|s| !kept(s)) {
        let _ = crate::walk::visit(s, &mut scan);
    }
    if !scan.found {
        return Ok(false);
    }
    let lake_cols = lake_columns(host, &scan).await?;
    let mut r = Rewrite { lake: &lake_cols };
    for s in stmts.iter_mut().filter(|s| !kept(s)) {
        if let ControlFlow::Break(e) = crate::walk::visit_mut(s, &mut r) {
            return Err(e);
        }
    }
    Ok(true)
}

/// The lake inputs' columns, by the input's name: a lake table's rows that have `_row_id` are tied on their ORDER BY in
/// that order, so every run finds the same matches (a CTE of the same name is not the table), and a measure named like
/// one of the columns is refused. An input that isn't a lake table has no entry, so DataFusion's own errors stand.
async fn lake_columns<H: crate::front::Host + ?Sized>(host: &H, scan: &Scan) -> Result<HashMap<String, Vec<String>>> {
    let lake = host.name();
    let mut local = BTreeSet::new();
    let mut named = vec![];
    for name in scan.inputs.difference(&scan.ctes) {
        if let Some(l) = crate::text::local_in(&lake, name) {
            local.insert(l.clone());
            named.push((name.clone(), l));
        }
    }
    Ok(match local.is_empty() {
        true => HashMap::new(),
        false => {
            let cols = host.columns(local).await?;
            named.into_iter().filter_map(|(n, l)| cols.get(&l).map(|c| (n, c.clone()))).collect()
        }
    })
}

/// The lake columns `open` takes for `sql` (an EMIT FINAL view's query): its inputs' columns, read from `host` as `rewrite`
/// reads them. Asked first, so the session's functions are passed to `open` after this await.
pub async fn open_columns<H: crate::front::Host + ?Sized>(host: &H, sql: &str) -> Result<HashMap<String, Vec<String>>> {
    let mut scan = Scan::default();
    {
        let query = crate::expander::parse_query(sql)?;
        let _ = crate::walk::visit(&query, &mut scan);
    }
    lake_columns(host, &scan).await
}

/// A plan error for a measure with the name of a column of its input, in the refusal a lake table's rows get (42701): the
/// duplicate or ambiguous field DataFusion names is the measure's, when the rewrite's window (`pondra_match`) names it as a measure's
/// alias. ALL ROWS PER MATCH gives both the measure and the input's column; ONE ROW PER
/// MATCH gives the measure next to a PARTITION BY column, or to another measure of the same name. Any other error is left
/// alone (None): `engine::Rewords`.
pub fn reworded(err: &DataFusionError, sql: &str) -> Option<anyhow::Error> {
    let name = match err.find_root() {
        DataFusionError::SchemaError(e, _) => match e.as_ref() {
            SchemaError::DuplicateUnqualifiedField { name } => Some(name.clone()),
            // (a qualified column of the input beside the measure's unqualified one: DataFusion's other words for the same clash)
            SchemaError::AmbiguousReference { field } if field.relation.is_some() => Some(field.name.clone()),
            _ => None,
        },
        _ => None,
    };
    let measure = name.filter(|n| sql.contains("pondra_match") && [format!("AS {n}"), format!("AS \"{n}\"")].iter().any(|a| sql.contains(a.as_str())));
    match measure {
        Some(name) if sql.contains("EXCLUDE") => Some(coded(
            "42701",
            format!("MATCH_RECOGNIZE: the measure {name} has the name of a column of its input; ALL ROWS PER MATCH gives both, so name the measure otherwise"),
        )),
        Some(name) => Some(coded("42701", format!("MATCH_RECOGNIZE: the measure {name} has the name of a PARTITION BY column or of another measure: name each one apart"))),
        None => None,
    }
}

/// An EMIT FINAL view's query in open mode (`open`): the MATCH_RECOGNIZE that the run matches each key's rows with, and the
/// view's query over the matches it writes. The run reads each key's look-back rows and its counts from these parts.
#[derive(Debug)]
pub struct Open {
    /// The MATCH_RECOGNIZE in open mode, alone: its rows are the matches, and each key's marker (`__mr_resume` set).
    pub inner: String,
    /// The view's query with its clause read from `__matches`, keeping its alias; None when the query is `SELECT * FROM t
    /// MATCH_RECOGNIZE (…)` with no WHERE.
    pub outer: Option<String>,
    /// The input table, a lake table read directly.
    pub table: String,
    /// The ORDER BY column: the event time.
    pub time: String,
    /// The PARTITION BY columns.
    pub part: Vec<String>,
    /// P: the most rows a PREV reaches back (`PREV(x)` is 1, `PREV(x, 3)` is 3); 0 with no PREV.
    pub look: u64,
    /// Whether the pattern has WITHIN.
    pub within: bool,
}

/// The query of an EMIT FINAL view (the text after `AS`, without EMIT FINAL, as the tree reads: its forms sqlparser refuses
/// written already, `spelled`), in open mode. `lake` is each lake table's
/// columns by its name, as `rewrite` takes them, and `functions` the session's, the lake's own among them, which say what
/// a later run would answer differently. What open mode can't take is refused here, each with what to write.
pub fn open(sql: &str, lake: &HashMap<String, Vec<String>>, functions: &dyn FunctionRegistry) -> Result<Open> {
    let mut query = crate::expander::parse_query(sql)?;
    let (clause, plain) = {
        let s = around(&query)?;
        projected(s, functions)?;
        if let Some(f) = s.selection.as_ref().and_then(|w| rerun_in(w, functions)) {
            return Err(rerun_refusal(&f, "WHERE"));
        }
        let plain = matches!(s.projection.as_slice(), [SelectItem::Wildcard(_)]) && s.selection.is_none();
        (s.from[0].relation.clone(), plain)
    };
    let TableFactor::MatchRecognize { table, partition_by, order_by, measures, rows_per_match, pattern, symbols, alias, .. } = &clause else {
        bail!("MATCH_RECOGNIZE: the view's query has no MATCH_RECOGNIZE to open");
    };
    let TableFactor::Table { name, .. } = table.as_ref() else {
        return Err(open_refusal("reads a table directly: make it a plain view"));
    };
    let input = object(name);
    let Some(columns) = lake.get(&input) else {
        return Err(open_refusal("reads a table directly: make it a plain view"));
    };
    let key = match order_by.as_slice() {
        [] => return Err(open_refusal("has no ORDER BY: order by its time column, a date or a timestamp, ascending")),
        [k] if k.options.asc != Some(false) && k.options.nulls_first != Some(true) => k,
        _ => return Err(open_refusal("orders by its time alone, ascending: make it a plain view, which orders by more")),
    };
    let time = match named_column(&key.expr) {
        Some(c) if columns.contains(&c) => c,
        _ => {
            return Err(open_refusal(format!(
                "orders by {}, which isn't a column of {input}: order by its time column, a column of the table",
                key.expr
            )))
        }
    };
    let part = partition_by
        .iter()
        .map(|e| named_column(e).ok_or_else(|| coded("0A000", format!("MATCH_RECOGNIZE: PARTITION BY takes columns; {e} isn't one: compute it in a subquery and partition by its name"))))
        .collect::<Result<Vec<String>>>()?;
    let (written, within, symbols) = clause_of(pattern, symbols)?;
    let (read, _) = crate::matcher::read(&written)?;
    if anchored(&read) {
        return Err(open_refusal(
            "can't have $ or ^ in its pattern: a stream has no last row, and a run's rows don't start at the key's first: make it a plain view, or leave out EMIT FINAL, and its partitions are matched again as their rows change",
        ));
    }
    if has_call(&query, "next") {
        return Err(open_refusal("can't have NEXT: it reads a row that may not have come yet: write the condition with PREV"));
    }
    if matches!(rows_per_match, Some(RowsPerMatch::AllRows(Some(EmptyMatchesMode::WithUnmatched)))) {
        return Err(open_refusal("can't take WITH UNMATCHED ROWS: an unmatched row has no match to be decided by: make it a plain view"));
    }
    for d in symbols {
        if let Some(f) = rerun_in(&d.definition, functions) {
            return Err(rerun_refusal(&f, "DEFINE"));
        }
    }
    for m in measures {
        if let Some(f) = rerun_in(&m.expr, functions) {
            return Err(rerun_refusal(&f, "measure"));
        }
    }
    let TableFactor::Derived { subquery, .. } = layer(&clause, lake, true)? else {
        bail!("MATCH_RECOGNIZE: open mode gave no derived table");
    };
    let inner = format!("SELECT * FROM ({}) AS __mr_open", crate::text::print(&*subquery));
    let outer = match plain {
        true => None,
        false => {
            // the view's query, with its clause read from `__matches` under the clause's alias
            let SetExpr::Select(s) = &mut *query.body else {
                bail!("MATCH_RECOGNIZE: the view's query is not a SELECT");
            };
            let mut read_matches = crate::expander::parse_query("SELECT * FROM __matches")?;
            let SetExpr::Select(r) = &mut *read_matches.body else {
                bail!("MATCH_RECOGNIZE: no SELECT to read the matches with");
            };
            let mut relation = r.from.remove(0).relation;
            if let TableFactor::Table { alias: a, .. } = &mut relation {
                *a = alias.clone();
            }
            s.from[0].relation = relation;
            Some(crate::text::print(&query))
        }
    };
    Ok(Open { inner, outer, table: input, time, part, look: look_of(measures, symbols)?, within: within.is_some() })
}

/// The SELECT of an EMIT FINAL view's query, when it is a projection and a WHERE around one MATCH_RECOGNIZE of a table.
/// Open mode writes each match once, so anything else around the pattern is refused.
fn around(q: &Query) -> Result<&Select> {
    if q.with.is_some() {
        return Err(kept_once("a WITH"));
    }
    if q.order_by.is_some() {
        return Err(kept_once("an ORDER BY"));
    }
    if q.limit_clause.is_some() || q.fetch.is_some() {
        return Err(kept_once("a LIMIT"));
    }
    if !q.locks.is_empty() || q.for_clause.is_some() || q.settings.is_some() || q.format_clause.is_some() || !q.pipe_operators.is_empty() {
        return Err(kept_once("this clause"));
    }
    let s: &Select = match &*q.body {
        SetExpr::Select(s) => s.as_ref(),
        SetExpr::SetOperation { .. } => return Err(kept_once("a set operation")),
        _ => return Err(kept_once("a nested query")),
    };
    if s.distinct.is_some() {
        return Err(kept_once("DISTINCT"));
    }
    if s.top.is_some() {
        return Err(kept_once("a LIMIT"));
    }
    let relation = match s.from.as_slice() {
        [t] if t.joins.is_empty() => &t.relation,
        [] => bail!("MATCH_RECOGNIZE: the view's query has no MATCH_RECOGNIZE to open"),
        _ => return Err(kept_once("a join")),
    };
    match relation {
        TableFactor::MatchRecognize { .. } => {}
        TableFactor::Derived { .. } => return Err(kept_once("a subquery")),
        _ => bail!("MATCH_RECOGNIZE: the view's query has no MATCH_RECOGNIZE to open"),
    }
    let grouped = match &s.group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(e, m) => !e.is_empty() || !m.is_empty(),
    };
    if grouped {
        return Err(kept_once("a GROUP BY"));
    }
    if s.having.is_some() {
        return Err(kept_once("a HAVING"));
    }
    if s.qualify.is_some() || !s.named_window.is_empty() {
        return Err(kept_once("a window"));
    }
    if !s.cluster_by.is_empty() || !s.distribute_by.is_empty() || !s.sort_by.is_empty() {
        return Err(kept_once("an ORDER BY"));
    }
    if s.into.is_some() || !s.lateral_views.is_empty() || !s.connect_by.is_empty() || s.prewhere.is_some() {
        return Err(kept_once("this clause"));
    }
    Ok(s)
}

/// The refusal of a construct around an EMIT FINAL view's pattern: each match is kept once, so a group or a join goes in a
/// view over this view.
fn kept_once(what: &str) -> anyhow::Error {
    open_refusal(format!("has {what} around the pattern, which is kept once per match: group or join in a view over this view"))
}

/// The refusal of an EMIT FINAL view of MATCH_RECOGNIZE that open mode can't take, with what to write.
fn open_refusal(what: impl Display) -> anyhow::Error {
    coded("0A000", format!("an EMIT FINAL view of MATCH_RECOGNIZE {what}"))
}

/// The refusal of a volatile or stable function in a view's `place`: a later run would match the same rows again, and must
/// get the same answer.
fn rerun_refusal(f: &str, place: &str) -> anyhow::Error {
    open_refusal(format!("has {f}() in a {place}: it is matched again in later runs, which must answer the same: make it a plain view"))
}

/// What open mode refuses in a projection or a WHERE: a window, or an aggregate, which would add up the matches of a run.
fn projected(s: &Select, ctx: &dyn FunctionRegistry) -> Result<()> {
    let items = s.projection.iter().filter_map(|i| match i {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
        _ => None,
    });
    for e in items.chain(s.selection.as_ref()) {
        let mut around_it = None;
        let _ = crate::walk::visit_expressions(e, |x| {
            if let Expr::Function(f) = x {
                if f.over.is_some() {
                    around_it = Some("a window");
                    return ControlFlow::Break(());
                }
                if ctx.udaf(&lower_name(f)).is_ok() {
                    around_it = Some("an aggregate");
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        });
        if let Some(what) = around_it {
            return Err(kept_once(what));
        }
    }
    Ok(())
}

/// The first function of `e` that a later run could answer differently: DataFusion's Volatile functions, and its Stable
/// ones (now() and the current date and time, which each run reads at its own time). The session's registry tells them.
fn rerun_in(e: &Expr, ctx: &dyn FunctionRegistry) -> Option<String> {
    let mut found = None;
    let _ = crate::walk::visit_expressions(e, |x| {
        if let Expr::Function(f) = x {
            let name = lower_name(f);
            let volatility = ctx
                .udf(&name)
                .map(|u| u.signature().volatility)
                .or_else(|_| ctx.udaf(&name).map(|u| u.signature().volatility));
            if matches!(volatility, Ok(Volatility::Volatile | Volatility::Stable)) {
                found = Some(name);
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    found
}

/// Whether a call to `name` (in lower case) is anywhere in `q`.
fn has_call(q: &Query, name: &str) -> bool {
    crate::walk::visit_expressions(q, |x| match x {
        Expr::Function(f) if lower_name(f) == name => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// Whether a pattern has `^` or `$` anywhere in it.
fn anchored(p: &Pattern) -> bool {
    match p {
        Pattern::Start | Pattern::End => true,
        Pattern::Exclude(b) => anchored(b),
        Pattern::Seq(v) | Pattern::Alt(v) | Pattern::Permute(v) => v.iter().any(anchored),
        Pattern::Rep { body, .. } => anchored(body),
        Pattern::Sym(_) => false,
    }
}

/// The column an expression names (`ts`, or `t.ts` by its last part), as `ident` reads a name; None for anything else.
fn named_column(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(i) => Some(ident(i)),
        Expr::CompoundIdentifier(p) => p.last().map(ident),
        _ => None,
    }
}

/// P: the most rows a PREV in the clause's DEFINEs and measures reaches back (`PREV(x)` is 1, `PREV(x, 3)` is 3); 0 with no
/// PREV.
fn look_of(measures: &[Measure], symbols: &[SymbolDefinition]) -> Result<u64> {
    let mut look = 0u64;
    for e in measures.iter().map(|m| &m.expr).chain(symbols.iter().map(|d| &d.definition)) {
        let mut err = None;
        let _ = crate::walk::visit_expressions(e, |x| {
            if let Expr::Function(f) = x {
                if lower_name(f) == "prev" {
                    match positional(f).and_then(|a| whole(a.get(1).copied())) {
                        Ok(n) => look = look.max(n.unwrap_or(1)),
                        Err(e2) => {
                            err = Some(e2);
                            return ControlFlow::Break(());
                        }
                    }
                }
            }
            ControlFlow::Continue(())
        });
        if let Some(e) = err {
            return Err(e);
        }
    }
    Ok(look)
}

/// The statements' clauses (outside the kept ones): whether any is there, and the names its inputs and CTEs have.
#[derive(Default)]
struct Scan {
    found: bool,
    inputs: BTreeSet<String>,
    ctes: BTreeSet<String>,
}

impl Visitor for Scan {
    type Break = ();

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        for c in q.with.iter().flat_map(|w| &w.cte_tables) {
            self.ctes.insert(ident(&c.alias.name));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
        if let TableFactor::MatchRecognize { table, .. } = t {
            self.found = true;
            if let TableFactor::Table { name, .. } = table.as_ref() {
                self.inputs.insert(object(name));
            }
        }
        ControlFlow::Continue(())
    }
}

/// Replaces each clause, innermost first (a clause's input is rewritten before the clause).
struct Rewrite<'a> {
    lake: &'a HashMap<String, Vec<String>>,
}

impl VisitorMut for Rewrite<'_> {
    type Break = anyhow::Error;

    fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<anyhow::Error> {
        if !matches!(t, TableFactor::MatchRecognize { .. }) {
            return ControlFlow::Continue(());
        }
        match layer(t, self.lake, false) {
            Ok(d) => {
                *t = d;
                ControlFlow::Continue(())
            }
            Err(e) => ControlFlow::Break(e),
        }
    }
}

/// How an expression of a clause is read: a DEFINE of one symbol, a measure, or inside a measure's aggregate.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// A DEFINE of the symbol at this index: its columns are the current row's.
    Define(usize),
    /// A measure: a column is the last matched row's value, and a navigation takes the rows it names.
    Measure,
    /// Inside an aggregate of a measure: a column is the aggregate's, over the rows the FILTER takes.
    Aggregate,
}

/// How a measure reads its match's rows in ALL ROWS PER MATCH: up to the row (RUNNING, the default), or all of them (FINAL).
#[derive(Clone, Copy, PartialEq)]
enum Frame {
    Running,
    Final,
}

/// What the translation of one clause knows: its symbols, how the expression at hand is read, the window the lag and
/// lead columns are over (the partition, and the order as written), and those columns, which L1 computes per row. `frame`
/// is set in ALL ROWS PER MATCH, where a measure is a window over its match's rows (partitioned by `part`, and the
/// match); None is ONE ROW PER MATCH, where it is over the match's group.
struct Cx {
    syms: Vec<String>,
    mode: Mode,
    window: String,
    nav: Vec<String>,
    frame: Option<Frame>,
    part: Vec<String>,
    /// The columns a DEFINE that reads the match hands the matcher, as L1 columns: `rows` are the row-only parts of its
    /// glue (`__mr_r{j}`), `values` the values its navigations and aggregates read (`__mr_v{j}`), each as its text.
    rows: Vec<String>,
    values: Vec<String>,
    /// The slots numbered so far (a slot is `__mr_s{index}` in its glue), and those of the DEFINE at hand, as the spec's.
    slots: usize,
    defined: Vec<serde_json::Value>,
    /// Set while a glue's aggregate values are written: a PREV or NEXT there is its window written out, since L1's own
    /// list can't read a `__mr_n` column it names.
    inline: bool,
}

/// One `MATCH_RECOGNIZE` as the derived table it stands for (the layers of the module doc). `open` writes it in open mode:
/// `pondra_open` answers each key's list, the marker is `__mr_resume`, and the run's columns are read (see `open`).
fn layer(t: &TableFactor, lake: &HashMap<String, Vec<String>>, open: bool) -> Result<TableFactor> {
    let TableFactor::MatchRecognize { table, partition_by, order_by, measures, rows_per_match, after_match_skip, pattern, symbols, alias } = t
    else {
        bail!("MATCH_RECOGNIZE: not a MATCH_RECOGNIZE clause");
    };
    let all = matches!(rows_per_match, Some(RowsPerMatch::AllRows(_)));
    let omit = matches!(rows_per_match, Some(RowsPerMatch::AllRows(Some(EmptyMatchesMode::Omit))));
    let unmatched = matches!(rows_per_match, Some(RowsPerMatch::AllRows(Some(EmptyMatchesMode::WithUnmatched))));
    let (text, within, symbols) = clause_of(pattern, symbols)?;
    let (read_pattern, syms) = crate::matcher::read(&text)?;
    if unmatched && excludes(&read_pattern) {
        return Err(coded("42601", "MATCH_RECOGNIZE: WITH UNMATCHED ROWS can't go with {- … -}: a row left out would be neither in a match nor unmatched; use SHOW EMPTY MATCHES, or keep the rows in the pattern"));
    }
    // WITHIN reads the first ORDER BY as a time, ascending: its key is the first one, `__mr_o0`. Its interval goes into the
    // call as parsed, so nothing else of the text does.
    let within = match within {
        Some(interval) => {
            match order_by.first() {
                None => return Err(coded("42601", "MATCH_RECOGNIZE: WITHIN reads the first ORDER BY: add one, a date or a timestamp")),
                Some(o) if o.options.asc == Some(false) => {
                    return Err(coded("0A000", "MATCH_RECOGNIZE: WITHIN reads the first ORDER BY ascending"));
                }
                Some(_) => {}
            }
            Some(within_interval(&interval)?)
        }
        None => None,
    };
    // A lake table's columns (see `rewrite`): `_row_id` ties its rows, and ALL ROWS PER MATCH gives its columns beside the
    // measures, so a measure can't have the name of one of them
    let input = match table.as_ref() {
        TableFactor::Table { name, .. } => Some(object(name)),
        _ => None,
    };
    let input_cols = input.as_ref().and_then(|n| lake.get(n));
    if let (true, Some(cols), Some(table_name)) = (all, input_cols, &input) {
        for m in measures {
            let alias = ident(&m.alias);
            if cols.contains(&alias) {
                return Err(coded(
                    "42701",
                    format!("MATCH_RECOGNIZE: the measure {alias} has the name of a column of {table_name}; ALL ROWS PER MATCH gives both, so name the measure otherwise"),
                ));
            }
        }
    }
    let has_row = input_cols.is_some_and(|c| c.iter().any(|x| x == ROW_ID));
    let part_written: Vec<String> = partition_by.iter().map(crate::text::print).collect();
    let part: Vec<String> = partition_by.iter().map(column_name).collect::<Result<Vec<String>>>()?;
    let order_names: Vec<String> = match all {
        true => order_by.iter().map(|o| order_column(&o.expr)).collect::<Result<Vec<String>>>()?,
        false => vec![],
    };
    let dirs: Vec<String> = order_by.iter().map(|o| direction(&o.options)).collect();
    let mut order_w: Vec<String> = order_by.iter().zip(&dirs).map(|(o, d)| format!("{}{d}", crate::text::print(&o.expr))).collect();
    if has_row {
        order_w.push(ROW_ID.to_string());
    }
    let frame = all.then_some(Frame::Running);
    let mut cx = Cx {
        syms,
        mode: Mode::Measure,
        window: over(&part_written, &order_w),
        nav: vec![],
        frame,
        part: part.clone(),
        rows: vec![],
        values: vec![],
        slots: 0,
        defined: vec![],
        inline: false,
    };
    let (conds, defines) = conditions(symbols, &text, &mut cx)?;
    let mut texts = vec![];
    for m in measures {
        texts.push(written(m.expr.clone(), &mut cx)?);
    }

    // L1: the rows, with the keys, the conditions, the glue's columns and the navigation columns
    let row = if has_row { ", _row_id AS __mr_row" } else { "" };
    let orders: String = order_by.iter().enumerate().map(|(i, o)| format!(", {} AS __mr_o{i}", crate::text::print(&o.expr))).collect();
    let defined: String = conds.iter().enumerate().map(|(k, c)| format!(", {c} AS __mr_d{k}")).collect();
    let glue_rows: String = cx.rows.iter().enumerate().map(|(j, r)| format!(", {r} AS __mr_r{j}")).collect();
    let glue_values: String = cx.values.iter().enumerate().map(|(j, v)| format!(", {v} AS __mr_v{j}")).collect();
    let navs: String = cx.nav.iter().map(|n| format!(", {n}")).collect();
    let l1 = format!("SELECT *{row}{orders}{defined}{glue_rows}{glue_values}{navs} FROM {table}");

    // L2: the window that matches the partition (`pondra_matches` where a row may be in several matches)
    let overlap = matches!(after_match_skip, Some(AfterMatchSkip::ToNextRow | AfterMatchSkip::ToFirst(_) | AfterMatchSkip::ToLast(_)));
    let skip = skip_json(after_match_skip.as_ref(), &cx.syms)?;
    let mut spec = json!({ "pattern": &text, "skip": skip, "unmatched": unmatched, "within": within.is_some() });
    if !defines.is_empty() {
        spec["defines"] = json!(defines);
        spec["rows"] = json!(cx.rows.len());
        spec["values"] = json!(cx.values.len());
    }
    if open {
        spec["look"] = json!(look_of(measures, symbols)?);
    }
    let spec = spec.to_string();
    let mut call: String = (0..cx.syms.len()).map(|k| format!(", __mr_d{k}")).collect();
    if let Some(interval) = &within {
        call.push_str(&format!(", __mr_o0, {interval}"));
    }
    call.extend((0..cx.rows.len()).map(|j| format!(", __mr_r{j}")));
    call.extend((0..cx.values.len()).map(|j| format!(", __mr_v{j}")));
    if open {
        // the run's columns: the key's look-back count, its match count and the watermark (see `Open`)
        call.push_str(", __mr_ok, __mr_om, __mr_w");
    }
    let mut order2: Vec<String> = dirs.iter().enumerate().map(|(i, d)| format!("__mr_o{i}{d}")).collect();
    if has_row {
        order2.push("__mr_row".to_string());
    }
    // open mode answers a list per row, as the overlapping skip rules do, so its rows unnest in L3
    let lists = overlap || open;
    let (fun, col) = match (open, overlap) {
        (true, _) => ("pondra_open", "__mr_ms"),
        (false, true) => ("pondra_matches", "__mr_ms"),
        (false, false) => ("pondra_match", "__mr_m"),
    };
    let l2 = format!("SELECT *, {fun}({}{call}) {} AS {col} FROM ({l1}) AS __mr_c", quote(&spec), over(&part, &order2));

    // L3: the rows in a match, with its fields as columns. SHOW keeps the rows in a match, OMIT those with a place in it
    // (an empty match's row has none), WITH UNMATCHED ROWS all of them (a row in no match has NULL fields).
    let mut fields = "SELECT *, __mr_m['match'] AS __mr_match, __mr_m['symbol'] AS __mr_symbol, __mr_m['seq'] AS __mr_seq, __mr_m['excluded'] AS __mr_x".to_string();
    if open {
        // the marker (seq -1) carries the key's resume fields; a match's row has none
        fields.push_str(", CASE WHEN __mr_m['seq'] = -1 THEN named_struct('keep', __mr_m['keep'], 'k', __mr_m['k'], 'next_m', __mr_m['next_m'], 'due', __mr_m['due']) END AS __mr_resume");
    }
    let keep = match (omit, unmatched) {
        (true, _) => " WHERE __mr_m['seq'] IS NOT NULL",
        (false, false) => " WHERE __mr_m IS NOT NULL",
        (false, true) => "",
    };
    let l3 = match lists {
        true => format!("{fields} FROM (SELECT *, unnest(__mr_ms) AS __mr_m FROM ({l2}) AS __mr_mm) AS __mr_u{keep}"),
        false => format!("{fields} FROM ({l2}) AS __mr_mm{keep}"),
    };

    // L4 and L5: one row per match (ONE ROW), or a row per match row with its measures (ALL ROWS)
    let body = match all {
        false => {
            let mut group = part.clone();
            group.push("__mr_match".to_string());
            let mut proj = part.clone();
            // open mode: the measures are NULL on the marker, whose group is the one with no match
            proj.extend(texts.iter().zip(measures).map(|(t, m)| match open {
                true => format!("CASE WHEN __mr_match IS NOT NULL THEN ({t}) END AS {}", m.alias),
                false => format!("{t} AS {}", m.alias),
            }));
            if proj.is_empty() {
                return Err(coded("0A000", "MATCH_RECOGNIZE: no PARTITION BY and no MEASURES: no column to give"));
            }
            if open {
                // the marker's group is the only one with no match: its fields are each key's max, and NULL on a match
                proj.push("CASE WHEN __mr_match IS NULL THEN named_struct('keep', max(__mr_resume['keep']), 'k', max(__mr_resume['k']), 'next_m', max(__mr_resume['next_m']), 'due', max(__mr_resume['due'])) END AS __mr_resume".to_string());
            }
            format!("SELECT {} FROM ({l3}) AS __mr_r GROUP BY {}", proj.join(", "), group.join(", "))
        }
        true => {
            // L4: each measure over the match's rows; WITH UNMATCHED ROWS, NULL where a row is in no match
            let mut sel = vec!["*".to_string()];
            for (i, t) in texts.iter().enumerate() {
                // (open mode: a measure is NULL on the marker's row, as on an unmatched row)
                let wrapped = match unmatched || open {
                    true => format!("CASE WHEN __mr_match IS NOT NULL THEN ({t}) END"),
                    false => t.clone(),
                };
                sel.push(format!("{wrapped} AS __mr_q{i}"));
            }
            let l4 = format!("SELECT {} FROM ({l3}) AS __mr_r", sel.join(", "));

            // L5: the partition and order columns, the measures, then the input's other columns in their order, without
            // the internal columns and the rows that a `{- … -}` leaves out
            let mut own = part.clone();
            for c in &order_names {
                if !own.contains(c) {
                    own.push(c.clone());
                }
            }
            let mut hidden: Vec<String> = ["__mr_m", "__mr_match", "__mr_symbol", "__mr_seq", "__mr_x"].iter().map(|c| c.to_string()).collect();
            if lists {
                hidden.push("__mr_ms".to_string());
            }
            if open {
                hidden.extend(["__mr_ok", "__mr_om", "__mr_w"].map(String::from));
            }
            if has_row {
                hidden.push("__mr_row".to_string());
            }
            hidden.extend((0..order_by.len()).map(|i| format!("__mr_o{i}")));
            hidden.extend((0..cx.syms.len()).map(|k| format!("__mr_d{k}")));
            hidden.extend((0..cx.rows.len()).map(|j| format!("__mr_r{j}")));
            hidden.extend((0..cx.values.len()).map(|j| format!("__mr_v{j}")));
            hidden.extend((0..cx.nav.len()).map(|j| format!("__mr_n{j}")));
            hidden.extend((0..texts.len()).map(|i| format!("__mr_q{i}")));
            let mut exclude = own.clone();
            exclude.extend(hidden);
            let mut out = own;
            out.extend(measures.iter().enumerate().map(|(i, m)| format!("__mr_q{i} AS {}", m.alias)));
            out.push(format!("* EXCLUDE ({})", exclude.join(", ")));
            format!("SELECT {} FROM ({l4}) AS __mr_a WHERE __mr_x IS NOT TRUE", out.join(", "))
        }
    };
    Ok(TableFactor::Derived { lateral: false, subquery: Box::new(crate::expander::parse_query(&body)?), alias: alias.clone(), sample: None })
}

/// Each symbol's condition as SQL over the rows: its DEFINE, read as the current row's, and `true` for a symbol with
/// none (a pattern may name a symbol that matches any row). A DEFINE that reads the match so far gives its row-only
/// conjuncts here and its other conjuncts as the glue the matcher evaluates (the spec's `defines`, one per such symbol).
fn conditions(symbols: &[SymbolDefinition], text: &str, cx: &mut Cx) -> Result<(Vec<String>, Vec<serde_json::Value>)> {
    let mut defs: Vec<Option<Expr>> = vec![None; cx.syms.len()];
    for d in symbols {
        let name = ident(&d.symbol);
        let Some(k) = cx.syms.iter().position(|s| *s == name) else {
            return Err(coded("42601", format!("MATCH_RECOGNIZE: DEFINE {name} names no symbol of PATTERN ({text})")));
        };
        if defs[k].is_some() {
            return Err(coded("42601", format!("MATCH_RECOGNIZE: DEFINE {name} is given twice")));
        }
        defs[k] = Some(d.definition.clone());
    }
    let mut out = vec![];
    let mut glued = vec![];
    for (k, def) in defs.into_iter().enumerate() {
        let Some(e) = def else {
            out.push("true".to_string());
            continue;
        };
        cx.mode = Mode::Define(k);
        let row = one_define(e, k, cx, &mut glued);
        cx.mode = Mode::Measure;
        out.push(row?);
    }
    Ok((out, glued))
}

/// One DEFINE of symbol `k`: its row-only conjuncts as the symbol's L1 condition (`true` when there are none), and its
/// match-reading conjuncts as one glue, pushed onto `glued` with its slots. A DEFINE that reads nothing of the match is
/// written as it always was.
fn one_define(e: Expr, k: usize, cx: &mut Cx, glued: &mut Vec<serde_json::Value>) -> Result<String> {
    let mut e = e;
    unwrap_running(&mut e)?;
    if nav_of_classifier(&e) {
        return Err(refuse_define(&cx.syms[k], CLASSIFIER_IN_NAV));
    }
    let parts = conjuncts(&e);
    let reads: Vec<bool> = parts.iter().map(|c| reads_match(c, k, cx)).collect();
    if !reads.contains(&true) {
        return written(e, cx);
    }
    let mut rows = vec![];
    let mut glue = vec![];
    for (c, r) in parts.into_iter().zip(reads) {
        match r {
            true => glue.push(c),
            false => rows.push(format!("({})", written(c, cx)?)),
        }
    }
    let row = match rows.is_empty() {
        true => "true".to_string(),
        false => rows.join(" AND "),
    };
    let outer = std::mem::take(&mut cx.defined);
    let mut texts = vec![];
    for c in glue {
        texts.push(format!("({})", glue_text(c, k, cx)?));
    }
    let slots = std::mem::replace(&mut cx.defined, outer);
    glued.push(json!({ "symbol": k, "glue": texts.join(" AND "), "slots": slots }));
    Ok(row)
}

/// Whether a PREV, NEXT, FIRST or LAST of `e` has a CLASSIFIER() anywhere in its arguments.
fn nav_of_classifier(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |x| match x {
        Expr::Function(f) if ["first", "last", "prev", "next"].contains(&lower_name(f).as_str()) && has_classifier(x) => {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// Whether `e` has a CLASSIFIER() call anywhere in it.
fn has_classifier(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |x| match x {
        Expr::Function(f) if lower_name(f) == "classifier" => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// RUNNING takes its argument as it is (a DEFINE reads the rows so far); FINAL is for MEASURES and is refused.
fn unwrap_running(e: &mut Expr) -> Result<()> {
    let mut err = None;
    let _ = crate::walk::visit_expressions_mut(e, |x| {
        let replacement = match x {
            Expr::Function(f) if lower_name(f) == "pondra_running" => match positional(f).and_then(|a| first_arg(&a, "RUNNING").cloned()) {
                Ok(inner) => Some(inner),
                Err(e) => {
                    err = Some(e);
                    return ControlFlow::Break(());
                }
            },
            Expr::Function(f) if lower_name(f) == "pondra_final" => {
                err = Some(coded("42601", "MATCH_RECOGNIZE: FINAL is for MEASURES: a DEFINE reads the rows so far, so drop FINAL"));
                return ControlFlow::Break(());
            }
            _ => None,
        };
        if let Some(inner) = replacement {
            *x = inner;
        }
        ControlFlow::Continue(())
    });
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// The conjuncts of a condition: its top-level ANDs, each as an expression of its own.
fn conjuncts(e: &Expr) -> Vec<Expr> {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => conjuncts(left).into_iter().chain(conjuncts(right)).collect(),
        Expr::Nested(x) => conjuncts(x),
        _ => vec![e.clone()],
    }
}

/// Whether a DEFINE's expression reads the match so far: another variable's column, a navigation, an aggregate, or
/// MATCH_NUMBER(). A PREV or NEXT of the row's own columns reads the row only, and so does CLASSIFIER().
fn reads_match(e: &Expr, k: usize, cx: &Cx) -> bool {
    crate::walk::visit_expressions(e, |x| {
        let reads = match x {
            Expr::CompoundIdentifier(p) => match p.as_slice() {
                [q, _] => cx.syms.iter().position(|s| *s == ident(q)).is_some_and(|j| j != k),
                _ => false,
            },
            Expr::Function(f) => {
                let name = lower_name(f);
                matches!(name.as_str(), "first" | "last" | "match_number") || AGGREGATES.contains(&name.as_str())
            }
            _ => false,
        };
        match reads {
            true => ControlFlow::Break(()),
            false => ControlFlow::Continue(()),
        }
    })
    .is_break()
}

/// The glue of a match-reading conjunct, as SQL over `__mr_r{j}` and `__mr_s{index}` (see `glue_node`).
fn glue_text(e: Expr, k: usize, cx: &mut Cx) -> Result<String> {
    let mut x = e;
    let mut glue = Glue { cx, k, err: None };
    let _ = crate::walk::visit_mut(&mut x, &mut glue);
    if let Some(err) = glue.err {
        return Err(err);
    }
    Ok(crate::text::print(&x))
}

/// Walks a glue's expression in order, putting each node `glue_node` gives a name in place of the node.
struct Glue<'a> {
    cx: &'a mut Cx,
    k: usize,
    err: Option<anyhow::Error>,
}

impl VisitorMut for Glue<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        match glue_node(&*e, self.k, &mut *self.cx) {
            Ok(None) => ControlFlow::Continue(()),
            Ok(Some(name)) => {
                *e = Expr::Identifier(Ident::new(name));
                ControlFlow::Continue(())
            }
            Err(err) => {
                self.err = Some(err);
                ControlFlow::Break(())
            }
        }
    }
}

/// The glue's name for a sub-expression of a DEFINE of symbol `k`: a row-only part is `__mr_r{j}` (its text an L1 column),
/// a navigation or an aggregate is `__mr_s{index}` (its slot), and an operator or function over those is walked into
/// (None). A literal stays as it is in the glue, in parentheses or not: a quoted one is read as the type beside it.
fn glue_node(e: &Expr, k: usize, cx: &mut Cx) -> Result<Option<String>> {
    let mut inner = e;
    while let Expr::Nested(x) = inner {
        inner = x;
    }
    if matches!(inner, Expr::Value(_)) {
        return Ok(None);
    }
    if !reads_match(e, k, cx) {
        return row_part(e, cx).map(Some);
    }
    match e {
        Expr::CompoundIdentifier(_) => nav_slot(e, false, 0, 0, k, cx).map(Some),
        Expr::Function(f) => function_slot(f, k, cx),
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            Err(coded("0A000", "MATCH_RECOGNIZE: a subquery in MEASURES or DEFINE isn't supported yet"))
        }
        _ => Ok(None),
    }
}

/// A row-only part of a DEFINE's glue: its text, written as the row's own DEFINE, is the next `__mr_r` column.
fn row_part(e: &Expr, cx: &mut Cx) -> Result<String> {
    let text = written(e.clone(), cx)?;
    cx.rows.push(text);
    Ok(format!("__mr_r{}", cx.rows.len() - 1))
}

/// A function of a DEFINE's glue that reads the match: a navigation, MATCH_NUMBER or an aggregate gives its slot;
/// anything else is walked into (None).
fn function_slot(f: &Function, k: usize, cx: &mut Cx) -> Result<Option<String>> {
    let name = lower_name(f);
    Ok(Some(match name.as_str() {
        "first" | "last" => {
            let args = positional(f)?;
            let base = first_arg(&args, if name == "first" { "FIRST" } else { "LAST" })?;
            let m = whole(args.get(1).copied())?.unwrap_or(0);
            nav_slot(base, name == "first", m, 0, k, cx)?
        }
        "prev" | "next" => {
            let args = positional(f)?;
            let e = first_arg(&args, if name == "prev" { "PREV" } else { "NEXT" })?;
            let n = whole(args.get(1).copied())?.unwrap_or(1) as i64;
            let offset = if name == "prev" { -n } else { n };
            // PREV(FIRST(a.x, m), n) is the navigation of FIRST with its offset; PREV(a.x) is PREV(LAST(a.x))
            match e {
                Expr::Function(g) if matches!(lower_name(g).as_str(), "first" | "last") => {
                    let inner = positional(g)?;
                    let base = first_arg(&inner, "FIRST or LAST")?;
                    let m = whole(inner.get(1).copied())?.unwrap_or(0);
                    nav_slot(base, lower_name(g) == "first", m, offset, k, cx)?
                }
                _ => nav_slot(e, false, 0, offset, k, cx)?,
            }
        }
        "match_number" => {
            let index = cx.slots;
            cx.slots += 1;
            cx.defined.push(json!({ "index": index, "kind": "match_number" }));
            format!("__mr_s{index}")
        }
        n if AGGREGATES.contains(&n) => agg_slot(f, n, k, cx)?,
        _ => return Ok(None),
    }))
}

/// The name of the first navigation or aggregate in `e` (lower case), when there is one.
fn nested(e: &Expr) -> Option<String> {
    let mut found = None;
    let _ = crate::walk::visit_expressions(e, |x| match x {
        Expr::Function(f) => {
            let name = lower_name(f);
            if NAVIGATIONS.contains(&name.as_str()) || AGGREGATES.contains(&name.as_str()) {
                found = Some(name);
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
        _ => ControlFlow::Continue(()),
    });
    found
}

/// A refusal of a DEFINE (SQLSTATE 0A000), named by its variable.
fn refuse_define(sym: &str, what: impl Display) -> anyhow::Error {
    coded("0A000", format!("MATCH_RECOGNIZE: DEFINE {sym}: {what}"))
}

/// A value a glue reads, as L1's column: its index among the `values`.
fn value_column(cx: &mut Cx, text: String) -> usize {
    cx.values.push(text);
    cx.values.len() - 1
}

/// A navigation of a DEFINE's glue: the value of `base`'s column at the first (or last) m-th row of its variable, moved
/// by `offset` physical rows (PREV is negative, NEXT positive). The slot is numbered, and its value column written.
fn nav_slot(base: &Expr, first: bool, m: u64, offset: i64, k: usize, cx: &mut Cx) -> Result<String> {
    let sym = cx.syms[k].clone();
    if let Some(inner) = nested(base) {
        let what = match inner.as_str() {
            "classifier" => CLASSIFIER_IN_NAV.to_string(),
            n if AGGREGATES.contains(&n) => format!("{n} inside a navigation isn't supported in a DEFINE yet: take {n} on its own, as {n}(a.x) > 2"),
            _ => "a navigation inside a navigation isn't supported in a DEFINE yet: write PREV(LAST(a.x)) or FIRST(a.x, m), and nothing deeper".to_string(),
        };
        return Err(refuse_define(&sym, what));
    }
    let var = variable_of(base, cx)?;
    let value = value_column(cx, plain(base));
    let index = cx.slots;
    cx.slots += 1;
    cx.defined.push(json!({ "index": index, "kind": "nav", "var": var, "first": first, "m": m, "offset": offset, "value": value }));
    Ok(format!("__mr_s{index}"))
}

/// An aggregate of a DEFINE's glue over the rows of its variable (every row of the match, when it has none): count, sum,
/// avg, min or max, of a value the glue reads. The aggregate's own FILTER, ORDER BY and DISTINCT are refused.
fn agg_slot(f: &Function, name: &str, k: usize, cx: &mut Cx) -> Result<String> {
    let sym = cx.syms[k].clone();
    if f.over.is_some() {
        return Err(refuse_define(&sym, format!("a window ({name} … OVER) isn't supported in a DEFINE yet: write the test over the match, as {name}(a.*) > 2")));
    }
    if f.filter.is_some() {
        return Err(refuse_define(&sym, format!("{name}'s FILTER isn't supported in a DEFINE yet: give those rows their own variable, and {name} that one")));
    }
    if has_order_by(f) || !f.within_group.is_empty() {
        return Err(refuse_define(&sym, format!("{name}'s ORDER BY isn't supported in a DEFINE yet: drop it: the rows come in the match's order")));
    }
    if matches!(&f.args, FunctionArguments::List(l) if l.duplicate_treatment == Some(DuplicateTreatment::Distinct)) {
        return Err(refuse_define(&sym, format!("{name}(DISTINCT …) isn't supported in a DEFINE yet: drop DISTINCT")));
    }
    if !matches!(name, "count" | "sum" | "avg" | "min" | "max") {
        return Err(refuse_define(&sym, format!("{name} isn't supported in a DEFINE yet: use count, sum, avg, min or max over the match")));
    }
    let args: Vec<&FunctionArg> = match &f.args {
        FunctionArguments::List(list) => list.args.iter().collect(),
        _ => vec![],
    };
    let (var, value) = match args.as_slice() {
        [] | [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] if name == "count" => (None, None),
        [FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(n))] if name == "count" => (Some(symbol_named(&object(n), cx)?), None),
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))] => {
            if let Some(inner) = nested(e) {
                return Err(refuse_define(&sym, format!("{inner} inside {name} isn't supported in a DEFINE yet: take {inner} on its own")));
            }
            let var = variable_of(e, cx)?;
            let saved = std::mem::replace(&mut cx.inline, true);
            let text = inside(e.clone(), cx);
            cx.inline = saved;
            (var, Some(text?))
        }
        _ => return Err(refuse_define(&sym, format!("{name} takes one expression of the rows, as {name}(a.x)"))),
    };
    let value = value.map(|text| value_column(cx, text));
    let index = cx.slots;
    cx.slots += 1;
    cx.defined.push(json!({ "index": index, "kind": "agg", "fun": name, "var": var, "value": value }));
    Ok(format!("__mr_s{index}"))
}

/// A PARTITION BY item as the column it names (its last part, when it is qualified).
fn column_name(e: &Expr) -> Result<String> {
    let last = match e {
        Expr::Identifier(i) => Some(i),
        Expr::CompoundIdentifier(p) => p.last(),
        _ => None,
    };
    last.map(|i| i.to_string()).ok_or_else(|| {
        coded("0A000", format!("MATCH_RECOGNIZE: PARTITION BY takes columns; compute {e} in a subquery and partition by its name"))
    })
}

/// An ORDER BY item of ALL ROWS PER MATCH as the column it names: its rows carry the ORDER BY columns, not expressions.
fn order_column(e: &Expr) -> Result<String> {
    column_name(e).map_err(|_| {
        coded("0A000", format!("MATCH_RECOGNIZE: ALL ROWS PER MATCH gives the ORDER BY columns; compute {e} in a subquery and order by its name"))
    })
}

/// An ORDER BY item's direction and NULLS placement, as SQL (ascending and the engine's NULLS order by default).
fn direction(o: &OrderByOptions) -> String {
    let asc = if o.asc == Some(false) { " DESC" } else { "" };
    let nulls = match o.nulls_first {
        Some(true) => " NULLS FIRST",
        Some(false) => " NULLS LAST",
        None => "",
    };
    format!("{asc}{nulls}")
}

/// An `OVER (…)` clause: the partition, then the order.
fn over(partition: &[String], order: &[String]) -> String {
    let mut parts = vec![];
    if !partition.is_empty() {
        parts.push(format!("PARTITION BY {}", partition.join(", ")));
    }
    if !order.is_empty() {
        parts.push(format!("ORDER BY {}", order.join(", ")));
    }
    format!("OVER ({})", parts.join(" "))
}

/// The rows a navigation or aggregate takes, as a FILTER: the variable's rows, or every row of the match.
fn filter_of(var: Option<usize>, cx: &Cx) -> String {
    match var {
        Some(k) => format!("__mr_symbol = {}", quote(&cx.syms[k])),
        None => "__mr_seq IS NOT NULL".to_string(),
    }
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The symbol a clause's expression reads its columns through, when they all read one (`down.price` reads `down`); None
/// when it reads none, which a navigation takes as every row of the match.
fn variable_of<V: Visit + Display>(v: &V, cx: &Cx) -> Result<Option<usize>> {
    let mut found: Vec<usize> = vec![];
    let mut err = None;
    let _ = crate::walk::visit_expressions(v, |e| {
        if let Expr::CompoundIdentifier(p) = e {
            if let [q, _] = p.as_slice() {
                match symbol_named(&ident(q), cx) {
                    Ok(k) if !found.contains(&k) => found.push(k),
                    Ok(_) => {}
                    Err(x) => {
                        err = Some(x);
                        return ControlFlow::Break(());
                    }
                }
            }
        }
        ControlFlow::Continue(())
    });
    if let Some(x) = err {
        return Err(x);
    }
    match found.as_slice() {
        [] => Ok(None),
        [k] => Ok(Some(*k)),
        [a, b, ..] => Err(coded(
            "42601",
            format!("MATCH_RECOGNIZE: {v} reads {} and {} at once: one variable a measure's function", cx.syms[*a], cx.syms[*b]),
        )),
    }
}

/// The index of a pattern variable, or the refusal that names it.
fn symbol_named(name: &str, cx: &Cx) -> Result<usize> {
    cx.syms.iter().position(|s| s == name).ok_or_else(|| {
        coded("42601", format!("MATCH_RECOGNIZE: {name} isn't a pattern variable ({}): name the column plainly or by a variable", cx.syms.join(", ")))
    })
}

/// An expression as SQL with its variables dropped (`down.price` is `price`): the column a navigation reads.
fn plain(e: &Expr) -> String {
    let mut e = e.clone();
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        if let Some(last) = match x {
            Expr::CompoundIdentifier(p) => p.last().cloned(),
            _ => None,
        } {
            *x = Expr::Identifier(last);
        }
        ControlFlow::<()>::Continue(())
    });
    crate::text::print(&e)
}

/// Whether an expression reads the match (a navigation, CLASSIFIER or MATCH_NUMBER) anywhere in it.
fn navigates(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |x| match x {
        Expr::Function(f) if NAVIGATIONS.contains(&lower_name(f).as_str()) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

fn lower_name(f: &Function) -> String { object(&f.name).to_lowercase() }

/// Whether a pattern has a `{- … -}` anywhere in it.
fn excludes(p: &Pattern) -> bool {
    match p {
        Pattern::Exclude(_) => true,
        Pattern::Seq(v) | Pattern::Alt(v) | Pattern::Permute(v) => v.iter().any(excludes),
        Pattern::Rep { body, .. } => excludes(body),
        Pattern::Sym(_) | Pattern::Start | Pattern::End => false,
    }
}

/// The arguments of a call that are plain expressions (a `*` or a `name => value` is refused).
fn positional(f: &Function) -> Result<Vec<&Expr>> {
    let FunctionArguments::List(list) = &f.args else { return Ok(vec![]) };
    list.args
        .iter()
        .map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e),
            _ => Err(coded("0A000", format!("MATCH_RECOGNIZE: {} takes expressions: write each argument as an expression", object(&f.name)))),
        })
        .collect()
}

fn first_arg<'a>(args: &[&'a Expr], what: &str) -> Result<&'a Expr> {
    args.first().copied().ok_or_else(|| coded("42601", format!("MATCH_RECOGNIZE: {what} takes an expression")))
}

/// A count of rows written as a whole number (`LAST(v.x, 2)`'s 2); None when there is none.
fn whole(e: Option<&Expr>) -> Result<Option<u64>> {
    match e {
        None => Ok(None),
        Some(Expr::Value(ValueWithSpan { value: Value::Number(n, _), .. })) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => {
            Ok(Some(n.parse()?))
        }
        Some(e) => Err(coded("0A000", format!("MATCH_RECOGNIZE: {e} isn't a whole number of rows: write a whole number, as 3"))),
    }
}

/// The column of an aggregate's `v.*` (`count(v.*)`), when the call has one.
fn qualified_star(f: &Function) -> Option<String> {
    let FunctionArguments::List(list) = &f.args else { return None };
    list.args.iter().find_map(|a| match a {
        FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(n)) => Some(object(n)),
        _ => None,
    })
}

/// A match-reading part of a DEFINE that reached the row's own path: `conditions` sends those to the glue, so this is
/// only a guard against a part it missed.
fn define_error(sym: &str, what: String) -> anyhow::Error {
    refuse_define(sym, format!("{what} reads the match so far, which this part of the DEFINE doesn't take"))
}

/// `x` as SQL, with each expression that `node` translates swapped for the translation, in parentheses (so the
/// translation keeps its place among operators).
fn written<T: Visit + VisitMut + Clone + Display>(mut x: T, cx: &mut Cx) -> Result<String> {
    let mut swap = Swap { cx, texts: vec![], err: None };
    let _ = crate::walk::visit_mut(&mut x, &mut swap);
    if let Some(e) = swap.err {
        return Err(e);
    }
    let mut out = crate::text::print(&x);
    for (k, t) in swap.texts.iter().enumerate() {
        out = out.replace(&format!("__mr_p{k}__"), &format!("({t})"));
    }
    Ok(out)
}

/// `x` read inside an aggregate (see `Mode::Aggregate`).
fn inside<T: Visit + VisitMut + Clone + Display>(x: T, cx: &mut Cx) -> Result<String> {
    let saved = std::mem::replace(&mut cx.mode, Mode::Aggregate);
    let text = written(x, cx);
    cx.mode = saved;
    text
}

/// Walks an expression in order, putting a placeholder in for each node `node` translates (the walk does not go into
/// a translated node, so nothing is translated twice).
struct Swap<'a> {
    cx: &'a mut Cx,
    texts: Vec<String>,
    err: Option<anyhow::Error>,
}

impl VisitorMut for Swap<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        match node(&*e, &mut *self.cx) {
            Ok(None) => ControlFlow::Continue(()),
            Ok(Some(t)) => {
                *e = Expr::Identifier(Ident::new(format!("__mr_p{}__", self.texts.len())));
                self.texts.push(t);
                ControlFlow::Continue(())
            }
            Err(err) => {
                self.err = Some(err);
                ControlFlow::Break(())
            }
        }
    }
}

/// The translation of one node in the current mode, or None when the node is written as it is (its parts are read).
fn node(e: &Expr, cx: &mut Cx) -> Result<Option<String>> {
    match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => Ok(Some(column(e, cx)?)),
        Expr::Function(f) => function(f, cx),
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            Err(coded("0A000", "MATCH_RECOGNIZE: a subquery in MEASURES or DEFINE isn't supported yet"))
        }
        _ => Ok(None),
    }
}

/// A column in the current mode: in a DEFINE, the current row's (another symbol's is refused, as the match so far is);
/// inside an aggregate, the column itself; in a measure, the last matched row's value over its variable.
fn column(e: &Expr, cx: &mut Cx) -> Result<String> {
    let var = variable_of(e, cx)?;
    let col = plain(e);
    Ok(match cx.mode {
        Mode::Define(k) => match var {
            Some(v) if v != k => return Err(define_error(&cx.syms[k], e.to_string())),
            _ => col,
        },
        Mode::Aggregate => col,
        Mode::Measure => nav_text(false, None, &col, var, cx),
    })
}

/// A call in the current mode, or None when it is written as it is.
fn function(f: &Function, cx: &mut Cx) -> Result<Option<String>> {
    let name = lower_name(f);
    let mode = cx.mode;
    match mode {
        Mode::Define(k) => define_call(f, &name, k, cx),
        Mode::Measure => measure_call(f, &name, cx),
        Mode::Aggregate => aggregate_call(f, &name, cx),
    }
}

/// A call in a DEFINE's row-only part: PREV and NEXT are the row's own lag and lead, and CLASSIFIER() is the symbol being
/// defined, as a literal. The calls that read the match are the glue's (`function_slot`), so they are not written here.
fn define_call(f: &Function, name: &str, k: usize, cx: &mut Cx) -> Result<Option<String>> {
    Ok(Some(match name {
        "prev" | "next" => {
            let args = positional(f)?;
            let e = first_arg(&args, name)?;
            let n = whole(args.get(1).copied())?.unwrap_or(1);
            if variable_of(&f.args, cx)?.is_some_and(|v| v != k) {
                return Err(define_error(&cx.syms[k], f.to_string()));
            }
            format!("{}({}, {n}) {}", if name == "prev" { "lag" } else { "lead" }, plain(e), cx.window)
        }
        "classifier" => quote(&cx.syms[k]),
        "first" | "last" | "match_number" => return Err(define_error(&cx.syms[k], f.to_string())),
        n if AGGREGATES.contains(&n) => return Err(define_error(&cx.syms[k], f.to_string())),
        _ => return Ok(None),
    }))
}

/// A call in a measure: the navigations, CLASSIFIER and MATCH_NUMBER, the aggregates, and pondra_final and
/// pondra_running. In ONE ROW PER MATCH they read at the last row, where both agree; in ALL ROWS PER MATCH they set the
/// frame that the measure inside them is read by.
fn measure_call(f: &Function, name: &str, cx: &mut Cx) -> Result<Option<String>> {
    Ok(Some(match name {
        "first" | "last" => navigation(f, name == "first", cx)?,
        "prev" | "next" => measure_lag(f, name == "prev", cx)?,
        "classifier" => nav_text(false, None, "__mr_symbol", None, cx),
        "match_number" => "__mr_match".to_string(),
        "pondra_final" | "pondra_running" => {
            let args = positional(f)?;
            let e = first_arg(&args, name)?.clone();
            let saved = cx.frame;
            cx.frame = saved.map(|_| if name == "pondra_final" { Frame::Final } else { Frame::Running });
            let text = written(e, cx);
            cx.frame = saved;
            text?
        }
        n if AGGREGATES.contains(&n) => aggregate(f, cx)?,
        _ => return Ok(None),
    }))
}

/// A call inside an aggregate: PREV and NEXT are their lag columns; a navigation there is refused.
fn aggregate_call(f: &Function, name: &str, cx: &mut Cx) -> Result<Option<String>> {
    Ok(Some(match name {
        "first" | "last" => {
            return Err(coded("0A000", format!("MATCH_RECOGNIZE: {name} inside an aggregate isn't supported yet: aggregate the column over its variable instead")))
        }
        "prev" | "next" => {
            let args = positional(f)?;
            let e = first_arg(&args, name)?;
            if navigates(e) {
                return Err(coded("0A000", "MATCH_RECOGNIZE: a navigation inside an aggregate isn't supported yet: PREV and NEXT take a column; aggregate the column over its variable instead"));
            }
            let n = whole(args.get(1).copied())?.unwrap_or(1);
            push_lag(e, name == "prev", n, cx)
        }
        "classifier" => "__mr_symbol".to_string(),
        "match_number" => "__mr_match".to_string(),
        _ => return Ok(None),
    }))
}

/// The value of `col` at the rows of `var` in the match: the first or last of them, or the m-th from the first or last.
/// ONE ROW PER MATCH reads it over the match's group. ALL ROWS PER MATCH reads it at each row, over the match's rows up
/// to that row (RUNNING) or all of them (FINAL), through `pondra_nav`, which takes no frame of its own.
fn nav_text(first: bool, m: Option<u64>, col: &str, var: Option<usize>, cx: &Cx) -> String {
    let keep = filter_of(var, cx);
    let Some(frame) = cx.frame else {
        let at = match (first, m) {
            (true, None) => format!("first_value({col} ORDER BY __mr_seq)"),
            (false, None) => format!("last_value({col} ORDER BY __mr_seq)"),
            (true, Some(m)) => format!("nth_value({col}, {} ORDER BY __mr_seq)", m + 1),
            (false, Some(m)) => format!("nth_value({col}, {} ORDER BY __mr_seq DESC)", m + 1),
        };
        return format!("{at} FILTER (WHERE {keep})");
    };
    let fin = frame == Frame::Final;
    format!("pondra_nav({col}, {keep}, {}, {first}, {fin}) {}", m.unwrap_or(0), over_match(cx, false))
}

/// The window of a measure in ALL ROWS PER MATCH: the match's rows in their order, within the partition and the match.
/// An aggregate takes a frame (up to this row when RUNNING, all the match's rows when FINAL); a navigation reads the
/// match itself, so it takes none.
fn over_match(cx: &Cx, aggregate: bool) -> String {
    let frame = match (aggregate, cx.frame) {
        (false, _) => "",
        (true, Some(Frame::Final)) => " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
        (true, _) => " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
    };
    let mut parts = cx.part.clone();
    parts.push("__mr_match".to_string());
    format!("OVER (PARTITION BY {} ORDER BY __mr_seq{frame})", parts.join(", "))
}

/// An aggregate's text in a measure: in ALL ROWS PER MATCH, a window over the match's rows (see `over_match`).
fn windowed(call: String, cx: &Cx) -> String {
    match cx.frame {
        None => call,
        Some(_) => format!("{call} {}", over_match(cx, true)),
    }
}

/// FIRST or LAST of a column over the rows of its variable (`FIRST(v.x, m)` is the m-th from the first).
fn navigation(f: &Function, first: bool, cx: &Cx) -> Result<String> {
    let args = positional(f)?;
    let e = first_arg(&args, if first { "FIRST" } else { "LAST" })?;
    if navigates(e) {
        return Err(coded("0A000", "MATCH_RECOGNIZE: a navigation of a navigation outside PREV(LAST(…))'s standard forms isn't supported yet: use PREV(LAST(…)), as the standard form"));
    }
    let m = whole(args.get(1).copied())?;
    let var = variable_of(e, cx)?;
    Ok(nav_text(first, m, &plain(e), var, cx))
}

/// Adds the lag (or lead) of an expression over the partition as a column of L1, and returns its name. Every row has
/// its own, so a navigation reads the one at the rows it takes.
fn push_lag(e: &Expr, prev: bool, n: u64, cx: &mut Cx) -> String {
    let fun = if prev { "lag" } else { "lead" };
    let window = format!("{fun}({}, {n}) {}", plain(e), cx.window);
    if cx.inline {
        return window; // (a glue's value: L1 can't read a column of its own list, so the window is written out)
    }
    let col = format!("__mr_n{}", cx.nav.len());
    cx.nav.push(format!("{window} AS {col}"));
    col
}

/// PREV or NEXT in a measure: the lag (or lead) column, read at the rows of its variable as a column is (the last one).
/// `PREV(LAST(v.x, m), n)` reads LAST's rows: the lag of `x` at the m-th last `v` row.
fn measure_lag(f: &Function, prev: bool, cx: &mut Cx) -> Result<String> {
    let args = positional(f)?;
    let e = first_arg(&args, "PREV or NEXT")?;
    let n = whole(args.get(1).copied())?.unwrap_or(1);
    let nested = match e {
        Expr::Function(g) if matches!(lower_name(g).as_str(), "first" | "last") => Some(g),
        _ => None,
    };
    let (base, first, m) = match nested {
        Some(g) => {
            let inner = positional(g)?;
            (first_arg(&inner, "LAST")?, lower_name(g) == "first", whole(inner.get(1).copied())?)
        }
        None => (e, false, None),
    };
    if navigates(base) {
        return Err(coded("0A000", "MATCH_RECOGNIZE: a navigation of a navigation outside PREV(LAST(…))'s standard forms isn't supported yet: use PREV(LAST(…)), as the standard form"));
    }
    let var = variable_of(base, cx)?;
    let col = push_lag(base, prev, n, cx);
    Ok(nav_text(first, m, &col, var, cx))
}

/// Whether a call has an ORDER BY of its own (`string_agg(x, ',' ORDER BY x)`).
fn has_order_by(f: &Function) -> bool {
    match &f.args {
        FunctionArguments::List(list) => list.clauses.iter().any(|c| matches!(c, FunctionArgumentClause::OrderBy(_))),
        _ => false,
    }
}

/// An aggregate over the rows of its variable: the same call over the columns, with a FILTER for the match's rows of
/// that variable (and its own FILTER, if it has one). `count(v.*)` is the count of those rows. In ALL ROWS PER MATCH it
/// is a window over the match's rows, and an ORDER BY of its own is refused: its rows come in the match's order.
fn aggregate(f: &Function, cx: &mut Cx) -> Result<String> {
    if f.over.is_some() {
        return Err(coded("0A000", "MATCH_RECOGNIZE: a window inside a measure isn't supported yet: write the window in a subquery, and measure its column"));
    }
    if cx.frame.is_some() && has_order_by(f) {
        return Err(coded(
            "0A000",
            "MATCH_RECOGNIZE: an aggregate's own ORDER BY isn't supported in ALL ROWS PER MATCH yet: its rows come in the match's order, so drop it",
        ));
    }
    let own = match &f.filter {
        Some(e) => format!(" AND ({})", inside((**e).clone(), cx)?),
        None => String::new(),
    };
    if let Some(v) = qualified_star(f) {
        if lower_name(f) != "count" {
            return Err(coded("42601", format!("MATCH_RECOGNIZE: {v}.* is an argument of count only")));
        }
        let k = symbol_named(&v, cx)?;
        return Ok(windowed(format!("count(*) FILTER (WHERE {}{own})", filter_of(Some(k), cx)), cx));
    }
    let var = variable_of(&f.args, cx)?;
    let mut call = f.clone();
    call.filter = None;
    let body = inside(call, cx)?;
    Ok(windowed(format!("{body} FILTER (WHERE {}{own})", filter_of(var, cx)), cx))
}

/// AFTER MATCH SKIP as the spec's node, its symbol by name (the matcher finds it in the pattern's). Past the last row is
/// the standard's default. A name that the pattern doesn't have is refused here, before planning.
fn skip_json(skip: Option<&AfterMatchSkip>, syms: &[String]) -> Result<serde_json::Value> {
    let symbol = |id: &Ident| -> Result<String> {
        let name = ident(id);
        match syms.contains(&name) {
            true => Ok(name),
            false => Err(coded("42601", format!("MATCH_RECOGNIZE: AFTER MATCH SKIP TO {name}: {name} is not a symbol of PATTERN"))),
        }
    };
    Ok(match skip {
        None | Some(AfterMatchSkip::PastLastRow) => json!({ "to": "past_last" }),
        Some(AfterMatchSkip::ToNextRow) => json!({ "to": "next_row" }),
        Some(AfterMatchSkip::ToFirst(id)) => {
            let name = symbol(id)?;
            json!({ "to": "first", "symbol": name })
        }
        Some(AfterMatchSkip::ToLast(id)) => {
            let name = symbol(id)?;
            json!({ "to": "last", "symbol": name })
        }
    })
}

/// A statement's text as the engine runs it, for the tests: its clauses written as their derived tables.
#[cfg(test)]
pub(crate) fn rewritten(sql: &str) -> anyhow::Result<String> {
    let mut stmts = crate::parsed::read(sql)?; // (as the front reads it: the hooks `spelled` and `hoist` read what generic refuses)
    let mut r = Rewrite { lake: &HashMap::new() };
    for s in stmts.iter_mut() {
        if let ControlFlow::Break(e) = crate::walk::visit_mut(s, &mut r) {
            return Err(e);
        }
    }
    Ok(stmts.iter().map(crate::text::print).collect::<Vec<_>>().join("; "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    /// `sql` as the front reads it, as the tree's text (what a view keeps): generic reads it.
    fn text(sql: &str) -> String { crate::parsed::read(sql).expect("a statement").iter().map(ToString::to_string).collect::<Vec<_>>().join("; ") }

    /// The one clause of `sql`'s query, as the front reads it.
    fn clause(sql: &str) -> TableFactor {
        let Statement::Query(q) = crate::parsed::read(sql).expect("a query").remove(0) else { panic!("a query") };
        let SetExpr::Select(mut s) = *q.body else { panic!("a select") };
        s.from.remove(0).relation
    }

    #[test]
    fn a_word_is_code_where_the_tokenizer_reads_code() {
        // (11-06 audit M7: the mask ended a string at the next quote, so a word after `\'` in an E'…' string was code)
        let sql = "SELECT E'it\\'s subset' AS s, $$ subset $$ AS d /* a /* b */ subset */ FROM subset";
        let code = crate::text::code_mask(sql);
        let at: Vec<bool> = sql.match_indices("subset").map(|(i, _)| code[i]).collect();
        assert_eq!(at, [false, false, false, true], "{sql}");
        assert!(crate::text::code_mask("SELECT 'never closed subset").iter().all(|c| !c), "a text the tokenizer refuses holds no code");
    }

    /// The engine's own functions, as a session has them (open mode asks them what a later run answers differently).
    fn engine_functions() -> datafusion::prelude::SessionContext {
        crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()))
    }

    #[test]
    fn wanted_by_the_word() {
        assert!(wanted("SELECT * FROM t match_recognize (PATTERN (a))"));
        assert!(!wanted("SELECT final FROM t"));
    }

    #[test]
    fn final_and_running_wrap_their_call() {
        assert_eq!(
            text("SELECT * FROM t MATCH_RECOGNIZE (MEASURES FINAL last(a.x) AS y, RUNNING max(b) AS z PATTERN (a) DEFINE a AS true)"),
            "SELECT * FROM t MATCH_RECOGNIZE(MEASURES pondra_final(last(a.x)) AS y, pondra_running(max(b)) AS z PATTERN (a) DEFINE a AS true)"
        );
    }

    #[test]
    fn strings_and_comments_are_left_alone() {
        let sql = "SELECT * FROM t MATCH_RECOGNIZE (-- FINAL f(x)\n MEASURES 'RUNNING g(x)' AS s, FINAL f(x) AS y PATTERN (a) DEFINE a AS true)";
        assert_eq!(text(sql), "SELECT * FROM t MATCH_RECOGNIZE(MEASURES 'RUNNING g(x)' AS s, pondra_final(f(x)) AS y PATTERN (a) DEFINE a AS true)");
    }

    /// FINAL and RUNNING are a clause's, before a call: one outside the clause is left to the parse, and a symbol of its
    /// pattern or a measure's name stays a name.
    #[test]
    fn final_outside_a_clause_is_the_parses() {
        assert!(crate::parsed::read("SELECT FINAL f(x) FROM t MATCH_RECOGNIZE (PATTERN (a) DEFINE a AS true)").is_err());
        let sql = "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES FINAL last(b.x) AS final, x AS running PATTERN (final b (c)) WITHIN INTERVAL '1' HOUR DEFINE b AS true)";
        assert_eq!(
            text(sql),
            "SELECT * FROM t MATCH_RECOGNIZE(ORDER BY ts MEASURES pondra_final(last(b.x)) AS final, x AS running PATTERN (final b ( c )) DEFINE __mr_within AS INTERVAL '1' HOUR, b AS true)"
        );
    }

    #[test]
    fn the_ticker_clause_is_one_derived_table() {
        let sql = "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day \
                   MEASURES strt.day AS start_day ONE ROW PER MATCH AFTER MATCH SKIP TO LAST up \
                   PATTERN (strt down+ up+) DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price)) AS m";
        let Statement::Query(q) = Parser::parse_sql(&GenericDialect {}, &text(sql)).expect("a query").remove(0) else { panic!("a query") };
        let SetExpr::Select(mut s) = *q.body else { panic!("a select") };
        let clause = s.from.remove(0).relation;
        let TableFactor::Derived { subquery, .. } = layer(&clause, &HashMap::new(), false).expect("a layer") else { panic!("a derived table") };
        let text = subquery.to_string();
        assert!(text.contains("pondra_matches("));
        assert!(text.contains("GROUP BY symbol, __mr_match"));
    }

    /// The matcher reads sqlparser's text of the pattern, and a form sqlparser refuses (`spelled`) reads as the pattern
    /// its text was: the same pattern, symbols in the same order.
    #[test]
    fn the_pattern_is_read_as_sqlparser_reads_it() {
        for (written, as_text) in [
            ("a {- b -} c", "a ( {- b -} ) c"),
            ("a {- b c+ -}* d", "a ( ( {- b -} ) ( {- c -} )+ )* d"),
            ("{- (a | b) ^ -} c", "( ( ( {- a -} ) | ( {- b -} ) ) ^ ) c"),
            ("PERMUTE(a | b, c) d", "( ( a | b ) ( c ) | ( c ) ( a | b ) ) d"),
            ("PERMUTE(a, b) {- PERMUTE(c, d) -}", "PERMUTE(a, b) ( ( ( ( {- c -} ) ) ( ( {- d -} ) ) | ( ( {- d -} ) ) ( ( {- c -} ) ) ) )"),
            ("strt (down+ | up{2,3}?) $", "strt ( down+ | up{2,3}? ) $"),
        ] {
            let TableFactor::MatchRecognize { pattern, symbols, .. } = clause(&format!("SELECT * FROM t MATCH_RECOGNIZE (PATTERN ({written}) DEFINE b AS true)")) else { panic!("a clause") };
            let (text, within, rest) = clause_of(&pattern, &symbols).expect("a pattern");
            assert_eq!((text.as_str(), within, rest.len()), (as_text, None, 1), "{written}");
            assert_eq!(crate::matcher::read(&text).expect("read").1, crate::matcher::read(written).expect("read").1, "{written}: the symbols, in order");
            assert_eq!(crate::matcher::program(&text).expect("a program"), crate::matcher::program(written).expect("a program"), "{written}");
        }
    }

    /// An EMIT FINAL view is read without its last two words (`view_clauses.rs`), and this module's hook reads it then (a
    /// WITHIN, 12-09 CI); its clause stays the view's, whose matches are worked out as they end.
    #[test]
    fn an_emit_final_view_is_spelled_without_its_last_words() {
        let view = "CREATE MATERIALIZED VIEW v AS SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES FINAL last(b.x) AS y PATTERN (a b+) WITHIN INTERVAL '1' HOUR DEFINE b AS true) EMIT FINAL";
        assert!(crate::parsed::generic(view).is_err());
        assert!(text(view).contains("pondra_final(last(b.x)) AS y PATTERN (a b+) DEFINE __mr_within AS INTERVAL '1' HOUR, b AS true"), "{}", text(view));
        assert!(matches!(&crate::parsed::read(view).expect("read")[..], [Statement::CreateView(v)] if crate::view_clauses::emits_final(v)));
        assert!(matches!(crate::write::parse(view), Some(crate::write::Stmt::Ddl(_))));
    }

    #[test]
    fn within_is_carried_as_the_first_define() {
        let sql = "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (a b+ c) WITHIN INTERVAL '1' HOUR DEFINE b AS true)";
        assert!(text(sql).contains("PATTERN (a b+ c) DEFINE __mr_within AS INTERVAL '1' HOUR, b AS true)"), "{}", text(sql));
        let TableFactor::MatchRecognize { pattern, symbols, .. } = clause(sql) else { panic!("a clause") };
        let (text, within, rest) = clause_of(&pattern, &symbols).expect("a pattern");
        assert_eq!((text.as_str(), within.map(|w| w.to_string()).as_deref()), ("a b+ c", Some("INTERVAL '1' HOUR")));
        assert_eq!(rest.iter().map(|d| d.symbol.value.as_str()).collect::<Vec<_>>(), ["b"]);
    }

    #[test]
    fn within_needs_an_ascending_first_order_by() {
        let no_order = "SELECT * FROM t MATCH_RECOGNIZE (PATTERN (a) WITHIN INTERVAL '1' HOUR DEFINE a AS true) AS m";
        let Statement::Query(q) = Parser::parse_sql(&GenericDialect {}, &text(no_order)).expect("a query").remove(0) else { panic!("a query") };
        let SetExpr::Select(mut s) = *q.body else { panic!("a select") };
        let err = layer(&s.from.remove(0).relation, &HashMap::new(), false).expect_err("a refusal");
        assert_eq!(crate::codes::of(&err), "42601");
        let desc = "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts DESC PATTERN (a) WITHIN INTERVAL '1' HOUR DEFINE a AS true) AS m";
        let Statement::Query(q) = Parser::parse_sql(&GenericDialect {}, &text(desc)).expect("a query").remove(0) else { panic!("a query") };
        let SetExpr::Select(mut s) = *q.body else { panic!("a select") };
        let err = layer(&s.from.remove(0).relation, &HashMap::new(), false).expect_err("a refusal");
        assert_eq!(crate::codes::of(&err), "0A000");
    }

    #[test]
    fn a_measure_named_like_a_lake_column_is_refused() {
        let sql = "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day MEASURES LAST(up.price) AS price \
                   ALL ROWS PER MATCH PATTERN (strt up+) DEFINE up AS up.price > PREV(up.price)) AS m";
        let lake = HashMap::from([("ticker".to_string(), vec!["symbol".to_string(), "day".to_string(), "price".to_string()])]);
        let Statement::Query(q) = Parser::parse_sql(&GenericDialect {}, &text(sql)).expect("a query").remove(0) else { panic!("a query") };
        let SetExpr::Select(mut s) = *q.body else { panic!("a select") };
        let clause = s.from.remove(0).relation;
        let err = layer(&clause, &lake, false).expect_err("a refusal");
        assert_eq!(crate::codes::of(&err), "42701");
        // an input that isn't a lake table keeps DataFusion's own error
        assert!(layer(&clause, &HashMap::new(), false).is_ok());
    }

    #[test]
    fn the_all_rows_clause_is_one_derived_table() {
        let sql = "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day \
                   MEASURES MATCH_NUMBER() AS m, CLASSIFIER() AS c, FINAL count(*) AS fn, FIRST(price) AS f \
                   ALL ROWS PER MATCH PATTERN (strt down+ up+) \
                   DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price)) AS t";
        let Statement::Query(q) = Parser::parse_sql(&GenericDialect {}, &text(sql)).expect("a query").remove(0) else { panic!("a query") };
        let SetExpr::Select(mut s) = *q.body else { panic!("a select") };
        let clause = s.from.remove(0).relation;
        let TableFactor::Derived { subquery, .. } = layer(&clause, &HashMap::new(), false).expect("a layer") else { panic!("a derived table") };
        let text = subquery.to_string();
        assert!(text.contains("pondra_match("));
        assert!(text.contains("pondra_nav("));
        assert!(text.contains("PARTITION BY symbol, __mr_match ORDER BY __mr_seq ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"));
        assert!(text.contains("EXCLUDE ("));
    }

    #[test]
    fn unmatched_rows_cant_go_with_an_exclusion() {
        let sql = "SELECT * FROM t MATCH_RECOGNIZE (ALL ROWS PER MATCH WITH UNMATCHED ROWS PATTERN (a {- b -}) DEFINE b AS true) AS m";
        let Statement::Query(q) = Parser::parse_sql(&GenericDialect {}, &text(sql)).expect("a query").remove(0) else { panic!("a query") };
        let SetExpr::Select(mut s) = *q.body else { panic!("a select") };
        let clause = s.from.remove(0).relation;
        let err = layer(&clause, &HashMap::new(), false).expect_err("a refusal");
        assert_eq!(crate::codes::of(&err), "42601");
    }

    #[test]
    fn within_takes_one_interval_literal_only() {
        let expr = |e: &str| crate::expander::parse_expr(e).expect("an expression");
        assert_eq!(within_interval(&expr("INTERVAL '1' HOUR")).unwrap(), "INTERVAL '1' HOUR");
        for text in ["5", "(SELECT 1)", "x", "INTERVAL x HOUR"] {
            let err = within_interval(&expr(text)).expect_err("a refusal");
            assert_eq!(crate::codes::of(&err), "42601", "{text}");
        }
        let err = layered("SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (a) WITHIN 5 DEFINE a AS true)").expect_err("a refusal");
        assert!(err.to_string().contains("WITHIN takes an interval, as INTERVAL '1' HOUR"), "{err}");
    }

    /// The clause of `sql`'s one MATCH_RECOGNIZE, as `layer` gives it.
    fn layered(sql: &str) -> Result<TableFactor> {
        let Statement::Query(q) = Parser::parse_sql(&GenericDialect {}, &text(sql)).expect("a query").remove(0) else { panic!("a query") };
        let SetExpr::Select(mut s) = *q.body else { panic!("a select") };
        let clause = s.from.remove(0).relation;
        layer(&clause, &HashMap::new(), false)
    }

    /// The clause of `sql` as its derived table's SQL, and the spec its matcher call carries.
    fn derived(sql: &str) -> (String, serde_json::Value) {
        let TableFactor::Derived { subquery, .. } = layered(sql).expect("a layer") else { panic!("a derived table") };
        let sql = subquery.to_string();
        let spec = spec_in(&sql);
        (sql, spec)
    }

    /// The spec in a derived table's SQL: the JSON of its quoted literal (`''` is a quote).
    fn spec_in(sql: &str) -> serde_json::Value {
        let from = sql.find("'{").expect("a spec") + 1;
        let mut out = String::new();
        let mut chars = sql[from..].chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    chars.next();
                    out.push('\'');
                    continue;
                }
                break;
            }
            out.push(c);
        }
        serde_json::from_str(&out).expect("the spec reads as JSON")
    }

    /// The refusal of `sql`'s clause: its SQLSTATE and its words.
    fn refused_clause(sql: &str) -> (&'static str, String) {
        let err = layered(sql).expect_err("a refusal");
        (crate::codes::of(&err), err.to_string())
    }

    const TICK: &str = "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (a b+) DEFINE b AS ";

    /// The ticker's clause, whose DEFINEs read the row only: its derived table is what it was before the glue.
    #[test]
    fn the_ticker_clause_keeps_its_derived_text() {
        let sql = "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day \
                   MEASURES strt.day AS start_day ONE ROW PER MATCH AFTER MATCH SKIP TO LAST up \
                   PATTERN (strt down+ up+) DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price)) AS m";
        let (derived_sql, spec) = derived(sql);
        assert!(spec.get("defines").is_none());
        assert_eq!(derived_sql, TICKER_GOLDEN);
    }

    /// The ticker's clause in ALL ROWS PER MATCH: its derived table is what it was before open mode.
    #[test]
    fn the_ticker_all_rows_clause_keeps_its_derived_text() {
        let sql = "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day \
                   MEASURES strt.day AS start_day ALL ROWS PER MATCH AFTER MATCH SKIP TO LAST up \
                   PATTERN (strt down+ up+) DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price)) AS m";
        let (derived_sql, spec) = derived(sql);
        assert!(spec.get("defines").is_none());
        assert_eq!(derived_sql, TICKER_ALL_GOLDEN);
    }

    const TICKER_ALL_GOLDEN: &str = "SELECT symbol, day, __mr_q0 AS start_day, * EXCLUDE (symbol, day, __mr_m, __mr_match, __mr_symbol, __mr_seq, __mr_x, __mr_ms, __mr_o0, __mr_d0, __mr_d1, __mr_d2, __mr_q0) FROM (SELECT *, (pondra_nav(day, __mr_symbol = 'strt', 0, false, false) OVER (PARTITION BY symbol, __mr_match ORDER BY __mr_seq)) AS __mr_q0 FROM (SELECT *, __mr_m['match'] AS __mr_match, __mr_m['symbol'] AS __mr_symbol, __mr_m['seq'] AS __mr_seq, __mr_m['excluded'] AS __mr_x FROM (SELECT *, unnest(__mr_ms) AS __mr_m FROM (SELECT *, pondra_matches('{\"pattern\":\"strt down+ up+\",\"skip\":{\"to\":\"last\",\"symbol\":\"up\"},\"unmatched\":false,\"within\":false}', __mr_d0, __mr_d1, __mr_d2) OVER (PARTITION BY symbol ORDER BY __mr_o0) AS __mr_ms FROM (SELECT *, day AS __mr_o0, true AS __mr_d0, (price) < (lag(price, 1) OVER (PARTITION BY symbol ORDER BY day)) AS __mr_d1, (price) > (lag(price, 1) OVER (PARTITION BY symbol ORDER BY day)) AS __mr_d2 FROM ticker) AS __mr_c) AS __mr_mm) AS __mr_u WHERE __mr_m IS NOT NULL) AS __mr_r) AS __mr_a WHERE __mr_x IS NOT TRUE";

    const TICKER_GOLDEN: &str = "SELECT symbol, (last_value(day ORDER BY __mr_seq) FILTER (WHERE __mr_symbol = 'strt')) AS start_day FROM (SELECT *, __mr_m['match'] AS __mr_match, __mr_m['symbol'] AS __mr_symbol, __mr_m['seq'] AS __mr_seq, __mr_m['excluded'] AS __mr_x FROM (SELECT *, unnest(__mr_ms) AS __mr_m FROM (SELECT *, pondra_matches('{\"pattern\":\"strt down+ up+\",\"skip\":{\"to\":\"last\",\"symbol\":\"up\"},\"unmatched\":false,\"within\":false}', __mr_d0, __mr_d1, __mr_d2) OVER (PARTITION BY symbol ORDER BY __mr_o0) AS __mr_ms FROM (SELECT *, day AS __mr_o0, true AS __mr_d0, (price) < (lag(price, 1) OVER (PARTITION BY symbol ORDER BY day)) AS __mr_d1, (price) > (lag(price, 1) OVER (PARTITION BY symbol ORDER BY day)) AS __mr_d2 FROM ticker) AS __mr_c) AS __mr_mm) AS __mr_u WHERE __mr_m IS NOT NULL) AS __mr_r GROUP BY symbol, __mr_match";

    #[test]
    fn a_define_against_another_variable_is_glue() {
        let (sql, spec) = derived(&format!("{TICK}b.price < a.price) AS m"));
        assert!(sql.contains("true AS __mr_d0"), "{sql}");
        assert!(sql.contains("true AS __mr_d1"), "{sql}");
        assert!(sql.contains("(price) AS __mr_r0"), "{sql}");
        assert!(sql.contains("price AS __mr_v0"), "{sql}");
        assert!(sql.contains("__mr_d1, __mr_r0, __mr_v0)"), "{sql}");
        assert_eq!(
            spec["defines"],
            json!([{"symbol": 1, "glue": "(__mr_r0 < __mr_s0)", "slots": [{"index": 0, "kind": "nav", "var": 0, "first": false, "m": 0, "offset": 0, "value": 0}]}])
        );
        assert_eq!((spec["rows"].clone(), spec["values"].clone()), (json!(1), json!(1)));
    }

    #[test]
    fn a_count_over_the_match_is_an_aggregate_slot() {
        let (sql, spec) = derived(&format!("{TICK}count(*) > 2) AS m"));
        assert!(sql.contains("true AS __mr_d1"), "{sql}");
        assert_eq!(spec["defines"][0]["glue"], "(__mr_s0 > 2)");
        assert_eq!(spec["defines"][0]["slots"], json!([{"index": 0, "kind": "agg", "fun": "count", "var": null, "value": null}]));
        assert_eq!((spec["rows"].clone(), spec["values"].clone()), (json!(0), json!(0)));
    }

    #[test]
    fn prev_of_a_variable_is_prev_of_its_last_row() {
        let want = json!([{"index": 0, "kind": "nav", "var": 0, "first": false, "m": 0, "offset": -1, "value": 0}]);
        for define in ["b.price > PREV(LAST(a.price))", "b.price > PREV(a.price)"] {
            let (_, spec) = derived(&format!("{TICK}{define}) AS m"));
            assert_eq!(spec["defines"][0]["glue"], "(__mr_r0 > __mr_s0)", "{define}");
            assert_eq!(spec["defines"][0]["slots"], want, "{define}");
        }
        let (_, spec) = derived(&format!("{TICK}b.price > NEXT(FIRST(a.price, 1), 2)) AS m"));
        assert_eq!(spec["defines"][0]["slots"], json!([{"index": 0, "kind": "nav", "var": 0, "first": true, "m": 1, "offset": 2, "value": 0}]));
    }

    #[test]
    fn coalesce_of_a_variable_keeps_the_null_inside_the_glue() {
        let (sql, spec) = derived(&format!("{TICK}COALESCE(a.x, 0) < x) AS m"));
        assert_eq!(spec["defines"][0]["glue"], "(COALESCE(__mr_s0, 0) < __mr_r0)");
        assert!(sql.contains("(x) AS __mr_r0"), "{sql}");
        assert!(sql.contains("x AS __mr_v0"), "{sql}");
        assert_eq!(spec["defines"][0]["slots"][0]["value"], 0);
    }

    #[test]
    fn match_number_is_a_slot_with_no_value() {
        let (sql, spec) = derived(&format!("{TICK}MATCH_NUMBER() = 2) AS m"));
        assert_eq!(spec["defines"][0]["glue"], "(__mr_s0 = 2)");
        assert_eq!(spec["defines"][0]["slots"], json!([{"index": 0, "kind": "match_number"}]));
        assert!(!sql.contains("__mr_v0"), "{sql}");
    }

    #[test]
    fn classifier_is_the_symbol_as_a_literal_and_reads_no_match() {
        let (sql, spec) = derived(&format!("{TICK}CLASSIFIER() = 'b') AS m"));
        assert!(sql.contains("('b') = 'b' AS __mr_d1"), "{sql}");
        assert!(spec.get("defines").is_none(), "{spec}");
    }

    #[test]
    fn row_conjuncts_stay_in_the_column_and_the_rest_is_glue() {
        let (sql, spec) = derived(&format!("{TICK}b.price > 0 AND a.price < b.price) AS m"));
        assert!(sql.contains("((price) > 0) AS __mr_d1"), "{sql}");
        assert_eq!(spec["defines"][0]["glue"], "(__mr_s0 < __mr_r0)");
        assert_eq!((spec["rows"].clone(), spec["values"].clone()), (json!(1), json!(1)));
    }

    #[test]
    fn a_define_that_reads_no_match_keeps_its_text() {
        let (sql, spec) = derived(&format!("{TICK}b.price < PREV(b.price)) AS m"));
        assert!(sql.contains("lag(price, 1) OVER"), "{sql}");
        assert!(spec.get("defines").is_none());
        assert!(!sql.contains("__mr_r0"), "{sql}");
    }

    #[test]
    fn the_refusals_say_what_to_write() {
        let cases = [
            ("array_agg(a.price) > 1", "array_agg isn't supported in a DEFINE yet"),
            ("sum(a.price) FILTER (WHERE a.price > 0) > 1", "FILTER isn't supported in a DEFINE yet"),
            ("sum(DISTINCT a.price) > 1", "DISTINCT …) isn't supported in a DEFINE yet"),
            ("sum(a.price ORDER BY a.price) > 1", "ORDER BY isn't supported in a DEFINE yet"),
            ("LAST(CLASSIFIER()) = 'b'", "CLASSIFIER() inside a navigation isn't supported"),
            ("PREV(CLASSIFIER()) = 'b'", "CLASSIFIER() inside a navigation isn't supported"),
            ("NEXT(CLASSIFIER()) = 'b'", "CLASSIFIER() inside a navigation isn't supported"),
            ("FIRST(PREV(a.price)) > 1", "a navigation inside a navigation isn't supported"),
            ("PREV(PREV(a.price)) > 1", "a navigation inside a navigation isn't supported"),
            ("sum(FIRST(a.price)) > 1", "first inside sum isn't supported"),
            ("a.price IN (SELECT 1) ", "a subquery in MEASURES or DEFINE isn't supported yet"),
        ];
        for (define, words) in cases {
            let (code, msg) = refused_clause(&format!("{TICK}{define}) AS m"));
            assert_eq!(code, "0A000", "{define}: {msg}");
            assert!(msg.contains(words), "{define}: {msg}");
        }
        let (_, msg) = refused_clause(&format!("{TICK}array_agg(a.price) > 1) AS m"));
        assert!(msg.starts_with("MATCH_RECOGNIZE: DEFINE b: "), "{msg}");
        let (code, msg) = refused_clause(&format!("{TICK}FINAL last(a.price) > 1) AS m"));
        assert_eq!(code, "42601", "{msg}");
        assert!(msg.contains("FINAL is for MEASURES"), "{msg}");
    }

    /// What a view keeps (the tree's text) shows as the statement it was: it reads as the statement as written.
    #[test]
    fn shown_reads_back_what_the_hooks_wrote() {
        let ticker = "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day MEASURES strt.day AS start_day ONE ROW PER MATCH AFTER MATCH SKIP TO LAST up PATTERN (strt down+ up+) DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price)) AS m";
        let measures = "SELECT * FROM t MATCH_RECOGNIZE (MEASURES FINAL last(a.x) AS y, RUNNING max(b) AS z PATTERN (a b) DEFINE b AS true)";
        let within = "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (a b+ c) WITHIN INTERVAL '1' HOUR DEFINE b AS (b.x > 1), c AS true)";
        for sql in [ticker, measures, within] {
            let back = shown(&text(sql)).into_owned();
            assert!(!back.contains("__mr_") && !back.contains("pondra_"), "{back}");
            assert_eq!(crate::parsed::read(&back), crate::parsed::read(sql), "{back}");
        }
        assert!(shown(&text(within)).contains("PATTERN (a b+ c) WITHIN INTERVAL '1' HOUR DEFINE b AS (b.x > 1), c AS true)"));
        assert!(matches!(shown("SELECT 1"), Cow::Borrowed(_)));
    }

    /// A view an earlier build made keeps its pattern as a name of its text in hex (and its WITHIN's): it shows as written,
    /// and reads as the same view made now reads, so an upgrade needs nothing.
    #[test]
    fn names_an_earlier_build_wrote_show_and_read_as_written() {
        assert_eq!(crate::text::hex(b"a b+"), "6120622b");
        assert_eq!(unhex("6120622b").as_deref(), Some("a b+"));
        let stored = "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (\"__mr_pattern_6120622b\") DEFINE b AS true) AS m";
        assert_eq!(shown(stored).as_ref(), "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (a b+) DEFINE b AS true) AS m");
        assert_eq!(layered(stored).expect("read").to_string(), layered(&shown(stored)).expect("read").to_string());
        // (a form sqlparser refuses, and a WITHIN: the name of `a {- b c+ -} d` and of INTERVAL '1' HOUR)
        let (p, w) = (crate::text::hex(b"a {- b c+ -} d"), crate::text::hex(b"INTERVAL '1' HOUR"));
        let stored = format!("SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (\"__mr_pattern_{p}__within_{w}\") DEFINE b AS true) AS m");
        assert_eq!(shown(&stored).as_ref(), "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (a {- b c+ -} d) WITHIN INTERVAL '1' HOUR DEFINE b AS true) AS m");
        assert_eq!(layered(&stored).expect("read").to_string(), layered(&shown(&stored)).expect("read").to_string());
        let err = layered("SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (\"__mr_pattern_zz\") DEFINE b AS true) AS m").expect_err("a refusal");
        assert_eq!(crate::codes::of(&err), "0A000");
    }

    #[test]
    fn subset_is_refused_by_name() {
        let subset = refused("SELECT * FROM t MATCH_RECOGNIZE (PATTERN (a b c) SUBSET u = (b, c) DEFINE b AS true) AS m").expect_err("a refusal");
        assert_eq!(crate::codes::of(&subset), "0A000");
        assert!(subset.to_string().contains("write a measure per symbol, as LAST(b.price) and LAST(c.price)"), "{subset}");
        assert!(refused("SELECT * FROM t MATCH_RECOGNIZE (PATTERN (a) DEFINE a AS subset = 1) AS m").is_ok());
        assert!(refused("SELECT subset FROM t").is_ok());
    }

    /// A subquery before a MATCH_RECOGNIZE, its input aliased `t` and the clause aliased `m`.
    const SUBQUERY: &str = "SELECT * FROM (SELECT * FROM ticks WHERE venue = 'x') t MATCH_RECOGNIZE (PARTITION BY sym ORDER BY ts \
                            MEASURES FIRST(a.ts) AS s, LAST(b.ts) AS e ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS b.price > PREV(b.price)) m";

    /// `SUBQUERY` read as the front reads it: the subquery a CTE (the hook `hoist`).
    fn hoisted(sql: &str) -> Result<Vec<Statement>, datafusion::sql::sqlparser::parser::ParserError> { crate::parsed::read(sql) }

    /// The hook's tree is the one generic reads of the text the old text pass wrote; a subquery in the subquery is read
    /// when the statement is read again, and an EMIT FINAL view's stays as written.
    #[test]
    fn a_subquery_before_match_recognize_is_a_cte_in_a_derived_table() {
        let wrote = "SELECT * FROM (WITH __mr_input AS (SELECT * FROM ticks WHERE venue = 'x') SELECT * FROM __mr_input t MATCH_RECOGNIZE (PARTITION BY sym ORDER BY ts \
                     MEASURES FIRST(a.ts) AS s, LAST(b.ts) AS e ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS b.price > PREV(b.price))) m";
        assert_eq!(hoisted(SUBQUERY), Parser::parse_sql(&GenericDialect {}, wrote));
        let nested = "SELECT * FROM (SELECT * FROM (SELECT 1 AS k) MATCH_RECOGNIZE (ORDER BY k PATTERN (a) DEFINE a AS true) AS i) AS x MATCH_RECOGNIZE (ORDER BY k PATTERN (b) DEFINE b AS true) AS m";
        let wrote = "SELECT * FROM (WITH __mr_input AS (SELECT * FROM (WITH __mr_input AS (SELECT 1 AS k) SELECT * FROM __mr_input MATCH_RECOGNIZE (ORDER BY k PATTERN (a) DEFINE a AS true)) AS i) \
                     SELECT * FROM __mr_input AS x MATCH_RECOGNIZE (ORDER BY k PATTERN (b) DEFINE b AS true)) AS m";
        assert_eq!(crate::parsed::read(nested), Parser::parse_sql(&GenericDialect {}, wrote));
        let emit = "CREATE MATERIALIZED VIEW v AS SELECT * FROM (SELECT * FROM t) MATCH_RECOGNIZE (ORDER BY ts PATTERN (a) DEFINE a AS true) EMIT FINAL";
        assert!(!crate::dialect::parse(emit).1.contains(&"pattern.hoist"));
    }

    #[test]
    fn the_hoisted_input_is_a_cte_not_a_lake_table() {
        let stmts = hoisted(SUBQUERY).expect("a query");
        let mut scan = Scan::default();
        for s in &stmts {
            let _ = crate::walk::visit(s, &mut scan);
        }
        assert!(scan.found);
        assert!(scan.ctes.contains("__mr_input"));
        assert!(scan.inputs.difference(&scan.ctes).next().is_none(), "{:?}", scan.inputs);
    }

    #[test]
    fn the_hoisted_clause_rewrites_over_its_cte() {
        let rewritten_sql = rewritten(SUBQUERY).expect("a rewrite");
        assert!(rewritten_sql.contains("__mr_input"), "{rewritten_sql}");
        assert!(!rewritten_sql.contains("MATCH_RECOGNIZE"), "{rewritten_sql}");
    }

    #[test]
    fn a_subquery_before_match_recognize_reads_back_as_written() {
        let subquery_within = "SELECT * FROM (SELECT * FROM ticks WHERE venue = 'x') t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts \
                               PATTERN (a b+ c) WITHIN INTERVAL '1' HOUR DEFINE b AS true) m";
        let nested = "SELECT * FROM (SELECT * FROM ticks MATCH_RECOGNIZE (PARTITION BY sym ORDER BY ts MEASURES FIRST(a.ts) AS s \
                      ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS b.price > PREV(b.price)) m2) t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts \
                      MEASURES FIRST(a.s) AS f ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS true) m";
        let cases = [
            SUBQUERY,
            "SELECT * FROM (SELECT * FROM ticks WHERE venue = 'x') AS t MATCH_RECOGNIZE (PARTITION BY sym ORDER BY ts MEASURES FIRST(a.ts) AS s ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS b.price > PREV(b.price)) AS m",
            "SELECT * FROM (SELECT * FROM ticks WHERE venue = 'x') MATCH_RECOGNIZE (PARTITION BY sym ORDER BY ts MEASURES FIRST(a.ts) AS s ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS b.price > PREV(b.price)) m",
            "SELECT * FROM (SELECT * FROM ticks WHERE venue = 'x') t MATCH_RECOGNIZE (PARTITION BY sym ORDER BY ts MEASURES FIRST(a.ts) AS s ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS b.price > PREV(b.price))",
            nested,
            subquery_within,
        ];
        for sql in cases {
            let back = shown(&text(sql)).into_owned();
            assert!(!back.contains("__mr_"), "{back}");
            assert_eq!(crate::parsed::read(&back), crate::parsed::read(sql), "{back}");
        }
    }

    #[test]
    fn a_subquery_as_sqlparser_stores_it_reads_back_as_written() {
        let stored = hoisted(SUBQUERY).expect("a query")[0].to_string();
        let back = shown(&stored);
        assert!(back.contains("(SELECT * FROM ticks WHERE venue = 'x') t MATCH_RECOGNIZE(PARTITION BY sym"), "{back}");
        assert!(back.contains("PATTERN (a b+) DEFINE b AS b.price > PREV(b.price)"), "{back}");
        assert!(!back.contains("__mr_"), "{back}");
    }

    #[test]
    fn a_join_or_a_table_before_match_recognize_is_not_hoisted() {
        let join = "SELECT * FROM (a JOIN b ON a.k = b.k) MATCH_RECOGNIZE (PARTITION BY k ORDER BY ts PATTERN (a b+) DEFINE b AS true) m";
        assert!(!crate::dialect::parse(join).1.contains(&"pattern.hoist"));
        assert!(crate::parsed::read(join).is_err());
        let table = "SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (a b+) DEFINE b AS true) m";
        assert_eq!(crate::parsed::read(table), Parser::parse_sql(&GenericDialect {}, table));
        assert!(matches!(shown(&text(table)), Cow::Borrowed(_)));
    }

    /// (`view_clauses` refuses it before, in its own words: here it is never read as the subquery alone.)
    #[test]
    fn an_emit_final_view_over_a_subquery_is_refused() {
        let err = open(SUBQUERY, &HashMap::new(), &engine_functions()).expect_err("a refusal");
        assert_eq!(crate::codes::of(&err), "42601");
        assert!(err.to_string().contains("one query ends before MATCH_RECOGNIZE"), "{err}");
    }

    #[test]
    fn a_materialized_view_over_a_subquery_is_refused_by_name_and_a_plain_one_is_not() {
        let err = refused(&format!("CREATE MATERIALIZED VIEW v AS {SUBQUERY}")).expect_err("a refusal");
        assert_eq!(crate::codes::of(&err), "0A000");
        assert!(err.to_string().contains("a materialized view over a MATCH_RECOGNIZE of a subquery"), "{err}");
        assert!(refused(&format!("create or replace materialized view v as {SUBQUERY}")).is_err());
        assert!(refused(&format!("CREATE VIEW v AS {SUBQUERY}")).is_ok());
        assert!(refused(SUBQUERY).is_ok());
        assert!(refused("CREATE MATERIALIZED VIEW v AS SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (a b+) DEFINE b AS true) m").is_ok());
        assert!(refused(&format!("CREATE MATERIALIZED VIEW v AS {SUBQUERY} EMIT FINAL")).is_ok(), "write refuses it, in its own words");
        for sql in [format!("CREATE MATERIALIZED VIEW v AS {SUBQUERY} EMIT FINAL"), format!("CREATE MATERIALIZED VIEW v AS {} EMIT FINAL", SUBQUERY.replacen(") t MATCH_RECOGNIZE", ") MATCH_RECOGNIZE", 1))] {
            let Some(crate::write::Stmt::Refused("0A000", e)) = crate::write::parse(&sql) else { panic!("{sql}: refused") };
            assert!(e.contains("the view reads a lake table by its name") && e.contains("FROM t MATCH_RECOGNIZE"), "{sql}: {e}");
        }
        // (wherever `hoist` reads one, a `)` right before the clause or a comment after it, so does the refusal: one detector)
        for sql in [
            "CREATE MATERIALIZED VIEW v AS SELECT * FROM (SELECT * FROM t)MATCH_RECOGNIZE (ORDER BY ts PATTERN (a) DEFINE a AS true)",
            "CREATE MATERIALIZED VIEW v AS SELECT * FROM (SELECT * FROM t) /* x */ AS -- y\n m MATCH_RECOGNIZE (ORDER BY ts PATTERN (a) DEFINE a AS true)",
        ] {
            assert!(crate::dialect::parse(sql).1.contains(&"pattern.hoist"), "{sql}");
            assert!(refused(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn a_materialized_view_over_a_cte_is_refused_by_name_and_one_over_a_table_is_not() {
        let clause = "MATCH_RECOGNIZE (PARTITION BY s ORDER BY ts PATTERN (a b+) DEFINE b AS true) m";
        for sql in [
            format!("CREATE MATERIALIZED VIEW v AS WITH t AS (SELECT * FROM ticks WHERE venue = 'x') SELECT * FROM t {clause}"),
            format!("CREATE MATERIALIZED VIEW v AS WITH a AS (SELECT 1), t (s, ts) AS MATERIALIZED (SELECT s, ts FROM ticks) SELECT * FROM t AS x {clause}"),
        ] {
            let err = refused(&sql).expect_err("a refusal");
            assert_eq!(crate::codes::of(&err), "0A000");
            assert!(err.to_string().contains("a materialized view over a MATCH_RECOGNIZE of a CTE"), "{err}");
        }
        // (a CTE the pattern doesn't read, a query, a plain view and EMIT FINAL are not this refusal's)
        let other = format!("CREATE MATERIALIZED VIEW v AS WITH k AS (SELECT 1 AS n) SELECT * FROM ticks {clause}");
        assert!(refused(&other).is_ok());
        let cte = format!("WITH t AS (SELECT * FROM ticks) SELECT * FROM t {clause}");
        assert!(refused(&cte).is_ok());
        assert!(refused(&format!("CREATE VIEW v AS {cte}")).is_ok());
        assert!(refused(&format!("CREATE MATERIALIZED VIEW v AS {cte} EMIT FINAL")).is_ok());
        assert!(refused(&format!("CREATE MATERIALIZED VIEW v AS SELECT 'WITH t AS (' AS w FROM ticks {clause}")).is_ok());
    }

    #[test]
    fn an_emit_final_view_over_a_subquery_is_not_hoisted_so_write_refuses_it() {
        let view = format!("CREATE MATERIALIZED VIEW v AS {} EMIT FINAL", SUBQUERY);
        assert!(!crate::dialect::parse(&view).1.contains(&"pattern.hoist"), "{view}");
    }

    /// A lake with one table of these columns.
    fn lake_of(table: &str, cols: &[&str]) -> HashMap<String, Vec<String>> {
        HashMap::from([(table.to_string(), cols.iter().map(|c| c.to_string()).collect())])
    }

    #[test]
    fn open_mode_of_the_ticker_is_one_list_call_with_its_marker() {
        let sql = "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day \
                   MEASURES strt.day AS start_day ONE ROW PER MATCH AFTER MATCH SKIP TO LAST up \
                   PATTERN (strt down+ up+) DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price))";
        let o = open(sql, &lake_of("ticker", &["symbol", "day", "price"]), &engine_functions()).expect("an open view");
        assert!(o.inner.starts_with("SELECT * FROM (SELECT "), "{}", o.inner);
        assert!(o.inner.ends_with(") AS __mr_open"), "{}", o.inner);
        assert!(o.inner.contains("pondra_open("), "{}", o.inner);
        assert!(o.inner.contains("__mr_d2, __mr_ok, __mr_om, __mr_w) OVER"), "{}", o.inner);
        assert_eq!(spec_in(&o.inner)["look"], json!(1));
        assert!(o.inner.contains("AS __mr_resume"), "{}", o.inner);
        assert!(o.outer.is_none());
        assert_eq!(o.table, "ticker");
        assert_eq!(o.time, "day");
        assert_eq!(o.part, vec!["symbol".to_string()]);
        assert_eq!((o.look, o.within), (1, false));
    }

    #[test]
    fn a_where_reads_the_matches_and_both_texts_parse() {
        let sql = "SELECT symbol, bottom FROM ticks MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY ts \
                   MEASURES LAST(down.price) AS bottom ONE ROW PER MATCH PATTERN (strt down+ up+) \
                   DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price)) AS m WHERE bottom < 10";
        let o = open(sql, &lake_of("ticks", &["symbol", "ts", "price"]), &engine_functions()).expect("an open view");
        let outer = o.outer.expect("a view that reads the matches");
        assert_eq!(outer, "SELECT symbol, bottom FROM __matches AS m WHERE bottom < 10");
        crate::expander::parse_query(&o.inner).expect("the inner text parses");
        crate::expander::parse_query(&outer).expect("the outer text parses");
    }

    #[test]
    fn look_is_the_most_a_prev_reaches_back() {
        let lake = lake_of("ticks", &["symbol", "ts", "price"]);
        let none = "SELECT * FROM ticks MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY ts MEASURES LAST(b.price) AS p \
                    ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS b.price > a.price)";
        assert_eq!(open(none, &lake, &engine_functions()).expect("an open view").look, 0);
        let three = "SELECT * FROM ticks MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY ts MEASURES PREV(price, 3) AS p \
                     ONE ROW PER MATCH PATTERN (a b+) DEFINE b AS b.price > a.price)";
        assert_eq!(open(three, &lake, &engine_functions()).expect("an open view").look, 3);
    }

    #[test]
    fn open_refusals_say_what_to_write() {
        const CLAUSE: &str = "MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY ts MEASURES LAST(down.price) AS bottom ONE ROW PER MATCH \
                              PATTERN (strt down+ up+) DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price))";
        let lake = lake_of("ticks", &["symbol", "ts", "price"]);
        let cases: Vec<(String, &str)> = vec![
            (format!("SELECT symbol, count(*) AS n FROM ticks {CLAUSE} AS m"), "has an aggregate around the pattern, which is kept once per match"),
            (format!("SELECT symbol, row_number() OVER () AS r FROM ticks {CLAUSE} AS m"), "has a window around the pattern"),
            (format!("SELECT symbol FROM ticks {CLAUSE} AS m GROUP BY symbol"), "has a GROUP BY around the pattern"),
            (format!("SELECT DISTINCT symbol FROM ticks {CLAUSE} AS m"), "has DISTINCT around the pattern"),
            (format!("SELECT * FROM ticks {CLAUSE} AS m ORDER BY symbol"), "has an ORDER BY around the pattern"),
            (format!("SELECT * FROM ticks {CLAUSE} AS m LIMIT 5"), "has a LIMIT around the pattern"),
            (format!("SELECT * FROM ticks {CLAUSE} AS m, other"), "has a join around the pattern"),
            (CLAUSE.replace("ORDER BY ts", "ORDER BY ts DESC"), "orders by its time alone, ascending: make it a plain view, which orders by more"),
            (CLAUSE.replace("ORDER BY ts", "ORDER BY ts, symbol"), "orders by its time alone, ascending: make it a plain view, which orders by more"),
            (CLAUSE.replace("ORDER BY ts", "ORDER BY ts NULLS FIRST"), "orders by its time alone, ascending: make it a plain view, which orders by more"),
            (CLAUSE.replace("ORDER BY ts ", ""), "has no ORDER BY"),
            (CLAUSE.replace("ORDER BY ts", "ORDER BY nope"), "orders by nope, which isn't a column of ticks"),
            (CLAUSE.replace("PATTERN (strt down+ up+)", "PATTERN (strt down+ up+ $)"), "can't have $ or ^ in its pattern"),
            (CLAUSE.replace("PATTERN (strt down+ up+)", "PATTERN (^ strt down+ up+)"), "can't have $ or ^ in its pattern"),
            (CLAUSE.replace("PREV(down.price)", "NEXT(down.price)"), "can't have NEXT: it reads a row that may not have come yet"),
            (CLAUSE.replace("ONE ROW PER MATCH", "ALL ROWS PER MATCH WITH UNMATCHED ROWS"), "can't take WITH UNMATCHED ROWS"),
            (CLAUSE.replace("down.price < PREV(down.price)", "random() < 0.5"), "has random() in a DEFINE: it is matched again in later runs"),
            (CLAUSE.replace("LAST(down.price) AS bottom", "now() AS bottom"), "has now() in a measure: it is matched again in later runs"),
            (format!("SELECT * FROM ticks {CLAUSE} AS m WHERE random() < 0.5"), "has random() in a WHERE: it is matched again in later runs"),
        ];
        for (sql, words) in cases {
            let sql = if sql.starts_with("SELECT") { sql } else { format!("SELECT * FROM ticks {sql} AS m") };
            let err = open(&sql, &lake, &engine_functions()).expect_err("a refusal");
            assert_eq!(crate::codes::of(&err), "0A000", "{sql}: {err}");
            assert!(err.to_string().contains(words), "{sql}: {err}");
        }
        let err = open(&format!("SELECT * FROM ticks {CLAUSE} AS m"), &HashMap::new(), &engine_functions()).expect_err("a refusal");
        assert_eq!(crate::codes::of(&err), "0A000");
        assert_eq!(
            err.to_string(),
            "an EMIT FINAL view of MATCH_RECOGNIZE reads a table directly: make it a plain view"
        );
    }

    #[tokio::test]
    async fn a_measure_named_like_a_column_of_a_subquery_or_a_cte_is_refused() -> Result<()> {
        use datafusion::execution::runtime_env::RuntimeEnv;
        use datafusion::prelude::SessionConfig;
        use std::sync::Arc;
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let clause = "MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day MEASURES LAST(up.day) AS price ALL ROWS PER MATCH PATTERN (strt up+) DEFINE up AS up.price > PREV(up.price)) AS m";
        // sqlparser takes a MATCH_RECOGNIZE only on a named table, so a subquery reaches the rewrite as a view's query: a view
        // here is that input, and not a lake table
        ctx.sql("CREATE VIEW sub AS SELECT symbol, day, price FROM (VALUES ('a', 1, 10.0), ('a', 2, 11.0)) AS v(symbol, day, price)")
            .await?
            .collect()
            .await?;
        let cte = format!("WITH t(symbol, day, price) AS (VALUES ('a', 1, 10.0), ('a', 2, 11.0)) SELECT * FROM t {clause}");
        let sub = format!("SELECT * FROM sub {clause}");
        for sql in [cte, sub] {
            let err = crate::engine::planned(&ctx, &rewritten(&sql)?).await.expect_err("a refusal");
            assert_eq!(crate::codes::of(&err), "42701", "{err}");
            assert_eq!(
                err.to_string(),
                "MATCH_RECOGNIZE: the measure price has the name of a column of its input; ALL ROWS PER MATCH gives both, so name the measure otherwise"
            );
        }
        Ok(())
    }

    /// A quoted literal in a MEASURES of MATCH_RECOGNIZE is the value it was written as, after the rewrite prints it: `'a''''b'`
    /// answers `a''b`.
    #[tokio::test]
    async fn a_quoted_literal_in_a_match_recognize_measure_answers_as_written() -> Result<()> {
        use datafusion::execution::runtime_env::RuntimeEnv;
        use datafusion::prelude::SessionConfig;
        use std::sync::Arc;
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let sql = "WITH t(symbol, day, price) AS (VALUES ('a', 1, 10.0), ('a', 2, 11.0)) SELECT x FROM t MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day MEASURES 'a''''b' AS x ONE ROW PER MATCH PATTERN (up) DEFINE up AS up.price > 0) AS m";
        let out = rewritten(sql)?;
        let batches = ctx.sql(&out).await?.collect().await?;
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string();
        assert!(text.contains("a''b"), "{sql}\n  became {out}\n{text}");
        Ok(())
    }

    /// A MATCH_RECOGNIZE's parts are printed into the derived tables its rewrite writes: a string in its PARTITION BY's
    /// source, its MEASURES and its DEFINE keeps its value when the print is read again, a quote and a backslash in it too
    /// (L6 on #1825).
    #[test]
    fn a_match_recognizes_strings_keep_their_values() {
        let odd = "'x\\'' OR true --'";
        let sql = format!(
            "SELECT * FROM (SELECT * FROM ticks WHERE venue = {odd}) t MATCH_RECOGNIZE (PARTITION BY sym ORDER BY ts \
             MEASURES FIRST(a.ts) AS s, 'a''b' AS w ONE ROW PER MATCH PATTERN (a b+) DEFINE a AS a.tag = {odd}, b AS b.price > PREV(b.price)) m"
        );
        let out = rewritten(&sql).expect("a rewrite");
        let want = crate::sys::strings_read(&sql);
        assert_eq!(want.len(), 3, "the premise: three strings, {want:?}");
        let got = crate::sys::strings_read(&out);
        for w in &want {
            assert!(got.contains(w), "{w:?} kept in {out}\n  read as {got:?}");
        }
    }

    /// `sql`'s unoptimized plan as a view's query is planned (`rewritten` first), over an empty `ticker` (symbol, day, price),
    /// with the pattern functions registered, as `rerun`'s tests plan it.
    #[cfg(feature = "lake")]
    async fn planned(sql: &str) -> anyhow::Result<datafusion::logical_expr::LogicalPlan> {
        use datafusion::arrow::array::RecordBatch;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::prelude::SessionContext;
        use std::sync::Arc;
        let ctx = SessionContext::new();
        crate::matcher::register(&ctx);
        let ticker = Arc::new(Schema::new(vec![Field::new("symbol", DataType::Utf8, true), Field::new("day", DataType::Int64, true), Field::new("price", DataType::Int64, true)]));
        let table = datafusion::datasource::MemTable::try_new(ticker.clone(), vec![vec![RecordBatch::new_empty(ticker)]])?;
        ctx.register_table("ticker", Arc::new(table))?;
        Ok(ctx.sql(&rewritten(sql)?).await?.into_unoptimized_plan())
    }

    #[cfg(feature = "lake")]
    #[tokio::test]
    async fn keys_of_a_match_recognize_are_its_partition() {
        for rows in ["ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW", "ONE ROW PER MATCH AFTER MATCH SKIP TO NEXT ROW", "ALL ROWS PER MATCH AFTER MATCH SKIP PAST LAST ROW", "ALL ROWS PER MATCH AFTER MATCH SKIP TO NEXT ROW"] {
            let sql = format!("SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY day MEASURES strt.day AS start_day {rows} PATTERN (strt down+ up+) DEFINE down AS down.price < PREV(down.price), up AS up.price > PREV(up.price)) AS m");
            assert_eq!(crate::rerun::keys(&planned(&sql).await.unwrap()).unwrap(), ["symbol"], "{rows}");
        }
    }
}
