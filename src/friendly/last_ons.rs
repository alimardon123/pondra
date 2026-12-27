//! `a JOIN b JOIN c ON b.id = c.id ON a.id = b.id`: a join whose condition comes after another join's is read with that one as its
//! right side, `a JOIN (b JOIN c ON b.id = c.id) ON a.id = b.id`, as Postgres and DuckDB read it (tools write chains so). Generic
//! reads the brackets alone, so they are written; an outer join's NULLs go by them.
use super::*;
use crate::passes::{Hook, Parse, Pass, Run};

/// The front's parse pass (`passes::Hook::Statement`).
pub(super) fn pass() -> Pass {
    Pass {
        name: "friendly.last_ons",
        order: 11,
        words: vec!["join"],
        marks: vec![],
        literals: false,
        run: Run::Parse(Parse { claims: "join … on … on", reads: &["SELECT * FROM a JOIN b JOIN c ON b.x = c.x ON a.x = b.x", "SELECT * FROM a LEFT JOIN b CROSS JOIN c USING (x)"], hook: Hook::Statement(read) }),
    }
}

/// A join that waits for its condition: where its right side begins, and whether that side is a join by now.
struct Waiting {
    side: usize,
    joined: bool,
}

/// The statement with each such side in brackets; None where it has none.
fn read(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    let mut edits = Vec::new();
    conditions(r.len(), |i| r.token(i), |w, on| {
        if w.joined {
            edits.extend([(w.side, "("), (on, ")")].map(|(at, bracket)| r.splice(at, at, vec![Piece::Text(bracket.into())])));
        }
    });
    spliced(d, p, edits)
}

/// Whether `sql` may hold a join that says no condition, or one of ClickHouse's kinds (`a ANY JOIN b`): `meant`'s look, whose pass
/// refuses them.
pub(crate) fn unsaid(sql: &str) -> bool {
    static JOIN: crate::text::Look = crate::text::Look::new(&["join"], || crate::text::look(r"(?i)\bjoin\b"));
    JOIN.is_match(sql) && crate::text::tokens(sql).is_none_or(|t| {
        let t = t.solid_refs();
        conditions(t.len(), |i| t[i], |_, _| {})
    })
}

/// Tells `said` of each ON and USING among `n` tokens, with the join it is the condition of. Whether a join is left without one (or
/// is `ANY JOIN`).
fn conditions<'t>(n: usize, token: impl Fn(usize) -> &'t Token, mut said: impl FnMut(Waiting, usize)) -> bool {
    let is = |i: usize, words: &[Keyword]| matches!(token(i), Token::Word(w) if words.contains(&w.keyword));
    let mut left = false;
    let mut levels: Vec<Vec<Waiting>> = vec![vec![]]; // (one a bracket that is open, the statement's own at the bottom)
    for i in 0..n {
        match token(i) {
            Token::LParen | Token::LBracket | Token::LBrace => levels.push(vec![]),
            Token::RParen | Token::RBracket | Token::RBrace if levels.len() > 1 => left |= levels.pop().is_some_and(|w| !w.is_empty()),
            _ => {}
        }
        let waiting = levels.last_mut().expect("the statement's own");
        if is(i, &[Keyword::JOIN]) {
            if let Some(w) = waiting.last_mut() {
                w.joined = true;
            }
            let kind = (0..i).rev().find(|&k| !is(k, &[Keyword::INNER, Keyword::LEFT, Keyword::RIGHT, Keyword::FULL, Keyword::OUTER]));
            left |= kind.is_some_and(|k| is(k, &[Keyword::ANY, Keyword::ALL]));
            // (a CROSS and a NATURAL join take no condition)
            if !kind.is_some_and(|k| is(k, &[Keyword::CROSS, Keyword::NATURAL])) {
                waiting.push(Waiting { side: i + 1, joined: false });
            }
        } else if is(i, &[Keyword::ON, Keyword::USING]) {
            if let Some(w) = waiting.pop() {
                said(w, i);
            }
        } else if *token(i) == Token::Comma || is(i, &[Keyword::SELECT, Keyword::WHERE, Keyword::UNION, Keyword::EXCEPT, Keyword::INTERSECT]) {
            left |= !waiting.is_empty();
            waiting.clear(); // (the FROM's item ends there)
        }
    }
    left || levels.iter().any(|w| !w.is_empty())
}
