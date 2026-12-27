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
    let is = |i: usize, words: &[Keyword]| words.iter().any(|&w| r.is(i, w));
    let mut edits = Vec::new();
    let mut levels: Vec<Vec<Waiting>> = vec![vec![]]; // (one a bracket that is open, the statement's own at the bottom)
    for i in 0..r.len() {
        match r.token(i) {
            Token::LParen | Token::LBracket | Token::LBrace => levels.push(vec![]),
            Token::RParen | Token::RBracket | Token::RBrace if levels.len() > 1 => {
                levels.pop();
            }
            _ => {}
        }
        let waiting = levels.last_mut()?;
        if is(i, &[Keyword::JOIN]) {
            if let Some(w) = waiting.last_mut() {
                w.joined = true;
            }
            // (a CROSS and a NATURAL join take no condition)
            let kind = (0..i).rev().find(|&k| !is(k, &[Keyword::INNER, Keyword::LEFT, Keyword::RIGHT, Keyword::FULL, Keyword::OUTER]));
            if !kind.is_some_and(|k| is(k, &[Keyword::CROSS, Keyword::NATURAL])) {
                waiting.push(Waiting { side: i + 1, joined: false });
            }
        } else if is(i, &[Keyword::ON, Keyword::USING]) {
            if let Some(Waiting { side, .. }) = waiting.pop().filter(|w| w.joined) {
                edits.extend([(side, "("), (i, ")")].map(|(at, bracket)| r.splice(at, at, vec![Piece::Text(bracket.into())])));
            }
        } else if *r.token(i) == Token::Comma || is(i, &[Keyword::SELECT, Keyword::WHERE, Keyword::UNION, Keyword::EXCEPT, Keyword::INTERSECT]) {
            waiting.clear(); // (the FROM's item ends there)
        }
    }
    spliced(d, p, edits)
}
