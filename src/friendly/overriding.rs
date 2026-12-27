//! `INSERT INTO t (id, v) OVERRIDING SYSTEM VALUE VALUES (7, 'x')`: Postgres's words by which a row gives a GENERATED ALWAYS
//! identity its value, as pg_dump's `--inserts` and many frameworks' seeds write them. The parser has no place for them, so
//! the statement carries them as a hint beside its INSERT (`rules::keys::OVERRIDING`), which every print of it keeps. Every INSERT
//! the statement has says them so: one behind a WITH, and one in a WITH.
use super::*;
use crate::passes::{Hook, Parse, Pass, Run};
use crate::rules::keys::OVERRIDING;

/// The front's parse pass (`passes::Hook::Statement`).
pub(super) fn pass() -> Pass {
    Pass {
        name: "friendly.overriding",
        order: 12,
        words: vec!["overriding"],
        marks: vec![],
        literals: true,
        run: Run::Parse(Parse {
            claims: "overriding",
            reads: &["INSERT INTO t OVERRIDING SYSTEM VALUE VALUES (1, 'x')", "INSERT INTO s.t (id, v) OVERRIDING SYSTEM VALUE SELECT id, v FROM u ON CONFLICT DO NOTHING", "WITH q AS (SELECT 1 AS id), i AS (INSERT INTO u (id) OVERRIDING SYSTEM VALUE SELECT id FROM q RETURNING id) INSERT INTO t (id) OVERRIDING SYSTEM VALUE SELECT id FROM i"],
            hook: Hook::Statement(read),
        }),
    }
}

/// The statement with each INSERT's words as the hint that says them; None where none has them.
fn read(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    let mut edits = vec![];
    for at in (0..r.len()).filter(|&i| r.named(i, "overriding") && r.is(i + 2, Keyword::VALUE)) {
        let Some(insert) = insert_of(&r, at) else { continue };
        if r.named(at + 1, "user") {
            let said = "OVERRIDING USER VALUE leaves out what the rows give an identity: leave its column out of the INSERT, or give it DEFAULT";
            return Some(Err(ParserError::ParserError(format!("{said}{}", r.ends_at(at + 2)))));
        }
        if r.named(at + 1, "system") {
            edits.extend([r.splice(insert + 1, insert + 1, vec![Piece::Text(format!("/*+{OVERRIDING}*/"))]), r.splice(at, at + 3, vec![])]);
        }
    }
    spliced(d, p, edits)
}

/// The INSERT whose table, and its columns, the words at `at` stand behind. (Not a MERGE's, which has no place for the hint.)
fn insert_of(r: &Rest, at: usize) -> Option<usize> {
    let mut i = at;
    loop {
        i = i.checked_sub(1)?;
        match r.token(i) {
            Token::RParen => i = r.open_of(i)?,
            Token::Word(w) if w.keyword == Keyword::INSERT => return (i == 0 || !r.is(i - 1, Keyword::THEN)).then_some(i),
            Token::Word(w) if !matches!(w.keyword, Keyword::SELECT | Keyword::VALUES) => {}
            Token::Period => {}
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_words_are_a_hint_beside_the_insert() {
        let read = |sql: &str| crate::parsed::read(sql).map(|s| crate::text::print(&s[0])).map_err(|e| e.to_string());
        assert_eq!(read("INSERT INTO t (id, v) OVERRIDING SYSTEM VALUE VALUES (7, 'x')").unwrap(), "INSERT /*+ overriding system value */ INTO t (id, v) VALUES (7, 'x')");
        assert_eq!(read("insert into t overriding system value select 1, 'overriding user value'").unwrap(), "INSERT /*+ overriding system value */ INTO t SELECT 1, 'overriding user value'");
        assert!(read("INSERT INTO t (id, v) OVERRIDING USER VALUE VALUES (7, 'x')").unwrap_err().contains("leave its column out"));
        assert_eq!(read("INSERT INTO overriding (value) VALUES (7)").unwrap(), "INSERT INTO overriding (value) VALUES (7)");
        // (an alias that nothing reads is left out, as in every INSERT: `friendly`'s `insert_alias`)
        assert_eq!(read("WITH s AS (SELECT 7 AS a) INSERT INTO x.t AS u (id) OVERRIDING SYSTEM VALUE SELECT a FROM s").unwrap(), "WITH s AS (SELECT 7 AS a) INSERT /*+ overriding system value */ INTO x.t (id) SELECT a FROM s");
        let within = "WITH i AS (INSERT INTO t (id) OVERRIDING SYSTEM VALUE VALUES (7) RETURNING id) SELECT * FROM i";
        assert_eq!(read(within).unwrap(), "WITH i AS (INSERT /*+ overriding system value */ INTO t (id) VALUES (7) RETURNING id) SELECT * FROM i");
        assert!(read("WITH s AS (SELECT 7 AS a) INSERT INTO t (id) OVERRIDING USER VALUE SELECT a FROM s").unwrap_err().contains("leave its column out"));
    }
}
