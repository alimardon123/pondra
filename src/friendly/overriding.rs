//! `INSERT INTO t (id, v) OVERRIDING SYSTEM VALUE VALUES (7, 'x')`: Postgres's words by which a row gives a GENERATED ALWAYS
//! identity its value, as pg_dump's `--inserts` and many frameworks' seeds write them. The parser has no place for them, so
//! the statement carries them as a hint beside its INSERT (`rules::keys::OVERRIDING`), which every print of it keeps.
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
            reads: &["INSERT INTO t OVERRIDING SYSTEM VALUE VALUES (1, 'x')", "INSERT INTO s.t (id, v) OVERRIDING SYSTEM VALUE SELECT id, v FROM u ON CONFLICT DO NOTHING"],
            hook: Hook::Statement(read),
        }),
    }
}

/// The INSERT without the words, and the hint that says them; None where it has none.
fn read(d: &dyn Dialect, p: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let r = Rest::of(p);
    if !r.is(0, Keyword::INSERT) {
        return None;
    }
    let at = r.level(1).take_while(|&i| !r.is(i, Keyword::SELECT) && !r.is(i, Keyword::VALUES)).find(|&i| r.named(i, "overriding") && r.is(i + 2, Keyword::VALUE))?;
    if r.named(at + 1, "user") {
        let said = "OVERRIDING USER VALUE leaves out what the rows give an identity: leave its column out of the INSERT, or give it DEFAULT";
        return Some(Err(ParserError::ParserError(format!("{said}{}", r.ends_at(at + 2)))));
    }
    if !r.named(at + 1, "system") {
        return None;
    }
    let edit = r.splice(at, at + 3, vec![]);
    Some(spliced(d, p, vec![edit])?.map(|mut s| {
        if let Statement::Insert(i) = &mut s {
            i.optimizer_hints.push(OptimizerHint { prefix: String::new(), text: OVERRIDING.into(), style: OptimizerHintStyle::MultiLine });
        }
        s
    }))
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
    }
}
