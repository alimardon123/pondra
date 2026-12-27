//! What a conflict is on, where it isn't columns alone: `INSERT … ON CONFLICT (org, lower(email)) WHERE deleted_at IS NULL DO …`
//! (ADR-189). The parser takes names there, so a hook of the dialect gives it names: one that isn't a column alone as a computed column is
//! called (`super::name`), with its text alone, and the WHERE as one with no key. `matched` reads them back beside the table's UNIQUEs.
use super::{alone, is_computed, name, parts, shown, unique, MARK};
use crate::dialect::{spliced, Piece, Rest};
use crate::passes::{Hook, Parse, Pass, Run, NAMES};
use crate::store::TableMeta;
use anyhow::Result;
use datafusion::sql::sqlparser::ast;
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::Token;
use std::collections::BTreeSet;

/// The front's pass of this module (`passes.rs`): no upsert on columns alone wakes it, a bulk one's text is long.
pub(crate) fn pass() -> Pass {
    let reads = &[
        "INSERT INTO t (id, email) VALUES (1, 'a') ON CONFLICT (lower(email)) DO NOTHING",
        "INSERT INTO t (id, email) VALUES (1, 'a') ON CONFLICT (org, (n + 1), \"E\") WHERE gone IS NULL AND n > 0 DO UPDATE SET n = excluded.n WHERE t.n > 1 RETURNING id",
        "INSERT INTO t AS x SELECT * FROM s ON CONFLICT (email) WHERE gone IS NULL DO NOTHING",
    ];
    Pass {
        name: "over.target",
        order: 10,
        words: vec![],
        marks: vec![&["conflict", "(", "("], &["conflict", "(", NAMES, "("], &["conflict", "(", NAMES, ",", "("], &["conflict", "(", NAMES, ")", "where"]],
        literals: false,
        run: Run::Parse(Parse { claims: "conflict target", reads, hook: Hook::Statement(read) }),
    }
}

/// The hook: the statement with each such target written in names.
fn read(d: &dyn Dialect, p: &mut Parser) -> Option<Result<ast::Statement, ParserError>> {
    let r = Rest::of(p);
    let mut edits = vec![];
    for at in (2..r.len()).filter(|&at| *r.token(at) == Token::LParen && r.is(at - 1, Keyword::CONFLICT) && r.is(at - 2, Keyword::ON)) {
        let Some(close) = r.close_of(at) else { continue };
        let mut names = vec![];
        let mut from = at + 1;
        for to in r.level(at + 1).filter(|&k| *r.token(k) == Token::Comma).chain([close]) {
            names.push(match from + 1 == to && matches!(r.token(from), Token::Word(_)) {
                true => Piece::Same(from, to),
                false => Piece::Text(crate::text::quoted(&name(&r.text(from, to), ""))),
            });
            from = to + 1;
        }
        let mut end = close + 1;
        if r.is(end, Keyword::WHERE) {
            let Some(does) = r.level(end + 1).find(|&k| r.is(k, Keyword::DO)) else { continue };
            names.push(Piece::Text(crate::text::quoted(&name("", &r.text(end + 1, does)))));
            end = does;
        }
        if names.iter().any(|n| matches!(n, Piece::Text(_))) {
            let listed = names.into_iter().enumerate().flat_map(|(i, n)| [(i > 0).then(|| Piece::Text(",".into())), Some(n)]).flatten().collect();
            edits.push(r.splice(at + 1, close, listed));
            edits.push(r.splice(close + 1, end, vec![]));
        }
    }
    spliced(d, p, edits)
}

/// The columns of `meta`'s key or UNIQUE that a conflict on `on` is looked for by, as Postgres infers its index: the one over just these
/// keys, in any order, whose rows are among those the target's WHERE says. Columns alone, of a table whose UNIQUEs are over columns alone,
/// are those they are.
pub(crate) fn matched<'a>(on: &'a [String], meta: &'a TableMeta, target: &str) -> Result<&'a [String]> {
    if !on.iter().any(|c| is_computed(c)) && !meta.constraints.iter().any(|c| c.over.is_some()) || on.is_empty() {
        return Ok(on);
    }
    let (mut keys, mut rows) = (vec![], None);
    for column in on {
        match parts(column) {
            Some(("", said)) => rows = Some(crate::parsed::expression(said)?),
            Some((key, _)) => keys.push(crate::parsed::expression(key)?),
            None => keys.push(ast::Expr::Identifier(ast::Ident::with_quote('"', column))),
        }
    }
    let (columns, over) = unique(&keys, rows.as_ref(), target)?;
    let reads = over.as_ref().map_or(&columns, |over| &over.reads);
    if let Some(c) = reads.iter().find(|c| !meta.columns().any(|(n, _)| n == c.as_str())) {
        return Err(crate::codes::coded("42703", format!("column \"{c}\" does not exist")));
    }
    let (wanted, said) = (set(&columns), terms(over.as_ref().and_then(|over| over.rows.as_deref())));
    let unique = meta.constraints.iter().filter(|c| c.is_checked_unique()).map(|c| (&c.columns, terms(c.over.as_ref().and_then(|over| over.rows.as_deref()))));
    [(&meta.key, BTreeSet::new())].into_iter().chain(unique)
        .filter(|(columns, rows)| set(columns) == wanted && rows.is_subset(&said))
        .min_by_key(|(_, rows)| rows.len()) // (one for every row before one for some)
        .map(|(columns, _)| &columns[..])
        .ok_or_else(|| crate::codes::coded("42P10", "there is no unique or exclusion constraint matching the ON CONFLICT specification"))
}

/// A UNIQUE's keys as they are compared with a target's: a column alone by its name (after a sign no expression has), whichever way a
/// WHERE is asked before it.
fn set(columns: &[String]) -> BTreeSet<String> {
    columns.iter().map(|c| alone(c).map_or_else(|| shown(c).into_owned(), |c| format!("{MARK}{c}"))).collect()
}

/// The conditions a WHERE's text joins with AND.
fn terms(rows: Option<&str>) -> BTreeSet<String> {
    let Some(rows) = rows.and_then(|rows| crate::parsed::expression(rows).ok()) else { return BTreeSet::new() };
    let mut each = vec![];
    crate::change::conjuncts(&rows, &mut each);
    each.into_iter().map(crate::text::print).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A target's keys and WHERE reach the statement as names, which generic reads in its print; columns alone stay as they are.
    #[test]
    fn a_target_is_written_in_names() {
        let read = |sql: &str| crate::text::print(&crate::parsed::read(sql).expect(sql)[0]);
        let said = read("INSERT INTO t (id) VALUES (1) ON CONFLICT (org, lower(email), (n + 1)) WHERE gone IS NULL DO UPDATE SET n = 1 WHERE t.n = 2");
        assert_eq!(said.replace(MARK, "|"), "INSERT INTO t (id) VALUES (1) ON CONFLICT(org, \"|lower(email)|\", \"|(n + 1)|\", \"||gone IS NULL\") DO UPDATE SET n = 1 WHERE t.n = 2");
        assert_eq!(read(&said), said);
        assert_eq!(read("INSERT INTO t (id) VALUES (1) ON CONFLICT (a, b) DO NOTHING"), "INSERT INTO t (id) VALUES (1) ON CONFLICT(a, b) DO NOTHING");
        let odd = read("INSERT INTO t (id) VALUES (1) ON CONFLICT (coalesce(\"a \"\"b\", 'it''s')) DO NOTHING");
        assert_eq!(odd.replace(MARK, "|"), "INSERT INTO t (id) VALUES (1) ON CONFLICT(\"|coalesce(\"\"a \"\"\"\"b\"\", 'it''s')|\") DO NOTHING");
    }
}
