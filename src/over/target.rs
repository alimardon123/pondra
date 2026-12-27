//! What a conflict is on, where it isn't columns alone: `INSERT … ON CONFLICT (org, lower(email)) WHERE deleted_at IS NULL DO …`
//! (ADR-189). The parser takes names there, so a hook of the dialect gives it names: one that isn't a column alone as a computed column is
//! called (`super::name`), with its text alone, and the WHERE as one with no key. `matched` reads them back beside the table's UNIQUEs.
use super::{alone, is_computed, name, parts, shown, unique, MARK};
use crate::dialect::{spliced, Piece, Rest};
use crate::leaves::is_text;
use crate::passes::{Hook, Parse, Pass, Run, NAMES};
use crate::store::TableMeta;
use crate::table_record::{Constraint, Kind};
use crate::text::print;
use anyhow::Result;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::{Cast, Expr, ExprSchemable};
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
        order: 15,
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
/// keys, in any order, whose rows are among those the target's WHERE says.
pub(crate) fn matched<'a>(on: &'a [String], meta: &'a TableMeta, target: &str) -> Result<&'a [String]> {
    // (most upserts': no target, or the key as it is)
    if on.is_empty() || *on == meta.key {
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
    let kept = || {
        let rows = |c: &'a Constraint| c.over.as_ref().and_then(|over| over.rows.as_deref());
        let unique = meta.constraints.iter().filter(|c| c.kind == Kind::Unique).map(move |c| (&c.columns, rows(c)));
        Some((&meta.key, None)).filter(|(key, _)| !key.is_empty()).into_iter().chain(unique)
    };
    let one = kept()
        .map(|(columns, rows)| (columns, terms(rows)))
        .filter(|(columns, rows)| set(columns) == wanted && rows.is_subset(&said))
        .min_by_key(|(_, rows)| rows.len()); // (one for every row before one for some)
    if let Some((columns, _)) = one {
        return Ok(columns);
    }
    // (a table that keeps nothing unique takes any columns, as a MERGE does; one that does is asked what it keeps, as in Postgres)
    if kept().next().is_none() && over.is_none() {
        return Ok(on);
    }
    let keeps = |(columns, rows): (&Vec<String>, Option<&str>)| format!("({}){}", super::keys(columns).join(", "), rows.map(|r| format!(" WHERE {}", crate::index::shown(r))).unwrap_or_default());
    let keeps = kept().map(keeps).collect::<Vec<_>>().join(" or ");
    let help = if keeps.is_empty() { String::new() } else { format!(": write ON CONFLICT {keeps}, what {target} keeps unique") };
    Err(crate::codes::coded("42P10", format!("there is no unique or exclusion constraint matching the ON CONFLICT specification{help}")))
}

/// The CREATE UNIQUE INDEX of `table` over what the target `on` says. None: its keys are columns alone, for every row.
pub(crate) fn as_index(on: &[String], table: &str) -> Option<String> {
    if !on.iter().any(|c| is_computed(c)) {
        return None;
    }
    let keys: Vec<String> = on.iter().filter_map(|c| match parts(c) {
        Some(("", _)) => None,
        Some((key, _)) => Some(key.to_string()),
        None => Some(crate::objects::ident(c)),
    }).collect();
    let rows = on.iter().filter_map(|c| parts(c)).find(|(key, _)| key.is_empty()).map(|(_, rows)| format!(" WHERE {rows}")).unwrap_or_default();
    Some(format!("CREATE UNIQUE INDEX ON {} ({}){rows}", crate::text::sql_name(table), keys.join(", ")))
}

/// A target's words for the UNIQUE `columns` over `over`, which `matched` finds it by.
fn words(columns: &[String], over: Option<&crate::table_record::Over>) -> Vec<String> {
    let keys = columns.iter().map(|c| alone(c).unwrap_or_else(|| name(&shown(c), "")));
    keys.chain(over.and_then(|over| over.rows.as_deref()).map(|rows| name("", rows))).collect()
}

/// The target that `asked` is, a UNIQUE made of it (`as_index`), in the words of the UNIQUE of `meta`'s that it means: a time as an instant, a
/// cast or a parenthesis that changes nothing, a value's type written beside it are no other expression, as in Postgres, which compares what it
/// read. None has these keys, for rows that the target's are among: in its own words, for `matched` to refuse.
pub(crate) fn meant(meta: &TableMeta, asked: &crate::table_record::Constraint) -> Result<Vec<String>> {
    let columns = DFSchema::try_from(meta.to_rules()?.typed.as_ref().clone())?;
    let read = |text: &str| crate::rules::fit::read(crate::defaults::base(), &columns, text).ok().and_then(|(e, _)| bare(e, &columns));
    let is = |a: &str, b: &str| a == b || read(a).is_some_and(|a| read(b).is_some_and(|b| a == b));
    let key = |a: &String, b: &String| match (alone(a), alone(b)) {
        (Some(a), Some(b)) => a == b,
        (None, None) => is(&shown(a), &shown(b)),
        _ => false,
    };
    let terms = |c: &crate::table_record::Constraint| terms(c.over.as_ref().and_then(|over| over.rows.as_deref()));
    Ok(crate::set::by_node(|| {
        let said = terms(asked);
        let found = meta.constraints.iter().filter(|c| c.is_checked_unique()).map(|c| (c, terms(c)))
            .filter(|(c, _)| c.columns.iter().all(|a| asked.columns.iter().any(|b| key(a, b))) && asked.columns.iter().all(|b| c.columns.iter().any(|a| key(a, b))))
            .filter(|(_, rows)| rows.iter().all(|a| said.iter().any(|b| is(a, b))))
            .min_by_key(|(_, rows)| rows.len());
        let c = found.map_or(asked, |(c, _)| c);
        words(&c.columns, c.over.as_ref())
    }))
}

/// `e` without the casts that change nothing of its rows, a text's to another of its forms, a value's to its own type (`lower(email::text)`),
/// and each text it is written with in one form.
fn bare(e: Expr, columns: &DFSchema) -> Option<Expr> {
    let idle = |c: &Cast| c.expr.get_type(columns).is_ok_and(|from| from == *c.field.data_type() || is_text(&from) && is_text(c.field.data_type()));
    let read = crate::optimize::expr_up(e, &mut |e| Ok(match e {
        Expr::Cast(c) if idle(&c) => Transformed::yes(*c.expr),
        Expr::Literal(ScalarValue::Utf8View(text), m) => Transformed::yes(Expr::Literal(ScalarValue::Utf8(text), m)), // (`'id'::text`)
        e => Transformed::no(e),
    }));
    read.ok().map(|e| e.data)
}

/// A UNIQUE's keys as they are compared with a target's: a column alone by its name (after a sign no expression has), whichever way a
/// WHERE is asked before it.
fn set(columns: &[String]) -> BTreeSet<String> {
    columns.iter().map(|c| alone(c).map_or_else(|| shown(c).into_owned(), |c| format!("{MARK}{c}"))).collect()
}

/// The conditions a WHERE's text joins with AND, a BETWEEN's two among them.
fn terms(rows: Option<&str>) -> BTreeSet<String> {
    let Some(rows) = rows.and_then(|rows| crate::parsed::expression(rows).ok()) else { return BTreeSet::new() };
    let mut each = vec![];
    crate::change::conjuncts(&rows, &mut each);
    each.into_iter().flat_map(|e| match e {
        ast::Expr::Between { expr, negated: false, low, high } => vec![format!("{} >= {}", print(expr), print(low)), format!("{} <= {}", print(expr), print(high))],
        e => vec![print(e)],
    }).collect()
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
