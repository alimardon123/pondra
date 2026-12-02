//! `t AT (…)` as text (ADR-043): its syntax, the table name `"at:…"` it becomes, reading that name back, and
//! `RESTORE`'s words. Reading the table as it was is the node's (`past.rs`).

use anyhow::{anyhow, bail, ensure, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use datafusion::sql::sqlparser::{ast, keywords::{Keyword, RESERVED_FOR_TABLE_ALIAS}, tokenizer::Token};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// What a query asked for: a table, and when.
#[derive(Serialize, Deserialize)]
pub(crate) struct Spec {
    pub(crate) table: String,
    pub(crate) at: String,   // version, timestamp or offset
    pub(crate) expr: String, // as written: worked out when the query runs (`now()` is then)
    /// The view read at a moment whose query reads it (`at_moment`): read as that view reads it, by a name no query
    /// writes (a query that writes one is refused, `past::table`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) within: Option<String>,
}

impl Spec {
    /// The spec a table's name stands for, with or without its `at:`: base64url of its JSON, as `table_factor` wrote it.
    pub(crate) fn of(name: &str) -> Result<Spec> {
        Ok(serde_json::from_slice(&B64.decode(name.trim_start_matches("at:"))?)?)
    }
}

/// The front's pass of this module (`passes.rs`): `syntax`, triggered by `AS OF` and `=>`.
pub(crate) fn pass() -> crate::passes::Pass {
    fn run(sql: &str) -> anyhow::Result<Cow<'_, str>> { Ok(syntax(sql)) }
    crate::passes::Pass { name: "past_names.syntax", order: 30, words: vec![], marks: vec![&["as", "of"], &["=>"]], run: crate::passes::Run::Text(run) }
}

/// `t AT (VERSION => …)` → `pondra_at(t, version => …) AS t`, outside strings and comments: the
/// parser takes no `AT` after a table (only Snowflake's and Databricks' dialects do).
pub fn syntax(sql: &str) -> Cow<'_, str> {
    if let Cow::Owned(at) = as_of(sql) {
        return Cow::Owned(syntax(&at).into_owned());
    }
    static AT: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\bAT\s*\(\s*(VERSION|TIMESTAMP|OFFSET)\s*=>").expect("a regex"));
    if !AT.is_match(sql) {
        return Cow::Borrowed(sql);
    }
    let Some(tokens) = crate::text::tokens(sql) else { return Cow::Borrowed(sql) };
    let solid = tokens.solid();
    let word = |k: usize| match solid.get(k).map(|t| &t.token) {
        Some(Token::Word(w)) => Some(w),
        _ => None,
    };
    let is = |k: usize, kw: Keyword| word(k).is_some_and(|w| w.quote_style.is_none() && w.keyword == kw);
    let (mut out, mut copied, mut i) = (String::new(), 0, 1);
    while i < solid.len() {
        let when = [Keyword::VERSION, Keyword::TIMESTAMP, Keyword::OFFSET].into_iter().find(|k| is(i + 2, *k));
        let shaped = is(i, Keyword::AT) && matches!(solid.get(i + 1).map(|t| &t.token), Some(Token::LParen)) && matches!(solid.get(i + 3).map(|t| &t.token), Some(Token::RArrow));
        let (Some(when), true, Some(_)) = (when, shaped, word(i - 1)) else {
            i += 1;
            continue;
        };
        let mut first = i - 1; // (the table's name: `t`, `s.t`, `lake.s.t`, quoted or not)
        while first >= 2 && matches!(solid[first - 1].token, Token::Period) && word(first - 2).is_some() {
            first -= 2;
        }
        let mut depth = 0;
        let Some(close) = (i + 1..solid.len()).find(|&k| {
            depth += match solid[k].token {
                Token::LParen => 1,
                Token::RParen => -1,
                _ => 0,
            };
            depth == 0
        }) else { break };
        let (start, end) = (solid[first].start, solid[close].end);
        let name = &sql[start..solid[i - 1].end];
        let expr = &sql[solid[i + 3].end..solid[close].start];
        let aliased = word(close + 1).is_some_and(|w| w.keyword == Keyword::AS || w.quote_style.is_some() || !RESERVED_FOR_TABLE_ALIAS.contains(&w.keyword));
        out.push_str(&sql[copied..start]);
        out.push_str(&format!("pondra_at({name}, {} => {expr})", format!("{when:?}").to_lowercase()));
        if !aliased {
            out.push_str(&format!(" AS {}", word(i - 1).expect("a name")));
        }
        (copied, i) = (end, close + 1);
    }
    if copied == 0 {
        return Cow::Borrowed(sql);
    }
    out.push_str(&sql[copied..]);
    Cow::Owned(out)
}

/// Other engines' words for `AT (…)`: Delta's and Spark's `t VERSION AS OF n` and `t TIMESTAMP AS
/// OF '…'`, and SQL:2011's and BigQuery's `t FOR SYSTEM_TIME AS OF '…'`, after a table in a FROM or
/// a JOIN. What follows is a number, a string, `TIMESTAMP '…'`, a `$variable`, `(an expression)` or a call (`now()`).
fn as_of(sql: &str) -> Cow<'_, str> {
    static AS_OF: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\b(VERSION|TIMESTAMP|SYSTEM_TIME)\s+AS\s+OF\b").expect("a regex"));
    if !AS_OF.is_match(sql) {
        return Cow::Borrowed(sql);
    }
    let Some(tokens) = crate::text::tokens(sql) else { return Cow::Borrowed(sql) };
    let solid = tokens.solid();
    let is = |k: usize, kw: Keyword| matches!(solid.get(k).map(|t| &t.token), Some(Token::Word(w)) if w.quote_style.is_none() && w.keyword == kw);
    let named = |k: usize| matches!(solid.get(k).map(|t| &t.token), Some(Token::Word(_)));
    let (mut out, mut copied, mut next) = (String::new(), 0, 1);
    for i in 1..solid.len() {
        if i < next {
            continue;
        }
        let (when, at) = match () {
            _ if is(i, Keyword::VERSION) && is(i + 1, Keyword::AS) && is(i + 2, Keyword::OF) => ("VERSION", i + 3),
            _ if is(i, Keyword::TIMESTAMP) && is(i + 1, Keyword::AS) && is(i + 2, Keyword::OF) => ("TIMESTAMP", i + 3),
            _ if is(i, Keyword::FOR) && is(i + 1, Keyword::SYSTEM_TIME) && is(i + 2, Keyword::AS) && is(i + 3, Keyword::OF) => ("TIMESTAMP", i + 4),
            _ => continue,
        };
        let mut first = i - 1; // (the table's name, after FROM, JOIN or a comma)
        while first >= 2 && matches!(solid[first - 1].token, Token::Period) && named(first - 2) {
            first -= 2;
        }
        let after = first.checked_sub(1).is_some_and(|k| is(k, Keyword::FROM) || is(k, Keyword::JOIN) || matches!(solid[k].token, Token::Comma));
        if !named(i - 1) || !after {
            continue;
        }
        let end = match solid.get(at).map(|t| &t.token) {
            Some(Token::Number(..) | Token::SingleQuotedString(_) | Token::Placeholder(_)) => at,
            Some(Token::Word(_)) if matches!(solid.get(at + 1).map(|t| &t.token), Some(Token::SingleQuotedString(_))) => at + 1, // (TIMESTAMP '…')
            // (`(an expression)`, or a call: BigQuery's `FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(…)`, `… AS OF now()`)
            Some(Token::LParen) | Some(Token::Word(_)) if matches!(solid[at].token, Token::LParen) || matches!(solid.get(at + 1).map(|t| &t.token), Some(Token::LParen)) => {
                let open = if matches!(solid[at].token, Token::LParen) { at } else { at + 1 };
                let mut depth = 0;
                match (open..solid.len()).find(|&k| {
                    depth += match solid[k].token {
                        Token::LParen => 1,
                        Token::RParen => -1,
                        _ => 0,
                    };
                    depth == 0
                }) {
                    Some(k) => k,
                    None => continue,
                }
            }
            _ => continue,
        };
        let (start, stop) = (solid[i].start, solid[end].end);
        let expr = &sql[solid[at].start..stop];
        out.push_str(&sql[copied..start]);
        out.push_str(&format!("AT ({when} => {expr})"));
        (copied, next) = (stop, end + 1);
    }
    match copied {
        0 => Cow::Borrowed(sql),
        _ => Cow::Owned(out + &sql[copied..]),
    }
}

/// `pondra_at(t, version => …)` in a FROM: the table of `t` as it was, by its own name. Ok(false):
/// not one.
pub fn table_factor(lake: &str, t: &mut ast::TableFactor) -> Result<bool> {
    let ast::TableFactor::Table { name, args: Some(args), .. } = t else { return Ok(false) };
    if crate::text::object(name) != "pondra_at" {
        return Ok(false);
    }
    let shape = "t AT (VERSION => n), AT (TIMESTAMP => t) or AT (OFFSET => -seconds)";
    let a = crate::text::args("AT", &args.args).map_err(|_| anyhow!("{shape}"))?;
    let table = match a.given.first() {
        Some(ast::Expr::Identifier(i)) => crate::text::ident(i),
        Some(ast::Expr::CompoundIdentifier(parts)) => parts.iter().map(crate::text::ident).collect::<Vec<_>>().join("."),
        _ => bail!("{shape}: after a table's name"),
    };
    let table = crate::text::local_in(lake, &table).unwrap_or(table); // (an attached lake's `l.s.t`: as that lake has it, `past::table`)
    ensure!(a.given.len() == 1 && a.named.len() == 1 && ["version", "timestamp", "offset"].contains(&a.named[0].0.as_str()), "{shape}");
    let (at, expr) = (a.named[0].0.clone(), a.named[0].1.to_string());
    let spec = B64.encode(serde_json::to_vec(&Spec { table, at, expr, within: None })?);
    let ast::TableFactor::Table { name, args, .. } = t else { unreachable!() };
    (*name, *args) = (ast::ObjectName::from(vec![ast::Ident::with_quote('"', format!("at:{spec}"))]), None);
    Ok(true)
}

/// What a name a view reads is, to a view read at a moment (`at_moment`, asked of the lake by `past::view`).
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a page has no past)
pub(crate) enum Inside {
    /// A table or a materialized view, read as it was.
    Table,
    /// A view, as its query already read at the moment.
    View(String),
}

/// A view's query `q` read at one moment (`v AT (…)`: `at` => `expr`, worked out once into a value, for the view
/// `within`): each name `found` holds as a table read as it was (`"at:…"`), under the name's last part unless it has an
/// alias, and each view as its query in parentheses; a table's own `AT` at its own moment, and a CTE's name as written
/// (the lake was asked of each, `past::view`). The names of the tables as they were, which the caller registers: each
/// `within` the view, so none is a name its reader's query registers too.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a page has no past)
pub(crate) fn at_moment(q: &mut ast::Query, at: &str, expr: &str, within: &str, found: &std::collections::HashMap<String, Inside>) -> Result<Vec<String>> {
    use std::ops::ControlFlow;
    struct Put<'a> {
        at: &'a str,
        expr: &'a str,
        within: &'a str,
        found: &'a std::collections::HashMap<String, Inside>,
        named: Vec<String>,
    }
    impl ast::VisitorMut for Put<'_> {
        type Break = anyhow::Error;
        fn post_visit_table_factor(&mut self, t: &mut ast::TableFactor) -> ControlFlow<Self::Break> {
            let ast::TableFactor::Table { name, args: None, alias, .. } = t else { return ControlFlow::Continue(()) };
            let table = crate::text::object(name);
            if table.starts_with("at:") {
                // (a table's own AT wins: it is read as this view reads it, by a name of its own)
                let named = Spec::of(&table).and_then(|spec| Ok(format!("at:{}", B64.encode(serde_json::to_vec(&Spec { within: Some(self.within.into()), ..spec })?))));
                let named = match named {
                    Ok(n) => n,
                    Err(e) => return ControlFlow::Break(e),
                };
                *name = ast::ObjectName::from(vec![ast::Ident::with_quote('"', named.clone())]);
                self.named.push(named);
                return ControlFlow::Continue(());
            }
            let Some(found) = self.found.get(&table) else { return ControlFlow::Continue(()) }; // (as written)
            let last = name.0.last().and_then(|p| p.as_ident()).cloned().unwrap_or_else(|| ast::Ident::new("t"));
            let named_as = alias.take().or(Some(ast::TableAlias { explicit: true, name: last, columns: vec![], at: None }));
            match found {
                Inside::Table => {
                    let spec = Spec { table, at: self.at.into(), expr: self.expr.into(), within: Some(self.within.into()) };
                    let named = match serde_json::to_vec(&spec) {
                        Ok(json) => format!("at:{}", B64.encode(json)),
                        Err(e) => return ControlFlow::Break(e.into()),
                    };
                    (*name, *alias) = (ast::ObjectName::from(vec![ast::Ident::with_quote('"', named.clone())]), named_as);
                    self.named.push(named);
                }
                Inside::View(sql) => {
                    let subquery = match crate::expander::parse_query(sql) {
                        Ok(q) => q,
                        Err(e) => return ControlFlow::Break(e),
                    };
                    *t = ast::TableFactor::Derived { lateral: false, subquery: Box::new(subquery), alias: named_as, sample: None };
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut put = Put { at, expr, within, found, named: vec![] };
    match crate::walk::visit_mut(q, &mut put) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(put.named),
    }
}

/// Does this (expanded) SQL read a table as it was? Such a query runs on its node alone.
pub fn mentioned(sql: &str) -> bool { sql.contains("\"at:") }

/// The `t AT (… => …)` that each table as it was in this (expanded) SQL stands for, as written: its
/// moment is worked out as the query runs, so `statement::query` looks there for one that moves.
pub fn spelled(sql: &str) -> String {
    names(sql).iter().filter_map(|n| Spec::of(n).ok()).map(|s| format!("{} AT ({} => {})", s.table, s.at.to_uppercase(), s.expr)).collect::<Vec<_>>().join(" ")
}

/// The tables as they were that `sql` reads, by their names in it.
pub fn names(sql: &str) -> Vec<String> {
    static NAMES: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r#""(at:[A-Za-z0-9_-]+)""#).expect("a regex"));
    let mut out: Vec<String> = NAMES.captures_iter(sql).map(|c| c[1].to_string()).collect();
    out.sort();
    out.dedup();
    out
}

#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a node's RESTORE reads it; a page has no past)
pub(crate) static RESTORE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r#"(?is)^\s*RESTORE\s+(?:TABLE\s+)?([\w."-]+)\s+(?:TO\s+)?(VERSION|TIMESTAMP)\s+AS\s+OF\s+(.+?)\s*;?\s*$"#).expect("a regex")
});

/// A RESTORE's text before its moment, and the moment (`$day` in it is bound by `routines::bind`:
/// the parser doesn't read a RESTORE). None: not a RESTORE.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a node's RESTORE reads it; a page has no past)
pub fn restore_moment(sql: &str) -> Option<(&str, &str)> {
    if crate::text::head(sql) != "restore" {
        return None;
    }
    let moment = RESTORE.captures(sql)?.get(3)?;
    Some((&sql[..moment.start()], moment.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A view's query read at a moment: its tables by names of their own as they were, under their names or aliases;
    /// a view in it inlined; a table's own AT kept at its moment, within the view; a CTE's name and a file's as written.
    #[test]
    fn a_views_query_is_read_at_one_moment() {
        let own = format!("at:{}", B64.encode(serde_json::to_vec(&Spec { table: "c".into(), at: "version".into(), expr: "3".into(), within: None }).unwrap()));
        let sql = format!(r#"WITH w AS (SELECT id FROM s.b) SELECT a.id, x.n, c.k FROM a JOIN w ON a.id = w.id JOIN inner_v x ON x.id = a.id JOIN "{own}" AS c ON c.k = a.id"#);
        let mut q = crate::expander::parse_query(&sql).unwrap();
        let found = std::collections::HashMap::from([("a".to_string(), Inside::Table), ("s.b".to_string(), Inside::Table), ("inner_v".to_string(), Inside::View("SELECT 1 AS id, 2 AS n".into()))]);
        let named = at_moment(&mut q, "version", "7", "v", &found).unwrap();
        let text = q.to_string();
        let specs: Vec<Spec> = named.iter().map(|n| Spec::of(n).unwrap()).collect();
        let had = |t: &str, expr: &str| specs.iter().any(|s| s.table == t && s.expr == expr && s.within.as_deref() == Some("v"));
        assert!(had("a", "7") && had("s.b", "7") && had("c", "3") && specs.len() == 3, "{text}");
        for n in &named {
            assert!(text.contains(&format!("\"{n}\"")), "{text}");
        }
        assert!(!text.contains(&format!("\"{own}\"")), "its own AT by a name of its own, within the view: {text}");
        assert!(text.contains("AS a ") && text.contains("AS b)") && text.contains("(SELECT 1 AS id, 2 AS n) x "), "{text}");
        assert!(text.contains("JOIN w ON"), "a CTE's name as written: {text}");
    }
}
