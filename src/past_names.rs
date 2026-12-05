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
    /// A query read at a moment (`(SELECT …) AT (…)`, and a CTE's `c AT (…)` as one: `ctes`), as every pass of the
    /// front left it (`queries`); `table` then names it for its errors, by its alias.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) query: Option<String>,
}

impl Spec {
    /// The spec a table's name stands for, with or without its `at:`: base64url of its JSON, as `table_factor` wrote it.
    pub(crate) fn of(name: &str) -> Result<Spec> {
        Ok(serde_json::from_slice(&B64.decode(name.trim_start_matches("at:"))?)?)
    }

    /// Its table's name, `at:` and base64url of its JSON: what `of` reads.
    pub(crate) fn name(&self) -> Result<String> { Ok(format!("at:{}", B64.encode(serde_json::to_vec(self)?))) }
}

/// The front's pass of this module (`passes.rs`): `syntax`, triggered by `AS OF` and `=>`.
pub(crate) fn pass() -> crate::passes::Pass {
    fn run(sql: &str) -> anyhow::Result<Cow<'_, str>> { Ok(syntax(sql)) }
    crate::passes::Pass { name: "past_names.syntax", order: 30, words: vec![], marks: vec![&["as", "of"], &["=>"]], run: crate::passes::Run::Text(run) }
}

/// `t AT (VERSION => …)` → `pondra_at(t, version => …) AS t`, and a subquery's `(SELECT …) AT (…)` in a FROM →
/// `pondra_at((SELECT …), version => …)`, outside strings and comments: the parser takes no `AT` after a table (only
/// Snowflake's and Databricks' dialects do).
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
    if is(0, Keyword::ATTACH) {
        return Cow::Borrowed(sql); // (`ATTACH shop AS shop_nov1 AT (…)` is its own: `attach_at.rs`)
    }
    // (the `(` of a subquery in a FROM that the `)` at `k` closes: after FROM, JOIN or a comma, before SELECT or WITH)
    let opening = |k: usize| {
        let mut depth = 0;
        let open = (0..=k).rev().find(|&j| {
            depth += match solid[j].token {
                Token::RParen => 1,
                Token::LParen => -1,
                _ => 0,
            };
            depth == 0
        })?;
        let query = is(open + 1, Keyword::SELECT) || is(open + 1, Keyword::WITH);
        let placed = open >= 1 && (is(open - 1, Keyword::FROM) || is(open - 1, Keyword::JOIN) || matches!(solid[open - 1].token, Token::Comma));
        (query && placed).then_some(open)
    };
    let (mut edits, mut i) = (Vec::<(usize, usize, String)>::new(), 1); // (each a span of `sql` and what takes its place)
    while i < solid.len() {
        let when = [Keyword::VERSION, Keyword::TIMESTAMP, Keyword::OFFSET].into_iter().find(|k| is(i + 2, *k));
        let shaped = is(i, Keyword::AT) && matches!(solid.get(i + 1).map(|t| &t.token), Some(Token::LParen)) && matches!(solid.get(i + 3).map(|t| &t.token), Some(Token::RArrow));
        let query = match solid[i - 1].token {
            Token::RParen if shaped => opening(i - 1),
            _ => None,
        };
        let (Some(when), true, true) = (when, shaped, word(i - 1).is_some() || query.is_some()) else {
            i += 1;
            continue;
        };
        let mut depth = 0;
        let Some(close) = (i + 1..solid.len()).find(|&k| {
            depth += match solid[k].token {
                Token::LParen => 1,
                Token::RParen => -1,
                _ => 0,
            };
            depth == 0
        }) else { break };
        let at = format!("{} => {}", format!("{when:?}").to_lowercase(), &sql[solid[i + 3].end..solid[close].start]);
        match query {
            Some(open) => {
                // (its own `t AT (…)`s, inside it, are edits between these two)
                edits.push((solid[open].start, solid[open].start, "pondra_at(".into()));
                edits.push((solid[i - 1].end, solid[close].end, format!(", {at})")));
            }
            None => {
                let mut first = i - 1; // (the table's name: `t`, `s.t`, `lake.s.t`, quoted or not)
                while first >= 2 && matches!(solid[first - 1].token, Token::Period) && word(first - 2).is_some() {
                    first -= 2;
                }
                let name = &sql[solid[first].start..solid[i - 1].end];
                let aliased = word(close + 1).is_some_and(|w| w.keyword == Keyword::AS || w.quote_style.is_some() || !RESERVED_FOR_TABLE_ALIAS.contains(&w.keyword));
                let alias = if aliased { String::new() } else { format!(" AS {}", word(i - 1).expect("a name")) };
                edits.push((solid[first].start, solid[close].end, format!("pondra_at({name}, {at}){alias}")));
            }
        }
        i = close + 1;
    }
    if edits.is_empty() {
        return Cow::Borrowed(sql);
    }
    edits.sort_by_key(|e| e.0);
    let (mut out, mut copied) = (String::new(), 0);
    for (from, to, put) in edits {
        out.push_str(&sql[copied..from]);
        out.push_str(&put);
        copied = to;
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

/// `pondra_at(t, version => …)` in a FROM: the table of `t` as it was, by its own name. Ok(false): not one, or a
/// query's (`pondra_at((SELECT …), …)`), which `queries` names once every pass of the front has run on it.
pub fn table_factor(lake: &str, t: &mut ast::TableFactor) -> Result<bool> {
    let Some((first, at, expr)) = at_args(t)? else { return Ok(false) };
    let table = match first {
        ast::Expr::Identifier(i) => crate::text::ident(i),
        ast::Expr::CompoundIdentifier(parts) => parts.iter().map(crate::text::ident).collect::<Vec<_>>().join("."),
        ast::Expr::Subquery(_) => return Ok(false),
        _ => bail!("{SHAPE}: after a table's name or a subquery"),
    };
    let table = crate::text::local_in(lake, &table).unwrap_or(table); // (an attached lake's `l.s.t`: as that lake has it, `past::table`)
    named(t, &Spec { table, at, expr, within: None, query: None })
}

const SHAPE: &str = "t AT (VERSION => n), AT (TIMESTAMP => t) or AT (OFFSET => -seconds)";

/// A query read as of a moment, for `pondra sql --at` (and the clients' `at(…)`): `SELECT * FROM (sql) AT (…) AS q`. `at`
/// is a version (`5`), seconds back (`-30`) or a time (`2026-12-01 10:00:00`). Only a query is read so: a statement, or
/// several, is refused (0A000). Trailing whitespace and `;` are dropped first.
pub fn at_query(sql: &str, at: &str) -> Result<String> {
    static STRINGS: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r#"(?s)'(?:[^']|'')*'|"(?:[^"]|"")*"|--[^\n]*|/\*.*?\*/"#).unwrap());
    static QUERY: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)^\(*\s*(select|with|values|from|table)\b").unwrap());
    let text = sql.trim_end_matches(|c: char| c.is_whitespace() || c == ';');
    let code = STRINGS.replace_all(text, " ");
    if code.contains(';') || !QUERY.is_match(code.trim_start()) {
        return Err(crate::codes::coded("0A000", "AT reads a query (SELECT, WITH, VALUES, FROM or TABLE) as of a moment, not this statement"));
    }
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let moment = match at.strip_prefix('-') {
        Some(n) if digits(n) => format!("OFFSET => -{n}"),
        _ if digits(at) => format!("VERSION => {at}"),
        _ => format!("TIMESTAMP => '{}'", at.replace('\'', "''")),
    };
    Ok(format!("SELECT * FROM ({text}\n) AT ({moment}) AS q")) // (on its own line: a query ending in a -- comment)
}

/// A `pondra_at(…)` in a FROM: its first argument, and its moment's kind and expression as written. None: not one.
fn at_args(t: &ast::TableFactor) -> Result<Option<(&ast::Expr, String, String)>> {
    let ast::TableFactor::Table { name, args: Some(args), .. } = t else { return Ok(None) };
    if crate::text::object(name) != "pondra_at" {
        return Ok(None);
    }
    let a = crate::text::args("AT", &args.args).map_err(|_| anyhow!("{SHAPE}"))?;
    ensure!(a.given.len() == 1 && a.named.len() == 1 && ["version", "timestamp", "offset"].contains(&a.named[0].0.as_str()), "{SHAPE}");
    Ok(Some((a.given[0], a.named[0].0.clone(), a.named[0].1.to_string())))
}

/// `t`, a `pondra_at(…)`, named by `spec`: `"at:<base64url JSON>"`.
fn named(t: &mut ast::TableFactor, spec: &Spec) -> Result<bool> {
    let spec = B64.encode(serde_json::to_vec(spec)?);
    let ast::TableFactor::Table { name, args, .. } = t else { return Ok(false) };
    (*name, *args) = (ast::ObjectName::from(vec![ast::Ident::with_quote('"', format!("at:{spec}"))]), None);
    Ok(true)
}

/// How many CTEs and subqueries one statement reads at a moment, each written out with the CTEs it reads (`ctes`):
/// CTEs that read each other AT (…) come to this many soon.
const MOST_CTES: usize = 256;

/// A CTE read at a moment (`WITH c AS (…) … FROM c AT (…)`, V4): `pondra_at(c, …)` → `pondra_at((WITH … c AS (…)
/// SELECT * FROM c), …)`, the CTE and each it reads as the query has them where it reads `c`, so it is read as a
/// subquery is (`queries`). A subquery read at a moment that reads the query's CTEs gets them the same way, before it
/// (`WITH … SELECT * FROM (…) AS "_q"`): each is read on its own, as a view is, and sees no CTE around it. Before the
/// expander, which reads any other `pondra_at(c, …)` as the lake's `c` (`table_factor`). A CTE's own query sees the
/// CTEs before it, and every one of a WITH RECURSIVE, as SQL has them; one read AT (…) in its own query is refused.
pub(crate) fn ctes<N: ast::VisitMut>(s: &mut N) -> Result<()> {
    use std::collections::BTreeSet;
    use std::ops::ControlFlow;
    /// A query's WITH, as its CTEs were before any was rewritten here.
    struct Level {
        ctes: Vec<ast::Cte>,
        bodies: Vec<*const ast::Query>, // (where each CTE's own query is: only compared, never read)
        recursive: bool,
        inside: Option<usize>, // (this query is the level below's CTE at this place)
        alone: bool,           // (a query read at a moment, which sees no CTE below it)
    }
    struct Put {
        levels: Vec<Level>,
        alone: Vec<*const ast::Query>, // (the queries read at a moment, met before their levels: only compared)
        made: usize,
    }
    impl Put {
        /// How many of level `k`'s CTEs a query reading at level `k`'s place sees.
        fn seen(&self, k: usize) -> usize {
            let l = &self.levels[k];
            match self.levels.get(k + 1).and_then(|up| up.inside) {
                Some(i) if !l.recursive => i,
                _ => l.ctes.len(),
            }
        }
        /// The CTE named `n` that a query sees in the levels below `upto`, innermost first: (level, place).
        fn find(&self, n: &str, upto: usize) -> Option<(usize, usize)> {
            for k in (0..upto).rev() {
                if let Some(i) = self.levels[k].ctes[..self.seen(k)].iter().position(|c| crate::text::ident(&c.alias.name) == n) {
                    return Some((k, i));
                }
                if self.levels[k].alone {
                    return None;
                }
            }
            None
        }
        /// The CTEs that `names` are where this walk is, with each they read, as (level, place).
        fn needed(&self, names: BTreeSet<String>) -> BTreeSet<(usize, usize)> {
            let mut needed = BTreeSet::new();
            let mut todo: Vec<(usize, usize)> = names.iter().filter_map(|n| self.find(n, self.levels.len())).collect();
            while let Some((k, i)) = todo.pop() {
                if !needed.insert((k, i)) {
                    continue;
                }
                let l = &self.levels[k];
                for n in reads(&l.ctes[i].query) {
                    // (from its own query: the CTEs before it at its level (every one, in a WITH RECURSIVE), then below)
                    let before = &l.ctes[..if l.recursive { l.ctes.len() } else { i }];
                    let here = before.iter().position(|c| crate::text::ident(&c.alias.name) == n).map(|j| (k, j));
                    let below = if l.alone { None } else { self.find(&n, k) };
                    todo.extend(here.or(below));
                }
            }
            needed
        }
        /// `body` with the CTEs `needed` before it, as one query; `shown` is what is read at a moment, for an error.
        fn with(&self, shown: &str, needed: &BTreeSet<(usize, usize)>, body: &str) -> Result<ast::Query> {
            let (mut names, mut ctes) = (std::collections::HashSet::new(), vec![]);
            for (k, j) in needed {
                let c = &self.levels[*k].ctes[*j];
                ensure!(names.insert(crate::text::ident(&c.alias.name)), "{shown} AT (…): it reads two CTEs named {}; name them apart", c.alias.name);
                ctes.push(c.to_string());
            }
            let recursive = if needed.iter().any(|(k, _)| self.levels[*k].recursive) { "RECURSIVE " } else { "" };
            crate::expander::parse_query(&format!("WITH {recursive}{} {body}", ctes.join(", ")))
        }
        /// `pondra_at(c, …)` with `c` a CTE, or `pondra_at((SELECT …), …)` reading the query's CTEs, written out.
        fn put(&mut self, t: &mut ast::TableFactor) -> Result<()> {
            let q = match at_args(t) {
                Ok(Some((ast::Expr::Identifier(c), _, _))) => {
                    let n = crate::text::ident(c);
                    let Some((k, i)) = self.find(&n, self.levels.len()) else { return Ok(()) }; // (the lake's: `table_factor`)
                    // (in its own query, a CTE of a WITH RECURSIVE: written out, it would read itself AT (…) again)
                    if self.levels[k].recursive && self.levels.get(k + 1).is_some_and(|up| up.inside == Some(i)) {
                        return Err(crate::codes::coded("0A000", format!("{n} AT (…) in {n}'s own query: a recursive CTE reads itself as it is; read its tables AT (…) in it")));
                    }
                    let name = self.levels[k].ctes[i].alias.name.to_string();
                    self.with(&name, &self.needed(BTreeSet::from([n])), &format!("SELECT * FROM {name}"))?
                }
                Ok(Some((ast::Expr::Subquery(q), _, _))) => {
                    let needed = self.needed(reads(q));
                    if needed.is_empty() {
                        self.alone.push(&**q);
                        return Ok(());
                    }
                    self.with("(SELECT …)", &needed, &format!("SELECT * FROM ({q}) AS \"_q\""))?
                }
                _ => return Ok(()),
            };
            self.made += 1;
            if self.made > MOST_CTES {
                return Err(crate::codes::coded("54000", format!("its statement reads CTEs and subqueries at a moment, each with the CTEs it reads, more than {MOST_CTES} times")));
            }
            let q = Box::new(q);
            self.alone.push(&*q);
            if let ast::TableFactor::Table { args: Some(args), .. } = t {
                args.args[0] = ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr::Subquery(q)));
            }
            Ok(())
        }
    }
    impl ast::VisitorMut for Put {
        type Break = anyhow::Error;
        fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<Self::Break> {
            let at: *const ast::Query = q;
            let inside = self.levels.last().and_then(|l| l.bodies.iter().position(|b| *b == at));
            let (ctes, recursive) = q.with.as_ref().map_or((vec![], false), |w| (w.cte_tables.clone(), w.recursive));
            let bodies = q.with.iter().flat_map(|w| &w.cte_tables).map(|c| &*c.query as *const ast::Query).collect();
            self.levels.push(Level { ctes, bodies, recursive, inside, alone: self.alone.contains(&at) });
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<Self::Break> {
            self.levels.pop();
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, t: &mut ast::TableFactor) -> ControlFlow<Self::Break> {
            match self.put(t) {
                Ok(()) => ControlFlow::Continue(()),
                Err(e) => ControlFlow::Break(e),
            }
        }
    }
    let mut put = Put { levels: vec![], alone: vec![], made: 0 };
    match crate::walk::visit_mut(s, &mut put) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// The names a query reads, as tables or at a moment (`pondra_at(t, …)`), but the CTEs' it makes: a CTE's, to `ctes`.
fn reads(q: &ast::Query) -> std::collections::BTreeSet<String> {
    struct At {
        read: std::collections::BTreeSet<String>,
        made: std::collections::BTreeSet<String>,
    }
    impl ast::Visitor for At {
        type Break = ();
        fn pre_visit_query(&mut self, q: &ast::Query) -> std::ops::ControlFlow<()> {
            self.made.extend(q.with.iter().flat_map(|w| &w.cte_tables).map(|c| crate::text::ident(&c.alias.name)));
            std::ops::ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, t: &ast::TableFactor) -> std::ops::ControlFlow<()> {
            if let Ok(Some((ast::Expr::Identifier(i), _, _))) = at_args(t) {
                self.read.insert(crate::text::ident(i));
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut at = At { read: crate::redirect::read_names(q), made: Default::default() };
    let _ = crate::walk::visit(q, &mut at);
    at.read.into_iter().filter(|n| !at.made.contains(n)).collect()
}

/// The front's tree pass of this module (`front::Trees`), after every other: a subquery read at a moment (`pondra_at((SELECT
/// …), …)`, a CTE's too: `ctes`) named by its query as every pass left it, which the node reads as it reads a view at a
/// moment (`past::view`). A view's or a function's own statements keep their text, as the expander's do.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "past_names.queries", order: 90, looks: &[], run: queries } }

fn queries<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [ast::Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    use std::ops::ControlFlow;
    struct Put(bool);
    impl ast::VisitorMut for Put {
        type Break = anyhow::Error;
        fn post_visit_table_factor(&mut self, t: &mut ast::TableFactor) -> ControlFlow<Self::Break> {
            let spec = match at_args(t) {
                Ok(Some((ast::Expr::Subquery(q), at, expr))) => {
                    let ast::TableFactor::Table { alias, .. } = &*t else { return ControlFlow::Continue(()) };
                    let table = alias.as_ref().map_or_else(|| "(SELECT …)".to_string(), |a| a.name.to_string());
                    Spec { table, at, expr, within: None, query: Some(q.to_string()) }
                }
                Ok(_) => return ControlFlow::Continue(()),
                Err(e) => return ControlFlow::Break(e),
            };
            match named(t, &spec) {
                Ok(n) => self.0 |= n,
                Err(e) => return ControlFlow::Break(e),
            }
            ControlFlow::Continue(())
        }
    }
    Box::pin(async move {
        if !facts.sql.contains("pondra_at(") {
            return Ok(false);
        }
        let mut put = Put(false);
        for s in stmts.iter_mut().filter(|s| !matches!(s, ast::Statement::CreateMacro { .. } | ast::Statement::CreateFunction(_) | ast::Statement::CreateView(ast::CreateView { materialized: false, .. }))) {
            if let ControlFlow::Break(e) = crate::walk::visit_mut(s, &mut put) {
                return Err(e);
            }
        }
        Ok(put.0)
    })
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
                    let spec = Spec { table, at: self.at.into(), expr: self.expr.into(), within: Some(self.within.into()), query: None };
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
/// A query's (`queries`), as its query: what it reads may move too (`now()`, a file).
pub fn spelled(sql: &str) -> String {
    let one = |s: Spec| format!("{} AT ({} => {})", s.query.as_ref().map_or_else(|| s.table.clone(), |q| format!("({q})")), s.at.to_uppercase(), s.expr);
    names(sql).iter().filter_map(|n| Spec::of(n).ok()).map(one).collect::<Vec<_>>().join(" ")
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

    /// A subquery read at a moment in a FROM, after FROM, JOIN or a comma, its own tables' AT (…) in it: `pondra_at((…),
    /// …)`, its alias as written; one anywhere else, as written.
    #[test]
    fn a_subquerys_at_is_its_first_argument() {
        assert_eq!(syntax("SELECT * FROM (SELECT a FROM t AT (VERSION => 1)) AT (VERSION => 2) x"), "SELECT * FROM pondra_at((SELECT a FROM pondra_at(t, version =>  1) AS t), version =>  2) x");
        assert_eq!(syntax("SELECT * FROM a JOIN (WITH w AS (SELECT 1 AS id) SELECT id FROM w) AT (TIMESTAMP => now()) AS q ON true, (SELECT 1) AT (OFFSET => -5)"), "SELECT * FROM a JOIN pondra_at((WITH w AS (SELECT 1 AS id) SELECT id FROM w), timestamp =>  now()) AS q ON true, pondra_at((SELECT 1), offset =>  -5)");
        for sql in ["SELECT * FROM t WHERE id IN (SELECT id FROM u) AT (VERSION => 1)", "SELECT * FROM (a JOIN b ON true) AT (VERSION => 1)"] {
            assert_eq!(syntax(sql), sql);
        }
    }

    /// A CTE read at a moment is written out as a subquery with each CTE it reads, as the query has them where it reads
    /// it; a name a CTE's own query reads that only a later CTE has is the lake's; a recursive CTE read AT (…) in its own
    /// query is refused.
    #[test]
    fn a_ctes_at_is_its_query_with_those_it_reads() {
        let written = |sql: &str| {
            let mut q = crate::expander::parse_query(sql).unwrap();
            ctes(&mut q).map(|()| q.to_string())
        };
        let sql = "WITH a AS (SELECT * FROM t), c AS (SELECT * FROM a), z AS (SELECT 1) SELECT * FROM pondra_at(c, version => 3) AS c";
        assert!(written(sql).unwrap().contains("FROM pondra_at((WITH a AS (SELECT * FROM t), c AS (SELECT * FROM a) SELECT * FROM c), version => 3) AS c"), "{:?}", written(sql));
        let sql = "WITH a AS (SELECT 1 AS x) SELECT * FROM (WITH b AS (SELECT * FROM a) SELECT * FROM pondra_at(b, version => 2) AS b) AS s";
        assert!(written(sql).unwrap().contains("pondra_at((WITH a AS (SELECT 1 AS x), b AS (SELECT * FROM a) SELECT * FROM b), version => 2)"), "{:?}", written(sql));
        for sql in ["WITH t AS (SELECT * FROM pondra_at(t, version => 1) AS t) SELECT * FROM t", "SELECT * FROM pondra_at(t, version => 1) AS t"] {
            assert_eq!(written(sql).unwrap(), crate::expander::parse_query(sql).unwrap().to_string(), "the lake's t");
        }
        let sql = "WITH a AS (SELECT * FROM pondra_at(a, version => 2) AS a) SELECT * FROM pondra_at(a, version => 7) AS a";
        assert!(written(sql).unwrap().contains("FROM pondra_at((WITH a AS (SELECT * FROM pondra_at(a, version => 2) AS a) SELECT * FROM a), version => 7) AS a"), "the lake's a in a's own query, written out alone: {:?}", written(sql));
        let sql = "WITH c AS (SELECT 1 AS x) SELECT * FROM pondra_at((SELECT x FROM c), version => 1) AS q, pondra_at((SELECT 2), version => 1) AS r";
        assert!(written(sql).unwrap().contains("pondra_at((WITH c AS (SELECT 1 AS x) SELECT * FROM (SELECT x FROM c) AS \"_q\"), version => 1) AS q, pondra_at((SELECT 2), version => 1) AS r"), "{:?}", written(sql));
        let e = written("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM pondra_at(r, version => 1) AS r WHERE n < 3) SELECT * FROM r").unwrap_err();
        assert!(e.to_string().contains("r AT (…) in r's own query"), "{e}");
    }

    /// A view's query read at a moment: its tables by names of their own as they were, under their names or aliases;
    /// a view in it inlined; a table's own AT kept at its moment, within the view; a CTE's name and a file's as written.
    #[test]
    fn a_views_query_is_read_at_one_moment() {
        let own = format!("at:{}", B64.encode(serde_json::to_vec(&Spec { table: "c".into(), at: "version".into(), expr: "3".into(), within: None, query: None }).unwrap()));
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

    /// `pondra sql --at`: a version, a time (its quotes doubled) or seconds back wrap a query; a statement, or several, is
    /// refused (0A000).
    #[test]
    fn a_door_writes_at_around_a_query() {
        assert_eq!(at_query("SELECT 1 ;  ", "5").unwrap(), "SELECT * FROM (SELECT 1\n) AT (VERSION => 5) AS q");
        assert_eq!(at_query("SELECT 1", "2026-12-01 10:00:00").unwrap(), "SELECT * FROM (SELECT 1\n) AT (TIMESTAMP => '2026-12-01 10:00:00') AS q");
        assert_eq!(at_query("SELECT 'it''s;x' AS a", "it's").unwrap(), "SELECT * FROM (SELECT 'it''s;x' AS a\n) AT (TIMESTAMP => 'it''s') AS q");
        assert_eq!(at_query("select 1", "-30").unwrap(), "SELECT * FROM (select 1\n) AT (OFFSET => -30) AS q");
        assert_eq!(at_query("(SELECT 1)", "1").unwrap(), "SELECT * FROM ((SELECT 1)\n) AT (VERSION => 1) AS q");
        assert_eq!(at_query("SELECT 1 -- the first", "5").unwrap(), "SELECT * FROM (SELECT 1 -- the first\n) AT (VERSION => 5) AS q", "a comment at the end ends its line");
        for sql in ["INSERT INTO t VALUES (1)", "SHOW TABLES", "SELECT 1; SELECT 2", "DESCRIBE t"] {
            let e = at_query(sql, "5").unwrap_err();
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
            assert!(e.to_string().contains("AT reads a query"), "{e}");
        }
    }
}
