//! Measures at a changed context (semantic-layer-plan §4.1, N1; `l6/s3-plan.md`): `MEASURE(m) AT (ALL | ALL d, … |
//! VISIBLE | SET d = e | WHERE p)`, the four modifiers of Hyde and Fremlin's "Measures in SQL" (SIGMOD 2024).
//!
//! A use of a measure is worked out over its context: the group's keys (a term for each GROUP BY item) and the query's
//! WHERE (a term for each of its conjuncts), as Pondra reads every measure. A term is on each dimension it reads. The
//! modifiers change that context, left to right: `ALL` takes every term away (the view's own WHERE stays: it is the
//! view), `ALL d` the terms on `d`, `VISIBLE` puts the query's WHERE back, `SET d = e` takes the terms on `d` away and adds
//! `d = e`, `WHERE p` makes `p` the only term. `CURRENT d` in `e` or `p` is the group's value of `d`: a key of the query's
//! groups, or the value its WHERE pins `d` to (refused by name otherwise: a NULL there would be a silent wrong answer).
//!
//! The parser's hooks keep the form as calls, `pondra_at(MEASURE(m), pondra_all(d), pondra_visible())`, so a view's
//! stored text is still SQL; `shown` writes `AT (…)` back. The rewrite works each context out as one side query over
//! the view's base rows, grouped by the keys it keeps (and each `SET` dimension) and LEFT JOINed to the query's own groups
//! on them: one more scan of the rows for each context, never the groups times the rows. A context whose `WHERE` reads
//! the group (`day <= CURRENT day`) joins each group's keys to the rows it keeps instead: the groups times their rows.
use anyhow::Result;
use datafusion::sql::sqlparser::{
    ast::{self, Expr, Ident, OrderBy, SelectItem, TableFactor},
    dialect::GenericDialect,
    parser::{Parser, ParserError},
    tokenizer::Token,
};
use std::ops::ControlFlow;

use crate::measure_views::Definition;
use crate::measures::{self, Uses};
use crate::text;

/// The call a measure at a changed context is kept as, and its modifiers' calls.
pub(crate) const AT: &str = "pondra_at";
const ALL: &str = "pondra_all";
const VISIBLE: &str = "pondra_visible";
const SET: &str = "pondra_set";
const WHERE: &str = "pondra_where";
/// The range `ytd()` and `rolling()` keep over the time column: a SET that is not an equality.
const RANGE: &str = "pondra_range";
/// `CURRENT d`, inside `SET` and `WHERE`.
pub(crate) const CURRENT: &str = "pondra_current";

/// What the rewrite answers a measure use at a changed context with: the error code and its words.
fn refused(code: &'static str, words: impl Into<String>) -> anyhow::Error { crate::codes::coded(code, words.into()) }

// The text: `AT (…)` after an expression, read by a hook of the fallback dialect.

/// The passes `AT` adds: the infix hook after an expression, and `CURRENT d` where an expression starts.
pub(crate) fn passes() -> Vec<crate::passes::Pass> {
    use crate::passes::{Hook, Parse, Pass, Run};
    vec![
        Pass {
            name: "at.at",
            order: 51,
            words: vec!["at"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse {
                claims: "at (",
                reads: &[
                    "SELECT MEASURE(revenue) AT (ALL) FROM sales",
                    "SELECT region, MEASURE(revenue) / MEASURE(revenue) AT (ALL region) FROM sales GROUP BY region",
                    "SELECT MEASURE(revenue) AT (ALL region, day VISIBLE) FROM sales",
                    "CREATE VIEW v AS SELECT region, sum(x) AS MEASURE revenue, revenue AT (ALL region) AS MEASURE total FROM t",
                ],
                hook: Hook::Infix { next: at_next, read: at_read, settle: |_| {} },
            }),
        },
        Pass {
            name: "at.current",
            order: 52,
            words: vec!["current"],
            marks: vec![],
            literals: true,
            run: Run::Parse(Parse {
                claims: "current",
                reads: &["SELECT MEASURE(revenue) AT (SET year = CURRENT year - 1) FROM sales GROUP BY year"],
                hook: Hook::Prefix(current_read),
            }),
        },
    ]
}

fn word(t: &Token, w: &str) -> bool {
    matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w))
}

/// `AT (` ahead: it binds as `AT TIME ZONE` does, tighter than `*` and `/`, so `a / b AT (ALL)` is `a / (b AT (ALL))`.
fn at_next(p: &Parser) -> Option<u8> {
    let [a, b] = p.peek_tokens_ref::<2>().map(|t| &t.token);
    (word(a, "at") && matches!(b, Token::LParen)).then_some(41)
}

/// A call of one of ours, with these arguments.
fn call(name: &str, args: Vec<Expr>) -> Expr {
    let args = args.into_iter().map(|e| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))).collect();
    Expr::Function(ast::Function {
        name: ast::ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList { duplicate_treatment: None, args, clauses: vec![] }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// `AT (modifier …)` after `expr`: `pondra_at(expr, <a call for each modifier>)`.
fn at_read(p: &mut Parser, expr: &Expr) -> Option<Result<Expr, ParserError>> {
    at_next(p)?;
    p.next_token();
    p.next_token();
    Some(modifiers(p).map(|mods| call(AT, std::iter::once(expr.clone()).chain(mods).collect())))
}

/// The modifiers up to the `)` that closes `AT (`, each as its call.
fn modifiers(p: &mut Parser) -> Result<Vec<Expr>, ParserError> {
    let starts = |t: &Token| ["all", "visible", "set", "where"].iter().any(|w| word(t, w));
    let mut mods = vec![];
    loop {
        let t = p.peek_token_ref().token.clone();
        if matches!(t, Token::RParen) {
            p.next_token();
            break;
        }
        if word(&t, "all") {
            p.next_token();
            let mut dims = vec![];
            while !matches!(p.peek_token_ref().token, Token::RParen) && !starts(&p.peek_token_ref().token) {
                dims.push(Expr::Identifier(p.parse_identifier()?));
                if !p.consume_token(&Token::Comma) {
                    break;
                }
            }
            mods.push(call(ALL, dims));
        } else if word(&t, "visible") {
            p.next_token();
            mods.push(call(VISIBLE, vec![]));
        } else if word(&t, "set") {
            p.next_token();
            loop {
                let d = p.parse_identifier()?;
                p.expect_token(&Token::Eq)?;
                let e = p.parse_expr()?;
                mods.push(call(SET, vec![Expr::Identifier(d), e]));
                if !p.consume_token(&Token::Comma) {
                    break;
                }
            }
        } else if word(&t, "where") {
            p.next_token();
            let e = p.parse_expr()?;
            mods.push(call(WHERE, vec![e]));
        } else {
            return p.expected("ALL, VISIBLE, SET or WHERE inside AT (…)", p.peek_token());
        }
    }
    if mods.is_empty() {
        return p.expected("a modifier inside AT (): ALL, VISIBLE, SET or WHERE", p.peek_token());
    }
    Ok(mods)
}

/// Whether `sql` may hold `AT (…)` after a measure or `CURRENT d`, so the measure rewrite runs and refuses either by name where
/// it means nothing (rather than the engine's "invalid function").
pub(crate) fn wanted(sql: &str) -> bool {
    static AT_LOOK: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)\bAT\s*\(\s*(ALL|VISIBLE|SET|WHERE)\b|\bpondra_(at|current)\s*\(").expect("a regex")
    });
    static CURRENT_LOOK: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\bCURRENT\s+([a-z_][a-z0-9_]*)").expect("a regex"));
    AT_LOOK.is_match(sql) || CURRENT_LOOK.captures_iter(sql).any(|c| !NOT_A_DIMENSION.iter().any(|n| c[1].eq_ignore_ascii_case(n)))
}

/// The words after `CURRENT` that are SQL's own (`CURRENT ROW`, `CURRENT DATE`, `WHERE CURRENT OF c`), never a dimension.
const NOT_A_DIMENSION: &[&str] = &["row", "rows", "date", "time", "timestamp", "user", "role", "schema", "catalog", "of", "value", "path"];

/// `CURRENT d` where an expression starts: `pondra_current(d)`.
fn current_read(p: &mut Parser) -> Option<Result<Expr, ParserError>> {
    let [a, b] = p.peek_tokens_ref::<2>().map(|t| &t.token);
    let named = match b {
        Token::Word(w) => w.quote_style.is_some() || !NOT_A_DIMENSION.iter().any(|n| w.value.eq_ignore_ascii_case(n)),
        _ => false,
    };
    if !word(a, "current") || !named {
        return None;
    }
    p.next_token();
    Some(p.parse_identifier().map(|d| call(CURRENT, vec![Expr::Identifier(d)])))
}

// Back to the text: `AT (…)` and `CURRENT d` for SHOW CREATE and every listing of a measure.

/// `sql` with each of our calls written as the text it was read from.
pub fn shown(sql: &str) -> String {
    if !sql.contains("pondra_") {
        return sql.to_string();
    }
    let code = text::code_mask(sql);
    let mut out = String::new();
    let mut i = 0;
    while i < sql.len() {
        let rest = &sql[i..];
        let at_word = code[i] && (i == 0 || !sql.as_bytes()[i - 1].is_ascii_alphanumeric() && sql.as_bytes()[i - 1] != b'_');
        let hit = [AT, CURRENT, ALL, VISIBLE, SET, WHERE, RANGE].into_iter().find(|n| at_word && rest.len() > n.len() && rest[..n.len()].eq_ignore_ascii_case(n) && rest.as_bytes()[n.len()] == b'(');
        let Some(name) = hit else {
            let c = rest.chars().next().unwrap_or(' ');
            out.push(c);
            i += c.len_utf8();
            continue;
        };
        let open = i + name.len();
        let Some(close) = text::close_of(sql, &code, open) else {
            out.push_str(rest);
            break;
        };
        let args: Vec<String> = split_args(&sql[open + 1..close], &code[open + 1..close]).into_iter().map(|a| shown(a.trim())).collect();
        out.push_str(&match name {
            AT => format!("{} AT ({})", args.first().map_or("", String::as_str), args[1..].join(" ")),
            CURRENT => format!("CURRENT {}", args.join(", ")),
            ALL if args.is_empty() => "ALL".to_string(),
            ALL => format!("ALL {}", args.join(", ")),
            VISIBLE => "VISIBLE".to_string(),
            SET => format!("SET {} = {}", args.first().map_or("", String::as_str), args.get(1).map_or("", String::as_str)),
            RANGE => format!("SET {} WHERE {}", args.first().map_or("", String::as_str), args[1..].join(", ")),
            _ => format!("WHERE {}", args.join(", ")),
        });
        i = close + 1;
    }
    out
}

/// The arguments of a call's text, split at its commas that are code and not inside parentheses.
fn split_args<'a>(args: &'a str, code: &[bool]) -> Vec<&'a str> {
    if args.trim().is_empty() {
        return vec![];
    }
    let (mut parts, mut depth, mut start) = (vec![], 0i32, 0);
    for (i, b) in args.bytes().enumerate() {
        if !code[i] {
            continue;
        }
        match b {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth -= 1,
            b',' if depth == 0 => {
                parts.push(&args[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&args[start..]);
    parts
}

// The tree: what a call holds.

/// One modifier, as the call keeps it.
#[derive(Clone, Debug)]
pub(crate) enum Modifier {
    All(Vec<String>),
    Visible,
    Set(String, Expr),
    Where(Expr),
    // The time column's own conditions taken off as SET takes them, then the range kept: ytd()'s and rolling()'s.
    Range(String, Expr),
}

/// The name of a call of ours, when `e` is one.
fn ours(e: &Expr) -> Option<(String, Vec<&Expr>)> {
    let Expr::Function(f) = e else { return None };
    let name = text::object(&f.name).to_lowercase();
    if !name.starts_with("pondra_") {
        return None;
    }
    let args = match &f.args {
        ast::FunctionArguments::List(l) => l.args.iter().filter_map(|a| match a {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        }).collect(),
        _ => vec![],
    };
    Some((name, args))
}

/// Is `e` a measure at a changed context (`pondra_at(…)`)?
pub(crate) fn is_at(e: &Expr) -> bool { ours(e).is_some_and(|(n, _)| n == AT) }

/// The measure a use at a changed context reads (`revenue` of `revenue AT (ALL region)`), when `e` is one.
pub(crate) fn at_measure(e: &Expr) -> Option<&Expr> { ours(e).filter(|(n, _)| n == AT).and_then(|(_, args)| args.first().copied()) }

/// Does `e`, or anything inside it, hold `AT (…)`?
pub(crate) fn holds_at(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |x| if is_at(x) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}

/// Does `e`, or anything inside it, hold `CURRENT d`?
fn holds_current(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |x| if ours(x).is_some_and(|(n, _)| n == CURRENT) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
}

/// `pondra_at(use, mods…)` taken apart: the use and its modifiers, in the order written.
pub(crate) fn parts(e: &Expr) -> Result<Option<(Expr, Vec<Modifier>)>> {
    let Some((name, args)) = ours(e) else { return Ok(None) };
    if name != AT {
        return Ok(None);
    }
    let Some((first, rest)) = args.split_first() else { return Err(refused("42601", "AT (…) follows a measure")) };
    let mut mods = vec![];
    for m in rest {
        let Some((n, a)) = ours(m) else { return Err(refused("42601", format!("AT (…) holds ALL, VISIBLE, SET or WHERE, not {m}"))) };
        let name_of = |x: &Expr| match x {
            Expr::Identifier(i) => Ok(text::ident(i)),
            other => Err(refused("42601", format!("AT (…): {other} is not a dimension's name"))),
        };
        mods.push(match (n.as_str(), a.as_slice()) {
            (ALL, dims) => Modifier::All(dims.iter().map(|d| name_of(d)).collect::<Result<_>>()?),
            (VISIBLE, []) => Modifier::Visible,
            (SET, [d, e]) => Modifier::Set(name_of(d)?, (*e).clone()),
            (WHERE, [p]) => Modifier::Where((*p).clone()),
            (RANGE, [d, p]) => Modifier::Range(name_of(d)?, (*p).clone()),
            _ => return Err(refused("42601", format!("AT (…) holds ALL, VISIBLE, SET or WHERE, not {m}"))),
        });
    }
    Ok(Some(((*first).clone(), mods)))
}

/// The call for a use and its modifiers.
fn joined(use_: Expr, mods: &[Modifier]) -> Expr {
    if mods.is_empty() {
        return use_;
    }
    let mut args = vec![use_];
    args.extend(mods.iter().map(|m| match m {
        Modifier::All(dims) => call(ALL, dims.iter().map(|d| Expr::Identifier(Ident::new(d))).collect()),
        Modifier::Visible => call(VISIBLE, vec![]),
        Modifier::Set(d, e) => call(SET, vec![Expr::Identifier(Ident::new(d)), e.clone()]),
        Modifier::Where(p) => call(WHERE, vec![p.clone()]),
        Modifier::Range(d, p) => call(RANGE, vec![Expr::Identifier(Ident::new(d)), p.clone()]),
    }));
    call(AT, args)
}

// Short spellings of `AT` over the time column (S3-9, ETL/BI §4.1 and §4.9, his yes 12-14 18:32): `ytd(m)`,
// `previous(m, 'year')` and `rolling(m, '12 months')`, each with `time => 'ship_day'` for another date (DX2). Each is
// `m AT (…)` and nothing more: the rewrite expands it where AT is read, and the text keeps it as written.

/// The names of the short spellings.
const SPELLED: [&str; 3] = ["ytd", "previous", "rolling"];

/// `e` as the `AT` it spells (`pondra_at(m, modifier)`), when it is `ytd`, `previous` or `rolling` over a measure
/// (`measure` says which first arguments are one): None for anything else, a call of one of those names over something
/// else among it (a function of the user's of that name still runs, and so does one called by its schema's name). `t` is
/// the time column: `time => '…'`, else the view's (`ALTER VIEW v SET (time = 'day')`).
pub(crate) fn spelled(d: &Definition, alias: &str, e: &Expr, measure: &dyn Fn(&Expr) -> Result<bool>) -> Result<Option<Expr>> { spell(d, alias, e, measure, true) }

/// `spelled`; with `timed` false, a view's that may say its time column later (`checked`): its words are read and refused
/// where wrong all the same, and the time column is asked for where a query reads it.
fn spell(d: &Definition, alias: &str, e: &Expr, measure: &dyn Fn(&Expr) -> Result<bool>, timed: bool) -> Result<Option<Expr>> {
    let Expr::Function(f) = e else { return Ok(None) };
    let ([name], ast::FunctionArguments::List(list)) = (f.name.0.as_slice(), &f.args) else { return Ok(None) };
    let name = name.as_ident().map(text::ident).unwrap_or_default();
    if !SPELLED.contains(&name.as_str()) || f.filter.is_some() || f.over.is_some() || !f.within_group.is_empty() {
        return Ok(None);
    }
    let (mut plain, mut time) = (vec![], None);
    for a in &list.args {
        match a {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x)) => plain.push(x),
            ast::FunctionArg::Named { name: n, arg: ast::FunctionArgExpr::Expr(x), .. } if text::ident(n) == "time" => time = Some(x),
            _ => return Ok(None),
        }
    }
    let Some((&first, rest)) = plain.split_first() else { return Ok(None) };
    if !measure(first)? {
        // (measures in an expression, a ratio's: AT takes one measure, and so do these)
        let mut inside = false;
        let _ = crate::walk::visit_expressions(first, |x| match measure(x) {
            Ok(true) => {
                inside = true;
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        });
        return match inside {
            true => Err(refused("42883", format!("{name}() takes one measure, not {first}: make it a measure of the view (… AS MEASURE ratio), then {name}(ratio)"))),
            false => Ok(None),
        };
    }
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() || f.null_treatment.is_some() {
        return Err(refused("42601", format!("{name}({first}, …) takes a measure and a length: DISTINCT, ORDER BY or a null treatment is the measure's own, in the view")));
    }
    let forms = "ytd(m), previous(m, 'year') or rolling(m, '12 months'), with time => 'day' for another date";
    let length = match (name.as_str(), rest) {
        ("ytd", []) => None,
        ("previous" | "rolling", [u]) => Some(length(&name, u)?),
        _ => return Err(refused("42883", format!("{name}() is {forms}"))),
    };
    let t = match time {
        Some(Expr::Value(v)) => match &v.value {
            ast::Value::SingleQuotedString(t) if d.dimensions.iter().any(|(n, _)| n == t) => t.clone(),
            ast::Value::SingleQuotedString(t) => {
                let all = d.dimensions.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
                return Err(refused("42703", format!("{name}(…, time => '{t}'): {} has no column {t} (its columns: {all})", if alias.is_empty() { "the view" } else { alias })));
            }
            _ => return Err(refused("22023", format!("{name}(…, time => …) names the time column as a string: time => 'ship_day'"))),
        },
        Some(_) => return Err(refused("22023", format!("{name}(…, time => …) names the time column as a string: time => 'ship_day'"))),
        None => match d.time.clone() {
            Some(t) => t,
            None if !timed => return Ok(None), // (its words are right; the time column is asked for where it is read)
            None => {
                let view = if alias.is_empty() { "its view" } else { alias };
                return Err(refused("42P17", format!("{name}({first}) runs over the time column of {view}, which has none: ALTER VIEW {} SET (time = 'day'), or {name}({first}, time => 'day')", if alias.is_empty() { "…" } else { alias })));
            }
        },
    };
    let (dimension, t) = (t.clone(), measures::ident_of(&t).to_string()); // (its name, and as SQL writes it)
    let current = format!("{CURRENT}({t})");
    let condition = match (name.as_str(), length) {
        ("previous", Some(len)) => format!("{current} - INTERVAL '{len}'"),
        ("rolling", Some(len)) => format!("{t} > {current} - INTERVAL '{len}' AND {t} <= {current}"),
        _ => format!("{t} >= date_trunc('year', {current}) AND {t} <= {current}"),
    };
    let x = Parser::new(&GenericDialect {}).try_with_sql(&condition)?.parse_expr()?;
    let modifier = match name.as_str() {
        "previous" => Modifier::Set(dimension, x),
        _ => Modifier::Range(dimension, x),
    };
    Ok(Some(joined(first.clone(), &[modifier])))
}

/// The length a `previous` or `rolling` names (`'year'`, `'12 months'`, `'2 quarters'`), as an interval's words: a
/// quarter is three months.
fn length(name: &str, e: &Expr) -> Result<String> {
    let words = match e {
        Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(w) => Some(w.trim().to_lowercase()),
            _ => None,
        },
        _ => None,
    };
    let bad = || refused("22023", format!("{name}(m, {e}): the length is a string of a count and a unit, 'year', '12 months' or '2 quarters' (units: day, week, month, quarter, year)"));
    let words = words.ok_or_else(bad)?;
    let (n, unit) = match words.split_once(char::is_whitespace) {
        Some((n, u)) => (n.parse::<u32>().map_err(|_| bad())?, u.trim()),
        None => (1, words.as_str()),
    };
    let unit = unit.strip_suffix('s').unwrap_or(unit);
    match unit {
        _ if n == 0 => Err(bad()),
        "quarter" => n.checked_mul(3).map(|m| format!("{m} months")).ok_or_else(bad),
        "day" | "week" | "month" | "year" => Ok(format!("{n} {unit}{}", if n == 1 { "" } else { "s" })),
        _ => Err(bad()),
    }
}

/// Does `e`, or anything inside it, call a short spelling over a measure (`measure` says which first arguments are one)?
/// One whose arguments are wrong counts too: the rewrite refuses it by name.
fn holds_spelled(d: &Definition, e: &Expr, measure: &dyn Fn(&Expr) -> Result<bool>) -> bool {
    crate::walk::visit_expressions(e, |x| match spelled(d, "", x, measure) {
        Ok(None) => ControlFlow::Continue(()),
        _ => ControlFlow::Break(()),
    })
    .is_break()
}

/// Is `e` a measure of the view as the view's own text names one (`own_measure`)?
fn own(d: &Definition) -> impl Fn(&Expr) -> Result<bool> + '_ { move |e| Ok(own_measure(d, e).is_ok()) }

// A view's measures that hold `AT`: a use of one is its expression, with the measures it names as uses.

/// Does measure `name` hold `AT`, itself or through a measure it names? One that names a semi-additive measure
/// (`over_time`) is taken as one too: its parts are worked out apart, that one at its own times.
pub(crate) fn measure_holds_at(d: &Definition, name: &str) -> bool {
    fn holds(d: &Definition, name: &str, path: &mut Vec<String>) -> bool {
        if path.iter().any(|p| p == name) {
            return false; // (a loop: `measures::shape` refuses it)
        }
        let Some((_, e)) = d.measures.iter().find(|(n, _)| n == name) else { return false };
        if holds_at(e) || holds_spelled(d, e, &own(d)) || (!path.is_empty() && d.over_time.contains_key(name)) {
            return true;
        }
        path.push(name.to_string());
        let found = named_measures(d, e).iter().any(|m| holds(d, m, path));
        path.pop();
        found
    }
    holds(d, name, &mut vec![])
}

/// The measures an expression of a view names bare.
fn named_measures(d: &Definition, e: &Expr) -> Vec<String> {
    let mut out = vec![];
    let _ = crate::walk::visit_expressions(e, |x| {
        if let Expr::Identifier(i) = x {
            let n = text::ident(i);
            if d.measures.iter().any(|(m, _)| *m == n) {
                out.push(n);
            }
        }
        ControlFlow::<()>::Continue(())
    });
    out
}

/// Measure `name` as a query uses it, with the modifiers `outer` put before its own: a measure without `AT` is
/// `MEASURE(name) AT (outer)`, and one with is its expression, each part lifted (`(a AT (m2)) AT (m1)` is
/// `a AT (m1 m2)`; a ratio at a context is each of its measures at it). A semi-additive measure the query's groups
/// don't hold the time of (`semi`) is `MEASURE(name) AT ()`: the query's own context, in a side query of its own.
fn lifted(d: &Definition, alias: &str, name: &str, outer: &[Modifier], semi: &dyn Fn(&str) -> Result<bool>) -> Result<Expr> {
    if !measure_holds_at(d, name) {
        if outer.is_empty() && semi(name)? {
            return Ok(call(AT, vec![measures::call_of(name)]));
        }
        return Ok(joined(measures::call_of(name), outer));
    }
    let (_, e) = d.measures.iter().find(|(n, _)| n == name).ok_or_else(|| refused("42703", format!("no measure {name}")))?;
    let e = e.clone();
    replaced(&e, &mut |x| {
        let spelt = spelled(d, alias, x, &own(d))?; // (`ytd(revenue)` in the view's own text: `revenue AT (…)`)
        let x = spelt.as_ref().unwrap_or(x);
        if let Some((inner, mods)) = parts(x)? {
            let m = own_measure(d, &inner)?;
            return Ok(Some(lifted(d, alias, &m, &[outer, &mods[..]].concat(), semi)?));
        }
        match x {
            Expr::Identifier(i) if d.measures.iter().any(|(m, _)| *m == text::ident(i)) => Ok(Some(lifted(d, alias, &text::ident(i), outer, semi)?)),
            _ => Ok(None),
        }
    })
}

/// The measure of the view an `AT` follows in the view's own text: its bare name, or `MEASURE(name)`.
pub(crate) fn own_measure(d: &Definition, e: &Expr) -> Result<String> {
    let name = match e {
        Expr::Identifier(i) => Some(text::ident(i)),
        Expr::Nested(inner) => return own_measure(d, inner),
        other => measures::called(other),
    };
    name.filter(|n| d.measures.iter().any(|(m, _)| m == n)).ok_or_else(|| refused("42601", format!("AT (…) follows a measure of the view, not {e}")))
}

/// `e` with each outermost part `f` answers for replaced by its answer, which isn't walked again. Subqueries are left
/// alone: they have their own rewrite.
pub(crate) fn replaced(e: &Expr, f: &mut dyn FnMut(&Expr) -> Result<Option<Expr>>) -> Result<Expr> {
    struct Outer<'a> {
        f: &'a mut dyn FnMut(&Expr) -> Result<Option<Expr>>,
        depth: usize,
        made: Vec<Expr>,
    }
    impl ast::VisitorMut for Outer<'_> {
        type Break = anyhow::Error;
        fn pre_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<anyhow::Error> {
            self.depth += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<anyhow::Error> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, x: &mut Expr) -> ControlFlow<anyhow::Error> {
            if self.depth > 0 {
                return ControlFlow::Continue(());
            }
            match (self.f)(x) {
                Ok(Some(new)) => {
                    // (a name with nothing inside, so the walk doesn't go into what replaced it; put in place after)
                    *x = Expr::Identifier(Ident::new(format!("{PLACE}{}", self.made.len())));
                    self.made.push(new);
                    ControlFlow::Continue(())
                }
                Ok(None) => ControlFlow::Continue(()),
                Err(e) => ControlFlow::Break(e),
            }
        }
    }
    let mut out = e.clone();
    let mut outer = Outer { f, depth: 0, made: vec![] };
    if let ControlFlow::Break(err) = crate::walk::visit_mut(&mut out, &mut outer) {
        return Err(err);
    }
    let made = outer.made;
    if made.is_empty() {
        return Ok(out);
    }
    let _ = crate::walk::visit_expressions_mut(&mut out, |x: &mut Expr| {
        if let Expr::Identifier(i) = x {
            if let Some(n) = i.value.strip_prefix(PLACE).and_then(|n| n.parse::<usize>().ok()) {
                *x = Expr::Nested(Box::new(made[n].clone()));
            }
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(out)
}

/// The name a part waits under while `replaced` walks.
const PLACE: &str = "__pondra_at_part_";

// The rewrite of a query's SELECT that holds `AT`.

/// Each use in a query's SELECT of a measure that holds `AT` written as its expression (`lifted`), and each `AT` after a
/// use checked and lifted. Returns whether the SELECT holds `AT` then.
pub(crate) fn lift_select(d: &Definition, alias: &str, s: &mut ast::Select, order: Option<&mut OrderBy>, routine: &dyn Fn(&str) -> bool) -> Result<bool> {
    let uses = Uses::new(d, alias, None, routine);
    let measure = |e: &Expr| -> Result<bool> { Ok(uses.use_of(e)?.is_some()) };
    let at = |e: &Expr| holds_at(e) || holds_spelled(d, e, &measure);
    if s.selection.as_ref().is_some_and(at) {
        return Err(refused("0A000", "AT (…) gives a measure's value: use it in the SELECT list, HAVING or ORDER BY, not WHERE"));
    }
    if let ast::GroupByExpr::Expressions(g, _) = &s.group_by {
        if g.iter().any(at) {
            return Err(refused("0A000", "AT (…) gives a measure's value, which can't group rows: group by a dimension"));
        }
    }
    // A semi-additive measure is plain where the query groups by the time column itself (one time a group); elsewhere
    // its value is the one at the group's own times, worked out apart (`over_time`).
    let items: Vec<(Expr, Option<String>)> = s.projection.iter().filter_map(|i| match i {
        SelectItem::UnnamedExpr(e) => Some((e.clone(), None)),
        SelectItem::ExprWithAlias { expr, alias } => Some((expr.clone(), Some(text::ident(alias)))),
        _ => None,
    }).collect();
    let keys: Vec<String> = match &s.group_by {
        ast::GroupByExpr::Expressions(g, _) if !g.is_empty() => g.iter().map(|e| grouped(e, &items, d).map(|e| key_text(&e, alias, d))).collect::<Result<_>>()?,
        _ => items.iter().map(|(e, _)| key_text(e, alias, d)).collect(),
    };
    let semi = |m: &str| -> Result<bool> {
        match time_of(d, m, alias)? {
            Some(t) => Ok(!keys.contains(&format!("dimension {t}"))),
            None => Ok(false),
        }
    };
    let mut lift = |x: &Expr| -> Result<Option<Expr>> {
        let spelt = spelled(d, alias, x, &measure)?; // (`ytd(MEASURE(revenue))`: `MEASURE(revenue) AT (…)`)
        let x = spelt.as_ref().unwrap_or(x);
        if let Some((inner, mods)) = parts(x)? {
            let Some(m) = uses.use_of(&inner)? else { return Err(refused("42601", format!("AT (…) follows a measure of {alias}, not {inner}"))) };
            return Ok(Some(lifted(d, alias, &m, &mods, &semi)?));
        }
        match uses.use_of(x)? {
            Some(m) if measure_holds_at(d, &m) || semi(&m)? => Ok(Some(lifted(d, alias, &m, &[], &semi)?)),
            _ => Ok(None),
        }
    };
    let mut any = false;
    for item in s.projection.iter_mut() {
        let (e, unnamed) = match item {
            SelectItem::UnnamedExpr(e) => (e.clone(), true),
            SelectItem::ExprWithAlias { expr, .. } => (expr.clone(), false),
            _ => continue,
        };
        let new = replaced(&e, &mut lift)?;
        if !holds_at(&new) {
            continue;
        }
        any = true;
        match item {
            // (named as written: `MEASURE(revenue) AT (ALL)`, or a measure's own name)
            SelectItem::UnnamedExpr(_) if unnamed => {
                let name = uses.use_of(&e)?.unwrap_or_else(|| shown(&e.to_string()));
                *item = SelectItem::ExprWithAlias { expr: new, alias: measures::ident_of(&name) };
            }
            SelectItem::ExprWithAlias { expr, .. } => *expr = new,
            _ => {}
        }
    }
    let mut rest: Vec<&mut Expr> = s.having.iter_mut().chain(s.qualify.iter_mut()).collect();
    rest.extend(measures::order_terms(order));
    for e in rest {
        let new = replaced(e, &mut lift)?;
        if holds_at(&new) {
            any = true;
            *e = new;
        }
    }
    Ok(any)
}

/// Where one context leaves the query's terms: which of the groups' keys and of the WHERE's conjuncts it keeps.
struct Context {
    keys: Vec<bool>,
    wheres: Vec<bool>,
    terms: Vec<Term>,
}

/// A term a modifier adds: `SET d = e` (`set` is d) or `WHERE p`, `CURRENT` in it still to read; the dimensions it is on.
struct Term {
    dims: std::collections::HashSet<String>,
    set: Option<String>,
    expr: Expr,
}

/// What the query's WHERE pins a dimension to: `d = literal` (either way round), for `CURRENT d` when d isn't grouped.
fn pins(wheres: &[Expr], alias: &str, d: &Definition) -> std::collections::HashMap<String, Expr> {
    let mut out = std::collections::HashMap::new();
    let literal = |e: &Expr| matches!(e, Expr::Value(_) | Expr::TypedString(_));
    for w in wheres {
        if let Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } = w {
            for (a, b) in [(left, right), (right, left)] {
                if let Some(dim) = key_text(a, alias, d).strip_prefix("dimension ") {
                    if literal(b) {
                        out.entry(dim.to_string()).or_insert_with(|| (**b).clone());
                    }
                }
            }
        }
    }
    out
}

/// One context of the query: its modifiers, and the measures worked out at it.
struct Side {
    mods: Vec<Modifier>,
    text: String,
    measures: Vec<String>,
    /// Its measures are semi-additive (`over_time`): worked out at each time first, unless its groups hold the time.
    over: bool,
}

/// What a part of the query's own groups is: a measure of the view, or another aggregate (`count(*)`).
enum Atom {
    Measure(String),
    Aggregate(Expr),
}

/// Rewrites a SELECT that reads a view with measures and holds `AT` (after `lift_select`): the query's groups (`q`,
/// their keys and the measures and aggregates it uses), and a side query for each context, LEFT JOINed on the keys it
/// keeps. The SELECT's items, HAVING (a WHERE now), QUALIFY and ORDER BY read their columns.
pub(crate) fn rewrite(d: &Definition, alias: &str, s: &mut ast::Select, order: Option<&mut OrderBy>, routine: &dyn Fn(&str) -> bool, kept: Option<Expr>) -> Result<()> {
    if s.from.len() != 1 || !s.from[0].joins.is_empty() {
        return Err(refused("0A000", "a query with measures reads its view alone: join inside the view, where its joins are checked"));
    }
    if s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))) {
        return Err(refused("42803", "name the dimensions beside a measure: a * can't be used with one")); // (as measures::rewrite's, 12-06 audit L14)
    }
    let uses = Uses::new(d, alias, None, routine);
    let measured = |e: &Expr| -> bool {
        crate::walk::visit_expressions(e, |x| {
            let hit = is_at(x) || uses.use_of(x).ok().flatten().is_some() || measures::is_aggregate_call(x);
            if hit { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        }).is_break()
    };
    // The groups: GROUP BY's expressions (a position or an item's name is that item's), or the items that read no measure.
    let items: Vec<(Expr, Option<String>)> = s.projection.iter().filter_map(|i| match i {
        SelectItem::UnnamedExpr(e) => Some((e.clone(), None)),
        SelectItem::ExprWithAlias { expr, alias } => Some((expr.clone(), Some(text::ident(alias)))),
        _ => None,
    }).collect();
    let plain_items = || items.iter().filter(|(e, _)| !measured(e)).map(|(e, _)| e.clone()).collect::<Vec<_>>();
    let group: Vec<Expr> = match &s.group_by {
        ast::GroupByExpr::All(_) => plain_items(),
        ast::GroupByExpr::Expressions(g, m) => {
            if !m.is_empty() {
                return Err(refused("0A000", "AT (…) with ROLLUP, CUBE or GROUPING SETS isn't taken yet: group by the dimensions"));
            }
            if g.is_empty() {
                plain_items()
            } else {
                g.iter().map(|e| grouped(e, &items, d)).collect::<Result<_>>()?
            }
        }
    };
    let wheres: Vec<Expr> = s.selection.iter().flat_map(conjuncts).collect();
    // The parts: each use, aggregate and key the items, HAVING, QUALIFY and ORDER BY read, as a column of `q` or a side.
    let mut atoms: Vec<Atom> = vec![];
    let mut sides: Vec<Side> = vec![];
    let group_text: Vec<String> = group.iter().map(|g| key_text(g, alias, d)).collect();
    let mut part = |x: &Expr| -> Result<Option<Expr>> {
        if let Some((inner, mods)) = parts(x)? {
            let Some(m) = uses.use_of(&inner)? else { return Err(refused("42601", format!("AT (…) follows a measure of {alias}, not {inner}"))) };
            // (a semi-additive measure's context is a side of its own: its measures are worked out at each time first)
            let over = time_of(d, &m, alias)?.is_some();
            let text = joined(Expr::value(ast::Value::Null), &mods).to_string() + if over { " over_time" } else { "" };
            let c = match sides.iter().position(|s| s.text == text) {
                Some(c) => c,
                None => {
                    sides.push(Side { mods, text, measures: vec![], over });
                    sides.len() - 1
                }
            };
            let side = &mut sides[c];
            let j = side.measures.iter().position(|n| *n == m).unwrap_or_else(|| {
                side.measures.push(m.clone());
                side.measures.len() - 1
            });
            return Ok(Some(column(&format!("__pondra_at{c}"), &format!("__v{j}"))));
        }
        let atom = match uses.use_of(x)? {
            Some(m) => Some(Atom::Measure(m)),
            None if measures::is_aggregate_call(x) => Some(Atom::Aggregate(x.clone())),
            None => None,
        };
        if let Some(a) = atom {
            let same = |b: &Atom| match (&a, b) {
                (Atom::Measure(x), Atom::Measure(y)) => x == y,
                (Atom::Aggregate(x), Atom::Aggregate(y)) => x.to_string() == y.to_string(),
                _ => false,
            };
            let n = atoms.iter().position(same).unwrap_or_else(|| {
                atoms.push(a);
                atoms.len() - 1
            });
            return Ok(Some(column("__pondra_q", &format!("__u{n}"))));
        }
        let t = key_text(x, alias, d);
        Ok(group_text.iter().position(|g| *g == t).map(|i| column("__pondra_q", &format!("__k{i}"))))
    };
    let mut projection = vec![];
    for (e, name) in &items {
        let new = replaced(e, &mut part)?;
        let name = match name {
            Some(n) => n.clone(),
            None => uses.use_of(e)?.or_else(|| plain_name(e)).unwrap_or_else(|| shown(&e.to_string())),
        };
        projection.push(SelectItem::ExprWithAlias { expr: new, alias: measures::ident_of(&name) });
    }
    let having = s.having.as_ref().map(|h| replaced(h, &mut part)).transpose()?;
    let qualify = s.qualify.as_ref().map(|q| replaced(q, &mut part)).transpose()?;
    let mut order_new = vec![];
    if let Some(o) = &order {
        if let ast::OrderByKind::Expressions(list) = &o.kind {
            for t in list {
                // (a name of the query's own column stays: ORDER BY share)
                let own = matches!(&t.expr, Expr::Identifier(i) if items.iter().any(|(_, n)| n.as_deref() == Some(text::ident(i).as_str())));
                order_new.push(if own { t.expr.clone() } else { replaced(&t.expr, &mut part)? });
            }
        }
    }
    drop(part);
    // `q`: the query's own groups, over the base rows its WHERE keeps.
    let dims_of = |exprs: &[&Expr]| -> std::collections::HashSet<String> {
        let mut out = std::collections::HashSet::new();
        for e in exprs {
            let _ = crate::walk::visit_expressions(*e, |x| {
                let n = match x {
                    Expr::Identifier(i) => Some(text::ident(i)),
                    Expr::CompoundIdentifier(p) => p.last().map(text::ident),
                    _ => None,
                };
                if let Some(n) = n.filter(|n| d.dimensions.iter().any(|(dn, _)| dn == n)) {
                    out.insert(n);
                }
                ControlFlow::<()>::Continue(())
            });
        }
        out
    };
    let aggregates: Vec<&Expr> = atoms.iter().filter_map(|a| match a {
        Atom::Aggregate(e) => Some(e),
        Atom::Measure(_) => None,
    }).collect();
    let q_dims = dims_of(&group.iter().chain(&wheres).chain(kept.iter()).chain(aggregates.iter().copied()).collect::<Vec<_>>());
    let q_measures: Vec<String> = atoms.iter().filter_map(|a| match a {
        Atom::Measure(m) => Some(m.clone()),
        Atom::Aggregate(_) => None,
    }).collect();
    let (q_base, q_over) = measures::base(d, &q_dims, &q_measures, alias)?;
    let mut q_items: Vec<SelectItem> = group.iter().enumerate().map(|(i, g)| named(g.clone(), &format!("__k{i}"))).collect();
    for (n, a) in atoms.iter().enumerate() {
        let e = match a {
            Atom::Measure(m) => Expr::Nested(Box::new(q_over[m].clone())),
            Atom::Aggregate(e) => e.clone(),
        };
        q_items.push(named(e, &format!("__u{n}")));
    }
    if q_items.is_empty() {
        q_items.push(named(measures::count_star(), "__pondra_n")); // (one row in all, as an aggregate over no groups)
    }
    let q = grouped_select(q_base, alias, q_items, and(s.selection.clone(), kept.clone()), group.len());
    // The calendar's groups, when a context ranges over the time column (running, rolling): `q` is over them.
    let groups = calendar(d, &group_text, &sides, &q)?;
    let q = match &groups {
        Some(g) => over_groups(g.clone(), q, group.len(), atoms.len()),
        None => q,
    };
    // A side query for each context.
    let pinned = pins(&wheres, alias, d);
    let not_a_dimension = |dim: &str, form: &str| -> anyhow::Error {
        let names = d.dimensions.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
        refused("42703", format!("AT ({form} {dim}): no dimension {dim} in {alias} (its dimensions: {names})"))
    };
    let mut from = ast::TableWithJoins { relation: derived(q, "__pondra_q"), joins: vec![] };
    for (c, side) in sides.iter().enumerate() {
        let mut ctx = Context { keys: vec![true; group.len()], wheres: vec![true; wheres.len()], terms: vec![] };
        let drop_on = |ctx: &mut Context, dim: &str| {
            for (i, g) in group.iter().enumerate() {
                if dims_of(&[g]).contains(dim) {
                    ctx.keys[i] = false;
                }
            }
            for (j, w) in wheres.iter().enumerate() {
                if dims_of(&[w]).contains(dim) {
                    ctx.wheres[j] = false;
                }
            }
            ctx.terms.retain(|t| !t.dims.contains(dim));
        };
        for m in &side.mods {
            match m {
                Modifier::All(dims) if dims.is_empty() => {
                    ctx.keys.fill(false);
                    ctx.wheres.fill(false);
                    ctx.terms.clear();
                }
                Modifier::All(dims) => {
                    for dim in dims {
                        if !d.dimensions.iter().any(|(n, _)| n == dim) {
                            return Err(not_a_dimension(dim, "ALL"));
                        }
                        drop_on(&mut ctx, dim);
                    }
                }
                Modifier::Visible => ctx.wheres.fill(true),
                Modifier::Set(dim, e) => {
                    if !d.dimensions.iter().any(|(n, _)| n == dim) {
                        return Err(not_a_dimension(dim, "SET"));
                    }
                    drop_on(&mut ctx, dim);
                    let mut dims = dims_of(&[e]);
                    dims.insert(dim.clone());
                    ctx.terms.push(Term { dims, set: Some(dim.clone()), expr: e.clone() });
                }
                Modifier::Range(dim, p) => {
                    if !d.dimensions.iter().any(|(n, _)| n == dim) {
                        return Err(not_a_dimension(dim, "SET"));
                    }
                    drop_on(&mut ctx, dim);
                    let mut dims = dims_of(&[p]);
                    dims.insert(dim.clone());
                    ctx.terms.push(Term { dims, set: None, expr: p.clone() });
                }
                Modifier::Where(p) => {
                    ctx.keys.fill(false);
                    ctx.wheres.fill(false);
                    ctx.terms = vec![Term { dims: dims_of(&[p]), set: None, expr: p.clone() }];
                }
            }
        }
        let kept_keys: Vec<usize> = (0..group.len()).filter(|&i| ctx.keys[i]).collect();
        let kept_wheres: Vec<Expr> = wheres.iter().zip(&ctx.wheres).filter(|(_, k)| **k).map(|(w, _)| w.clone()).collect();
        // `CURRENT d` is the group's value of d: a key of the query's groups (a column of `q`), or what its WHERE pins d to.
        let current = |e: &Expr, of: &dyn Fn(usize) -> Expr| -> Result<(Expr, bool)> {
            let mut reads = false;
            let new = replaced(e, &mut |x| {
                let Some((n, args)) = ours(x) else { return Ok(None) };
                if n != CURRENT {
                    return Ok(None);
                }
                let dim = match args.as_slice() {
                    [Expr::Identifier(i)] => text::ident(i),
                    _ => return Err(refused("42601", format!("CURRENT names a dimension, not {x}"))),
                };
                if let Some(i) = group_text.iter().position(|g| *g == format!("dimension {dim}")) {
                    reads = true;
                    return Ok(Some(of(i)));
                }
                match pinned.get(&dim) {
                    Some(v) => Ok(Some(v.clone())),
                    None => Err(refused("42803", format!("CURRENT {dim} needs {dim} in GROUP BY, or WHERE {dim} = …: it is the group's value of {dim}"))),
                }
            })?;
            Ok((new, reads))
        };
        let term_expr = |t: &Term, e: Expr| match &t.set {
            Some(dim) => Expr::BinaryOp { left: Box::new(Expr::Identifier(measures::ident_of(dim))), op: ast::BinaryOperator::Eq, right: Box::new(Expr::Nested(Box::new(e))) },
            None => e,
        };
        let name = format!("__pondra_at{c}");
        // Equality contexts (no WHERE that reads the group): the measures grouped by the keys kept and each SET's dimension,
        // joined on the keys and on `d = e` with the group's values. Any other: each group's own rows (`ranged`).
        let q_key = |i: usize| column("__pondra_q", &format!("__k{i}"));
        let mut consts: Vec<Expr> = vec![];
        let mut set_keys: Vec<(String, Expr)> = vec![];
        let mut ranged = false;
        for t in &ctx.terms {
            let (e, reads) = current(&t.expr, &q_key)?;
            match (&t.set, reads) {
                (_, false) => consts.push(term_expr(t, e)),
                (Some(dim), true) => set_keys.push((dim.clone(), e)),
                (None, true) => ranged = true,
            }
        }
        // A semi-additive side whose groups don't hold the time column: its measures at each time, then each one's pick.
        let at_times = d.time.clone().filter(|t| side.over && !kept_keys.iter().any(|&i| group_text[i] == format!("dimension {t}")));
        let (side_select, on) = if !ranged {
            let s_dims: std::collections::HashSet<String> = dims_of(&kept_keys.iter().map(|&i| &group[i]).chain(&kept_wheres).chain(kept.iter()).chain(&consts).collect::<Vec<_>>())
                .into_iter().chain(set_keys.iter().map(|(dim, _)| dim.clone())).chain(at_times.clone()).collect();
            let (s_base, s_over) = measures::base(d, &s_dims, &side.measures, alias)?;
            let mut s_items: Vec<SelectItem> = kept_keys.iter().map(|&i| named(group[i].clone(), &format!("__k{i}"))).collect();
            s_items.extend(set_keys.iter().enumerate().map(|(n, (dim, _))| named(Expr::Identifier(measures::ident_of(dim)), &format!("__s{n}"))));
            s_items.extend(at_times.iter().map(|t| named(Expr::Identifier(measures::ident_of(t)), "__t")));
            s_items.extend(side.measures.iter().enumerate().map(|(j, m)| named(Expr::Nested(Box::new(s_over[m].clone())), &format!("__v{j}"))));
            let selection = kept_wheres.into_iter().chain(consts).fold(kept.clone(), |acc, w| and(acc, Some(w)));
            let side_select = grouped_select(s_base, alias, s_items, selection, kept_keys.len() + set_keys.len() + at_times.iter().count());
            let side_select = match at_times {
                Some(_) => {
                    let names: Vec<String> = kept_keys.iter().map(|i| format!("__k{i}")).chain((0..set_keys.len()).map(|n| format!("__s{n}"))).collect();
                    over_time(d, side_select, &names, &side.measures)?
                }
                None => side_select,
            };
            let on = kept_keys.iter().map(|&i| Expr::IsNotDistinctFrom(Box::new(q_key(i)), Box::new(column(&name, &format!("__k{i}")))))
                .chain(set_keys.iter().enumerate().map(|(n, (_, e))| Expr::BinaryOp { left: Box::new(column(&name, &format!("__s{n}"))), op: ast::BinaryOperator::Eq, right: Box::new(Expr::Nested(Box::new(e.clone()))) }))
                .fold(None, |acc, e| and(acc, Some(e)));
            (side_select, on)
        } else {
            // Each group's keys (`__pondra_k`, as `q` groups them), joined to the rows its context keeps, `CURRENT d` read from
            // the keys: a group whose context holds no row has none, and gets NULL, as an equality context with no rows does.
            let k_key = |i: usize| column("__pondra_k", &format!("__k{i}"));
            let mut terms = vec![];
            for t in &ctx.terms {
                let (e, _) = current(&t.expr, &k_key)?;
                terms.push(term_expr(t, e));
            }
            let mut s_dims = dims_of(&kept_keys.iter().map(|&i| &group[i]).chain(&kept_wheres).chain(kept.iter()).chain(&terms).collect::<Vec<_>>());
            s_dims.extend(at_times.clone());
            let (s_base, s_over) = measures::base(d, &s_dims, &side.measures, alias)?;
            let (k_base, _) = measures::base(d, &q_dims, &[], alias)?;
            let k_items = group.iter().enumerate().map(|(i, g)| named(g.clone(), &format!("__k{i}"))).collect();
            let k = match &groups {
                Some(g) => g.clone(),
                None => grouped_select(k_base, alias, k_items, and(s.selection.clone(), kept.clone()), group.len()),
            };
            let joined_on = kept_keys.iter().map(|&i| Expr::IsNotDistinctFrom(Box::new(group[i].clone()), Box::new(k_key(i))))
                .chain(kept_wheres).chain(kept.clone()).chain(terms)
                .fold(None, |acc, e| and(acc, Some(e)))
                .unwrap_or_else(|| Expr::value(ast::Value::Boolean(true)));
            let mut select = measures::empty_select();
            select.projection = (0..group.len()).map(|i| named(k_key(i), &format!("__k{i}")))
                .chain(at_times.iter().map(|t| named(column(alias, t), "__t")))
                .chain(side.measures.iter().enumerate().map(|(j, m)| named(Expr::Nested(Box::new(s_over[m].clone())), &format!("__v{j}"))))
                .collect();
            let rows = TableFactor::Derived { lateral: false, subquery: Box::new(s_base), alias: Some(ast::TableAlias { explicit: true, name: measures::ident_of(alias), columns: vec![], at: None }), sample: None };
            select.from = vec![ast::TableWithJoins {
                relation: derived(k, "__pondra_k"),
                joins: vec![ast::Join { relation: rows, global: false, join_operator: ast::JoinOperator::Inner(ast::JoinConstraint::On(joined_on)) }],
            }];
            select.group_by = ast::GroupByExpr::Expressions((1..=group.len() + at_times.iter().count()).map(|n| Expr::value(ast::Value::Number(n.to_string(), false))).collect(), vec![]);
            let on = (0..group.len()).map(|i| Expr::IsNotDistinctFrom(Box::new(q_key(i)), Box::new(column(&name, &format!("__k{i}"))))).fold(None, |acc, e| and(acc, Some(e)));
            let side_select = match at_times {
                Some(_) => over_time(d, measures::query_of(select), &(0..group.len()).map(|i| format!("__k{i}")).collect::<Vec<_>>(), &side.measures)?,
                None => measures::query_of(select),
            };
            (side_select, on)
        };
        let join_operator = match on {
            Some(on) => ast::JoinOperator::LeftOuter(ast::JoinConstraint::On(on)),
            None => ast::JoinOperator::CrossJoin(ast::JoinConstraint::None),
        };
        from.joins.push(ast::Join { relation: derived(side_select, &name), global: false, join_operator });
    }
    s.projection = projection;
    s.from = vec![from];
    s.selection = having;
    s.having = None;
    s.qualify = qualify;
    s.group_by = ast::GroupByExpr::Expressions(vec![], vec![]);
    if let Some(o) = order {
        if let ast::OrderByKind::Expressions(list) = &mut o.kind {
            for (t, e) in list.iter_mut().zip(order_new) {
                t.expr = e;
            }
        }
    }
    Ok(())
}

// The rows behind a measure at a changed context (S3-8, `behind.rs`).

/// The outermost `AT` uses of a view's measure expression taken out: the expression with each one NULL, and each one's
/// use and modifiers, as written.
pub(crate) fn outer_ats(e: &Expr) -> Result<(Expr, Vec<(Expr, Vec<Modifier>)>)> {
    let mut found = vec![];
    let rest = replaced(e, &mut |x| match parts(x)? {
        Some(p) => {
            found.push(p);
            Ok(Some(Expr::value(ast::Value::Null)))
        }
        None => Ok(None),
    })?;
    Ok((rest, found))
}

/// `m AT (…)` as written: a measure's name and its modifiers, for a row's `_measure`.
pub(crate) fn written_at(m: &str, mods: &[Modifier]) -> String {
    match mods.is_empty() {
        true => m.to_string(),
        false => shown(&joined(Expr::Identifier(measures::ident_of(m)), mods).to_string()),
    }
}

/// A cell's conditions as a context leaves them: `cell` holds the cell's (each dimension's value, then any condition on
/// the view's columns), and the modifiers apply left to right as they do in a query (`rewrite`). `ALL` takes off the
/// conditions on its dimensions (every one, alone), `SET d = e` takes off d's and adds `d = e`, `WHERE p` is p alone,
/// and `VISIBLE` puts the cell's back. `CURRENT d` is the cell's value of d, which a condition `d = value` gives; a
/// cell without one is refused by name (42803).
pub(crate) fn cell_at(d: &Definition, cell: &[Expr], mods: &[Modifier]) -> Result<Vec<Expr>> {
    let dims_of = |e: &Expr| -> std::collections::HashSet<String> {
        let mut out = std::collections::HashSet::new();
        let _ = crate::walk::visit_expressions(e, |x| {
            let n = match x {
                Expr::Identifier(i) => Some(text::ident(i)),
                Expr::CompoundIdentifier(p) => p.last().map(text::ident),
                _ => None,
            };
            if let Some(n) = n.filter(|n| d.dimensions.iter().any(|(dn, _)| dn == n)) {
                out.insert(n);
            }
            ControlFlow::<()>::Continue(())
        });
        out
    };
    let pinned = pins(cell, "", d);
    let current = |e: &Expr| replaced(e, &mut |x| {
        let Some((n, args)) = ours(x) else { return Ok(None) };
        if n != CURRENT {
            return Ok(None);
        }
        let dim = match args.as_slice() {
            [Expr::Identifier(i)] => text::ident(i),
            _ => return Err(refused("42601", format!("CURRENT names a dimension, not {x}"))),
        };
        pinned.get(&dim).cloned().map(Some).ok_or_else(|| refused("42803", format!("CURRENT {dim} is the cell's {dim}: name it, pondra.rows_behind(…) WHERE {dim} = …")))
    });
    let not_a_dimension = |dim: &str| -> anyhow::Error {
        let names = d.dimensions.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
        refused("42703", format!("AT (… {dim}): no dimension {dim} (its dimensions: {names})"))
    };
    let mut kept: Vec<bool> = vec![true; cell.len()];
    let mut terms: Vec<(std::collections::HashSet<String>, Expr)> = vec![];
    for m in mods {
        match m {
            Modifier::All(dims) if dims.is_empty() => {
                kept.fill(false);
                terms.clear();
            }
            Modifier::All(dims) => {
                for dim in dims {
                    if !d.dimensions.iter().any(|(n, _)| n == dim) {
                        return Err(not_a_dimension(dim));
                    }
                    for (k, c) in kept.iter_mut().zip(cell) {
                        *k = *k && !dims_of(c).contains(dim);
                    }
                    terms.retain(|(on, _)| !on.contains(dim));
                }
            }
            Modifier::Visible => kept.fill(true),
            Modifier::Set(dim, e) => {
                if !d.dimensions.iter().any(|(n, _)| n == dim) {
                    return Err(not_a_dimension(dim));
                }
                for (k, c) in kept.iter_mut().zip(cell) {
                    *k = *k && !dims_of(c).contains(dim);
                }
                terms.retain(|(on, _)| !on.contains(dim));
                let e = current(e)?;
                let mut on = dims_of(&e);
                on.insert(dim.clone());
                let term = Expr::BinaryOp { left: Box::new(Expr::Identifier(measures::ident_of(dim))), op: ast::BinaryOperator::Eq, right: Box::new(Expr::Nested(Box::new(e))) };
                terms.push((on, term));
            }
            Modifier::Range(dim, p) => {
                if !d.dimensions.iter().any(|(n, _)| n == dim) {
                    return Err(not_a_dimension(dim));
                }
                for (k, c) in kept.iter_mut().zip(cell) {
                    *k = *k && !dims_of(c).contains(dim);
                }
                terms.retain(|(on, _)| !on.contains(dim));
                let e = current(p)?;
                let mut on = dims_of(&e);
                on.insert(dim.clone());
                terms.push((on, e));
            }
            Modifier::Where(p) => {
                kept.fill(false);
                terms = vec![(dims_of(p), current(p)?)];
            }
        }
    }
    Ok(cell.iter().zip(&kept).filter(|(_, k)| **k).map(|(c, _)| c.clone()).chain(terms.into_iter().map(|(_, t)| t)).collect())
}

// Semi-additive measures (S3-4): a balance or a level, which doesn't add up over time.

/// The time column a semi-additive measure (`WITH (over_time = …)`) is worked out over: the view's; None for a measure
/// that adds over every row. A view with no time column can't say which time is last (42P17).
pub(crate) fn time_of<'d>(d: &'d Definition, m: &str, alias: &str) -> Result<Option<&'d str>> {
    let Some(how) = d.over_time.get(m) else { return Ok(None) };
    match &d.time {
        Some(t) => Ok(Some(t)),
        None => Err(refused("42P17", format!("measure {m} adds up over time as over_time = '{how}' says, and {alias} has no time column to say which time is last: ALTER VIEW {alias} SET (time = 'day')"))),
    }
}

/// A semi-additive side: `inner` gives its measures at each time (`__t`) beside its keys (`names`); each measure's value
/// is then the one at the group's last time (`last`) or first (`first`), or the average over its times (`avg`). A row
/// whose time is NULL is at no time, so it is left out.
fn over_time(d: &Definition, inner: ast::Query, names: &[String], measures_of: &[String]) -> Result<ast::Query> {
    let mut select = measures::empty_select();
    select.projection = names.iter().map(|k| named(column("__pondra_in", k), k)).collect();
    for (j, m) in measures_of.iter().enumerate() {
        let v = format!("__pondra_in.__v{j}");
        let pick = match d.over_time.get(m).map(String::as_str) {
            Some("last") => format!("last_value({v} ORDER BY __pondra_in.__t)"),
            Some("first") => format!("first_value({v} ORDER BY __pondra_in.__t)"),
            Some("avg") => format!("avg({v})"),
            other => return Err(refused("22023", format!("measure {m}: over_time takes 'last', 'first' or 'avg', not {other:?}"))),
        };
        let e = Parser::new(&GenericDialect {}).try_with_sql(&format!("{pick} FILTER (WHERE __pondra_in.__t IS NOT NULL)"))?.parse_expr()?;
        select.projection.push(named(e, &format!("__v{j}")));
    }
    select.from = vec![ast::TableWithJoins { relation: derived(inner, "__pondra_in"), joins: vec![] }];
    select.group_by = ast::GroupByExpr::Expressions((1..=names.len()).map(|n| Expr::value(ast::Value::Number(n.to_string(), false))).collect(), vec![]);
    Ok(measures::query_of(select))
}

// The calendar (S3-3): a time column's periods, so a period with no rows is a group of its own.

/// The step between a time column's periods, as its dimension's expression says: `x::date`, `CAST(x AS DATE)`, `date(x)`
/// and `to_date(x)` are days; `date_trunc('week' | 'month' | 'quarter' | 'year', x)` that unit. None for anything else
/// (a plain column's type isn't known here): no calendar, the groups the rows give.
pub(crate) fn grain(d: &Definition, t: &str) -> Option<&'static str> {
    let mut e: &Expr = &d.dimensions.iter().find(|(n, _)| n == t)?.1;
    while let Expr::Nested(x) = e {
        e = &**x;
    }
    match e {
        Expr::Cast { data_type: ast::DataType::Date, .. } => Some("1 day"),
        Expr::Function(f) => {
            let args: Vec<&Expr> = match &f.args {
                ast::FunctionArguments::List(l) => l.args.iter().filter_map(|a| match a {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
                    _ => None,
                }).collect(),
                _ => vec![],
            };
            match text::object(&f.name).to_lowercase().as_str() {
                "date" | "to_date" if args.len() == 1 => Some("1 day"),
                "date_trunc" | "datetrunc" => match args.first() {
                    Some(Expr::Value(v)) => match &v.value {
                        ast::Value::SingleQuotedString(u) => step_of(u),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            }
        }
        _ => None,
    }
}

/// The step between periods of a unit: `day`, `week`, `month`, `quarter` or `year`.
pub(crate) fn step_of(unit: &str) -> Option<&'static str> {
    match unit.trim().to_lowercase().as_str() {
        "day" => Some("1 day"),
        "week" => Some("7 days"),
        "month" => Some("1 month"),
        "quarter" => Some("3 months"),
        "year" => Some("1 year"),
        _ => None,
    }
}

/// The periods from `lo` to `hi` (expressions over `from`), a step apart, as one column `name`: the calendar.
pub(crate) fn periods(lo: &str, hi: &str, step: &str, name: &str, from: &str) -> String {
    format!("SELECT unnest(generate_series(__pondra_lo, __pondra_hi, INTERVAL '{step}')) AS {name} FROM (SELECT {lo} AS __pondra_lo, {hi} AS __pondra_hi {from}) AS __pondra_range")
}

/// Does `e` read `CURRENT t`?
fn reads_current(e: &Expr, t: &str) -> bool {
    crate::walk::visit_expressions(e, |x| match ours(x) {
        Some((n, args)) if n == CURRENT && matches!(args.as_slice(), [Expr::Identifier(i)] if text::ident(i) == t) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break()
}

/// The query's groups from the calendar: when the view has a time column with a grain (`grain`), the query groups by it
/// plainly, and a context's WHERE reads `CURRENT` of it. Its periods from the first group's to the last's, crossed with
/// the other keys' groups, and the groups the rows give (a NULL time among them), as `__k0, __k1, …`.
fn calendar(d: &Definition, group_text: &[String], sides: &[Side], q: &ast::Query) -> Result<Option<ast::Query>> {
    let Some(t) = d.time.as_deref() else { return Ok(None) };
    let Some(ti) = group_text.iter().position(|g| *g == format!("dimension {t}")) else { return Ok(None) };
    if !sides.iter().any(|s| s.mods.iter().any(|m| matches!(m, Modifier::Where(p) | Modifier::Range(_, p) if reads_current(p, t)))) {
        return Ok(None);
    }
    let Some(step) = grain(d, t) else { return Ok(None) };
    let keys = (0..group_text.len()).map(|i| format!("__k{i}")).collect::<Vec<_>>().join(", ");
    let q_sql = crate::text::print(q);
    let periods = periods(&format!("min(__k{ti})"), &format!("max(__k{ti})"), step, &format!("__k{ti}"), &format!("FROM ({q_sql}) AS __pondra_r"));
    let others: Vec<String> = (0..group_text.len()).filter(|&i| i != ti).map(|i| format!("__k{i}")).collect();
    let crossed = match others.is_empty() {
        true => format!("SELECT {keys} FROM ({periods}) AS __pondra_c"),
        false => format!("SELECT {keys} FROM ({periods}) AS __pondra_c CROSS JOIN (SELECT DISTINCT {} FROM ({q_sql}) AS __pondra_r) AS __pondra_o", others.join(", ")),
    };
    Ok(Some(crate::expander::parse_query(&format!("{crossed} UNION SELECT {keys} FROM ({q_sql}) AS __pondra_r"))?))
}

/// `q` over the calendar's groups: each group, with `q`'s parts where it has a row (NULL where none).
fn over_groups(groups: ast::Query, q: ast::Query, keys: usize, parts: usize) -> ast::Query {
    let mut select = measures::empty_select();
    select.projection = (0..keys).map(|i| named(column("__pondra_g", &format!("__k{i}")), &format!("__k{i}")))
        .chain((0..parts).map(|n| named(column("__pondra_i", &format!("__u{n}")), &format!("__u{n}"))))
        .collect();
    let on = (0..keys)
        .map(|i| Expr::IsNotDistinctFrom(Box::new(column("__pondra_g", &format!("__k{i}"))), Box::new(column("__pondra_i", &format!("__k{i}")))))
        .fold(None, |acc, e| and(acc, Some(e)))
        .unwrap_or_else(|| Expr::value(ast::Value::Boolean(true)));
    select.from = vec![ast::TableWithJoins {
        relation: derived(groups, "__pondra_g"),
        joins: vec![ast::Join { relation: derived(q, "__pondra_i"), global: false, join_operator: ast::JoinOperator::LeftOuter(ast::JoinConstraint::On(on)) }],
    }];
    measures::query_of(select)
}

/// A GROUP BY expression as the item it names: a position, or an item's own name when no dimension has that name.
fn grouped(e: &Expr, items: &[(Expr, Option<String>)], d: &Definition) -> Result<Expr> {
    if let Expr::Value(v) = e {
        if let ast::Value::Number(n, _) = &v.value {
            let i: usize = n.parse().unwrap_or(0);
            return items.get(i.wrapping_sub(1)).map(|(x, _)| x.clone()).ok_or_else(|| refused("42P10", format!("GROUP BY position {n} is not in the select list")));
        }
    }
    if let Expr::Identifier(i) = e {
        let n = text::ident(i);
        if !d.dimensions.iter().any(|(dn, _)| *dn == n) {
            if let Some((x, _)) = items.iter().find(|(_, a)| a.as_deref() == Some(n.as_str())) {
                return Ok(x.clone());
            }
        }
    }
    Ok(e.clone())
}

/// How a key is compared with a part of the query: a dimension by its name however it is qualified, anything else as
/// written.
fn key_text(e: &Expr, alias: &str, d: &Definition) -> String {
    let named = match e {
        Expr::Identifier(i) => Some(text::ident(i)),
        Expr::CompoundIdentifier(p) => match p.as_slice() {
            [q, n] if text::ident(q) == alias => Some(text::ident(n)),
            _ => None,
        },
        Expr::Nested(inner) => return key_text(inner, alias, d),
        _ => None,
    };
    match named.filter(|n| d.dimensions.iter().any(|(dn, _)| dn == n)) {
        Some(n) => format!("dimension {n}"),
        None => e.to_string(),
    }
}

/// The name an unnamed item that is a plain column has.
fn plain_name(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(i) => Some(text::ident(i)),
        Expr::CompoundIdentifier(p) => p.last().map(text::ident),
        _ => None,
    }
}

/// The conjuncts of a WHERE.
pub(crate) fn conjuncts(e: &Expr) -> Vec<Expr> {
    match e {
        Expr::BinaryOp { left, op: ast::BinaryOperator::And, right } => conjuncts(left).into_iter().chain(conjuncts(right)).collect(),
        Expr::Nested(inner) if matches!(**inner, Expr::BinaryOp { op: ast::BinaryOperator::And, .. }) => conjuncts(inner),
        other => vec![other.clone()],
    }
}

/// `a AND b`, either side optional.
fn and(a: Option<Expr>, b: Option<Expr>) -> Option<Expr> {
    match (a, b) {
        (Some(a), Some(b)) => Some(Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(a))), op: ast::BinaryOperator::And, right: Box::new(Expr::Nested(Box::new(b))) }),
        (a, b) => a.or(b),
    }
}

/// `relation.name`.
fn column(relation: &str, name: &str) -> Expr { Expr::CompoundIdentifier(vec![Ident::new(relation), Ident::new(name)]) }

fn named(e: Expr, name: &str) -> SelectItem { SelectItem::ExprWithAlias { expr: e, alias: Ident::new(name) } }

/// A query as a FROM item named `name`.
fn derived(q: ast::Query, name: &str) -> TableFactor {
    TableFactor::Derived { lateral: false, subquery: Box::new(q), alias: Some(ast::TableAlias { explicit: true, name: Ident::new(name), columns: vec![], at: None }), sample: None }
}

/// `SELECT items FROM (base) AS alias [WHERE w] [GROUP BY 1, …, keys]`.
fn grouped_select(base: ast::Query, alias: &str, items: Vec<SelectItem>, selection: Option<Expr>, keys: usize) -> ast::Query {
    let mut select = measures::empty_select();
    select.projection = items;
    select.from = vec![ast::TableWithJoins { relation: TableFactor::Derived { lateral: false, subquery: Box::new(base), alias: Some(ast::TableAlias { explicit: true, name: measures::ident_of(alias), columns: vec![], at: None }), sample: None }, joins: vec![] }];
    select.selection = selection;
    select.group_by = ast::GroupByExpr::Expressions((1..=keys).map(|n| Expr::value(ast::Value::Number(n.to_string(), false))).collect(), vec![]);
    measures::query_of(select)
}

/// The default form of a view whose measures hold `AT`: its dimensions, each measure at the dimensions' grain.
pub(crate) fn default_form(d: &Definition, alias: &str) -> Result<ast::Query> {
    let mut s = measures::empty_select();
    s.projection = d.dimensions.iter().map(|(n, _)| named(Expr::Identifier(measures::ident_of(n)), n)).chain(d.shown().map(|n| named(measures::call_of(n), n))).collect();
    // (the view by its name: `rewrite` reads its rows through `measures::base`, never through this FROM)
    s.from = vec![ast::TableWithJoins { relation: derived(measures::query_of(measures::empty_select()), alias), joins: vec![] }];
    s.group_by = ast::GroupByExpr::Expressions((1..=d.dimensions.len()).map(|n| Expr::value(ast::Value::Number(n.to_string(), false))).collect(), vec![]);
    for item in s.projection.iter_mut() {
        if let SelectItem::ExprWithAlias { alias: a, .. } = item {
            *a = measures::ident_of(&text::ident(a));
        }
    }
    lift_select(d, alias, &mut s, None, &|_| false)?;
    rewrite(d, alias, &mut s, None, &|_| false, None)?;
    Ok(measures::query_of(s))
}

/// The checks a view's own `AT` takes where the view is made: each follows a measure of the view, names dimensions it
/// has, and `CURRENT` is only inside one; a dimension holds none.
pub(crate) fn checked(d: &Definition) -> Result<()> {
    for (name, e) in &d.dimensions {
        if holds_at(e) || holds_current(e) {
            return Err(refused("0A000", format!("dimension {name} holds AT (…) or CURRENT: a dimension is one value per row")));
        }
    }
    for (name, e) in &d.measures {
        let outside = replaced(e, &mut |x| Ok(is_at(x).then(|| Expr::value(ast::Value::Null))))?;
        if holds_current(&outside) {
            return Err(refused("42601", format!("measure {name}: CURRENT d is read inside AT (SET …) or AT (WHERE …), after a measure")));
        }
        // (a short spelling over the view's time column, which it may be given after it is made: its words checked now, and
        // the rest where it is read)
        if measure_holds_at(d, name) {
            match d.time.is_some() || !holds_spelled(d, e, &own(d)) {
                true => {
                    lifted(d, "", name, &[], &|_| Ok(false))?;
                }
                false => {
                    if let ControlFlow::Break(e) = crate::walk::visit_expressions(e, |x| match spell(d, "", x, &own(d), false) {
                        Err(e) => ControlFlow::Break(e),
                        Ok(_) => ControlFlow::Continue(()),
                    }) {
                        return Err(e);
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// A view over one table: two plain measures, a ratio, and two measures at a changed context.
    const SALES: &str = "SELECT day, region, sum(amount) AS MEASURE revenue, count(DISTINCT customer_id) AS MEASURE customers, \
        revenue / customers AS MEASURE per_customer, revenue AT (ALL region) AS MEASURE day_total, \
        revenue AT (SET day = CURRENT day - INTERVAL '1 day') AS MEASURE prev_day FROM o";

    fn stored(sql: &str) -> String { crate::parsed::read(sql).expect("reads").iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ") }

    fn sales() -> Arc<Definition> { Arc::new(Definition::parse(&stored(SALES)).expect("parses").expect("has measures")) }

    /// The statement as the front reads it (the fallback dialect's hooks), rewritten where `sales` is the view.
    fn rewritten(sql: &str) -> Result<String> {
        let mut stmts = crate::parsed::read(sql)?;
        let view = |name: &ast::ObjectName| -> Option<Arc<Definition>> { (text::object(name) == "sales").then(sales) };
        measures::rewrite_with(&mut stmts, &view, &|_: &str| false)?;
        Ok(stmts.iter().map(crate::text::print).collect::<Vec<_>>().join("; ")) // (as the front prints a statement it runs)
    }

    async fn lake() -> SessionContext {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE o AS SELECT * FROM (VALUES \
            (DATE '2026-01-05', 'north', 10.0, 1), (DATE '2026-01-05', 'north', 20.0, 2), (DATE '2026-01-05', 'south', 5.0, 3), \
            (DATE '2026-01-06', 'north', 30.0, 1), (DATE '2026-01-06', 'south', 40.0, 3), (DATE '2026-01-07', 'east', 7.0, 4), \
            (DATE '2026-01-07', NULL, 3.0, 5)) AS t(day, region, amount, customer_id)").await.expect("made").collect().await.expect("made");
        ctx
    }

    /// The rows of an answer, each as text, sorted: its column names aside.
    async fn rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches).expect("formats").to_string();
        let mut lines: Vec<String> = text.lines().skip(3).filter(|l| !l.starts_with('+')).map(|l| l.split('|').map(str::trim).collect::<Vec<_>>().join("|")).collect();
        lines.sort();
        lines
    }

    /// The calendar (S3-3): a view whose time column is a day (`day::date`) with days missing from its rows. A running or
    /// rolling total takes its groups from the calendar, so a day with no rows is a row; anything else is as it was.
    #[tokio::test]
    async fn a_running_total_takes_its_days_from_the_calendar() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE g AS SELECT * FROM (VALUES (DATE '2026-01-05', 'north', 10.0), (DATE '2026-01-05', 'south', 4.0), \
            (DATE '2026-01-08', 'north', 30.0), (NULL, 'north', 1.0)) AS t(day, region, amount)").await.expect("made").collect().await.expect("made");
        let mut d = Definition::parse(&stored("SELECT day::date AS day, region, sum(amount) AS MEASURE revenue FROM g")).expect("parses").expect("has measures");
        assert_eq!(grain(&d, "day"), Some("1 day"));
        d.time = Some("day".into());
        let d = Arc::new(d);
        let run = |sql: &str| -> String {
            let mut stmts = crate::parsed::read(sql).expect("reads");
            let view = |name: &ast::ObjectName| -> Option<Arc<Definition>> { (text::object(name) == "daily").then(|| d.clone()) };
            measures::rewrite_with(&mut stmts, &view, &|_: &str| false).unwrap_or_else(|e| panic!("{sql}: {e}"));
            stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ")
        };
        let days = "(SELECT CAST(unnest(generate_series(DATE '2026-01-05', DATE '2026-01-08', INTERVAL '1 day')) AS DATE) AS day UNION SELECT NULL)";
        for (query, by_hand) in [
            // every day from the first to the last, the NULL day too: 06 and 07 carry 14
            ("SELECT day, MEASURE(revenue) AS r, MEASURE(revenue) AT (WHERE day <= CURRENT day) AS running FROM daily GROUP BY day",
             format!("SELECT c.day, d.r, sum(g.amount) AS running FROM {days} c LEFT JOIN (SELECT day, sum(amount) AS r FROM g GROUP BY day) d \
                      ON d.day IS NOT DISTINCT FROM c.day LEFT JOIN g ON g.day <= c.day GROUP BY c.day, d.r")),
            // by region: each region over every day, a region's days before its first row NULL
            ("SELECT region, day, MEASURE(revenue) AT (WHERE region = CURRENT region AND day <= CURRENT day) AS running FROM daily GROUP BY region, day",
             "SELECT r.region, c.day, sum(g.amount) AS running \
              FROM (SELECT CAST(unnest(generate_series(DATE '2026-01-05', DATE '2026-01-08', INTERVAL '1 day')) AS DATE) AS day) c \
              CROSS JOIN (SELECT DISTINCT region FROM g) r LEFT JOIN g ON g.region = r.region AND g.day <= c.day GROUP BY r.region, c.day \
              UNION ALL SELECT 'north', NULL, NULL".to_string()),
            // a query's WHERE keeps its range: south's one day
            ("SELECT day, MEASURE(revenue) AT (WHERE day <= CURRENT day VISIBLE) AS running FROM daily WHERE region = 'south' GROUP BY day",
             "SELECT DATE '2026-01-05', 4.0".to_string()),
        ] {
            let sql = run(query);
            assert_eq!(rows(&ctx, &sql).await, rows(&ctx, &by_hand).await, "{query}\n{sql}");
        }
        // no CURRENT of the time column, or no grain: the groups the rows give, as before
        let plain = run("SELECT day, MEASURE(revenue) AT (ALL) AS total FROM daily GROUP BY day");
        assert_eq!(rows(&ctx, &plain).await.len(), 3, "{plain}");
        let mut no_grain = Definition::parse(&stored("SELECT day, region, sum(amount) AS MEASURE revenue FROM g")).expect("parses").expect("has measures");
        no_grain.time = Some("day".into());
        assert_eq!(grain(&no_grain, "day"), None);
        // pondra.calendar: the same days, named after the time column; a grain of its own; refused by name
        let no_grain = Arc::new(no_grain);
        let listed = |sql: &str| -> Result<String> {
            let mut stmts = crate::parsed::read(sql)?;
            let views = |n: &str| match n {
                "daily" => Some(d.clone()),
                "plain" => Some(no_grain.clone()),
                _ => None,
            };
            measures::calls_in(&mut stmts, &views, &std::collections::HashMap::new())?;
            Ok(stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; "))
        };
        let cal = listed("SELECT day FROM pondra.calendar(daily)").expect("a calendar");
        assert_eq!(rows(&ctx, &cal).await, rows(&ctx, "SELECT CAST(unnest(generate_series(DATE '2026-01-05', DATE '2026-01-08', INTERVAL '1 day')) AS DATE)").await, "{cal}");
        let months = listed("SELECT * FROM pondra.calendar(daily, 'month')").expect("a calendar");
        assert_eq!(rows(&ctx, &months).await.len(), 1, "{months}");
        let refused = |sql: &str| listed(sql).expect_err("refused").to_string();
        assert!(refused("SELECT * FROM pondra.calendar(daily, 'fortnight')").contains("no grain 'fortnight'"));
        assert!(refused("SELECT * FROM pondra.calendar(plain)").contains("says no grain: name one, pondra.calendar(plain, 'day')"));
        assert!(listed("SELECT * FROM pondra.calendar(plain, 'day')").is_ok());
        assert!(refused("SELECT * FROM pondra.calendar(nope)").contains("no view with measures named nope"));
        for (dim, step) in [("date_trunc('month', day)", Some("1 month")), ("CAST(day AS DATE)", Some("1 day")), ("date_trunc('hour', day)", None)] {
            let d = Definition::parse(&stored(&format!("SELECT {dim} AS t, sum(amount) AS MEASURE revenue FROM g"))).expect("parses").expect("has measures");
            assert_eq!(grain(&d, "t"), step, "{dim}");
        }
    }

    /// Semi-additive measures (S3-4): a balance is its value at the group's last time, not the sum over every day; `first`
    /// and `avg` likewise. Where the query groups by the time column it is a plain sum; a measure that reads one takes its
    /// value; a row with no time is at none; a view with no time column refuses by name.
    #[tokio::test]
    async fn a_balance_is_its_value_at_the_groups_last_time() {
        let ctx = SessionContext::new();
        // (north's last day is the 6th, where a2 has no row: north's balance is a1's 120, not a1's and a2's own last rows)
        ctx.sql("CREATE TABLE b AS SELECT * FROM (VALUES (DATE '2026-01-05', 'a1', 'north', 100.0), (DATE '2026-01-05', 'a2', 'north', 50.0), \
            (DATE '2026-01-05', 'a3', 'south', 10.0), (DATE '2026-01-06', 'a1', 'north', 120.0), (DATE '2026-01-06', 'a3', 'south', 20.0), \
            (DATE '2026-01-07', 'a3', 'south', 30.0), (NULL, 'a1', 'north', 999.0)) AS t(day, account, region, amount)").await.expect("made").collect().await.expect("made");
        let mut d = Definition::parse(&stored("SELECT day, region, account, sum(amount) AS MEASURE balance, sum(amount) AS MEASURE opening, \
            sum(amount) AS MEASURE average, count(*) AS MEASURE n, balance / n AS MEASURE per_row FROM b")).expect("parses").expect("has measures");
        d.time = Some("day".into());
        d.over_time = [("balance", "last"), ("opening", "first"), ("average", "avg")].into_iter().map(|(m, h)| (m.to_string(), h.to_string())).collect();
        let d = Arc::new(d);
        let mut untimed = (*d).clone();
        untimed.time = None;
        let untimed = Arc::new(untimed);
        let run = |sql: &str| -> Result<String> {
            let mut stmts = crate::parsed::read(sql)?;
            let view = |name: &ast::ObjectName| -> Option<Arc<Definition>> {
                match text::object(name).as_str() {
                    "bals" => Some(d.clone()),
                    "untimed" => Some(untimed.clone()),
                    _ => None,
                }
            };
            measures::rewrite_with(&mut stmts, &view, &|_: &str| false)?;
            Ok(stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; "))
        };
        for (query, by_hand) in [
            // north: the 6th's 120, the 5th's 150, (150 + 120) / 2 days, four rows; south: the 7th's 30, the 5th's 10, 20
            ("SELECT region, balance, opening, average, n FROM bals GROUP BY region",
             "SELECT * FROM (VALUES ('north', 120.0, 150.0, 135.0, 4), ('south', 30.0, 10.0, 20.0, 3))"),
            // no groups: the last day of all (the 7th), the first (the 5th), the days' average
            ("SELECT balance, opening, average FROM bals", "SELECT 30.0, 160.0, 110.0"),
            // a measure that reads one: north's 120 over its 4 rows
            ("SELECT region, per_row FROM bals GROUP BY region", "SELECT * FROM (VALUES ('north', 30.0), ('south', 10.0))"),
            // at another context: the whole view's last day, beside each region's own
            ("SELECT region, balance, MEASURE(balance) AT (ALL region) AS total FROM bals GROUP BY region",
             "SELECT * FROM (VALUES ('north', 120.0, 30.0), ('south', 30.0, 30.0))"),
            // a running context over the days: the balance at each day's last day up to it, which is that day's
            ("SELECT day, MEASURE(balance) AT (WHERE day <= CURRENT day) AS running FROM bals GROUP BY day",
             "SELECT * FROM (VALUES (DATE '2026-01-05', 160.0), (DATE '2026-01-06', 140.0), (DATE '2026-01-07', 30.0), (NULL, NULL))"),
            // the query's WHERE first: south's days before the 7th
            ("SELECT region, balance FROM bals WHERE day < DATE '2026-01-07' GROUP BY region",
             "SELECT * FROM (VALUES ('north', 120.0), ('south', 20.0))"),
        ] {
            let sql = run(query).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert_eq!(rows(&ctx, &sql).await, rows(&ctx, by_hand).await, "{query}\n{sql}");
        }
        // grouped by the time column: a plain sum (the NULL day's row too), today's path
        let plain = run("SELECT day, region, balance FROM bals GROUP BY day, region").expect("rewrites");
        assert!(!plain.contains("last_value"), "{plain}");
        assert_eq!(rows(&ctx, &plain).await, rows(&ctx, "SELECT day, region, sum(amount) FROM b GROUP BY day, region").await, "{plain}");
        // no time column: which day is last isn't known
        let refused = run("SELECT region, balance FROM untimed GROUP BY region").expect_err("refused").to_string();
        assert!(refused.contains("has no time column") && refused.contains("ALTER VIEW untimed SET (time = 'day')"), "{refused}");
        assert!(run("SELECT region, n FROM untimed GROUP BY region").is_ok(), "a measure that adds needs no time column");
    }

    /// Each query with `AT` gives the hand-written query's rows.
    #[tokio::test]
    async fn a_measure_at_a_changed_context_is_the_query_written_by_hand() {
        let ctx = lake().await;
        for (query, by_hand) in [
            // a share of the total: ALL region at the region's grain
            ("SELECT region, round(MEASURE(revenue) / MEASURE(revenue) AT (ALL region), 6) AS share FROM sales GROUP BY region",
             "SELECT region, round(sum(amount) / (SELECT sum(amount) FROM o), 6) FROM o GROUP BY region"),
            // ALL region keeps the day: each day's customers beside each region's day
            ("SELECT region, day, MEASURE(customers) AT (ALL region) AS c FROM sales GROUP BY region, day",
             "SELECT a.region, a.day, b.c FROM (SELECT DISTINCT region, day FROM o) a JOIN (SELECT day, count(DISTINCT customer_id) AS c FROM o GROUP BY day) b ON a.day = b.day"),
            // ALL drops the WHERE too; VISIBLE puts it back
            ("SELECT region, MEASURE(revenue) AT (ALL) AS t, MEASURE(revenue) AT (ALL VISIBLE) AS tv FROM sales WHERE day > DATE '2026-01-05' GROUP BY region",
             "SELECT region, (SELECT sum(amount) FROM o) AS t, (SELECT sum(amount) FROM o WHERE day > DATE '2026-01-05') AS tv FROM o WHERE day > DATE '2026-01-05' GROUP BY region"),
            // ALL region drops the WHERE's term on region: every region's day
            ("SELECT day, MEASURE(revenue) AS north, MEASURE(revenue) AT (ALL region) AS every FROM sales WHERE region = 'north' GROUP BY day",
             "SELECT n.day, n.r, a.r FROM (SELECT day, sum(amount) AS r FROM o WHERE region = 'north' GROUP BY day) n JOIN (SELECT day, sum(amount) AS r FROM o GROUP BY day) a ON n.day = a.day"),
            // a measure the view keeps at a changed context, and a ratio's measures at one
            ("SELECT region, day, MEASURE(day_total) AS t, round(MEASURE(per_customer) AT (ALL day), 6) AS p FROM sales GROUP BY 1, 2",
             "SELECT a.region, a.day, b.t, round(c.p, 6) FROM (SELECT DISTINCT region, day FROM o) a JOIN (SELECT day, sum(amount) AS t FROM o GROUP BY day) b ON a.day = b.day \
              JOIN (SELECT region, sum(amount) / count(DISTINCT customer_id) AS p FROM o GROUP BY region) c ON a.region IS NOT DISTINCT FROM c.region"),
            // no GROUP BY: the items that read no measure group; HAVING and ORDER BY read AT too
            ("SELECT region, MEASURE(revenue) AT (ALL) - MEASURE(revenue) AS rest FROM sales HAVING MEASURE(revenue) AT (ALL region) > 50 ORDER BY rest",
             "SELECT region, (SELECT sum(amount) FROM o) - sum(amount) FROM o GROUP BY region"),
            // one row in all
            ("SELECT MEASURE(revenue) AT (ALL) AS t FROM sales WHERE region = 'east'", "SELECT sum(amount) FROM o"),
        ] {
            let sql = rewritten(query).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert_eq!(rows(&ctx, &sql).await, rows(&ctx, by_hand).await, "{query}\n  became {sql}");
        }
    }

    /// SET and WHERE with CURRENT (S3-2): a day before, a constant, running and rolling totals, a pinned CURRENT; each the
    /// query written by hand. A context that holds no row gives NULL, a count too.
    #[tokio::test]
    async fn set_and_where_with_current_are_the_queries_written_by_hand() {
        let ctx = lake().await;
        let days = "(SELECT day, sum(amount) AS r FROM o GROUP BY day)";
        for (query, by_hand) in [
            // the day before, by SET with the group's day
            ("SELECT day, MEASURE(revenue) AS r, MEASURE(revenue) AT (SET day = CURRENT day - INTERVAL '1 day') AS prev FROM sales GROUP BY day",
             format!("SELECT a.day, a.r, b.r FROM {days} a LEFT JOIN {days} b ON b.day = a.day - INTERVAL '1 day'")),
            // a view's own measure at the day before, by region: south's 01-06 is 5, east's 01-07 has none
            ("SELECT region, day, MEASURE(prev_day) AS p FROM sales GROUP BY region, day",
             "SELECT a.region, a.day, b.r FROM (SELECT DISTINCT region, day FROM o) a LEFT JOIN (SELECT region, day, sum(amount) AS r FROM o GROUP BY region, day) b \
              ON b.day = a.day - INTERVAL '1 day' AND b.region IS NOT DISTINCT FROM a.region".to_string()),
            // SET to a constant keeps the rest of the group
            ("SELECT region, MEASURE(revenue) AT (SET day = DATE '2026-01-06') AS on6 FROM sales GROUP BY region",
             "SELECT a.region, b.r FROM (SELECT DISTINCT region FROM o) a LEFT JOIN (SELECT region, sum(amount) AS r FROM o WHERE day = DATE '2026-01-06' GROUP BY region) b \
              ON a.region IS NOT DISTINCT FROM b.region".to_string()),
            // CURRENT of a day the WHERE pins; SET takes the WHERE's term on day away
            ("SELECT region, MEASURE(revenue) AT (SET day = CURRENT day - INTERVAL '1 day') AS prev FROM sales WHERE day = DATE '2026-01-06' GROUP BY region",
             "SELECT a.region, b.r FROM (SELECT DISTINCT region FROM o WHERE day = DATE '2026-01-06') a \
              LEFT JOIN (SELECT region, sum(amount) AS r FROM o WHERE day = DATE '2026-01-05' GROUP BY region) b ON a.region IS NOT DISTINCT FROM b.region".to_string()),
            // a running total: every day up to the group's
            ("SELECT day, MEASURE(revenue) AT (WHERE day <= CURRENT day) AS running FROM sales GROUP BY day",
             "SELECT a.day, sum(o.amount) FROM (SELECT DISTINCT day FROM o) a JOIN o ON o.day <= a.day GROUP BY a.day".to_string()),
            // rolling two days of distinct customers, by region (a NULL region equals none: NULL)
            ("SELECT region, day, MEASURE(customers) AT (WHERE region = CURRENT region AND day BETWEEN CURRENT day - INTERVAL '1 day' AND CURRENT day) AS c2 FROM sales GROUP BY region, day",
             "SELECT a.region, a.day, nullif(count(DISTINCT o.customer_id), 0) FROM (SELECT DISTINCT region, day FROM o) a \
              LEFT JOIN o ON o.region = a.region AND o.day BETWEEN a.day - INTERVAL '1 day' AND a.day GROUP BY a.region, a.day".to_string()),
            // WHERE, then VISIBLE: the running total of the north
            ("SELECT day, MEASURE(revenue) AT (WHERE day <= CURRENT day VISIBLE) AS running FROM sales WHERE region = 'north' GROUP BY day",
             "SELECT a.day, sum(o.amount) FROM (SELECT DISTINCT day FROM o WHERE region = 'north') a JOIN o ON o.day <= a.day AND o.region = 'north' GROUP BY a.day".to_string()),
            // a ratio at a context: this day's revenue over the running total, HAVING on it
            ("SELECT day, round(MEASURE(revenue) / MEASURE(revenue) AT (WHERE day <= CURRENT day), 6) AS part FROM sales GROUP BY day HAVING MEASURE(revenue) AT (WHERE day <= CURRENT day) > 40",
             "SELECT a.day, round(a.r / sum(o.amount), 6) FROM (SELECT day, sum(amount) AS r FROM o GROUP BY day) a JOIN o ON o.day <= a.day GROUP BY a.day, a.r HAVING sum(o.amount) > 40".to_string()),
        ] {
            let sql = rewritten(query).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert_eq!(rows(&ctx, &sql).await, rows(&ctx, &by_hand).await, "{query}\n{sql}");
        }
    }

    /// A plain read of a view with a measure at a changed context: each measure at the dimensions' grain.
    #[tokio::test]
    async fn the_default_form_works_a_kept_context_out() {
        let ctx = lake().await;
        let form = measures::default_form(&sales()).expect("a form").to_string();
        let by_hand = "SELECT a.day, a.region, a.r, a.c, a.p, b.t, d.pd FROM (SELECT day, region, sum(amount) AS r, count(DISTINCT customer_id) AS c, \
            sum(amount) / count(DISTINCT customer_id) AS p FROM o GROUP BY day, region) a JOIN (SELECT day, sum(amount) AS t FROM o GROUP BY day) b ON a.day = b.day \
            LEFT JOIN (SELECT day, region, sum(amount) AS pd FROM o GROUP BY day, region) d ON d.day = a.day - INTERVAL '1 day' AND d.region IS NOT DISTINCT FROM a.region";
        assert_eq!(rows(&ctx, &form).await, rows(&ctx, by_hand).await, "{form}");
    }

    #[test]
    fn at_reads_back_as_written() {
        let kept = stored("CREATE VIEW v AS SELECT region, sum(x) AS MEASURE revenue, revenue AT (ALL region, day VISIBLE) AS MEASURE t FROM t");
        assert!(kept.contains("pondra_at(revenue, pondra_all(region, day), pondra_visible())"), "{kept}");
        assert_eq!(measures::written(&kept), "CREATE VIEW v AS SELECT region, sum(x) AS MEASURE revenue, revenue AT (ALL region, day VISIBLE) AS MEASURE t FROM t");
        let q = stored("SELECT MEASURE(r) / MEASURE(r) AT (ALL) FROM v");
        assert_eq!(shown(&q), "SELECT MEASURE(r) / MEASURE(r) AT (ALL) FROM v", "AT binds tighter than /: {q}");
        let set = stored("SELECT MEASURE(r) AT (SET year = CURRENT year - 1, quarter = 'Q1') FROM v");
        assert_eq!(shown(&set), "SELECT MEASURE(r) AT (SET year = CURRENT year - 1 SET quarter = 'Q1') FROM v");
        assert_eq!(shown("SELECT 'pondra_at(x)' FROM t"), "SELECT 'pondra_at(x)' FROM t", "a string is left alone");
    }

    #[test]
    fn at_is_refused_by_name_where_it_means_nothing() {
        let code = |sql: &str| rewritten(sql).err().map(|e| crate::codes::of(&e).to_string());
        assert_eq!(code("SELECT region, (MEASURE(revenue) + 1) AT (ALL) FROM sales GROUP BY region").as_deref(), Some("42601"), "AT after a sum");
        assert_eq!(code("SELECT region, MEASURE(revenue) AT (ALL city) FROM sales GROUP BY region").as_deref(), Some("42703"), "no dimension city");
        assert_eq!(code("SELECT region FROM sales WHERE MEASURE(revenue) AT (ALL) > 1 GROUP BY region").as_deref(), Some("0A000"), "AT in WHERE");
        assert_eq!(code("SELECT x AT (ALL) FROM t").as_deref(), Some("42601"), "no view with measures");
        assert_eq!(code("SELECT CURRENT x + 1 FROM t").as_deref(), Some("42601"), "CURRENT outside AT");
        assert_eq!(code("SELECT region, MEASURE(revenue) AT (SET day = CURRENT day - INTERVAL '1 day') FROM sales GROUP BY region").as_deref(), Some("42803"), "CURRENT day not grouped");
        assert_eq!(code("SELECT region, MEASURE(prev_day) FROM sales GROUP BY region").as_deref(), Some("42803"), "a view's CURRENT day not grouped");
        assert_eq!(code("SELECT region, MEASURE(revenue) AT (SET city = 'x') FROM sales GROUP BY region").as_deref(), Some("42703"), "SET of no dimension");
        let why = rewritten("SELECT region, MEASURE(revenue) AT (WHERE day <= CURRENT day) FROM sales GROUP BY region").expect_err("refused").to_string();
        assert!(why.contains("CURRENT day needs day in GROUP BY, or WHERE day = …"), "{why}");
        // the rewrite runs for AT and CURRENT written anywhere (so they are refused by name), and not for their look-alikes
        assert!(wanted("SELECT x AT (ALL) FROM t") && wanted("SELECT x at(visible) FROM t") && wanted("SELECT CURRENT year - 1"));
        assert!(!wanted("SELECT * FROM t AT (VERSION => 3)") && !wanted("SELECT now() AT TIME ZONE 'UTC'"));
        assert!(!wanted("SELECT sum(x) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t") && !wanted("SELECT CURRENT_DATE"));
        let shaped = |sql: &str| Definition::parse(&stored(sql)).and_then(|d| measures::shape(&d.expect("measures"), &Parser::parse_sql(&datafusion::sql::sqlparser::dialect::GenericDialect {}, &stored(sql)).ok().and_then(|s| match s.into_iter().next() {
            Some(ast::Statement::Query(q)) => Some(*q),
            _ => None,
        }).expect("a query")));
        assert!(shaped("SELECT region, sum(x) AS MEASURE r, r AT (ALL) AS MEASURE t FROM t").is_ok());
        assert!(shaped("SELECT region, sum(x) AS MEASURE r, x AT (ALL) AS MEASURE t FROM t").is_err(), "AT after a column");
        assert!(shaped("SELECT region AT (ALL) AS d, sum(x) AS MEASURE r FROM t").is_err(), "AT in a dimension");
        assert!(shaped("SELECT region, sum(x) AS MEASURE r, r AT (SET region = CURRENT region) AS MEASURE t FROM t").is_ok());
        assert!(shaped("SELECT region, sum(x) AS MEASURE r, r + CURRENT region AS MEASURE t FROM t").is_err(), "CURRENT outside AT in a measure");
    }

    /// A quoted literal in a measure's query and in its AT is the value it was written as, through the rewrite: `'a''''b'`
    /// answers `a''b`, and `length('a''''b') = 4` holds (were it `a'b`, the AT would take no row and answer NULL), as the
    /// query written by hand does.
    #[tokio::test]
    async fn a_quoted_literal_in_a_measure_query_answers_as_written() {
        let ctx = lake().await;
        let query = "SELECT 'a''''b' AS s, region, MEASURE(revenue) AT (WHERE length('a''''b') = 4) AS t FROM sales GROUP BY region";
        let by_hand = "SELECT 'a''''b' AS s, region, (SELECT sum(amount) FROM o) AS t FROM o GROUP BY region";
        let sql = rewritten(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        let got = rows(&ctx, &sql).await;
        assert!(!got.is_empty() && got.iter().all(|r| r.starts_with("|a''b|")), "{query}\n  became {sql}\n  gave {got:?}");
        assert_eq!(got, rows(&ctx, by_hand).await, "{query}\n  became {sql}");
    }

    /// ytd() and rolling() are the time column's range at the rest of the group's context (audit 12-15 H1): a row grouped by
    /// region is that region's, and the query's WHERE holds. previous() is SET, as it was.
    #[tokio::test]
    async fn ytd_and_rolling_keep_the_querys_other_groups_and_filters() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE g AS SELECT * FROM (VALUES (DATE '2026-01-05', 'north', 10.0), (DATE '2026-01-05', 'south', 4.0), \
            (DATE '2026-01-08', 'north', 30.0), (NULL, 'north', 1.0)) AS t(day, region, amount)").await.expect("made").collect().await.expect("made");
        let mut d = Definition::parse(&stored("SELECT day::date AS day, region, sum(amount) AS MEASURE revenue FROM g")).expect("parses").expect("has measures");
        d.time = Some("day".into());
        let d = Arc::new(d);
        let run = |sql: &str| -> String {
            let mut stmts = crate::parsed::read(sql).expect("reads");
            let view = |name: &ast::ObjectName| -> Option<Arc<Definition>> { (text::object(name) == "daily").then(|| d.clone()) };
            measures::rewrite_with(&mut stmts, &view, &|_: &str| false).unwrap_or_else(|e| panic!("{sql}: {e}"));
            stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ")
        };
        let range = "day >= date_trunc('year', CURRENT day) AND day <= CURRENT day";
        let rolling = "day > CURRENT day - INTERVAL '2 days' AND day <= CURRENT day";
        for (short, by_at) in [
            ("SELECT region, day, ytd(revenue) AS y FROM daily GROUP BY region, day".to_string(),
             format!("SELECT region, day, MEASURE(revenue) AT (WHERE region = CURRENT region AND {range}) AS y FROM daily GROUP BY region, day")),
            ("SELECT region, day, rolling(revenue, '2 days') AS y FROM daily GROUP BY region, day".to_string(),
             format!("SELECT region, day, MEASURE(revenue) AT (WHERE region = CURRENT region AND {rolling}) AS y FROM daily GROUP BY region, day")),
            ("SELECT day, ytd(revenue) AS y FROM daily WHERE region = 'north' GROUP BY day".to_string(),
             format!("SELECT day, MEASURE(revenue) AT (WHERE {range} VISIBLE) AS y FROM daily WHERE region = 'north' GROUP BY day")),
        ] {
            assert_eq!(rows(&ctx, &run(&short)).await, rows(&ctx, &run(&by_at)).await, "{short}\n{}", run(&short));
        }
        // north on the 8th is its 10 and its 30; south's 4 is not in it
        let north = rows(&ctx, &run("SELECT region, day, ytd(revenue) AS y FROM daily WHERE region = 'north' GROUP BY region, day")).await;
        assert!(north.iter().any(|r| r.starts_with("|north|2026-01-08|40.0|")), "{north:?}");
        // (an item without an alias is named as written, not by the context it is read at)
        let named = run("SELECT day, ytd(revenue) FROM daily GROUP BY day");
        assert!(named.contains("AS \"ytd(revenue)\"") && !named.contains("SET day WHERE"), "{named}");
        let previous = rows(&ctx, &run("SELECT region, day, previous(revenue, 'day') AS p FROM daily GROUP BY region, day")).await;
        let by_at = rows(&ctx, &run("SELECT region, day, MEASURE(revenue) AT (SET day = CURRENT day - INTERVAL '1 day') AS p FROM daily GROUP BY region, day")).await;
        assert_eq!(previous, by_at);
    }

    /// The short spellings (S3-9): `ytd(m)`, `previous(m, 'year')` and `rolling(m, '12 months')` are `m AT (…)` over the
    /// view's time column, or the one `time => …` names (DX2), and rewrite exactly as that `AT` does, in a query (a measure
    /// in `MEASURE(…)` or bare) and in the view's own measures. The view's text keeps them as written. A call of one of the
    /// names over something that isn't a measure is left alone; a view with no time column, a length that isn't one, the
    /// wrong arguments or a use in WHERE are refused by name.
    #[test]
    fn ytd_previous_and_rolling_are_at_over_the_time_column() {
        let view = "SELECT day::date AS day, ship_day::date AS ship_day, region, sum(amount) AS MEASURE revenue, \
            ytd(revenue) AS MEASURE revenue_ytd, rolling(revenue, '7 days') AS MEASURE week FROM g";
        let mut d = Definition::parse(&stored(view)).expect("parses").expect("has measures");
        assert_eq!(d.measures.iter().map(|(n, e)| format!("{n} {e}")).collect::<Vec<_>>()[1..], ["revenue_ytd ytd(revenue)", "week rolling(revenue, '7 days')"], "kept as written");
        let untimed = Arc::new(d.clone());
        d.time = Some("day".into());
        let d = Arc::new(d);
        let run = |sql: &str, d: &Arc<Definition>| -> Result<String> {
            let mut stmts = crate::parsed::read(sql)?;
            let view = |name: &ast::ObjectName| -> Option<Arc<Definition>> { (text::object(name) == "daily").then(|| d.clone()) };
            measures::rewrite_with(&mut stmts, &view, &|_: &str| false)?;
            Ok(stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; "))
        };
        let ytd_calls = "day >= date_trunc('year', pondra_current(day)) AND day <= pondra_current(day)";
        for (short, at) in [
            ("SELECT day, ytd(MEASURE(revenue)) AS r FROM daily GROUP BY day".to_string(), format!("SELECT day, pondra_at(MEASURE(revenue), pondra_range(day, {ytd_calls})) AS r FROM daily GROUP BY day")),
            ("SELECT day, ytd(revenue) AS r FROM daily GROUP BY day".into(), format!("SELECT day, pondra_at(MEASURE(revenue), pondra_range(day, {ytd_calls})) AS r FROM daily GROUP BY day")),
            ("SELECT day, previous(MEASURE(revenue), 'year') AS r FROM daily GROUP BY day".into(), "SELECT day, MEASURE(revenue) AT (SET day = CURRENT day - INTERVAL '1 year') AS r FROM daily GROUP BY day".into()),
            ("SELECT day, previous(MEASURE(revenue), '2 Quarters') AS r FROM daily GROUP BY day".into(), "SELECT day, MEASURE(revenue) AT (SET day = CURRENT day - INTERVAL '6 months') AS r FROM daily GROUP BY day".into()),
            ("SELECT day, rolling(MEASURE(revenue), '12 months') AS r FROM daily GROUP BY day".into(), "SELECT day, pondra_at(MEASURE(revenue), pondra_range(day, day > pondra_current(day) - INTERVAL '12 months' AND day <= pondra_current(day))) AS r FROM daily GROUP BY day".into()),
            ("SELECT ship_day, ytd(MEASURE(revenue), time => 'ship_day') AS r FROM daily GROUP BY ship_day".into(),
             "SELECT ship_day, pondra_at(MEASURE(revenue), pondra_range(ship_day, ship_day >= date_trunc('year', pondra_current(ship_day)) AND ship_day <= pondra_current(ship_day))) AS r FROM daily GROUP BY ship_day".into()),
        ] {
            assert_eq!(run(&short, &d).unwrap_or_else(|e| panic!("{short}: {e}")), run(&at, &d).unwrap_or_else(|e| panic!("{at}: {e}")), "{short}");
        }
        // A view's own measure spelled short is the one written with AT.
        let written = format!("SELECT day::date AS day, ship_day::date AS ship_day, region, sum(amount) AS MEASURE revenue, \
            pondra_at(revenue, pondra_range(day, {ytd_calls})) AS MEASURE revenue_ytd, \
            pondra_at(revenue, pondra_range(day, day > pondra_current(day) - INTERVAL '7 days' AND day <= pondra_current(day))) AS MEASURE week FROM g");
        let mut at = Definition::parse(&stored(&written)).expect("parses").expect("has measures");
        at.time = Some("day".into());
        let at = Arc::new(at);
        for sql in ["SELECT day, MEASURE(revenue_ytd) AS r FROM daily GROUP BY day", "SELECT day, region, MEASURE(week) AS r FROM daily GROUP BY day, region"] {
            assert_eq!(run(sql, &d).unwrap_or_else(|e| panic!("{sql}: {e}")), run(sql, &at).unwrap_or_else(|e| panic!("{sql}: {e}")), "{sql}");
        }
        let not = |e: &str| spelled(&d, "daily", &Parser::new(&GenericDialect {}).try_with_sql(e).unwrap().parse_expr().unwrap(), &own(&d)).unwrap();
        assert!(not("previous(region, 'year')").is_none() && not("ytd(1)").is_none() && not("rolling(sum(amount), '2 days')").is_none(), "no measure first: not ours");
        assert!(not("mine.previous(revenue, 'year')").is_none(), "a function of the user's, called by its schema's name");
        let refused = |sql: &str, d: &Arc<Definition>| run(sql, d).expect_err(sql).to_string();
        let why = refused("SELECT day, ytd(MEASURE(revenue)) FROM daily GROUP BY day", &untimed);
        assert!(why.contains("time column") && why.contains("ALTER VIEW daily SET (time = 'day')") && why.contains("time => 'day'"), "{why}");
        let why = refused("SELECT day, MEASURE(revenue_ytd) FROM daily GROUP BY day", &untimed);
        assert!(why.contains("ALTER VIEW daily SET (time = 'day')"), "a view's own spelling, read with no time column: {why}");
        for (sql, says) in [
            ("SELECT day, previous(MEASURE(revenue), 'fortnight') FROM daily GROUP BY day", "units: day, week, month, quarter, year"),
            ("SELECT day, rolling(MEASURE(revenue), '0 days') FROM daily GROUP BY day", "a count and a unit"),
            ("SELECT day, previous(MEASURE(revenue)) FROM daily GROUP BY day", "previous() is ytd(m), previous(m, 'year') or rolling(m, '12 months')"),
            ("SELECT day, ytd(MEASURE(revenue), time => ship_day) FROM daily GROUP BY day", "time => 'ship_day'"),
            ("SELECT day FROM daily WHERE ytd(MEASURE(revenue)) > 0 GROUP BY day", "not WHERE"),
            ("SELECT day, ytd(MEASURE(revenue), time => 'shipday') FROM daily GROUP BY day", "daily has no column shipday (its columns: day, ship_day, region)"),
            ("SELECT day, ytd(DISTINCT MEASURE(revenue)) FROM daily GROUP BY day", "DISTINCT, ORDER BY or a null treatment is the measure's own"),
            ("SELECT day, previous(MEASURE(revenue), '2000000000 quarters') FROM daily GROUP BY day", "a count and a unit"),
            ("SELECT day, ytd(MEASURE(revenue) / MEASURE(revenue)) FROM daily GROUP BY day", "ytd() takes one measure"),
        ] {
            let why = refused(sql, &d);
            assert!(why.contains(says), "{sql}: {why}");
        }
        assert!(checked(&untimed).is_ok(), "a view may be made before its time column is said");
        let bad = Definition::parse(&stored("SELECT day::date AS day, sum(amount) AS MEASURE revenue, rolling(revenue, 'fortnight') AS MEASURE bad FROM g")).expect("parses").expect("has measures");
        let why = checked(&bad).expect_err("its words are checked before it has a time column").to_string();
        assert!(why.contains("units: day, week, month, quarter, year"), "{why}");
    }
}
