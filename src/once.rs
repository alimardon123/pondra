//! Views that keep each group once, when it's over: `CREATE MATERIALIZED VIEW v AS SELECT …
//! GROUP BY <a time bucket>, … EMIT FINAL` (ADR-052). The query is the one you would run by
//! hand; its GROUP BY says when a group is over. Any expression that only grows with a timestamp
//! column of the source is a window (`date_trunc('minute', ts)`, `date_bin(…)`, `CAST(ts AS
//! DATE)`, `floor(date_part('epoch', ts) / 60)`), and a group is over once the watermark's bucket is past it.
//! `GROUP BY user, SESSION(ts, INTERVAL '30 minutes')` is a session view (`views::Sessions`).
//!
//! The view's partial rows are kept as any GROUP BY view's are, in `{v}$open`, which no one else
//! reads; the groups that are over go to `v`, once, with the watermark they were cut at as the
//! producer's seq (exactly once, as a window view's `_final` is). `WITH (lateness = '10
//! seconds')` waits for rows that much out of order; `WITH (idle = '1 minute')` moves time on
//! with the clock once no row has come for that long, so a quiet source's last group is kept too.
//! Rows later than that are counted (`pondra.flows`' `late_rows`) and stay in their table.
//!
//! Over a join, the first table's rows say when a group is over (`elsewhere`). A write to another table it reads changes the
//! groups that are still open, as a live view's (`View::looks_up`), and counts once for each it comes too late for
//! (`late_groups`); a group kept already stays as it was kept.
use crate::codes::coded;
use crate::store::*;
use crate::views::{Once, Options, Sessions, View};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::{Column, ScalarValue};
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::sql::sqlparser::ast;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock, Mutex};

/// The table a view's partial rows are kept in, and its entry's name.
pub fn open(name: &str) -> String { format!("{name}$open") }

/// `CREATE MATERIALIZED VIEW … EMIT FINAL`: the statement without its last two words.
pub fn emit_final(sql: &str) -> Option<String> {
    if crate::text::head(sql) != "create" {
        return None;
    }
    static END: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^(\s*CREATE\s+(?:OR\s+REPLACE\s+)?MATERIALIZED\s+VIEW\b.*?)\s+EMIT\s+FINAL\s*;?\s*$").expect("a regex"));
    END.captures(sql).map(|c| c[1].to_string())
}

/// A view's query that ends `EMIT FINAL` (`POST /views/{v}`'s body): the query without its last two words.
pub fn final_query(sql: &str) -> Option<String> {
    static END: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?is)^(.*?)\s+EMIT\s+FINAL\s*;?\s*$").expect("a regex"));
    END.captures(sql).map(|c| c[1].to_string())
}

/// EMIT FINAL's options, checked once for a view of groups (`create`) and of matches (`matches::create`): it keeps
/// `each` (each group once, when it's over; each match once, when it's decided), so no other way of keeping its rows
/// goes with it. Refused 0A000.
pub(crate) fn final_options(o: &Options, each: &str) -> Result<()> {
    if !(o.emit.is_none() && o.join.is_none() && o.history.is_none() && o.sessions.is_none()) {
        return Err(coded("0A000", format!("EMIT FINAL keeps {each}: no window, session, join or history options with it")));
    }
    if !o.expect.is_empty() {
        return Err(coded("0A000", format!("EMIT FINAL keeps {each}: put checks on a view of the rows before it")));
    }
    if o.lag_secs.is_some() || !o.moves.is_empty() {
        return Err(coded("0A000", format!("EMIT FINAL keeps {each}, from the rows as they come: not on a schedule or after tasks; leave SCHEDULE and AFTER out")));
    }
    Ok(())
}

/// `EMIT FINAL`: a session view if the GROUP BY has `SESSION(ts, gap)`, else a view whose
/// window is its time bucket (`views::create` under `{name}$open`, with the table `name`).
pub async fn create(lake: &Lake, name: &str, sql: &str, o: Options, scope: &crate::rights::Scope) -> Result<()> {
    if let Some(m) = crate::views::Matchings::get().filter(|m| (m.wanted)(sql)) {
        return (m.create)(lake, name, sql, o, scope).await; // (a MATCH_RECOGNIZE has no GROUP BY time bucket: `matches.rs`)
    }
    final_options(&o, "each group once, when it's over")?;
    let (select, mut stmt) = select(sql)?;
    if let Some((time, gap_secs, rest)) = session(&select, &mut stmt)? {
        let s = Sessions { time, gap_secs, lateness_secs: o.lateness_secs, keys: vec![], idle_secs: o.idle_secs };
        return crate::views::made(lake, name, &rest, &rest, Options { sessions: Some(s), from: o.from.clone(), ..Default::default() }, scope).await; // (its `from` in its one commit: `create` won't write it again)
    }
    if let Some(v) = lake.cat.get::<View>(&crate::views::view_key(&open(name))).await? {
        ensure!(v.once.is_some(), "view {name} already exists");
    } else {
        ensure!(lake.cat.get::<TableMeta>(&table_key(name)).await?.is_none() && lake.cat.get::<View>(&crate::views::view_key(name)).await?.is_none(), "table {name} already exists");
    }
    let source = crate::views::source(lake, sql).await?;
    let src: TableMeta = lake.cat.get::<TableMeta>(&table_key(&source)).await?.with_context(|| format!("no table {source}"))?.logical();
    if let Some((panes, hop)) = hop(&select, &stmt, sql)? {
        if !src.columns().any(|(n, t)| *n == hop.time && t.starts_with("Timestamp")) {
            return Err(coded("42804", format!("HOP({}, …): a timestamp column of {source}", hop.time)));
        }
        crate::format::require(lake, crate::format::WINDOWS, "a sliding window (HOP)").await.map_err(|e| coded("0A000", format!("{e:#}")))?;
        let once = Once { into: name.to_string(), column: hop.start, time: hop.time, bucket: hop.bucket, lateness_secs: o.lateness_secs, idle_secs: o.idle_secs, hop: Some(hop.hop) };
        return crate::views::made(lake, &open(name), &panes, &panes, Options { keep: Some(once), from: o.from.clone(), ..Default::default() }, scope).await;
    }
    let (column, time, bucket) = window(&select, &src)?;
    let once = Once { into: name.to_string(), column, time, bucket, lateness_secs: o.lateness_secs, idle_secs: o.idle_secs, hop: None };
    crate::views::made(lake, &open(name), sql, sql, Options { keep: Some(once), from: o.from.clone(), ..Default::default() }, scope).await // (its `from` in its one commit: `create` won't write it again)
}

/// What `hop` finds: the view's window start column, the source's time column, the pane each row is in (over `"time"`,
/// as `Once::bucket`), and the window.
struct Hopping {
    start: String,
    time: String,
    bucket: String,
    hop: crate::views::Hop,
}

/// `HOP(ts, INTERVAL '1 minute', INTERVAL '5 minutes')` in the GROUP BY (Flink's, the slide first): a window that long
/// every slide. The query that keeps its panes, `date_bin(slide, ts)`, in place of `HOP(…)`: its SELECT's `window_start`
/// and `window_end` are each pane's start and that plus the size (each window's, once it adds up the panes it covers,
/// `emit`), added after its own columns where it names neither.
fn hop(s: &ast::Select, stmts: &[ast::Statement], written: &str) -> Result<Option<(String, Hopping)>> {
    let ast::GroupByExpr::Expressions(by, _) = &s.group_by else { return Ok(None) };
    let is = |e: &ast::Expr| matches!(e, ast::Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("hop"));
    let Some(found) = by.iter().find(|e| is(e)) else { return Ok(None) };
    let form = "HOP(ts, INTERVAL '1 minute', INTERVAL '5 minutes'): its time column, how often a window starts, and how long each is";
    let args = arguments(found);
    args.first().map_or(Ok(()), |t| elsewhere(s, t))?;
    let time = match &args[..] {
        [ast::Expr::Identifier(t), _, _] => name(t),
        [ast::Expr::CompoundIdentifier(p), _, _] => name(p.last().expect("a part")),
        _ => return Err(coded("42601", form)),
    };
    let (Ok(slide), Ok(size)) = (interval(&args[1]), interval(&args[2])) else { return Err(coded("42601", form)) };
    let span = crate::objects::span;
    if !(slide > 0 && slide < size && size % slide == 0) {
        return Err(coded("22023", format!("HOP({time}, INTERVAL '{}', INTERVAL '{}'): a window starts every slide, so the slide is less than the size and divides it (one as long as its slide is date_bin's)", span(slide), span(size))));
    }
    let pane = |t: &str| format!("date_bin(INTERVAL '{}', {t})", span(slide));
    let parse = |e: &str| crate::parsed::expression(e);
    let t = args[0].to_string(); // (as written: `p.ts`, where another table it joins has a `ts` too)
    let made = [parse(&pane(&t))?, parse(&format!("{} + INTERVAL '{}'", pane(&t), span(size)))?];
    let mut stmts = stmts.to_vec();
    let ast::Statement::Query(q) = &mut stmts[0] else { unreachable!() };
    let ast::SetExpr::Select(sel) = q.body.as_mut() else { unreachable!() };
    const WINDOW: [&str; 2] = ["window_start", "window_end"];
    let mut names: [Option<ast::Ident>; 2] = [None, None];
    for item in sel.projection.iter_mut() {
        let (e, alias) = match item {
            ast::SelectItem::UnnamedExpr(e) => (e.clone(), None),
            ast::SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), Some(alias.clone())),
            _ => continue,
        };
        let which = match &e {
            ast::Expr::Identifier(i) => WINDOW.iter().position(|w| name(i) == *w),
            _ => None,
        };
        let Some(which) = which else {
            if named(&e).iter().any(|c| WINDOW.contains(&c.as_str())) {
                return Err(coded("42601", format!("HOP's window_start and window_end are columns of the view: SELECT them as they are, and work with them as you read it ({e})")));
            }
            continue;
        };
        if names[which].is_some() {
            return Err(coded("42601", format!("HOP: {} once in the SELECT", WINDOW[which])));
        }
        let alias = alias.unwrap_or_else(|| ast::Ident::new(WINDOW[which]));
        names[which] = Some(alias.clone());
        *item = ast::SelectItem::ExprWithAlias { expr: made[which].clone(), alias };
    }
    for which in 0..2 {
        if names[which].is_none() {
            let alias = ast::Ident::new(WINDOW[which]);
            sel.projection.push(ast::SelectItem::ExprWithAlias { expr: made[which].clone(), alias: alias.clone() });
            names[which] = Some(alias);
        }
    }
    let [Some(start), Some(end)] = names else { unreachable!() };
    if let ast::GroupByExpr::Expressions(by, _) = &mut sel.group_by {
        by.retain(|e| !is(e));
        by.extend([&start, &end].map(|i| ast::Expr::Identifier(ast::Ident::with_quote('"', name(i)))));
    }
    let hop = crate::views::Hop { slide_secs: slide, size_secs: size, end: name(&end), written: written.trim().to_string() };
    Ok(Some((stmts[0].to_string(), Hopping { start: name(&start), bucket: pane(&format!("\"{}\"", time.replace('"', "\"\""))), time, hop })))
}

/// The query's one SELECT, parsed.
fn select(sql: &str) -> Result<(ast::Select, Vec<ast::Statement>)> {
    let stmts = crate::parsed::once(sql)?;
    let plain = "EMIT FINAL ends one SELECT … GROUP BY …";
    let [ast::Statement::Query(q)] = &stmts[..] else { bail!(crate::codes::coded("42P17", plain)) };
    let ast::SetExpr::Select(s) = q.body.as_ref() else { bail!(crate::codes::coded("42P17", plain)) };
    ensure!(matches!(&s.group_by, ast::GroupByExpr::Expressions(by, _) if !by.is_empty()), coded("42P17", "EMIT FINAL keeps each group once it's over: GROUP BY a time bucket, such as date_trunc('minute', ts) AS minute"));
    Ok((s.as_ref().clone(), stmts))
}

/// `SESSION(ts, INTERVAL '30 minutes')` (Spark's `session_window` too) in the GROUP BY: its
/// column, its gap, and the query without it (a session view groups by its keys).
fn session(s: &ast::Select, stmts: &mut [ast::Statement]) -> Result<Option<(String, u64, String)>> {
    let ast::GroupByExpr::Expressions(by, _) = &s.group_by else { return Ok(None) };
    let is = |e: &ast::Expr| matches!(e, ast::Expr::Function(f) if matches!(f.name.to_string().to_lowercase().as_str(), "session" | "session_window"));
    let Some(found) = by.iter().find(|e| is(e)) else { return Ok(None) };
    let args = arguments(found);
    args.first().map_or(Ok(()), |t| elsewhere(s, t))?;
    let time = match &args[..] {
        [ast::Expr::Identifier(t), _] => name(t),
        [ast::Expr::CompoundIdentifier(p), _] => name(p.last().expect("a part")),
        _ => bail!("SESSION(ts, INTERVAL '30 minutes'): its time column and the gap that ends a session"),
    };
    let gap = &args[1];
    let gap_secs = interval(gap).context("SESSION(ts, INTERVAL '30 minutes'): the gap is an INTERVAL")?;
    let ast::Statement::Query(q) = &mut stmts[0] else { unreachable!() };
    let ast::SetExpr::Select(sel) = q.body.as_mut() else { unreachable!() };
    if let ast::GroupByExpr::Expressions(by, _) = &mut sel.group_by {
        by.retain(|e| !is(e));
    }
    Ok(Some((time, gap_secs, stmts[0].to_string())))
}

/// A function's arguments, as expressions.
fn arguments(e: &ast::Expr) -> Vec<ast::Expr> {
    let ast::Expr::Function(f) = e else { return vec![] };
    let ast::FunctionArguments::List(l) = &f.args else { return vec![] };
    l.args.iter().filter_map(|a| match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e.clone()),
        _ => None,
    }).collect()
}

/// The columns an expression names.
fn named(e: &ast::Expr) -> Vec<String> {
    let mut out = vec![];
    let _ = crate::walk::visit_expressions(e, |x| {
        match x {
            ast::Expr::Identifier(i) => out.push(name(i)),
            ast::Expr::CompoundIdentifier(p) => out.extend(p.last().map(name)),
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    out
}

/// An unquoted name as SQL means it (lower case); a quoted one as written.
fn name(i: &ast::Ident) -> String { crate::text::ident(i) }

/// `INTERVAL '30 minutes'`, in seconds.
fn interval(e: &ast::Expr) -> Result<u64> {
    let ast::Expr::Interval(i) = e else { bail!("an INTERVAL, such as INTERVAL '30 minutes'") };
    let amount = match i.value.as_ref() {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => s.clone(),
            other => other.to_string(),
        },
        other => other.to_string(),
    };
    crate::layout::seconds(&match &i.leading_field {
        Some(f) => format!("{amount} {f}"),
        None => amount,
    })
}

/// How an expression moves with time: not at all, only up with one column, or otherwise.
enum Grows {
    Constant,
    With(String),
    No,
}

/// Does `e` only grow (never go down) as one column grows? Built from what does: the column, a
/// constant, `date_trunc`, `date_bin`, `time_bucket`, casts to a date, time or number, `floor`
/// and friends, the year or epoch of a time, adding or taking away a constant, and multiplying or
/// dividing by a positive one. `hour(ts)` comes back round every day, so it doesn't.
fn grows(e: &ast::Expr) -> Grows {
    use ast::{BinaryOperator as B, Expr as E};
    let constant = |e: &ast::Expr| named(e).is_empty();
    let positive = |e: &ast::Expr| match e {
        E::Value(v) => matches!(&v.value, ast::Value::Number(n, _) if n.parse::<f64>().is_ok_and(|n| n > 0.0)),
        _ => false,
    };
    // (a function of one growing argument, the rest constant)
    let one = |args: &[ast::Expr], at: usize| match args.get(at).map(grows) {
        Some(g @ Grows::With(_)) if args.iter().enumerate().all(|(i, a)| i == at || constant(a)) => g,
        _ => Grows::No,
    };
    match e {
        _ if constant(e) => Grows::Constant,
        E::Identifier(i) => Grows::With(name(i)),
        E::CompoundIdentifier(p) => Grows::With(name(p.last().expect("a part"))),
        E::Nested(e) | E::UnaryOp { op: ast::UnaryOperator::Plus, expr: e } | E::Floor { expr: e, .. } | E::Ceil { expr: e, .. } => grows(e),
        E::Cast { expr, data_type, .. } => {
            let t = data_type.to_string().to_uppercase();
            match ["DATE", "TIMESTAMP", "DATETIME", "BIGINT", "INT", "INTEGER", "DOUBLE", "FLOAT", "REAL", "DECIMAL", "NUMERIC"].iter().any(|k| t.starts_with(k)) {
                true => grows(expr),
                false => Grows::No,
            }
        }
        E::Extract { field, expr, .. } => match field.to_string().to_uppercase().as_str() {
            "YEAR" | "EPOCH" | "ISOYEAR" | "DECADE" | "CENTURY" | "MILLENNIUM" => grows(expr),
            _ => Grows::No,
        },
        E::Function(f) => {
            let args = arguments(e);
            match f.name.to_string().to_lowercase().as_str() {
                "date_trunc" | "datetrunc" => match &args[..] {
                    [E::Value(v), _] if matches!(&v.value, ast::Value::SingleQuotedString(_)) => one(&args, 1),
                    _ => Grows::No,
                },
                "date_bin" | "time_bucket" => one(&args, 1),
                "date_part" | "datepart" => match &args[..] {
                    [E::Value(v), _] if matches!(&v.value, ast::Value::SingleQuotedString(u) if matches!(u.to_lowercase().as_str(), "year" | "epoch" | "isoyear" | "decade" | "century" | "millennium")) => one(&args, 1),
                    _ => Grows::No,
                },
                "date" | "to_date" | "year" | "isoyear" | "epoch" | "epoch_ms" | "epoch_us" | "epoch_ns" | "unix_timestamp" | "to_unixtime" | "floor" | "ceil" | "ceiling" | "trunc" | "round"
                | "to_timestamp" | "to_timestamp_seconds" | "to_timestamp_millis" | "to_timestamp_micros" | "to_timestamp_nanos" => one(&args, 0),
                _ => Grows::No,
            }
        }
        E::BinaryOp { left, op, right } => match (op, grows(left), grows(right)) {
            (B::Plus, g @ Grows::With(_), Grows::Constant) | (B::Plus, Grows::Constant, g @ Grows::With(_)) | (B::Minus, g @ Grows::With(_), Grows::Constant) => g,
            (B::Multiply, g @ Grows::With(_), _) if positive(right) => g,
            (B::Multiply, _, g @ Grows::With(_)) if positive(left) => g,
            (B::Divide | B::DuckIntegerDivide | B::MyIntegerDivide, g @ Grows::With(_), _) if positive(right) => g,
            _ => Grows::No,
        },
        _ => Grows::No,
    }
}

/// The first table a query reads, which its view follows, as its columns are written (`p` of `payments p`), and those it joins.
fn read(s: &ast::Select) -> Option<(String, Vec<String>)> {
    let called = |t: &ast::TableFactor| match t {
        ast::TableFactor::Table { name: n, alias, .. } => alias.as_ref().map(|a| name(&a.name)).or_else(|| n.0.last().and_then(|p| p.as_ident()).map(name)),
        ast::TableFactor::Derived { alias, .. } => alias.as_ref().map(|a| name(&a.name)),
        _ => None,
    };
    let mut read = s.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))).map(called);
    let first = read.next()??;
    let others = read.flatten().filter(|t| *t != first).collect();
    Some((first, others))
}

/// The time `e` is written over, where it is another table's than the first (`o.ts`): its rows don't say when a group is over, and
/// the first may have a column of that name too, whose time would be taken for it. As its refusal says it.
fn elsewhere(s: &ast::Select, e: &ast::Expr) -> Result<()> {
    let Some((first, others)) = read(s) else { return Ok(()) };
    let mut found = None;
    let _ = crate::walk::visit_expressions(e, |x| {
        if let ast::Expr::CompoundIdentifier(p) = x {
            let of = p.len().checked_sub(2).map(|i| name(&p[i])).filter(|t| others.contains(t));
            found = found.take().or(of.map(|t| (t, x.to_string())));
        }
        ControlFlow::<()>::Continue(())
    });
    match found {
        None => Ok(()),
        Some((t, column)) => Err(coded("42P17", format!("EMIT FINAL: the rows of {first}, the first table in the FROM, say when a group is over, and {column} is {t}'s: group by a time of {first}'s, or name {t} first"))),
    }
}

/// The GROUP BY's time bucket: the view's column it is, the source's timestamp column it grows
/// with, and the expression over that column alone (written `"ts"`).
fn window(s: &ast::Select, src: &TableMeta) -> Result<(String, String, String)> {
    let ast::GroupByExpr::Expressions(by, _) = &s.group_by else { bail!(coded("42P17", "EMIT FINAL: GROUP BY a time bucket")) };
    let timestamp = |c: &str| src.columns().any(|(n, t)| n == c && (t.starts_with("Timestamp") || t.starts_with("Date")));
    // (each GROUP BY item as the SELECT names it: an alias, a position, or the same expression)
    let projected: Vec<(Option<String>, ast::Expr)> = s.projection.iter().filter_map(|p| match p {
        ast::SelectItem::ExprWithAlias { expr, alias } => Some((Some(name(alias)), expr.clone())),
        ast::SelectItem::UnnamedExpr(e @ ast::Expr::Identifier(i)) => Some((Some(name(i)), e.clone())),
        ast::SelectItem::UnnamedExpr(e) => Some((None, e.clone())),
        _ => None,
    }).collect();
    let (mut found, mut repeats, mut others) = (vec![], vec![], None);
    for g in by {
        let item = match g {
            ast::Expr::Identifier(i) => projected.iter().find(|(n, _)| n.as_deref() == Some(&name(i))).cloned().or(Some((Some(name(i)), g.clone()))),
            ast::Expr::Value(v) => match &v.value {
                ast::Value::Number(n, _) => n.parse::<usize>().ok().and_then(|n| projected.get(n.wrapping_sub(1))).cloned(),
                _ => None,
            },
            _ => Some(projected.iter().find(|(_, e)| e.to_string() == g.to_string()).cloned().unwrap_or((None, g.clone()))),
        };
        let Some((column, e)) = item else { continue };
        if let Err(refused) = elsewhere(s, &e) {
            others = others.or((!matches!(e, ast::Expr::CompoundIdentifier(_))).then_some(refused));
            continue; // (a key of another table's: no time of this view's)
        }
        match grows(&e) {
            Grows::With(t) if timestamp(&t) => found.push((column, t, e)),
            Grows::No if named(&e).iter().any(|c| timestamp(c)) => repeats.push(e.to_string()),
            _ => {}
        }
    }
    let (column, time, mut e) = match found.len() {
        1 => found.remove(0),
        0 if !repeats.is_empty() => bail!(coded("42P17", format!("EMIT FINAL: {} comes back round, so its groups are never over. Group by a time that only grows: date_trunc('hour', ts), date_bin(INTERVAL '5 minutes', ts), CAST(ts AS DATE)", repeats[0]))),
        0 => {
            let of = read(s).filter(|(_, others)| !others.is_empty()).map_or(String::new(), |(first, _)| format!(" of {first}, the first table in the FROM"));
            return Err(others.unwrap_or_else(|| coded("42P17", format!("EMIT FINAL keeps each group once it's over: GROUP BY a time bucket of a timestamp column{of}, such as date_trunc('minute', ts) AS minute"))));
        }
        _ => bail!(coded("42P17", format!("EMIT FINAL: one time bucket in the GROUP BY, not {} and {}", found[0].2, found[1].2))),
    };
    let column = column.ok_or_else(|| coded("42P17", format!("EMIT FINAL: name the window in the SELECT, as {e} AS window_start")))?;
    // (over the time column alone, as `"ts"`: worked out for the watermark and each new row)
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        if matches!(x, ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)) {
            *x = ast::Expr::Identifier(ast::Ident::with_quote('"', time.clone()));
        }
        ControlFlow::<()>::Continue(())
    });
    Ok((column, time, crate::text::print(&e)))
}

/// A view's bucket, planned once over its time column (per lake and expression).
type Planned = (Arc<dyn PhysicalExpr>, SchemaRef);

/// What a lake keeps for its `EMIT FINAL` views (invariant 301): each one's bucket, planned once, by its time column and
/// expression (`planned`).
#[derive(Default)]
pub struct Buckets(Mutex<HashMap<(String, String), Planned>>);

impl crate::lake_state::LakeState for Buckets {
    const NAME: &'static str = "once";
    const ABOUT: &'static str = "the buckets of its EMIT FINAL views, each planned once over its time column";
    fn make() -> Self {
        Buckets::default()
    }
}

async fn planned(lake: &Lake, source: &str, o: &Once) -> Result<Planned> {
    let (buckets, key) = (lake.state::<Buckets>()?, (o.time.clone(), o.bucket.clone()));
    if let Some(p) = buckets.0.lock().unwrap().get(&key) {
        return Ok(p.clone());
    }
    let src: TableMeta = lake.cat.get::<TableMeta>(&table_key(source)).await?.with_context(|| format!("no table {source}"))?.logical();
    let t = src.schema()?.field_with_name(&o.time)?.data_type().clone();
    let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(&o.time, t, true)]));
    let df = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
    let ctx = crate::query::session_for(lake, "", "", None, &crate::auth::Principal::node().scope.upkeep()).await?;
    let e = bucket_expr(&ctx.state(), &o.bucket, &df)?;
    let volatile = crate::optimize::any_in(&e, &mut |x| matches!(x, datafusion::logical_expr::Expr::ScalarFunction(f) if f.func.signature().volatility == datafusion::logical_expr::Volatility::Volatile));
    let p = (crate::checked::physical(&*ctx.state_ref().read(), e, &df)?, schema);
    if !volatile {
        buckets.0.lock().unwrap().insert(key, p.clone()); // (one that calls a volatile function may hold its lake, `nextval`: kept, the lake would keep itself)
    }
    Ok(p)
}

/// A view's bucket (`Once::bucket`, as `window` and `hop` print it) over its time column, planned in `state`, as it was printed.
fn bucket_expr(state: &datafusion::execution::SessionState, bucket: &str, df: &datafusion::common::DFSchema) -> Result<datafusion::logical_expr::Expr> {
    Ok(crate::optimize::whole_literals(state.create_logical_expr(bucket, df)?)?)
}

/// The buckets of `times`, any timestamp type.
fn buckets(p: &Planned, times: &ArrayRef) -> Result<ArrayRef> {
    let column = datafusion::arrow::compute::cast(times, p.1.field(0).data_type())?;
    let b = RecordBatch::try_new(p.1.clone(), vec![column])?;
    Ok(p.0.evaluate(&b)?.into_array(b.num_rows())?)
}

/// The buckets of these watermarks (µs).
fn marks(p: &Planned, us: &[i64]) -> Result<Vec<ScalarValue>> {
    let a: ArrayRef = Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(us.to_vec()));
    let b = buckets(p, &a)?;
    (0..b.len()).map(|i| Ok(ScalarValue::try_from_array(&b, i)?)).collect()
}

/// Up to which watermark (µs) `view`'s groups are cut: a row for one of them that comes from then on is late, though the group
/// is kept a commit later (`emit`). 0: none is. A view last kept by a node from before says it by its emission's mark.
async fn cut(lake: &Lake, view: &str, v: &View) -> Result<u64> {
    for kind in ["cut", "emit"] {
        if let Some(at) = lake.cat.get(&producer_key(&format!("{kind}:{}", crate::views::job_id(view, v)))).await? {
            return Ok(at);
        }
    }
    Ok(0)
}

/// Leader: the groups of `view` (`{into}$open`) the watermark is now past, appended to `into`
/// with the watermark as the producer's seq (`prev`: the last one), so each is kept once. A
/// round whose watermark moved within the same bucket commits nothing.
/// They are cut first, in a commit of its own, and read as of it: every write before it is in them, and one sequenced after it is
/// packed after it too (`Owes::marked`), so its rows are counted late. Read and then kept, a write between was in neither.
pub async fn emit(lake: &Lake, log: &crate::log::Log, view: &str, v: &View, o: &Once) -> Result<crate::runs::Did> {
    use crate::runs::Did;
    if v.fill.is_some() && lake.cat.get::<u64>(&producer_key(&format!("fill:{}", crate::views::job_id(view, v)))).await?.is_none() {
        return Ok(Did::Nothing); // (a view made over rows has its groups only once its fill commits: kept before, they'd be empty, and never again)
    }
    let Some(wm) = crate::views::watermark(lake, &v.source, &o.time, o.lateness_secs, o.idle_secs).await? else { return Ok(Did::Nothing) };
    let producer = format!("emit:{}", crate::views::job_id(view, v));
    let done: u64 = lake.cat.get(&producer_key(&producer)).await?.unwrap_or(0);
    if wm <= done as i64 {
        return Ok(Did::Nothing);
    }
    let p = planned(lake, &v.source, o).await?;
    let [lo, hi] = <[ScalarValue; 2]>::try_from(marks(&p, &[done as i64, wm])?).map_err(|_| anyhow::anyhow!("two marks"))?;
    if hi.is_null() || (done > 0 && lo == hi) {
        return Ok(Did::Nothing);
    }
    let src = |producer: String, prev: u64| crate::log::Src { producer, seq: wm as u64, prev: Some(prev), door: false, for_table: None, by: None, keys: None };
    let cutter = format!("cut:{}", crate::views::job_id(view, v));
    let last: u64 = lake.cat.get(&producer_key(&cutter)).await?.unwrap_or(0);
    let mut upto = None; // (cut by a run that ended before it kept them: as they are now)
    if last < wm as u64 {
        let ack = crate::views::append(lake, log, &o.into, src(cutter, last), vec![]).await?;
        if Did::of(&ack, 0) == Did::Nothing {
            return Ok(Did::Nothing);
        }
        crate::views::seen(lake, ack.seg).await?;
        upto = Some(ack.seg);
    }
    let (ctx, meta) = opened(lake, view, upto).await?;
    if let Some(h) = &o.hop {
        let rows = crate::engine::sql(&ctx, &windows(&meta, o, h, (done > 0).then_some(&lo), &hi)?).await?.collect().await?;
        let n = rows.iter().map(RecordBatch::num_rows).sum::<usize>() as u64;
        let ack = crate::views::append(lake, log, &o.into, src(producer, done), rows).await?;
        return Ok(Did::of(&ack, n));
    }
    use datafusion::prelude::{ident, lit};
    let g = ident(&o.column);
    let mut rows = ctx.table("__open").await?.filter(g.clone().lt(lit(hi)))?;
    if done > 0 {
        rows = rows.filter(g.clone().gt_eq(lit(lo)))?;
    }
    let rows = rows.sort(vec![g.sort(true, true)])?.collect().await?;
    let n = rows.iter().map(RecordBatch::num_rows).sum::<usize>() as u64;
    let ack = crate::views::append(lake, log, &o.into, src(producer, done), rows).await?;
    Ok(Did::of(&ack, n))
}

/// A sliding window's query (`Once::hop`) over its panes (`__open`): each window that starts on a pane is the panes it
/// covers (every pane shifted back by each slide a window can start before it, grouped by where that window starts; sums
/// and counts added, the min of mins, the max of maxes), kept once its last pane is over: its last pane in [`lo`, `hi`),
/// the buckets of the watermarks it was last cut at and is now (no `lo`: the first time).
fn windows(meta: &TableMeta, o: &Once, h: &crate::views::Hop, lo: Option<&ScalarValue>, hi: &ScalarValue) -> Result<String> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    let us = |v: &ScalarValue| match v.cast_to(&DataType::Timestamp(TimeUnit::Microsecond, None))? {
        ScalarValue::TimestampMicrosecond(Some(us), _) => Ok(us),
        other => bail!("a window's bucket is a time, not {other}"),
    };
    let back = (h.size_secs - h.slide_secs) as i64 * 1_000_000; // (from a window's start to its last pane)
    let q = |c: &str| format!("\"{}\"", c.replace('"', "\"\""));
    let w = q(&o.column);
    let offsets = (0..h.size_secs / h.slide_secs).map(|i| format!("(INTERVAL '{} seconds')", i * h.slide_secs)).collect::<Vec<_>>().join(", ");
    let cols = meta.columns().filter(|(c, _)| *c != "_deleted").map(|(c, _)| match (meta.key.iter().any(|k| k == c), meta.merge.get(c).map(String::as_str)) {
        (true, _) if *c == o.column || *c == h.end => format!("{0} - __o AS {0}", q(c)),
        (true, _) => q(c),
        (_, Some("count" | "sum")) => format!("sum({0}) AS {0}", q(c)),
        (_, Some(f)) => format!("{f}({0}) AS {0}", q(c)),
        (_, None) => q(c),
    }).collect::<Vec<_>>().join(", ");
    let keys = meta.key.iter().map(|k| if *k == o.column || *k == h.end { format!("{} - __o", q(k)) } else { q(k) }).collect::<Vec<_>>().join(", ");
    let mut cut = format!("{w} - __o < to_timestamp_micros({})", us(hi)? - back);
    if let Some(lo) = lo {
        let from = us(lo)? - back;
        cut = format!("{w} >= to_timestamp_micros({from}) AND {w} - __o >= to_timestamp_micros({from}) AND {cut}");
    }
    Ok(format!("SELECT {cols} FROM __open CROSS JOIN (VALUES {offsets}) AS __offsets(__o) WHERE {cut} GROUP BY {keys} ORDER BY {w}"))
}

/// A flush's rows of `v`'s source that came for groups already kept (their bucket is before the
/// one of the watermark they were cut at): counted, as `pondra$expectations`' `$late` of the
/// view. Only a row older than that watermark can be one, so most flushes cost a min().
pub async fn late(lake: &Lake, view: &str, v: &View, o: &Once, rows: &[RecordBatch]) -> Result<Option<RecordBatch>> {
    use datafusion::arrow::array::BooleanArray;
    let done = cut(lake, view, v).await?;
    if done == 0 {
        return Ok(None);
    }
    let src: TableMeta = lake.cat.get::<TableMeta>(&table_key(&v.source)).await?.with_context(|| format!("no table {}", v.source))?;
    let stored = src.stored(&o.time).unwrap_or(&o.time).to_string();
    let us = datafusion::arrow::datatypes::DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None);
    let (mut n, mut p) = (0i64, None);
    for b in rows {
        let Some(c) = b.column_by_name(&o.time).or_else(|| b.column_by_name(&stored)) else { continue };
        let t = datafusion::arrow::compute::cast(c, &us)?;
        let t = t.as_any().downcast_ref::<datafusion::arrow::array::TimestampMicrosecondArray>().context("µs")?;
        if datafusion::arrow::compute::min(t).is_none_or(|m| m >= done as i64) {
            continue; // (nothing older than the watermark: no group of it is kept yet)
        }
        if p.is_none() {
            let planned = planned(lake, &v.source, o).await?;
            let lo = marks(&planned, &[done as i64])?.remove(0).to_scalar()?;
            p = Some((planned, lo));
        }
        let (planned, lo) = p.as_ref().expect("planned");
        let kept: BooleanArray = datafusion::arrow::compute::kernels::cmp::lt(&buckets(planned, c)?, lo)?;
        n += kept.true_count() as i64;
    }
    if n == 0 {
        return Ok(None);
    }
    Ok(Some(late_batch(&o.into, v.fill.as_ref().map_or("", |f| f.id.as_str()), n)?))
}

/// The groups kept already that a write to a table `v` joins changes: each counted late once, as the write's rows are of no time the view
/// goes by. `now`: rows of `{v}$open` it adds, or, with `touched` (their keys), the rows those groups have now in place of what they had.
pub async fn late_groups(lake: &Lake, view: &str, v: &View, o: &Once, now: &RecordBatch, touched: Option<&RecordBatch>) -> Result<Option<RecordBatch>> {
    let done = cut(lake, view, v).await?;
    if done == 0 {
        return Ok(None);
    }
    let lo = marks(&planned(lake, &v.source, o).await?, &[done as i64])?.remove(0);
    let kept = |b: &RecordBatch| -> Result<RecordBatch> {
        let times = datafusion::arrow::compute::cast(b.column_by_name(&o.column).with_context(|| format!("no column {}", o.column))?, &lo.data_type())?;
        Ok(datafusion::arrow::compute::filter_record_batch(b, &datafusion::arrow::compute::kernels::cmp::lt(&times, &lo.to_scalar()?)?)?)
    };
    let now = kept(now)?;
    let n = match touched.map(kept).transpose()? {
        None => now.num_rows(),
        Some(touched) if touched.num_rows() == 0 => 0,
        Some(touched) => {
            let (ctx, meta) = opened(lake, view, Some(lake.visible())).await?;
            let was = ctx.table("__open").await?.filter(datafusion::prelude::ident(&o.column).lt(datafusion::prelude::lit(lo.clone())))?.collect().await?;
            changed(&meta, &touched, &was, &now)?
        }
    };
    match n as i64 {
        0 => Ok(None),
        n => Ok(Some(late_batch(&o.into, v.fill.as_ref().map_or("", |f| f.id.as_str()), n)?)),
    }
}

/// How many of the groups `touched` have other rows in `now` than in `was` (rows of `meta`'s columns, any others of `was` left alone).
fn changed(meta: &TableMeta, touched: &RecordBatch, was: &[RecordBatch], now: &RecordBatch) -> Result<usize> {
    use datafusion::arrow::row::{RowConverter, SortField};
    use std::collections::HashSet;
    let schema = meta.schema()?;
    let converter = |s: &Schema| Ok::<_, anyhow::Error>(RowConverter::new(s.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect())?);
    let at = meta.key.iter().map(|k| Ok(schema.index_of(k)?)).collect::<Result<Vec<_>>>()?;
    let (keys, all) = (converter(&schema.project(&at)?)?, converter(&schema)?);
    let mut sides: [HashSet<(Vec<u8>, Vec<u8>)>; 2] = Default::default();
    for (side, rows) in [(0, was), (1, std::slice::from_ref(now))] {
        for b in rows {
            let b = crate::query::conform(b, &schema)?;
            let (k, r) = (keys.convert_columns(b.project(&at)?.columns())?, all.convert_columns(b.columns())?);
            sides[side].extend((0..b.num_rows()).map(|i| (k.row(i).as_ref().to_vec(), r.row(i).as_ref().to_vec())));
        }
    }
    let of = touched.project(&meta.key.iter().map(|k| Ok(touched.schema().index_of(k)?)).collect::<Result<Vec<_>>>()?)?;
    let of = keys.convert_columns(crate::query::cast_as(&of, &Arc::new(schema.project(&at)?))?.columns())?;
    let touched: HashSet<&[u8]> = of.iter().map(|r| r.data()).collect();
    let [was, now] = &sides;
    Ok(was.symmetric_difference(now).map(|(k, _)| &k[..]).filter(|k| touched.contains(k)).collect::<HashSet<_>>().len())
}

/// `{v}$open`'s rows as of `upto` (None: now), as `__open` in a session of their own, and its entry.
pub(crate) async fn opened(lake: &Lake, view: &str, upto: Option<u64>) -> Result<(datafusion::prelude::SessionContext, Arc<TableMeta>)> {
    let node = crate::auth::Principal::node().scope; // (the node's own work)
    let ctx = crate::query::session_for(lake, "", "", None, &node).await?;
    let meta: Arc<TableMeta> = Arc::new(lake.cat.get(&table_key(view)).await?.with_context(|| format!("no table {view}"))?);
    let open = crate::query::table_view_once(lake, &ctx, view, meta.clone(), upto, None, &node).await?;
    ctx.register_table("__open", crate::query::named(open, &meta, false)?)?;
    Ok((ctx, meta))
}

/// Refuses a view whose groups go by anything but `o.time` as `source` has it (`is_time`): a time of another table's under a subquery, or one
/// renamed or worked out there, isn't what the watermark is of, and its groups would be kept too soon, or never.
pub(crate) fn by_its_time(plan: &LogicalPlan, o: &Once, source: &str) -> Result<()> {
    let Some(LogicalPlan::Aggregate(a)) = crate::views::top_aggregate(plan) else { return Ok(()) }; // (`merges` refuses it)
    let of = crate::query::table_ref(source);
    let time = |e: &Expr| e.column_refs().into_iter().any(|c| is_time(&a.input, c, &of, &o.time));
    match a.group_expr.iter().any(time) {
        true => Ok(()),
        false => Err(coded("42P17", format!("EMIT FINAL: the rows of {source}, the first table in the FROM, say when a group is over: group by a bucket of its {} as it is there, not of another table's or of one worked out in a subquery", o.time))),
    }
}

/// Whether column `c` of `plan`'s rows is `time` of the table `of`, through projections that only name it, filters and joins.
fn is_time(plan: &LogicalPlan, c: &Column, of: &datafusion::common::TableReference, time: &str) -> bool {
    if crate::rerun::names(plan, of) {
        return c.name == time;
    }
    let Ok(i) = plan.schema().index_of_column(c) else { return false };
    match plan {
        LogicalPlan::Projection(p) => p.expr.get(i).is_some_and(|e| match e.clone().unalias_nested().data {
            Expr::Column(c) => is_time(&p.input, &c, of, time),
            _ => false,
        }),
        LogicalPlan::SubqueryAlias(a) => is_time(&a.input, &Column::from(a.input.schema().qualified_field(i)), of, time),
        _ => plan.inputs().iter().any(|p| p.schema().has_column(c) && is_time(p, c, of, time)),
    }
}

/// `n` late rows of `view` (its fill `id`), as a `pondra$expectations` row: the count `pondra.flows` shows.
pub fn late_batch(view: &str, id: &str, n: i64) -> Result<RecordBatch> {
    use datafusion::arrow::array::{Int64Array, StringArray};
    let text = |s: &str| Arc::new(StringArray::from(vec![s.to_string()])) as ArrayRef;
    Ok(RecordBatch::try_from_iter(vec![
        ("view", text(view)),
        ("id", text(id)),
        ("expectation", text(LATE)),
        ("action", text("keep")),
        ("failed", Arc::new(Int64Array::from(vec![n])) as ArrayRef),
    ])?)
}

/// The count of a view's late rows, among its expectations' (`pondra.flows`).
pub const LATE: &str = "$late";

/// The view as it was made: its query, its bucket in the GROUP BY, then EMIT FINAL (and a session
/// view's `SESSION(ts, INTERVAL '…')` back in its GROUP BY).
pub fn written(v: &View) -> Option<(String, Vec<String>)> {
    let time = |s: u64| crate::objects::span(s);
    if let Some(m) = &v.matches {
        return Some((crate::views::shown(v.query()), with_clauses(m.lateness_secs, m.idle_secs))); // (its query as written: EMIT FINAL in it)
    }
    if let Some(o) = &v.once {
        let query = o.hop.as_ref().map_or(v.query(), |h| h.written.as_str()); // (its HOP(…) as written: the panes' query is the view's own)
        return Some((format!("{query}\nEMIT FINAL"), with_clauses(o.lateness_secs, o.idle_secs)));
    }
    let s = v.sessions.as_ref()?;
    let mut stmts = crate::parsed::once(&v.sql).ok()?;
    let ast::Statement::Query(q) = stmts.first_mut()? else { return None };
    let ast::SetExpr::Select(sel) = q.body.as_mut() else { return None };
    let ast::GroupByExpr::Expressions(by, _) = &mut sel.group_by else { return None };
    let session = format!("SESSION({}, INTERVAL '{}')", crate::objects::ident(&s.time), time(s.gap_secs));
    by.push(crate::parsed::expression(&session).ok()?);
    Some((format!("{}\nEMIT FINAL", crate::text::sql(&stmts[0])), with_clauses(s.lateness_secs, s.idle_secs)))
}

/// The `WITH` clauses of an EMIT FINAL view's lateness and idle time, as SQL writes them (none when both are off).
fn with_clauses(lateness_secs: u64, idle_secs: Option<u64>) -> Vec<String> {
    let time = |s: u64| crate::objects::span(s);
    let mut with = vec![];
    if lateness_secs > 0 {
        with.push(format!("lateness = '{}'", time(lateness_secs)));
    }
    if let Some(i) = idle_secs {
        with.push(format!("idle = '{}'", time(i)));
    }
    with
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bucket(sql: &str) -> Result<(String, String, String)> {
        let src = TableMeta::with_columns(vec![("ts".into(), "Timestamp(Microsecond, None)".into()), ("user".into(), "Utf8".into()), ("n".into(), "Int64".into())]);
        window(&select(sql)?.0, &src)
    }

    /// Over a join, the first table's times are the view's: one written as another table's is named, never taken for the first's column
    /// of that name; a plain key of another table's is a key like any other.
    #[test]
    fn a_window_of_a_join_is_the_first_tables() {
        let w = |sql: &str| bucket(sql).map(|(c, t, e)| format!("{c}|{t}|{e}")).map_err(|e| e.to_string());
        let join = "FROM c JOIN orders o ON o.id = c.n";
        assert_eq!(w(&format!("SELECT date_trunc('minute', c.ts) AS m, o.ts AS placed, count(*) {join} GROUP BY 1, 2")).unwrap(), "m|ts|date_trunc('minute', \"ts\")");
        let refused = w(&format!("SELECT date_trunc('minute', o.ts) AS m, count(*) {join} GROUP BY 1")).unwrap_err();
        assert!(refused.contains("o.ts is o's") && refused.contains("the rows of c"), "{refused}");
        let refused = w(&format!("SELECT date_trunc('minute', placed_at) AS m, count(*) {join} GROUP BY 1")).unwrap_err();
        assert!(refused.contains("a timestamp column of c, the first table"), "{refused}");
        let asked = |by: &str| select(&format!("SELECT o.region, count(*) AS n {join} GROUP BY o.region, {by}")).unwrap();
        let (s, stmts) = asked("HOP(o.ts, INTERVAL '1 minute', INTERVAL '5 minutes')");
        assert!(hop(&s, &stmts, "").err().unwrap().to_string().contains("o.ts is o's"));
        let (s, stmts) = asked("HOP(c.ts, INTERVAL '1 minute', INTERVAL '5 minutes')");
        assert!(hop(&s, &stmts, "").unwrap().unwrap().0.contains("date_bin(INTERVAL '1 minute', c.ts) AS window_start"));
        let (s, mut stmts) = asked("SESSION(o.ts, INTERVAL '5 minutes')");
        assert!(session(&s, &mut stmts).err().unwrap().to_string().contains("o.ts is o's"));
    }

    #[test]
    fn windows_from_the_group_by() {
        let w = |sql: &str| bucket(sql).map(|(c, t, e)| format!("{c}|{t}|{e}")).map_err(|e| e.to_string());
        assert_eq!(w("SELECT date_trunc('minute', ts) AS m, user, count(*) AS n FROM c GROUP BY m, user").unwrap(), "m|ts|date_trunc('minute', \"ts\")");
        assert_eq!(w("SELECT date_bin(INTERVAL '5 minutes', c.ts) AS w, count(*) FROM c GROUP BY 1").unwrap(), "w|ts|date_bin(INTERVAL '5 minutes', \"ts\")");
        assert_eq!(w("SELECT floor(date_part('epoch', ts) / 60) AS m, count(*) FROM c GROUP BY 1").unwrap(), "m|ts|FLOOR(date_part('epoch', \"ts\") / 60)");
        assert_eq!(w("SELECT CAST(ts AS DATE) AS day, sum(n) FROM c GROUP BY day").unwrap(), "day|ts|CAST(\"ts\" AS DATE)");
        assert!(w("SELECT hour(ts) AS h, count(*) FROM c GROUP BY h").unwrap_err().contains("comes back round"));
        assert!(w("SELECT user, count(*) FROM c GROUP BY user").unwrap_err().contains("GROUP BY a time bucket"));
        assert!(w("SELECT date_trunc('hour', ts) AS h, date_trunc('day', ts) AS d, count(*) FROM c GROUP BY h, d").unwrap_err().contains("one time bucket"));
        assert!(w("SELECT ts - INTERVAL '1 hour' AS t, count(*) FROM c GROUP BY t").is_ok());
        assert!(w("SELECT 0 - floor(epoch(ts)) AS t, count(*) FROM c GROUP BY t").is_err());
    }

    /// `HOP(ts, slide, size)` in the GROUP BY: the panes' query (`date_bin(slide, ts)` as the window's start, that plus the
    /// size as its end, where the SELECT names them or after its columns), its time column and its pane.
    #[test]
    fn hop_keeps_panes_and_names_its_window() {
        let parse = |sql: &str| {
            let (s, stmts) = select(sql)?;
            hop(&s, &stmts, sql)
        };
        let (panes, h) = parse("SELECT auction, count(*) AS num FROM bid GROUP BY auction, HOP(date_time, INTERVAL '2 seconds', INTERVAL '10 seconds')").unwrap().unwrap();
        assert_eq!(panes, "SELECT auction, count(*) AS num, date_bin(INTERVAL '2 seconds', date_time) AS window_start, date_bin(INTERVAL '2 seconds', date_time) + INTERVAL '10 seconds' AS window_end FROM bid GROUP BY auction, \"window_start\", \"window_end\"");
        assert_eq!((h.start.as_str(), h.time.as_str(), h.bucket.as_str()), ("window_start", "date_time", "date_bin(INTERVAL '2 seconds', \"date_time\")"));
        assert_eq!((h.hop.slide_secs, h.hop.size_secs, h.hop.end.as_str()), (2, 10, "window_end"));
        let (panes, h) = parse("SELECT window_start AS w, user, count(*) AS n FROM c GROUP BY user, hop(ts, INTERVAL '1 minute', INTERVAL '5 minutes')").unwrap().unwrap();
        assert!(panes.starts_with("SELECT date_bin(INTERVAL '1 minute', ts) AS w, user, count(*) AS n, date_bin(INTERVAL '1 minute', ts) + INTERVAL '5 minutes' AS window_end FROM c"), "{panes}");
        assert_eq!((h.start.as_str(), h.hop.written.as_str()), ("w", "SELECT window_start AS w, user, count(*) AS n FROM c GROUP BY user, hop(ts, INTERVAL '1 minute', INTERVAL '5 minutes')"));
        let refused = |sql: &str| parse(sql).err().map(|e| e.to_string()).unwrap_or_default();
        assert!(refused("SELECT u, count(*) FROM c GROUP BY u, HOP(ts, INTERVAL '3 seconds', INTERVAL '10 seconds')").contains("divides it"));
        assert!(refused("SELECT u, max(window_end) AS e FROM c GROUP BY u, HOP(ts, INTERVAL '1 second', INTERVAL '10 seconds')").contains("SELECT them as they are"));
        assert!(refused("SELECT u, count(*) FROM c GROUP BY u, HOP(ts, INTERVAL '10 seconds')").contains("how often a window starts"));
        assert!(parse("SELECT u, count(*) FROM c GROUP BY u, date_trunc('minute', ts)").unwrap().is_none());
    }

    #[test]
    fn emit_final_ends_the_statement() {
        assert_eq!(emit_final("CREATE MATERIALIZED VIEW v AS SELECT 1 GROUP BY 1 emit final;").as_deref(), Some("CREATE MATERIALIZED VIEW v AS SELECT 1 GROUP BY 1"));
        assert!(emit_final("SELECT 1 EMIT FINAL").is_none());
        let (_, mut stmts) = select("SELECT user, count(*) AS n FROM v GROUP BY user, SESSION(ts, INTERVAL '30 minutes')").unwrap();
        let (s, _) = select("SELECT user, count(*) AS n FROM v GROUP BY user, SESSION(ts, INTERVAL '30 minutes')").unwrap();
        let (t, gap, rest) = session(&s, &mut stmts).unwrap().unwrap();
        assert_eq!((t.as_str(), gap, rest.as_str()), ("ts", 1800, "SELECT user, count(*) AS n FROM v GROUP BY user"));
    }
}
