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
use crate::codes::coded;
use crate::ddl::Ddl;
use crate::store::*;
use crate::views::{Once, Options, Sessions, View};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};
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

/// The view `d` makes keeps each group once (`emit = 'final'`); false if `d` makes none.
pub fn mark(d: &mut Ddl) -> bool {
    match d {
        Ddl::CreateMaterialized { options, .. } => options.insert("emit".into(), "final".into()).is_none(),
        Ddl::Replacing { then, .. } | Ddl::Unless { then, .. } => mark(then),
        _ => false,
    }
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
    let source = crate::views::followed(lake, &crate::query::first_table(sql)?).await?;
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
    let parse = |e: &str| Parser::new(&GenericDialect {}).try_with_sql(e).and_then(|mut p| p.parse_expr());
    let t = crate::objects::ident(&time);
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
    let stmts = Parser::parse_sql(&GenericDialect {}, sql)?;
    let plain = "EMIT FINAL ends one SELECT … GROUP BY …";
    let [ast::Statement::Query(q)] = &stmts[..] else { bail!(plain) };
    let ast::SetExpr::Select(s) = q.body.as_ref() else { bail!(plain) };
    ensure!(matches!(&s.group_by, ast::GroupByExpr::Expressions(by, _) if !by.is_empty()), "EMIT FINAL keeps each group once it's over: GROUP BY a time bucket, such as date_trunc('minute', ts) AS minute");
    Ok((s.as_ref().clone(), stmts))
}

/// `SESSION(ts, INTERVAL '30 minutes')` (Spark's `session_window` too) in the GROUP BY: its
/// column, its gap, and the query without it (a session view groups by its keys).
fn session(s: &ast::Select, stmts: &mut [ast::Statement]) -> Result<Option<(String, u64, String)>> {
    let ast::GroupByExpr::Expressions(by, _) = &s.group_by else { return Ok(None) };
    let is = |e: &ast::Expr| matches!(e, ast::Expr::Function(f) if matches!(f.name.to_string().to_lowercase().as_str(), "session" | "session_window"));
    let Some(found) = by.iter().find(|e| is(e)) else { return Ok(None) };
    let args = arguments(found);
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
fn name(i: &ast::Ident) -> String { if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() } }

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
                "date_trunc" | "datetrunc" | "date_bin" | "time_bucket" => one(&args, 1),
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

/// The GROUP BY's time bucket: the view's column it is, the source's timestamp column it grows
/// with, and the expression over that column alone (written `"ts"`).
fn window(s: &ast::Select, src: &TableMeta) -> Result<(String, String, String)> {
    let ast::GroupByExpr::Expressions(by, _) = &s.group_by else { bail!("EMIT FINAL: GROUP BY a time bucket") };
    let timestamp = |c: &str| src.columns().any(|(n, t)| n == c && (t.starts_with("Timestamp") || t.starts_with("Date")));
    // (each GROUP BY item as the SELECT names it: an alias, a position, or the same expression)
    let projected: Vec<(Option<String>, ast::Expr)> = s.projection.iter().filter_map(|p| match p {
        ast::SelectItem::ExprWithAlias { expr, alias } => Some((Some(name(alias)), expr.clone())),
        ast::SelectItem::UnnamedExpr(e @ ast::Expr::Identifier(i)) => Some((Some(name(i)), e.clone())),
        ast::SelectItem::UnnamedExpr(e) => Some((None, e.clone())),
        _ => None,
    }).collect();
    let (mut found, mut repeats) = (vec![], vec![]);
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
        match grows(&e) {
            Grows::With(t) if timestamp(&t) => found.push((column, t, e)),
            Grows::No if named(&e).iter().any(|c| timestamp(c)) => repeats.push(e.to_string()),
            _ => {}
        }
    }
    let (column, time, mut e) = match found.len() {
        1 => found.remove(0),
        0 if !repeats.is_empty() => bail!("EMIT FINAL: {} comes back round, so its groups are never over. Group by a time that only grows: date_trunc('hour', ts), date_bin(INTERVAL '5 minutes', ts), CAST(ts AS DATE)", repeats[0]),
        0 => bail!("EMIT FINAL keeps each group once it's over: GROUP BY a time bucket of a timestamp column, such as date_trunc('minute', ts) AS minute"),
        _ => bail!("EMIT FINAL: one time bucket in the GROUP BY, not {} and {}", found[0].2, found[1].2),
    };
    let column = column.with_context(|| format!("EMIT FINAL: name the window in the SELECT, as {e} AS window_start"))?;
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
    let ctx = crate::query::session_for(lake, "", "", None, &crate::auth::Principal::node().scope).await?;
    let e = bucket_expr(&ctx.state(), &o.bucket, &df)?;
    use datafusion::common::tree_node::TreeNode as _;
    let volatile = e.exists(|x| Ok(matches!(x, datafusion::logical_expr::Expr::ScalarFunction(f) if f.func.signature().volatility == datafusion::logical_expr::Volatility::Volatile)))?;
    let p = (crate::checked::physical(&*ctx.state_ref().read(), e, &df)?, schema);
    if !volatile {
        buckets.0.lock().unwrap().insert(key, p.clone()); // (one that calls a volatile function may hold its lake, `nextval`: kept, the lake would keep itself)
    }
    Ok(p)
}

/// A view's bucket (`Once::bucket`, as `window` and `hop` print it) over its time column, planned in `state`: read as it
/// was printed, never in the node's other dialect (`PONDRA_SQL_OPTIONS`), where MySQL's reads `"ts"` as a string and every
/// row's bucket as one constant (12-18 audit, the class of M1).
fn bucket_expr(state: &datafusion::execution::SessionState, bucket: &str, df: &datafusion::common::DFSchema) -> Result<datafusion::logical_expr::Expr> {
    Ok(crate::optimize::whole_literals(crate::row_filter::printed_expr(state, bucket, df)?)?)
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

/// Leader: the groups of `view` (`{into}$open`) the watermark is now past, appended to `into`
/// with the watermark as the producer's seq (`prev`: the last one), so each is kept once. A
/// round whose watermark moved within the same bucket commits nothing.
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
    let node = crate::auth::Principal::node().scope; // (the node's own work)
    let ctx = crate::query::session_for(lake, "", "", None, &node).await?;
    let meta: Arc<TableMeta> = Arc::new(lake.cat.get(&table_key(view)).await?.with_context(|| format!("no table {view}"))?);
    let open = crate::query::table_view_once(lake, &ctx, view, meta.clone(), None, &node).await?;
    ctx.register_table("__open", crate::query::named(&ctx, open, &meta, false)?)?;
    if let Some(h) = &o.hop {
        let rows = crate::engine::sql(&ctx, &windows(&meta, o, h, (done > 0).then_some(&lo), &hi)?).await?.collect().await?;
        let n = rows.iter().map(RecordBatch::num_rows).sum::<usize>() as u64;
        let ack = crate::views::append(lake, log, &o.into, crate::log::Src { producer, seq: wm as u64, prev: Some(done), door: false, for_table: None, by: None }, rows).await?;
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
    let ack = crate::views::append(lake, log, &o.into, crate::log::Src { producer, seq: wm as u64, prev: Some(done), door: false, for_table: None, by: None }, rows).await?;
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
    let done: u64 = lake.cat.get(&producer_key(&format!("emit:{}", crate::views::job_id(view, v)))).await?.unwrap_or(0);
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
    let mut stmts = Parser::parse_sql(&GenericDialect {}, &v.sql).ok()?;
    let ast::Statement::Query(q) = stmts.first_mut()? else { return None };
    let ast::SetExpr::Select(sel) = q.body.as_mut() else { return None };
    let ast::GroupByExpr::Expressions(by, _) = &mut sel.group_by else { return None };
    let session = format!("SESSION({}, INTERVAL '{}')", crate::objects::ident(&s.time), time(s.gap_secs));
    by.push(Parser::new(&GenericDialect {}).try_with_sql(&session).ok()?.parse_expr().ok()?);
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

    /// A view's bucket, as `window` prints it, reads its time column in a session of another dialect too: MySQL's reads
    /// `"ts"` as a string, so every row's bucket would be one constant (12-18 audit, the class of M1).
    #[test]
    fn a_bucket_reads_its_time_column_in_a_session_of_another_dialect() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        let config = datafusion::prelude::SessionConfig::new().set_str("datafusion.sql_parser.dialect", "MySQL");
        let ctx = crate::engine::session(config, Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let df = datafusion::common::DFSchema::try_from(Schema::new(vec![Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true)]))?;
        let (_, _, printed) = bucket("SELECT date_trunc('minute', ts) AS m, count(*) AS n FROM c GROUP BY m")?;
        // (the premise: this session's own reading names no column)
        let theirs = ctx.state().create_logical_expr(&printed, &df)?;
        assert!(theirs.column_refs().is_empty(), "MySQL's reading of {printed}: {theirs}");
        let read = bucket_expr(&ctx.state(), &printed, &df)?;
        assert_eq!(read.column_refs().len(), 1, "{read}");
        Ok(())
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
