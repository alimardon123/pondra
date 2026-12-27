//! Materialized views whose answers need a last step (ADR-055): `avg`, `stddev` and `variance`,
//! `bool_and` and `bool_or`, expressions over aggregates (`sum(a) / count(*)`, `round(avg(x), 2)`),
//! a window function over the groups, `HAVING`, `ORDER BY` and `LIMIT`.
//!
//! The view's table keeps what adds up as rows arrive, one column each: counts, sums, mins, maxes,
//! and for an average or a variance the query's own state (`fvar::MEAN_PARTS`, `VAR_PARTS`), so the
//! view answers as its query does, digit for digit. Where the lake can't take that yet (a node of
//! the cluster from before format 7), and in a view made before, an average keeps a sum and a count
//! and a variance its moments (`pondra_moments`: a count and the values' sums and squares taken
//! from a shift, so a variance stays exact where plain sums of squares would cancel). The GROUP
//! BY view machinery already keeps such a table, from every node, in the same commit as the rows,
//! and takes back a changed row's part. Its answers are a SELECT over those columns
//! (`TableMeta::finish`), worked out as it is read (`query::table_view`): one projection more.
use anyhow::{bail, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Float64Type, Int64Type};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility};
use datafusion::sql::sqlparser::ast;
use crate::rules_of_change::{ChangeRules, Partial};
use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

pub use crate::table_record::Finish;

/// The table every finished view's answers are read from.
pub const PARTIAL: &str = "__partial";

/// A materialized view's parts in a query, `"parts:<view>"` (M8c): its merged partial rows, not finished (`query::parts_table`).
pub const PARTS: &str = "parts:";

/// Whether a query reads a view's parts (`PARTS`): those are the lake's own rows, read where it runs (`app::here_only_for`).
pub fn reads_parts(sql: &str) -> bool { sql.contains("\"parts:") }

/// How a merge table's partial rows of a column add up, by its merge kind (`TableMeta::merge`): `col` is the column as the SQL
/// names it, `t` its Arrow type. One rule for a read of the table (`query::latest_sql`) and a measure read over its parts (M8c).
pub fn merged(kind: &str, col: &str, t: &str) -> String {
    match merges(kind) {
        // (a DECIMAL's partial sums add up in the type the table keeps: DataFusion's sum of them is ten digits wider,
        // so a view's sum would take its type, and its average its places, from how many files it has)
        "sum" if t.starts_with("Decimal") => format!("arrow_cast(sum({col}), '{t}')"),
        f => format!("{f}({col})"),
    }
}

/// The aggregate that combines partial rows of a merge kind.
pub(crate) fn merges(kind: &str) -> &str { if kind == "count" { "sum" } else { kind } } // (partial counts add up)

/// Does that aggregate give a column of type `t` in the type the table keeps? (An INT's sum is a BIGINT, a REAL's a DOUBLE.)
pub(crate) fn merges_as_kept(kind: &str, t: &DataType) -> bool {
    let narrow = || t.is_integer() && !matches!(t, DataType::Int64 | DataType::UInt64) || matches!(t, DataType::Float16 | DataType::Float32 | DataType::Boolean);
    merges(kind) != "sum" || !narrow()
}

/// A GROUP BY query, split in two: `partial`, a GROUP BY of counts, sums, mins, maxes and moments,
/// which the view's table keeps; and its finish, a SELECT over that table.
pub struct Split {
    pub partial: String,
    /// Its answers are ordered or cut (ORDER BY, LIMIT).
    pub ordered: bool,
    /// It keeps an average or a variance as its query's own state (`split`'s `parts`).
    pub parts: bool,
    /// What the partial table adds up, after its keys: each column's aggregate call, its name and its merge kind
    /// (`merged`'s), in the partial query's order.
    pub columns: Vec<(String, String, &'static str)>,
    /// How many GROUP BY keys the partial query has: its first columns, grouped by position.
    pub keys: usize,
    finish: ast::Query,
}

/// `sql` split, when it needs a last step: an aggregate kept as more than itself (avg, …), an
/// expression over aggregates, a GROUP BY expression it doesn't SELECT, HAVING, ORDER BY or LIMIT.
/// `names` are its columns as planned, `aggregates` the session's aggregate functions; `parts`: an
/// average or a variance is kept as its query's own state (the lake's format 7, `fvar::PARTS_FORMAT`);
/// `place`: which column of its FROM a name is (`t`, `o.t`), if it is one.
/// `None`: the query is kept as it is (or isn't one this can split, and `views::merges` says why).
pub fn split(sql: &str, names: &[String], aggregates: &HashSet<String>, parts: bool, place: &dyn Fn(&ast::Expr) -> Option<usize>) -> Result<Option<Split>> {
    let Ok(mut stmts) = crate::parsed::once(sql) else { return Ok(None) };
    let (Some(ast::Statement::Query(q)), true) = (stmts.pop(), stmts.is_empty()) else { return Ok(None) };
    let ast::SetExpr::Select(s) = q.body.as_ref() else { return Ok(None) };
    let ast::GroupByExpr::Expressions(by, modifiers) = &s.group_by else { return Ok(None) };
    let items: Vec<ast::Expr> = s.projection.iter().map_while(|p| match p {
        ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => Some(e.clone()),
        _ => None,
    }).collect();
    // (`SELECT DISTINCT a, b …`: a GROUP BY of every column it selects, whose count says when a change empties one, M18c2)
    let all_keys = by.is_empty() && matches!(s.distinct, Some(ast::Distinct::Distinct)) && !items.iter().any(|e| aggregating(e, aggregates));
    if (by.is_empty() && !all_keys) || !modifiers.is_empty() || items.len() != s.projection.len() || items.len() != names.len() {
        return Ok(None);
    }
    // Each GROUP BY item: one the SELECT names (by position, the same column or text, or its alias where no column of the FROM
    // has the name: Postgres's rule), or a key of its own, named as its column if it is one and no item has that name.
    let same = |a: &ast::Expr, b: &ast::Expr| match (place(a), place(b)) {
        (None, None) => a.to_string() == b.to_string(),
        (a, b) => a == b,
    };
    let mut key = vec![all_keys; items.len()];
    // (under DISTINCT, an item that repeats an earlier one's text is that column again: no key of its own, or the partial
    // table would keep one value twice as two keys; its finish reads the earlier column, `twin`)
    let mut twin: Vec<Option<usize>> = vec![None; items.len()];
    if all_keys {
        for i in 0..items.len() {
            twin[i] = (0..i).find(|&j| items[j].to_string() == items[i].to_string());
            key[i] = twin[i].is_none();
        }
    }
    let mut hidden: Vec<(ast::Expr, String)> = vec![]; // (`SELECT ts::date, … GROUP BY ts, ts::date`: the item is called `ts` and isn't it)
    for g in by {
        let at = match g {
            ast::Expr::Value(v) => match &v.value {
                ast::Value::Number(n, _) => n.parse::<usize>().ok().and_then(|n| n.checked_sub(1)),
                _ => None,
            },
            ast::Expr::Identifier(i) if place(g).is_none() => names.iter().position(|n| *n == crate::text::ident(i)),
            _ => items.iter().position(|e| same(e, g)),
        };
        match at.filter(|&i| i < items.len()) {
            Some(i) => key[i] = true,
            None => {
                let own = match g {
                    ast::Expr::Identifier(i) => Some(crate::text::ident(i)),
                    ast::Expr::CompoundIdentifier(p) => p.last().map(crate::text::ident),
                    _ => None,
                };
                let free = |n: &String| !names.contains(n) && hidden.iter().all(|(_, h)| h != n);
                let column = own.filter(free).unwrap_or_else(|| format!("__key_{}", hidden.len() + 1));
                hidden.push((g.clone(), column));
            }
        }
    }
    let plain = |e: &ast::Expr| match e {
        ast::Expr::Function(f) => matches!(ChangeRules::get().aggregate(&lower(&f.name)).map(|a| a.kept), Some(Partial::Merged(_))) && f.over.is_none() && f.within_group.is_empty() && !distinct(f),
        _ => false,
    };
    let needed = s.having.is_some() || s.qualify.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() || !hidden.is_empty()
        || items.iter().zip(&key).any(|(e, k)| !k && !plain(e)) || all_keys;
    if !needed {
        return Ok(None);
    }
    // (a subquery among its answers, HAVING or ORDER BY reads tables of its own: the view's reads finish its rows from its own table alone, so
    // it is kept as a query that can't be split is)
    let asks = |e: &ast::Expr| crate::walk::visit_expressions(e, |x| match x {
        ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break();
    let sorts = q.order_by.iter().flat_map(|o| match &o.kind {
        ast::OrderByKind::Expressions(es) => es.iter().map(|o| &o.expr).collect::<Vec<_>>(),
        _ => vec![],
    });
    if items.iter().zip(&key).filter(|(_, k)| !**k).map(|(e, _)| e).chain(&s.having).chain(&s.qualify).chain(sorts).any(asks) {
        return Ok(None);
    }
    if s.distinct.is_some() && !all_keys {
        bail!("SELECT DISTINCT … GROUP BY: the GROUP BY gives each group once already");
    }
    // (each key and its column of the partial table)
    let shown = items.iter().zip(names).zip(&key).filter(|(_, k)| **k).map(|((e, n), _)| (e.clone(), n.clone()));
    let columns: Vec<(ast::Expr, String)> = hidden.iter().cloned().chain(shown).collect();
    // The finish: every aggregate a column (or columns) of the partial table, a key its column, everything else as written.
    let mut parts = Parts { parts, ..Parts::default() };
    let mut finish_of = |e: &ast::Expr| -> Result<ast::Expr> {
        let mut e = e.clone();
        let mut failed = None;
        let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
            if let ast::Expr::Function(f) = x {
                if f.over.is_none() && aggregates.contains(&lower(&f.name)) {
                    match parts.of(f) {
                        Ok(r) => *x = r,
                        Err(err) => {
                            failed = Some(err);
                            return ControlFlow::Break(());
                        }
                    }
                }
            }
            ControlFlow::Continue(())
        });
        // (the whole of a key before a part of it: `v * 2` where the view has it as `v`; what's left without its table)
        struct Keys<'a>(&'a dyn Fn(&ast::Expr) -> Option<String>);
        impl ast::VisitorMut for Keys<'_> {
            type Break = ();
            fn pre_visit_expr(&mut self, x: &mut ast::Expr) -> ControlFlow<()> {
                let own = match &*x {
                    ast::Expr::Identifier(i) => Some(i.clone()),
                    ast::Expr::CompoundIdentifier(p) => p.last().cloned(),
                    _ => None,
                };
                *x = match ((self.0)(x), own) {
                    (Some(column), own) => ast::Expr::Identifier(own.filter(|i| crate::text::ident(i) == column).unwrap_or_else(|| ast::Ident::with_quote('"', column))),
                    (None, Some(own)) => ast::Expr::Identifier(own),
                    (None, None) => return ControlFlow::Continue(()),
                };
                ControlFlow::Continue(())
            }
        }
        let _ = crate::walk::visit_mut(&mut e, &mut Keys(&|x| columns.iter().find(|(k, _)| same(k, x)).map(|(_, c)| c.clone())));
        failed.map_or(Ok(e), Err)
    };
    let mut out = vec![];
    for (i, e) in items.iter().enumerate() {
        let shown = ast::Ident::with_quote('"', names[i].clone());
        // (a repeated item is an aggregate-free expression of its earlier twin's column: `finish_of` is not for it)
        let expr = match (twin[i], key[i]) {
            (Some(j), _) => ast::Expr::Identifier(ast::Ident::with_quote('"', names[j].clone())),
            (None, true) => ast::Expr::Identifier(shown.clone()),
            (None, false) => finish_of(e)?,
        };
        out.push(ast::SelectItem::ExprWithAlias { expr, alias: shown });
    }
    let having = s.having.as_ref().map(&mut finish_of).transpose()?;
    let qualify = s.qualify.as_ref().map(&mut finish_of).transpose()?;
    let mut order_by = q.order_by.clone();
    if let Some(ast::OrderBy { kind: ast::OrderByKind::Expressions(es), .. }) = &mut order_by {
        // (a name of the SELECT's list is that item: SQL's rule for ORDER BY)
        for o in es.iter_mut().filter(|o| !matches!(&o.expr, ast::Expr::Identifier(i) if names.contains(&crate::text::ident(i)))) {
            o.expr = finish_of(&o.expr)?;
        }
    }
    parts.count_rows();
    // The partial query: the keys first (grouped by position), then what the table adds up.
    let mut partial = (*q).clone();
    let ast::SetExpr::Select(ps) = partial.body.as_mut() else { unreachable!("a SELECT") };
    let mut projection: Vec<ast::SelectItem> = items.iter().zip(&key).zip(names).filter(|((_, k), _)| **k).map(|((e, _), n)| alias(e.clone(), n)).collect();
    projection.extend(hidden.iter().map(|(e, n)| alias(e.clone(), n)));
    let keys = projection.len();
    projection.extend(parts.columns.iter().map(|(call, n, _)| alias(call.clone(), n)));
    ps.projection = projection;
    ps.group_by = ast::GroupByExpr::Expressions((1..=keys).map(|i| number(&i.to_string())).collect(), vec![]);
    ps.distinct = None; // (a DISTINCT's rows: one per group)
    (ps.having, ps.qualify, ps.named_window, partial.order_by, partial.limit_clause, partial.fetch) = (None, None, vec![], None, None, None);
    // …and the finish over it.
    let mut finish = parse_query(&format!("SELECT 1 FROM {PARTIAL}"))?;
    let ast::SetExpr::Select(fs) = finish.body.as_mut() else { unreachable!("a SELECT") };
    (fs.projection, fs.selection, fs.qualify, fs.named_window) = (out, having, qualify, s.named_window.clone());
    (finish.order_by, finish.limit_clause, finish.fetch) = (order_by, q.limit_clause.clone(), q.fetch.clone());
    let ordered = q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some();
    let columns = parts.columns.iter().map(|(call, n, kind)| (crate::text::print(call), n.clone(), *kind)).collect();
    let parts = parts.columns.iter().any(|(_, _, kind)| [crate::fvar::MEAN_PARTS, crate::fvar::VAR_PARTS].contains(kind));
    Ok(Some(Split { partial: crate::text::print(&partial), ordered, parts, columns, keys, finish }))
}

/// Whether `e` calls an aggregate or a window function: a DISTINCT over it is not a GROUP BY of what it selects.
fn aggregating(e: &ast::Expr, aggregates: &HashSet<String>) -> bool {
    let mut found = false;
    let _ = crate::walk::visit_expressions(e, |x| {
        if let ast::Expr::Function(f) = x {
            if f.over.is_some() || aggregates.contains(&lower(&f.name)) {
                found = true;
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    found
}

impl Split {
    /// The finish's SQL, once the partial query's columns (`kept`) are known; `casts` is the type each answer column is
    /// cast to, if any (Arrow's name).
    pub fn finish(&self, kept: &datafusion::arrow::datatypes::Schema, casts: &[Option<String>]) -> String {
        use datafusion::arrow::datatypes::DataType;
        // (an average divides a sum by a count: as `avg` does for a decimal's or an interval's sum, else as doubles)
        let exact = |c: &str| kept.field_with_name(c).is_ok_and(|f| matches!(f.data_type(), DataType::Decimal128(..) | DataType::Decimal256(..) | DataType::Interval(_)));
        let mut q = self.finish.clone();
        if let ast::SetExpr::Select(s) = q.body.as_mut() {
            for (item, to) in s.projection.iter_mut().zip(casts) {
                if let (ast::SelectItem::ExprWithAlias { expr: e, .. }, Some(t)) = (item, to) {
                    *e = expr(&format!("arrow_cast({}, '{}')", crate::text::print(&*e), t.replace('\'', "''"))).expect("a cast");
                }
            }
        }
        let _ = crate::walk::visit_expressions_mut(&mut q, |x| {
            if let ast::Expr::Function(f) = x {
                if lower(&f.name) == AVG {
                    let a = args(f);
                    let (s, n) = (crate::text::print(&a[0]), crate::text::print(&a[1]));
                    let average = match exact(s.trim_matches('"')) {
                        true => format!("pondra_avg_of({s}, {n})"),
                        false => format!("CAST({s} AS DOUBLE) / NULLIF({n}, 0)"),
                    };
                    // (in parentheses: `avg(a) / avg(b)` divides by the whole second average, 11-06 audit H3)
                    *x = crate::expander::grouped(expr(&average).expect("an average"));
                }
            }
            ControlFlow::<()>::Continue(())
        });
        crate::text::print(&q)
    }
}

/// A finished view's table as it is read: its merged partial rows (`current`), finished.
pub async fn finished(aux: &datafusion::prelude::SessionContext, current: datafusion::prelude::DataFrame, f: &Finish) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    aux.register_table(PARTIAL, current.into_view())?;
    Ok(aux.sql(&f.sql).await?.into_view())
}

/// The finish's stand-in for `sum / count` until the sum's type is known (`Split::finish`).
const AVG: &str = "pondra_avg";

/// The partial table's columns: what each adds up (`count(x)`, …), its name and its merge kind; `parts`: an average
/// or a variance as its query's own state (`split`).
#[derive(Default)]
struct Parts {
    columns: Vec<(ast::Expr, String, &'static str)>,
    parts: bool,
}

impl Parts {
    /// The column for an aggregate call (one per distinct call), named by its kind.
    fn column(&mut self, call: ast::Expr, kind: &'static str) -> String {
        let text = crate::text::print(&call);
        if let Some((_, n, _)) = self.columns.iter().find(|(c, _, _)| *c == call) { // (as written: two calls never one by their print)
            return n.clone();
        }
        let rows = text.eq_ignore_ascii_case("count(*)");
        let n = if rows { "__count".to_string() } else { format!("__{}_{}", kind.trim_start_matches("pondra_"), self.columns.len() + 1) };
        self.columns.push((call, n.clone(), kind));
        n
    }

    /// Every finished view counts its rows (`__count`): a group a change empties is gone (`query::live`).
    fn count_rows(&mut self) {
        self.column(expr("count(*)").expect("count(*)"), "count");
    }

    /// What stands for the aggregate `f` in the finish.
    fn of(&mut self, f: &ast::Function) -> Result<ast::Expr> {
        let fname = lower(&f.name);
        let at = percentile(f); // (a percentile's call as one over its values alone, `WITHIN GROUP (ORDER BY x)` too, and which one)
        let f = at.as_ref().map_or(f, |(values, _)| values);
        if distinct(f) || !f.within_group.is_empty() {
            bail!("{fname}(DISTINCT …) needs every row, not a running total: keep {} in a view, and work it out when you read (a stored view)", ChangeRules::get().kept());
        }
        let renamed = |to: &str| {
            let mut g = f.clone();
            g.name = ast::ObjectName::from(vec![ast::Ident::new(to)]);
            ast::Expr::Function(g)
        };
        let col = |n: String| ast::Expr::Identifier(ast::Ident::with_quote('"', n));
        let needs = || anyhow::anyhow!("{fname}() needs every row, not a running total: a view keeps {} as rows arrive. Work {fname}() out when you read (a stored view), or keep what it needs here", ChangeRules::get().kept());
        Ok(match ChangeRules::get().aggregate(&fname).map(|a| a.kept).ok_or_else(needs)? {
            Partial::Merged(kind) => col(self.column(ast::Expr::Function(f.clone()), kind)),
            Partial::As(kind) => col(self.column(renamed(kind), kind)),
            // (the query's own state, answered as the query answers it; in parentheses, so `avg(a) / avg(b)` divides by
            // the whole second average, 11-06 audit H3)
            Partial::Average if self.parts => {
                let m = self.column(renamed(crate::fvar::MEAN_PARTS), crate::fvar::MEAN_PARTS);
                crate::expander::grouped(expr(&format!("pondra_parts_answer(\"{m}\", 'avg')"))?)
            }
            Partial::Spread { pop, root } if self.parts => {
                let m = self.column(renamed(crate::fvar::VAR_PARTS), crate::fvar::VAR_PARTS);
                let answer = match (root, pop) {
                    (false, false) => "var_samp",
                    (false, true) => "var_pop",
                    (true, false) => "stddev_samp",
                    (true, true) => "stddev_pop",
                };
                crate::expander::grouped(expr(&format!("pondra_parts_answer(\"{m}\", '{answer}')"))?)
            }
            Partial::Average => {
                let (s, n) = (self.column(renamed("sum"), "sum"), self.column(renamed("count"), "count"));
                expr(&format!("{AVG}(\"{s}\", \"{n}\")"))?
            }
            Partial::Spread { pop, root } => {
                let m = self.column(renamed(MOMENTS), MOMENTS);
                let field = |f: &str| format!("get_field(\"{m}\", '{f}')");
                let n = field("n");
                let m2 = format!("({} - {} * {} / {n})", field("s2"), field("s1"), field("s1"));
                let var = match pop {
                    true => format!("CASE WHEN {n} > 0 THEN greatest({m2} / {n}, 0) END"),
                    false => format!("CASE WHEN {n} > 1 THEN greatest({m2} / ({n} - 1), 0) END"),
                };
                expr(&if root { format!("sqrt({var})") } else { var })?
            }
            Partial::Sketch { merge: "approx_percentile_combine", .. } if at.is_none() => return Err(needs()), // (one descending, or at no number)
            Partial::Sketch { partial, merge, finish } => {
                let c = self.column(renamed(partial), merge);
                let at = at.as_ref().map_or(String::new(), |(_, p)| format!(", {p}"));
                expr(&format!("{finish}(\"{c}\"{at})"))?
            }
            Partial::State => return Err(needs()),
        })
    }
}

/// A call of `approx_percentile_cont` or `approx_median` as the same call over its values alone (its FILTER kept), and the
/// percentile it asks for, a number as written: a sketch of the values answers every percentile. `approx_percentile_cont(x, p)`
/// (its third argument, the centroids of a t-digest, is not used), and `approx_percentile_cont(p) WITHIN GROUP (ORDER BY x)`.
/// None for any other call, one in descending order, and one whose percentile is no plain number.
pub(crate) fn percentile(f: &ast::Function) -> Option<(ast::Function, String)> {
    let (given, unnamed) = (args(f), matches!(&f.args, ast::FunctionArguments::List(l) if l.args.len() == args(f).len()));
    let (x, p) = match (lower(&f.name).as_str(), &f.within_group[..], &given[..]) {
        _ if !unnamed => return None,
        ("approx_median", [], [x]) => (x.clone(), "0.5".to_string()),
        ("approx_percentile_cont", [], [x, p]) => (x.clone(), a_number(p)?),
        ("approx_percentile_cont", [], [x, p, c]) => (x.clone(), a_number(c).and(a_number(p))?),
        ("approx_percentile_cont", [by], [p]) if by.options.asc != Some(false) && by.with_fill.is_none() => (by.expr.clone(), a_number(p)?),
        _ => return None,
    };
    let mut values = f.clone();
    values.within_group.clear();
    if let ast::FunctionArguments::List(l) = &mut values.args {
        l.args = vec![ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x))];
    }
    Some((values, p))
}

/// A plain number's text.
fn a_number(e: &ast::Expr) -> Option<String> {
    match e {
        ast::Expr::Value(ast::ValueWithSpan { value: ast::Value::Number(n, _), .. }) => Some(n.to_string()),
        _ => None,
    }
}

/// A function's name as SQL means it.
fn lower(n: &ast::ObjectName) -> String { n.to_string().to_lowercase() }

fn distinct(f: &ast::Function) -> bool { matches!(&f.args, ast::FunctionArguments::List(l) if l.duplicate_treatment == Some(ast::DuplicateTreatment::Distinct)) }

fn args(f: &ast::Function) -> Vec<ast::Expr> {
    let ast::FunctionArguments::List(l) = &f.args else { return vec![] };
    l.args.iter().filter_map(|a| match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e.clone()),
        _ => None,
    }).collect()
}

fn alias(e: ast::Expr, n: &str) -> ast::SelectItem { ast::SelectItem::ExprWithAlias { expr: e, alias: ast::Ident::with_quote('"', n) } }

fn number(n: &str) -> ast::Expr { ast::Expr::value(ast::Value::Number(n.into(), false)) }

fn expr(sql: &str) -> Result<ast::Expr> { Ok(crate::parsed::expression(sql)?) }

fn parse_query(sql: &str) -> Result<ast::Query> {
    match crate::parsed::once(sql)?.pop() {
        Some(ast::Statement::Query(q)) => Ok(*q),
        _ => bail!("a query"),
    }
}

/// `pondra_moments(x)`: a column's count and its values' sum and sum of squares taken from a shift
/// `k` (the first value it saw), for a variance. Parts add up in any order: a part with a negative
/// count takes rows back, and one whose count came to 0 still holds what it changed (an UPDATE's
/// new value less its old one), where a mean would be undefined and Chan's formula loses it.
/// Values near `k` keep their digits, which plain sums of squares would cancel. Over its own
/// results it combines them, so it is both what a view's partial rows hold and how they merge. A
/// NULL is passed over, as `var` does.
pub const MOMENTS: &str = "pondra_moments";

/// Does a view's column of merge kind `f` keep parts that add up, taken back negated: a variance's moments, or an average's
/// or a variance's own state (`fvar::MEAN_PARTS`, `VAR_PARTS`)?
pub fn parts(f: &str) -> bool { [MOMENTS, crate::fvar::MEAN_PARTS, crate::fvar::VAR_PARTS].contains(&f) }

/// Adds `pondra_moments` to a session.
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udaf(AggregateUDF::from(Moments::default()));
}

fn moment_fields() -> Fields {
    Fields::from(vec![Field::new("n", DataType::Int64, false), Field::new("k", DataType::Float64, false), Field::new("s1", DataType::Float64, false), Field::new("s2", DataType::Float64, false)])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Moments(Signature);

impl Default for Moments {
    fn default() -> Self { Moments(Signature::any(1, Volatility::Immutable)) }
}

impl AggregateUDFImpl for Moments {
    fn name(&self) -> &str { MOMENTS }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, types: &[DataType]) -> datafusion::common::Result<DataType> {
        match &types[0] {
            t if t.is_numeric() || matches!(t, DataType::Struct(_) | DataType::Null) => Ok(DataType::Struct(moment_fields())),
            t => datafusion::common::plan_err!("{MOMENTS} takes numbers, not {t}"),
        }
    }
    fn accumulator(&self, _: AccumulatorArgs) -> datafusion::common::Result<Box<dyn Accumulator>> { Ok(Box::<Moment>::default()) }
    fn state_fields(&self, args: StateFieldsArgs) -> datafusion::common::Result<Vec<FieldRef>> {
        Ok(moment_fields().iter().map(|f| Arc::new(Field::new(format!("{}[{}]", args.name, f.name()), f.data_type().clone(), true))).collect())
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct Moment {
    n: i64,
    k: f64,
    s1: f64,
    s2: f64,
}

impl Moment {
    /// Another part added in, moved to this one's shift (either may have taken rows back).
    fn add(&mut self, n: i64, k: f64, s1: f64, s2: f64) {
        if self.n == 0 && self.s1 == 0.0 && self.s2 == 0.0 {
            *self = Moment { n, k, s1, s2 }; // (nothing yet: its shift is the part's)
            return;
        }
        let (d, m) = (k - self.k, n as f64);
        self.s2 += s2 + 2.0 * d * s1 + m * d * d;
        self.s1 += s1 + m * d;
        self.n += n;
    }

    #[cfg(test)]
    fn m2(&self) -> f64 { self.s2 - self.s1 * self.s1 / self.n as f64 }

    fn parts(&mut self, columns: [&ArrayRef; 4], valid: Option<&datafusion::arrow::buffer::NullBuffer>) {
        let n = columns[0].as_primitive::<Int64Type>();
        let [k, s1, s2] = [1, 2, 3].map(|i| columns[i].as_primitive::<Float64Type>());
        for i in (0..n.len()).filter(|&i| valid.is_none_or(|v| v.is_valid(i)) && n.is_valid(i)) {
            self.add(n.value(i), k.value(i), s1.value(i), s2.value(i));
        }
    }
}

impl Accumulator for Moment {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        let v = &values[0];
        if let DataType::Struct(_) = v.data_type() {
            let s = v.as_struct();
            self.parts([0, 1, 2, 3].map(|i| s.column(i)), s.nulls());
            return Ok(());
        }
        let x = datafusion::arrow::compute::cast(v, &DataType::Float64)?;
        for x in x.as_primitive::<Float64Type>().iter().flatten() {
            self.add(1, x, 0.0, 0.0);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        self.parts([&states[0], &states[1], &states[2], &states[3]], None);
        Ok(())
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(self.n)), ScalarValue::Float64(Some(self.k)), ScalarValue::Float64(Some(self.s1)), ScalarValue::Float64(Some(self.s2))])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![self.n])), Arc::new(Float64Array::from(vec![self.k])), Arc::new(Float64Array::from(vec![self.s1])), Arc::new(Float64Array::from(vec![self.s2]))];
        Ok(ScalarValue::Struct(Arc::new(StructArray::new(moment_fields(), columns, None))))
    }

    fn size(&self) -> usize { std::mem::size_of_val(self) }
}

/// Moments taken back (a change's old rows): the count and both sums negated, the shift kept.
pub fn negated(a: &ArrayRef) -> Result<ArrayRef> {
    let s = a.as_struct();
    let neg = |c: &ArrayRef| datafusion::arrow::compute::kernels::numeric::neg(c);
    let columns = vec![neg(s.column(0))?, s.column(1).clone(), neg(s.column(2))?, neg(s.column(3))?];
    Ok(Arc::new(StructArray::new(moment_fields(), columns, s.nulls().cloned())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Schema;

    fn split_of(sql: &str, names: &[&str]) -> Option<(String, String)> {
        let aggregates: HashSet<String> = ["count", "sum", "min", "max", "avg", "stddev", "var_pop", "bool_and", "median"].map(String::from).into();
        let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
        let sums = Schema::new(vec![datafusion::arrow::datatypes::Field::new("__sum_1", datafusion::arrow::datatypes::DataType::Decimal128(20, 2), true)]);
        split(sql, &names, &aggregates, false, &|_| None).unwrap().map(|s| (s.partial.clone(), s.finish(&sums, &[])))
    }

    #[test]
    fn plain_views_are_kept_as_they_are() {
        assert!(split_of("SELECT k, count(*) AS n, sum(x) AS s FROM t GROUP BY k", &["k", "n", "s"]).is_none());
        assert!(split_of("SELECT date_bin(INTERVAL '1 minute', ts) AS m, min(x) FROM t GROUP BY 1", &["m", "min(t.x)"]).is_none());
    }

    #[test]
    fn averages_and_expressions_are_finished_when_read() {
        let (partial, finish) = split_of("SELECT t.k, avg(x) AS a, round(sum(x) / count(*), 2) AS r FROM t GROUP BY t.k HAVING count(*) > 1 ORDER BY a DESC LIMIT 3", &["k", "a", "r"]).unwrap();
        assert_eq!(partial, "SELECT t.k AS \"k\", sum(x) AS \"__sum_1\", count(x) AS \"__count_2\", count(*) AS \"__count\" FROM t GROUP BY 1");
        assert_eq!(finish, "SELECT \"k\" AS \"k\", pondra_avg_of(\"__sum_1\", \"__count_2\") AS \"a\", round(\"__sum_1\" / \"__count\", 2) AS \"r\" FROM __partial WHERE \"__count\" > 1 ORDER BY a DESC LIMIT 3");
    }

    #[tokio::test]
    async fn an_average_inside_an_operator_is_one_value() {
        // (11-06 audit H3: over (a, b) = (4, 2) and (9, 6), avg(a) / avg(b) is 6.5 / 4, where the bare
        // `CAST(s AS DOUBLE) / NULLIF(n, 0)` made it 13 / 2 / 8 / 2; `100 / avg(b)` 25, and `avg(a)::int` 6)
        let aggregates: HashSet<String> = ["count", "sum", "avg"].map(String::from).into();
        let names: Vec<String> = ["k", "r", "h", "i"].map(String::from).into();
        let s = split("SELECT k, avg(a) / avg(b) AS r, 100 / avg(b) AS h, avg(a)::int + 1 AS i FROM t GROUP BY k", &names, &aggregates, false, &|_| None).unwrap().unwrap();
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1, 4, 2), (1, 9, 6)) AS v(k, a, b)").await.unwrap().collect().await.unwrap();
        ctx.register_table(PARTIAL, ctx.sql(&s.partial).await.unwrap().into_view()).unwrap();
        let finish = s.finish(&Schema::empty(), &[]);
        let q = format!("SELECT CAST(r AS DOUBLE) AS r, CAST(h AS DOUBLE) AS h, CAST(i AS DOUBLE) AS i FROM ({finish}) AS f");
        let b = &ctx.sql(&q).await.unwrap().collect().await.unwrap()[0];
        use datafusion::arrow::array::AsArray;
        let got: Vec<f64> = (0..3).map(|c| b.column(c).as_primitive::<datafusion::arrow::datatypes::Float64Type>().value(0)).collect();
        assert_eq!(got, [1.625, 25.0, 7.0], "{finish}");
    }

    #[tokio::test]
    async fn a_view_keeps_the_querys_own_averages_and_variances() {
        // (11-09 audit M11: the partial is the state the query itself keeps, finished as the query finishes it, so a view
        // answers to the last digit as its query does: here sums whose low digits a plain sum of squares loses)
        let aggregates: HashSet<String> = ["count", "sum", "avg", "stddev", "var_pop"].map(String::from).into();
        let names: Vec<String> = ["k", "a", "r", "s", "v", "d"].map(String::from).into();
        let sql = "SELECT k, avg(i) AS a, avg(x) / avg(i) AS r, stddev(x) AS s, var_pop(i) AS v, avg(d) AS d FROM t GROUP BY k";
        let s = split(sql, &names, &aggregates, true, &|_| None).unwrap().unwrap();
        assert!(s.parts, "{}", s.partial);
        assert_eq!(s.partial, "SELECT k AS \"k\", pondra_mean_parts(i) AS \"__mean_parts_1\", pondra_mean_parts(x) AS \"__mean_parts_2\", \
            pondra_var_parts(x) AS \"__var_parts_3\", pondra_var_parts(i) AS \"__var_parts_4\", pondra_mean_parts(d) AS \"__mean_parts_5\", count(*) AS \"__count\" FROM t GROUP BY 1");
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        ctx.sql("CREATE TABLE t AS SELECT k, CAST(i AS INT) AS i, 1.0e9 + x AS x, CAST(d AS DECIMAL(10, 2)) AS d \
                 FROM (VALUES (1, 4, 0.1, 0.10), (1, 9, 0.2, 0.25), (1, 2, 0.3, 0.05), (2, 7, 0.4, 1.05)) AS v(k, i, x, d)").await.unwrap().collect().await.unwrap();
        ctx.register_table(PARTIAL, ctx.sql(&s.partial).await.unwrap().into_view()).unwrap();
        let finish = s.finish(&Schema::empty(), &[]);
        let show = |q: String| { let ctx = ctx.clone(); async move { datafusion::arrow::util::pretty::pretty_format_batches(&ctx.sql(&q).await.unwrap().collect().await.unwrap()).unwrap().to_string() } };
        assert_eq!(show(format!("{finish} ORDER BY k")).await, show(format!("{sql} ORDER BY k")).await, "{finish}");
    }

    #[test]
    fn a_distinct_count_keeps_its_sketch() {
        // (S2-3: approx_distinct's sketches union exactly, in any order, so a view keeps the sketch and reads its count from
        // it; hll_accumulate is kept as itself, merged by hll_combine)
        let aggregates: HashSet<String> = ["count", "approx_distinct", "hll_accumulate", "hll_combine"].map(String::from).into();
        let names: Vec<String> = ["k", "d", "f"].map(String::from).into();
        let s = split("SELECT k, approx_distinct(x) AS d, approx_distinct(x) FILTER (WHERE x > 0) AS f FROM t GROUP BY k", &names, &aggregates, true, &|_| None).unwrap().unwrap();
        assert_eq!(s.partial, "SELECT k AS \"k\", hll_accumulate(x) AS \"__hll_combine_1\", hll_accumulate(x) FILTER (WHERE x > 0) AS \"__hll_combine_2\", count(*) AS \"__count\" FROM t GROUP BY 1");
        assert_eq!(s.finish(&Schema::empty(), &[]), "SELECT \"k\" AS \"k\", hll_estimate(\"__hll_combine_1\") AS \"d\", hll_estimate(\"__hll_combine_2\") AS \"f\" FROM __partial");
        assert_eq!(s.columns.iter().map(|(_, _, kind)| *kind).collect::<Vec<_>>(), ["hll_combine", "hll_combine", "count"]);
        assert!(split("SELECT k, hll_accumulate(x) AS s, hll_combine(y) AS c FROM t GROUP BY k", &["k".into(), "s".into(), "c".into()], &aggregates, true, &|_| None).unwrap().is_none());
    }

    #[test]
    fn a_percentile_keeps_its_values_sketch() {
        // (S2-4: one sketch of a column answers each percentile asked of it, in either spelling; a FILTER is the sketch's own)
        let aggregates: HashSet<String> = ["count", "approx_percentile_cont", "approx_median", "approx_percentile_accumulate"].map(String::from).into();
        let of = |sql: &str, names: &[&str]| split(sql, &names.iter().map(|n| n.to_string()).collect::<Vec<_>>(), &aggregates, true, &|_| None);
        let s = of(
            "SELECT k, approx_percentile_cont(x, 0.9) AS a, approx_median(x) AS b, approx_percentile_cont(0.25) WITHIN GROUP (ORDER BY x) AS c, approx_percentile_cont(x, 0.5, 200) FILTER (WHERE x > 0) AS d FROM t GROUP BY k",
            &["k", "a", "b", "c", "d"],
        ).unwrap().unwrap();
        assert_eq!(s.partial, "SELECT k AS \"k\", approx_percentile_accumulate(x) AS \"__approx_percentile_combine_1\", \
            approx_percentile_accumulate(x) FILTER (WHERE x > 0) AS \"__approx_percentile_combine_2\", count(*) AS \"__count\" FROM t GROUP BY 1");
        assert_eq!(s.finish(&Schema::empty(), &[]), "SELECT \"k\" AS \"k\", approx_percentile_estimate(\"__approx_percentile_combine_1\", 0.9) AS \"a\", \
            approx_percentile_estimate(\"__approx_percentile_combine_1\", 0.5) AS \"b\", approx_percentile_estimate(\"__approx_percentile_combine_1\", 0.25) AS \"c\", \
            approx_percentile_estimate(\"__approx_percentile_combine_2\", 0.5) AS \"d\" FROM __partial");
        assert!(of("SELECT k, approx_percentile_accumulate(x) AS s FROM t GROUP BY k", &["k", "s"]).unwrap().is_none());
        for other in ["approx_percentile_cont(0.25) WITHIN GROUP (ORDER BY x DESC)", "approx_percentile_cont(x, y)", "approx_median(DISTINCT x)"] {
            assert!(of(&format!("SELECT k, {other} AS a FROM t GROUP BY k"), &["k", "a"]).is_err(), "{other} is worked out from every row");
        }
    }

    #[test]
    fn a_distinct_is_a_group_by_of_what_it_selects() {
        // (M18c2: its count says when a change empties a group, so a DELETE or an UPDATE subtracts, as any count view's)
        let (partial, finish) = split_of("SELECT DISTINCT o.g, upper(c) AS u FROM o WHERE x > 1", &["g", "u"]).unwrap();
        assert_eq!(partial, "SELECT o.g AS \"g\", upper(c) AS \"u\", count(*) AS \"__count\" FROM o WHERE x > 1 GROUP BY 1, 2");
        assert_eq!(finish, "SELECT \"g\" AS \"g\", \"u\" AS \"u\" FROM __partial");
        assert!(split_of("SELECT DISTINCT count(*) AS n FROM o", &["n"]).is_none(), "one row: not a GROUP BY");
        assert!(split_of("SELECT DISTINCT g, row_number() OVER (ORDER BY x) AS r FROM o", &["g", "r"]).is_none());
        assert!(split_of("SELECT DISTINCT ON (g) g, x FROM o", &["g", "x"]).is_none(), "DISTINCT ON keeps one row of each: not a GROUP BY");
    }

    #[test]
    fn a_distinct_keeps_each_value_once() {
        // (views-4: `q AS c0, q AS c1` is one key, and the repeat reads its column; kept twice, the partial table showed a
        // hidden `__count` to every read and refused every DELETE)
        let (partial, finish) = split_of("SELECT DISTINCT q AS c0, q AS c1 FROM b", &["c0", "c1"]).unwrap();
        assert_eq!(partial, "SELECT q AS \"c0\", count(*) AS \"__count\" FROM b GROUP BY 1");
        assert_eq!(finish, "SELECT \"c0\" AS \"c0\", \"c0\" AS \"c1\" FROM __partial");
        // (a constant and an expression, each twice: one key apiece)
        let (partial, finish) = split_of("SELECT DISTINCT q, q + 1 AS a, q + 1 AS b, 1 AS c, 1 AS d FROM t", &["q", "a", "b", "c", "d"]).unwrap();
        assert!(partial.ends_with("GROUP BY 1, 2, 3"), "{partial}");
        assert!(finish.ends_with("\"a\" AS \"b\", \"c\" AS \"c\", \"c\" AS \"d\" FROM __partial"), "{finish}");
    }

    #[test]
    fn variances_keep_moments() {
        let (partial, finish) = split_of("SELECT k, stddev(x) FILTER (WHERE x > 0) AS s, var_pop(x) AS v, bool_and(ok) AS all_ok FROM t GROUP BY k", &["k", "s", "v", "all_ok"]).unwrap();
        assert!(partial.contains("pondra_moments(x) FILTER (WHERE x > 0) AS \"__moments_1\", pondra_moments(x) AS \"__moments_2\", min(ok) AS \"__min_3\""), "{partial}");
        assert!(finish.contains("sqrt(CASE WHEN get_field(\"__moments_1\", 'n') > 1"), "{finish}");
    }

    #[test]
    fn a_key_is_its_column_and_not_the_item_called_so() {
        // (the FROM has these columns, in this order)
        let place = |e: &ast::Expr| {
            let of = match e {
                ast::Expr::Identifier(i) => crate::text::ident(i),
                ast::Expr::CompoundIdentifier(p) => crate::text::ident(p.last()?),
                _ => return None,
            };
            ["v", "k", "t"].iter().position(|c| *c == of)
        };
        let of = |sql: &str, names: &[&str]| {
            let aggregates: HashSet<String> = ["count", "sum"].map(String::from).into();
            let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
            split(sql, &names, &aggregates, false, &place).unwrap().map(|s| (s.partial.clone(), s.finish(&Schema::empty(), &[])))
        };
        // two groups of one `v::int` stay two: the key `v` isn't the item called `v`
        let (partial, finish) = of("SELECT v::int, sum(k) FROM b GROUP BY v::int, v", &["v", "sum(b.k)"]).unwrap();
        assert_eq!(partial, "SELECT v::INT AS \"v\", v AS \"__key_1\", sum(k) AS \"__sum_1\", count(*) AS \"__count\" FROM b GROUP BY 1, 2");
        assert_eq!(finish, "SELECT \"v\" AS \"v\", \"__sum_1\" AS \"sum(b.k)\" FROM __partial");
        // an item over the key of another's name, a HAVING and an ORDER BY read the key
        let (partial, finish) = of("SELECT upper(t) AS t, count(*) AS n FROM b GROUP BY b.t HAVING t > 'a' ORDER BY t, lower(t)", &["t", "n"]).unwrap();
        assert_eq!(partial, "SELECT b.t AS \"__key_1\", count(*) AS \"__count\" FROM b GROUP BY 1");
        assert_eq!(finish, "SELECT upper(\"__key_1\") AS \"t\", \"__count\" AS \"n\" FROM __partial WHERE \"__key_1\" > 'a' ORDER BY t, lower(\"__key_1\")");
        // the whole of a key before a part of it
        let (_, finish) = of("SELECT v * 2 AS v, v * 2 + 1 AS w, count(*) AS n FROM b GROUP BY v * 2", &["v", "w", "n"]).unwrap();
        assert_eq!(finish, "SELECT \"v\" AS \"v\", \"v\" + 1 AS \"w\", \"__count\" AS \"n\" FROM __partial");
        // an alias is a key's name where no column has it, and a column under another name is that column
        assert!(of("SELECT date_trunc('day', v) AS day, count(*) AS n FROM b GROUP BY day", &["day", "n"]).is_none());
        assert!(of("SELECT b.k AS key, count(*) AS n FROM b GROUP BY k", &["key", "n"]).is_none());
        let (partial, _) = of("SELECT k AS v, count(*) AS n FROM b GROUP BY v, k", &["v", "n"]).unwrap();
        assert_eq!(partial, "SELECT k AS \"v\", v AS \"__key_1\", count(*) AS \"__count\" FROM b GROUP BY 1, 2");
    }

    #[test]
    fn keys_not_selected_are_kept_and_others_refused() {
        let (partial, finish) = split_of("SELECT upper(region) AS r, count(*) AS n FROM t GROUP BY region", &["r", "n"]).unwrap();
        assert_eq!(partial, "SELECT region AS \"region\", count(*) AS \"__count\" FROM t GROUP BY 1");
        assert_eq!(finish, "SELECT upper(region) AS \"r\", \"__count\" AS \"n\" FROM __partial");
        let aggregates: HashSet<String> = ["count", "median"].map(String::from).into();
        let e = split("SELECT k, median(x) AS m FROM t GROUP BY k", &["k".into(), "m".into()], &aggregates, true, &|_| None).err().unwrap().to_string();
        assert!(e.contains("median() needs every row"), "{e}");
        assert!(split("SELECT k, count(DISTINCT x) AS m, avg(x) FROM t GROUP BY k", &["k".into(), "m".into(), "a".into()], &aggregates, true, &|_| None).is_err());
    }

    #[test]
    fn moments_combine_as_one_pass_would() {
        let xs = [1.0e9 + 1.0, 1.0e9 + 2.0, 1.0e9 + 4.0, 1.0e9 + 8.0];
        let (mut a, mut b) = (Moment::default(), Moment::default());
        xs[..2].iter().for_each(|x| a.add(1, *x, 0.0, 0.0));
        xs[2..].iter().for_each(|x| b.add(1, *x, 0.0, 0.0));
        a.add(b.n, b.k, b.s1, b.s2);
        assert_eq!(a.n, 4);
        assert!((a.m2() / 3.0 - 9.583333333333334).abs() < 1e-6, "{}", a.m2() / 3.0); // (a sum of squares loses every digit here)
        a.add(-b.n, b.k, -b.s1, -b.s2); // (taken back)
        assert!((a.m2() - 0.5).abs() < 1e-6 && a.n == 2, "{} {}", a.n, a.m2());
        // An UPDATE's part: its new value in, its old one out, a count of 0 that still changes the
        // variance, added before or after the rows it changes.
        let one = |x: f64| { let mut m = Moment::default(); m.add(1, x, 0.0, 0.0); m };
        let (mut change, old) = (one(1.0e9 + 50.0), one(1.0e9 + 2.0));
        change.add(-old.n, old.k, -old.s1, -old.s2);
        assert_eq!(change.n, 0);
        let mut first = change;
        xs.iter().for_each(|x| first.add(1, *x, 0.0, 0.0));
        let mut last = Moment::default();
        xs.iter().for_each(|x| last.add(1, *x, 0.0, 0.0));
        last.add(change.n, change.k, change.s1, change.s2);
        let want = { let ys = [1.0e9 + 1.0, 1.0e9 + 50.0, 1.0e9 + 4.0, 1.0e9 + 8.0]; let mean = ys.iter().sum::<f64>() / 4.0; ys.iter().map(|y| (y - mean).powi(2)).sum::<f64>() };
        assert!((first.m2() - want).abs() < 1e-3 && (last.m2() - want).abs() < 1e-3, "{} {} {want}", first.m2(), last.m2());
    }
}
