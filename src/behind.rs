//! The rows behind a number (semantic layer S1-9; review li1201b R1): the rows one cell of a measure is made of, written
//! on ask from the view's definition, with nothing stored. `SELECT * FROM pondra.rows_behind(sales.revenue) WHERE region =
//! 'north'` reads
//!
//! `SELECT * FROM (SELECT 'revenue' AS _measure, <the view's dimensions>, <the columns the measure reads>, 'orders' AS
//! _table, o._row_id AS _row_id, o._version AS _version FROM <the view's FROM> WHERE <the view's WHERE> [AND <the
//! measure's FILTER>]) AS behind`
//!
//! and the query's own WHERE and LIMIT filter and cut those rows as any table's: the cell is the WHERE on the columns the
//! measure is grouped by. Each row carries its table, its `_row_id` and its `_version` (the commit that wrote it), so it
//! can be read again as it was: `SELECT * FROM orders AT (VERSION => v) WHERE _row_id = r`. A measure of measures (a
//! ratio) gives the rows behind each aggregate it is made of, a set of rows for each FILTER, `_measure` naming the
//! measures that read it: an aggregate of one set is the measure. `rows_behind(sales.*)` gives each measure's. The caller
//! reads the view's tables as any query does, so its rights there hold.
//!
//! What a query can't take apart is refused by name: a measure of more than one table's rows, or of a FROM item that is
//! not a table (a view, a subquery), has no one `_version` to carry.
//!
//! Any query that only selects, filters, joins and groups is taken apart the same way, named with WITH (`WITH q AS
//! (SELECT region, sum(o.amount) AS revenue FROM … GROUP BY region) SELECT * FROM pondra.rows_behind(q.revenue)`): the
//! columns it groups by are its dimensions, each column holding an aggregate a measure (`definition_of`). Anything else
//! is refused by name, saying what it holds. A WITH query over a view with measures is that view's measures (`asked`).

use crate::codes::coded;
use crate::measure_query::{ident, Behind};
use crate::measures::Definition;
use crate::text;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{self, Expr, SelectItem, SetExpr, TableFactor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::HashMap;
use std::ops::ControlFlow;

/// Names a row behind carries besides the view's columns.
const OWN: [&str; 4] = ["_measure", "_table", "_row_id", "_version"];

/// The query for the rows behind `a`'s cell of a measure of `d`. `columns` holds each table the view reads, by its name
/// (`text::object`), with its columns: a FROM item not in it is no table of this lake.
pub fn sql(d: &Definition, a: &Behind, columns: &HashMap<String, Vec<String>>) -> Result<String> {
    let (what, of) = match a.query {
        Some(_) => ("the query".to_string(), "columns with an aggregate"),
        None => (a.view.clone(), "measures"),
    };
    let mut asked: Vec<&String> = vec![];
    match a.measure.trim() {
        "" => asked.extend(d.measures.iter().map(|(n, _)| n)),
        list => {
            for m in list.split(',').map(str::trim) {
                let found = d.measures.iter().map(|(n, _)| n).find(|n| *n == m).or_else(|| d.measures.iter().map(|(n, _)| n).find(|n| n.eq_ignore_ascii_case(m)));
                let Some(found) = found else {
                    let names = d.measures.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
                    return Err(coded("42703", format!("pondra.rows_behind: {what} has no measure {m} (its {of}: {names})")));
                };
                if !asked.contains(&found) {
                    asked.push(found);
                }
            }
        }
    }
    let measure = asked.iter().map(|m| m.as_str()).collect::<Vec<_>>().join(", ");
    let mut parts = vec![];
    for m in &asked {
        aggregates(d, m, &mut vec![], &mut parts, &[])?;
    }
    let items = items(&d.select);
    let item = &items[table_of(&measure, &parts, &items, columns)?];
    if !item.table || !columns.contains_key(&item.name) {
        return Err(coded("0A000", format!("pondra.rows_behind: measure {measure} reads {}, which is not a table of this lake: rows behind are a table's rows, each with its _version", item.written)));
    }
    // the columns: the measure's name, the view's dimensions, then the columns it reads, then where each row is
    let mut named: Vec<String> = OWN.iter().map(|s| s.to_string()).collect();
    let mut select = vec![];
    for (name, expr) in &d.dimensions {
        named.push(name.to_lowercase());
        select.push(format!("{expr} AS {}", ident(name)));
    }
    let mut seen = vec![];
    for read in parts.iter().flat_map(|p| &p.reads) {
        let written = read.to_string();
        if seen.contains(&written) {
            continue;
        }
        seen.push(written.clone());
        let last = match read {
            Expr::CompoundIdentifier(p) => p.last().map(text::ident).unwrap_or_else(|| written.clone()),
            Expr::Identifier(i) => text::ident(i),
            _ => written.clone(),
        };
        let Some(name) = [last, written.clone()].into_iter().find(|n| !named.contains(&n.to_lowercase())) else { continue };
        named.push(name.to_lowercase());
        select.push(format!("{read} AS {}", ident(&name)));
    }
    let table = format!("'{}'", item.written.replace('\'', "''"));
    // one SELECT for each set of rows the aggregates read (each FILTER), the measures reading it named together: each
    // set is exactly the rows its measures aggregate, so a ratio gives its numerator's rows and its denominator's
    // (and one for each context a measure is at, and each way over time: the cell's conditions apply to each set apart)
    struct Set<'p> {
        filter: Option<String>,
        mods: &'p [crate::at::Modifier],
        context: String,
        over: Option<&'p str>,
        names: Vec<&'p str>,
    }
    let mut sets: Vec<Set> = vec![];
    for p in &parts {
        let key = p.filter.as_ref().map(|f| f.to_string());
        let context = crate::at::written_at("", &p.mods);
        match sets.iter_mut().find(|s| s.filter == key && s.context == context && s.over == p.over.as_deref()) {
            Some(s) if s.names.contains(&p.measure.as_str()) => {}
            Some(s) => s.names.push(p.measure.as_str()),
            None => sets.push(Set { filter: key, mods: &p.mods, context, over: p.over.as_deref(), names: vec![p.measure.as_str()] }),
        }
    }
    let from = &d.select.from[0];
    let selects: Vec<String> = sets.iter().map(|set| {
        let conditions = d.select.selection.iter().map(|w| format!("({w})")).chain(set.filter.iter().map(|f| format!("({f})"))).collect::<Vec<_>>();
        let measures = format!("'{}'", set.names.join(", ").replace('\'', "''"));
        let mut q = format!("SELECT {measures} AS _measure, {}{table} AS _table, {r}._row_id AS _row_id, {r}._version AS _version FROM {from}", select.iter().map(|s| format!("{s}, ")).collect::<String>(), r = item.refer);
        if !conditions.is_empty() {
            q.push_str(&format!(" WHERE {}", conditions.join(" AND ")));
        }
        q
    }).collect();
    // the cell: each dimension's value, by its name; then the condition, on the view's columns
    let mut conditions = vec![];
    for (key, value) in &a.cell {
        let dimension = d.dimensions.iter().map(|(n, _)| n).find(|n| *n == key).or_else(|| d.dimensions.iter().map(|(n, _)| n).find(|n| n.eq_ignore_ascii_case(key)));
        let Some(dimension) = dimension else {
            let names = d.dimensions.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
            return Err(coded("42703", format!("pondra.rows_behind: {what} has no column {key} to group by (its columns: {names})")));
        };
        conditions.push(match value {
            Some(v) => format!("{} = {v}", ident(dimension)),
            None => format!("{} IS NULL", ident(dimension)),
        });
    }
    if let Some(w) = a.filter.as_deref().map(str::trim).filter(|w| !w.is_empty()) {
        conditions.push(format!("({})", condition(w)?));
    }
    // A set at a changed context, or of a measure over time, is the cell's rows as its context leaves the cell (the
    // rows of last year's cell for `revenue AT (SET year = CURRENT year - 1)`), and for `last` or `first` those at the
    // cell's last or first time. Each set takes its own conditions then; else the cell's apply to every row at once.
    let out = match sets.iter().any(|s| !s.mods.is_empty() || s.over.is_some()) {
        false => {
            let mut out = format!("SELECT * FROM ({}) AS behind", selects.join(" UNION ALL "));
            if !conditions.is_empty() {
                out.push_str(&format!(" WHERE {}", conditions.join(" AND ")));
            }
            out
        }
        true => {
            let cell: Vec<Expr> = conditions.iter().map(|c| condition(c)).collect::<Result<Vec<_>>>()?.iter().flat_map(crate::at::conjuncts).collect();
            let mut each = vec![];
            for (set, q) in sets.iter().zip(&selects) {
                let at = crate::at::cell_at(d, &cell, set.mods)?;
                let mut kept = at.iter().map(|c| format!("({c})")).collect::<Vec<_>>();
                let pick = match set.over {
                    Some("last") => Some("max"),
                    Some("first") => Some("min"),
                    _ => None,
                };
                if let Some(pick) = pick {
                    let Some(t) = d.time.as_deref().map(ident) else {
                        return Err(coded("42P17", format!("pondra.rows_behind: {} adds up over time (over_time = '{}'), and {what} has no time column to say which time is {}: ALTER VIEW {what} SET (time = 'day')", set.names.join(", "), set.over.unwrap_or_default(), if pick == "max" { "last" } else { "first" })));
                    };
                    let whole = match kept.is_empty() {
                        true => String::new(),
                        false => format!(" WHERE {}", kept.join(" AND ")),
                    };
                    kept.push(format!("{t} = (SELECT {pick}({t}) FROM ({q}) AS cell{whole})"));
                }
                each.push(match kept.is_empty() {
                    true => q.clone(),
                    false => format!("SELECT * FROM ({q}) AS cell WHERE {}", kept.join(" AND ")),
                });
            }
            format!("SELECT * FROM ({}) AS behind", each.join(" UNION ALL "))
        }
    };
    let mut out = out;
    match a.limit {
        Some(n) if n < 1 => return Err(coded("22023", format!("pondra.rows_behind: limit is 1 or more, not {n}"))),
        Some(n) => out.push_str(&format!(" LIMIT {n}")),
        None => {}
    }
    Ok(out)
}

/// What `pondra.rows_behind(name)` names, and the definition its rows are written from. As a column's name, the last part
/// is the measure and the parts before it the view's name as FROM writes it: `sales.revenue`, `crm.sales.revenue`,
/// `shop.crm.sales.revenue`; `.*` in its place is each measure (`crm.sales.*`, as `SELECT sales.*` is each column). One
/// name alone is a whole view or WITH query, since a measure is always named after its view. The view is a WITH query in
/// scope (`q.revenue`, one aggregate column; `q.*`, each), as any query reads a WITH name before a table's, or a view
/// with measures. A WITH query that reads a view with measures (`SELECT region, MEASURE(revenue) AS r FROM sales WHERE
/// … GROUP BY region`) is that view's measures, with its WHERE. `cte` finds a WITH query by name; `view` a view with
/// measures by its name as SQL writes it. So no name is read two ways: `crm.sales` is the measure `sales` of `crm`, and a
/// miss where the whole name is a view says to write `crm.sales.*`.
pub fn asked(parts: &[String], cte: &dyn Fn(&str) -> Option<ast::Query>, view: &dyn Fn(&str) -> Option<std::sync::Arc<Definition>>) -> Result<(std::sync::Arc<Definition>, Behind)> {
    let written = |ps: &[String]| ps.iter().map(|p| ident(p)).collect::<Vec<_>>().join(".");
    let each = parts.last().is_some_and(|p| p == "*");
    let name = if each { &parts[..parts.len() - 1] } else { parts };
    let (head, measure) = match name {
        [] => return Err(coded("42601", format!("pondra.rows_behind takes one name: {}", crate::measure_query::BEHIND))),
        [_] => (name, String::new()),
        _ if each => (name, String::new()),
        [head @ .., last] => (head, last.clone()),
    };
    if let [q] = head {
        if let Some(c) = cte(q) {
            if let Some(asked) = over_view(&c, &measure, view)? {
                return Ok(asked);
            }
            let text = c.to_string();
            let d = definition_of(&text)?;
            return Ok((std::sync::Arc::new(d), Behind { query: Some(text), measure, ..Behind::default() }));
        }
    }
    let shown = written(head);
    if let Some(d) = view(&shown) {
        return Ok((d, Behind { view: shown, measure, ..Behind::default() }));
    }
    let whole = written(name);
    let also = if !each && name.len() > 1 && view(&whole).is_some() {
        format!(" ({whole} is a view with measures: pondra.rows_behind({whole}.*) gives the rows behind each of its measures, as the last part of a name is the measure)")
    } else {
        String::new()
    };
    Err(coded("42P01", format!("pondra.rows_behind: no view with measures or WITH query named {shown} that you may see{also} (pondra.find('…') looks for one): {}", crate::measure_query::BEHIND)))
}

/// A WITH query over one view with measures, as that view's measures: the measure its column `column` holds (or each
/// measure it shows), and its WHERE as the condition.
fn over_view(q: &ast::Query, column: &str, view: &dyn Fn(&str) -> Option<std::sync::Arc<Definition>>) -> Result<Option<(std::sync::Arc<Definition>, Behind)>> {
    let SetExpr::Select(s) = &*q.body else { return Ok(None) };
    let [from] = &s.from[..] else { return Ok(None) };
    let TableFactor::Table { name, alias, args: None, .. } = &from.relation else { return Ok(None) };
    if !from.joins.is_empty() {
        return Ok(None);
    }
    let shown = text::object(name);
    let Some(d) = view(&shown) else { return Ok(None) };
    let alias = alias.as_ref().map(|a| text::ident(&a.name)).unwrap_or_else(|| name.0.last().and_then(|p| p.as_ident()).map(text::ident).unwrap_or_default());
    let routine = |_: &str| false;
    let uses = crate::measures::Uses::new(&d, &alias, None, &routine);
    let mut measures = vec![];
    for item in &s.projection {
        let (expr, named) = match item {
            SelectItem::ExprWithAlias { expr, alias } => (expr, text::ident(alias)),
            SelectItem::UnnamedExpr(expr) => (expr, String::new()),
            _ => continue,
        };
        if let Some(m) = uses.use_of(expr)? {
            let named = if named.is_empty() { m.clone() } else { named };
            if column.is_empty() || named == column || named.eq_ignore_ascii_case(column) {
                measures.push(m);
            }
        }
    }
    if measures.is_empty() {
        let what = if column.is_empty() { "no measure".to_string() } else { format!("no column {column} holding a measure") };
        return Err(coded("42703", format!("pondra.rows_behind: the WITH query over {shown} shows {what}")));
    }
    let filter = s.selection.as_ref().map(|w| w.to_string());
    Ok(Some((d, Behind { view: shown, measure: measures.join(", "), filter, ..Behind::default() })))
}

/// A query that selects, filters, joins and groups, as a definition: each column it groups by a dimension, each column
/// holding an aggregate a measure. What else it holds is refused by name (0A000).
pub fn definition_of(sql: &str) -> Result<Definition> {
    let refused = |what: &str| coded("0A000", format!("pondra.rows_behind: the query has {what}: rows behind are given for a query that selects, filters, joins and groups"));
    let query = crate::expander::parse_query(sql).map_err(|e| coded("42601", format!("pondra.rows_behind: the WITH query is one query, as SQL ({e:#})")))?;
    if query.with.is_some() {
        return Err(refused("a WITH"));
    }
    let SetExpr::Select(s) = &*query.body else { return Err(refused("no SELECT of its own (a UNION, INTERSECT, EXCEPT or VALUES)")) };
    if s.distinct.is_some() {
        return Err(refused("a DISTINCT"));
    }
    if s.qualify.is_some() {
        return Err(refused("a QUALIFY"));
    }
    let [from] = &s.from[..] else { return Err(refused(if s.from.is_empty() { "no FROM" } else { "a FROM list (write its tables as JOIN … ON)" })) };
    for relation in std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)) {
        if !matches!(relation, TableFactor::Table { args: None, .. }) {
            return Err(refused(&format!("{relation} in its FROM, which is not a table")));
        }
    }
    for join in &from.joins {
        let on = match &join.join_operator {
            ast::JoinOperator::Join(c) | ast::JoinOperator::Inner(c) | ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) => Some(c),
            _ => None,
        };
        if !matches!(on, Some(ast::JoinConstraint::On(_) | ast::JoinConstraint::Using(_))) {
            return Err(refused("a join other than JOIN or LEFT JOIN … ON (or USING)"));
        }
    }
    let mut held = None;
    let _ = crate::walk::visit_expressions(&**s, |x: &Expr| {
        held = match x {
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => Some("a subquery"),
            Expr::Function(f) if f.over.is_some() => Some("a window function"),
            Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_) => Some("ROLLUP, CUBE or GROUPING SETS"),
            _ => None,
        };
        if held.is_some() { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    });
    if let Some(what) = held {
        return Err(refused(what));
    }
    // its columns: each a dimension, or a measure when it holds an aggregate
    let (mut dimensions, mut measures, mut at) = (vec![], vec![], vec![]); // (`at`: each column's dimension, if it is one)
    for item in &s.projection {
        let (expr, name) = match item {
            SelectItem::ExprWithAlias { expr, alias } => (expr, text::ident(alias)),
            SelectItem::UnnamedExpr(expr) => (expr, match expr {
                Expr::Identifier(i) => text::ident(i),
                Expr::CompoundIdentifier(p) => p.last().map(text::ident).unwrap_or_else(|| expr.to_string()),
                _ => expr.to_string(),
            }),
            _ => return Err(refused("a * (name each column it shows)")),
        };
        let aggregate = crate::walk::visit_expressions(expr, |x: &Expr| match x {
            Expr::Function(f) if crate::measures::aggregate(&f.name) => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        });
        match aggregate.is_break() {
            true => {
                at.push(None);
                measures.push((name, expr.clone()));
            }
            false => {
                at.push(Some(dimensions.len()));
                dimensions.push((name, expr.clone()));
            }
        }
    }
    if measures.is_empty() {
        return Err(refused("no aggregate: its rows are its answer"));
    }
    match &s.group_by {
        ast::GroupByExpr::All(_) => {}
        ast::GroupByExpr::Expressions(_, modifiers) if !modifiers.is_empty() => return Err(refused("ROLLUP, CUBE or GROUPING SETS")),
        ast::GroupByExpr::Expressions(by, _) => {
            // (each value it groups by is a column it shows, so a cell can name it; and it groups by each it shows)
            let shown = |g: &Expr| match g {
                Expr::Value(v) => match &v.value {
                    ast::Value::Number(n, _) => n.parse::<usize>().ok().and_then(|n| at.get(n.wrapping_sub(1)).copied().flatten()),
                    _ => None,
                },
                Expr::Identifier(i) => dimensions.iter().position(|(n, e)| *n == text::ident(i) || e.to_string() == g.to_string()),
                _ => dimensions.iter().position(|(_, e)| e.to_string() == g.to_string()),
            };
            let mut grouped = vec![];
            for g in by {
                match shown(g) {
                    Some(at) => grouped.push(at),
                    None => return Err(refused(&format!("GROUP BY {g}, which is not one of the columns it shows: a cell names each value it is grouped by"))),
                }
            }
            if let Some((name, _)) = dimensions.iter().enumerate().find(|(at, _)| !grouped.contains(at)).map(|(_, d)| d) {
                return Err(refused(&format!("the column {name}, which it doesn't group by")));
            }
        }
    }
    Ok(Definition { select: (**s).clone(), dimensions, measures, time: None, over_time: Default::default(), links: vec![] })
}

/// A condition, read whole: one expression, nothing after it.
fn condition(w: &str) -> Result<Expr> {
    let refused = |e: &dyn std::fmt::Display| coded("42601", format!("pondra.rows_behind: the condition is one condition on the view's columns, as SQL ({e})"));
    let mut parser = Parser::new(&GenericDialect {}).try_with_sql(w).map_err(|e| refused(&e))?;
    let expr = parser.parse_expr().map_err(|e| refused(&e))?;
    match parser.peek_token().token {
        datafusion::sql::sqlparser::tokenizer::Token::EOF => Ok(expr),
        t => Err(refused(&format!("{t} after it"))),
    }
}

/// One aggregate a measure is made of: the measure whose expression holds it, the columns it and its FILTER read, its
/// FILTER.
struct Part {
    measure: String,
    reads: Vec<Expr>,
    filter: Option<Expr>,
    /// The context it is at (`m AT (…)`, S3-8): the cell's conditions as these leave them.
    mods: Vec<crate::at::Modifier>,
    /// How its measure adds up over time (`over_time`, S3-4): `last` and `first` are the rows at that time of the cell.
    over: Option<String>,
}

/// The aggregates of `name`, and of each measure it names, in order, each at the context `mods` (and its own `AT`s
/// after); `path` refuses a loop.
fn aggregates(d: &Definition, name: &str, path: &mut Vec<String>, out: &mut Vec<Part>, mods: &[crate::at::Modifier]) -> Result<()> {
    if path.iter().any(|p| p == name) {
        return Err(coded("42P17", format!("pondra.rows_behind: measures {} and {name} refer to each other", path.last().map_or(name, String::as_str))));
    }
    let Some((_, expr)) = d.measures.iter().find(|(n, _)| n == name) else { return Err(coded("42703", format!("pondra.rows_behind: no measure named {name}"))) };
    path.push(name.to_string());
    // (a use at a changed context is its measure's rows at that context: taken out here, read below with its modifiers)
    let (expr, ats) = crate::at::outer_ats(expr)?;
    let expr = &expr;
    let over = d.over_time.get(name).cloned();
    let label = crate::at::written_at(name, mods);
    let _ = crate::walk::visit_expressions(expr, |x: &Expr| {
        if let Expr::Function(f) = x {
            if crate::measures::aggregate(&f.name) {
                let mut plain = f.clone();
                plain.filter = None;
                let mut reads = columns_in(&Expr::Function(plain));
                for c in f.filter.as_deref().map(columns_in).unwrap_or_default() {
                    if !reads.contains(&c) {
                        reads.push(c); // (what its FILTER reads too: why a row is in)
                    }
                }
                out.push(Part { measure: label.clone(), reads, filter: f.filter.as_deref().cloned(), mods: mods.to_vec(), over: over.clone() });
            }
        }
        ControlFlow::<()>::Continue(())
    });
    // the measures it names, outside its aggregates
    let mut rest = expr.clone();
    let _ = crate::walk::visit_expressions_mut(&mut rest, |x: &mut Expr| {
        if matches!(x, Expr::Function(f) if crate::measures::aggregate(&f.name)) {
            *x = Expr::value(ast::Value::Null);
        }
        ControlFlow::<()>::Continue(())
    });
    let mut named = vec![];
    let _ = crate::walk::visit_expressions(&rest, |x: &Expr| {
        if let Expr::Identifier(i) = x {
            let inner = text::ident(i);
            if d.measures.iter().any(|(n, _)| *n == inner) && !named.contains(&inner) {
                named.push(inner);
            }
        }
        ControlFlow::<()>::Continue(())
    });
    for inner in named {
        aggregates(d, &inner, path, out, mods)?;
    }
    for (inner, more) in ats {
        let m = crate::at::own_measure(d, &inner)?;
        aggregates(d, &m, path, out, &[mods, &more[..]].concat())?;
    }
    path.pop();
    Ok(())
}

/// The columns an expression reads, as written (`o.amount`, `amount`), each once.
fn columns_in(e: &Expr) -> Vec<Expr> {
    let mut out: Vec<Expr> = vec![];
    let _ = crate::walk::visit_expressions(e, |x: &Expr| {
        let column = match x {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => Some(x.clone()),
            // (`e.user`: a word that is also a function of no arguments, read as a call of it: the column, as SQL plans it)
            Expr::Function(f) if matches!(f.args, ast::FunctionArguments::None) && f.name.0.len() > 1 && f.over.is_none() => {
                f.name.0.iter().map(|p| p.as_ident().cloned()).collect::<Option<Vec<_>>>().map(Expr::CompoundIdentifier)
            }
            _ => None,
        };
        if let Some(c) = column.filter(|c| !out.contains(c)) {
            out.push(c);
        }
        ControlFlow::<()>::Continue(())
    });
    out
}

/// A FROM item of the view: its name (`text::object`, empty when not a table), as written, how its columns are named
/// (its alias, else its name), and whether it is a table's name at all.
struct Item {
    name: String,
    written: String,
    refer: String,
    qualifier: String,
    table: bool,
}

/// The view's FROM item and each it joins, in order.
fn items(s: &ast::Select) -> Vec<Item> {
    let Some(from) = s.from.first() else { return vec![] };
    std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)).map(|r| match r {
        TableFactor::Table { name, alias, args: None, .. } => {
            let last = name.0.last().and_then(|p| p.as_ident()).map(text::ident).unwrap_or_default();
            Item {
                name: text::object(name),
                written: name.to_string(),
                refer: alias.as_ref().map_or_else(|| name.to_string(), |a| a.name.to_string()),
                qualifier: alias.as_ref().map_or(last, |a| text::ident(&a.name)),
                table: true,
            }
        }
        other => {
            let alias = match other {
                TableFactor::Derived { alias, .. } | TableFactor::Table { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::UNNEST { alias, .. } => alias.as_ref(),
                _ => None,
            };
            let refer = alias.map_or_else(|| other.to_string(), |a| a.name.to_string());
            Item { name: String::new(), written: refer.clone(), refer, qualifier: alias.map(|a| text::ident(&a.name)).unwrap_or_default(), table: false }
        }
    }).collect()
}

/// Which FROM item the measure's rows are: the one whose columns its aggregates read (the first, for `count(*)` alone).
fn table_of(measure: &str, parts: &[Part], items: &[Item], columns: &HashMap<String, Vec<String>>) -> Result<usize> {
    let mut found: Vec<usize> = vec![];
    for read in parts.iter().flat_map(|p| &p.reads) {
        let at = match read {
            Expr::CompoundIdentifier(p) if p.len() > 1 => {
                let q = p[..p.len() - 1].iter().map(text::ident).collect::<Vec<_>>().join(".");
                items.iter().position(|i| i.qualifier == q || (i.table && i.name == q))
            }
            Expr::Identifier(_) if items.len() == 1 => Some(0),
            Expr::Identifier(c) => {
                let c = text::ident(c);
                let holding: Vec<usize> = (0..items.len()).filter(|&n| columns.get(&items[n].name).is_some_and(|cols| cols.iter().any(|x| x.eq_ignore_ascii_case(&c)))).collect();
                match holding[..] {
                    [one] => Some(one),
                    _ => return Err(coded("0A000", format!("pondra.rows_behind: measure {measure} reads {c}: write it with its table's name in the view (o.{c}), so the rows behind it are one table's"))),
                }
            }
            _ => None,
        };
        if let Some(at) = at.filter(|at| !found.contains(at)) {
            found.push(at);
        }
    }
    match found[..] {
        [] if !items.is_empty() => Ok(0),
        [one] => Ok(one),
        [] => Err(coded("0A000", format!("pondra.rows_behind: measure {measure} reads no table"))),
        _ => {
            let names = found.iter().map(|&n| items[n].written.as_str()).collect::<Vec<_>>().join(" and ");
            Err(coded("0A000", format!("pondra.rows_behind: measure {measure} reads the rows of {names}: rows behind are given for a measure of one table's rows")))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(sql: &str) -> Definition {
        let stored = sql.replace(" AS MEASURE ", " AS \"pondra_measure:").replace("@", "\"");
        Definition::parse(&stored).expect("parses").expect("has measures")
    }

    fn tables() -> HashMap<String, Vec<String>> {
        HashMap::from([
            ("orders".to_string(), vec!["id".into(), "customer_id".into(), "amount".into(), "status".into(), "day".into()]),
            ("customers".to_string(), vec!["id".into(), "region".into()]),
        ])
    }

    fn ask(measure: &str, cell: &[(&str, Option<&str>)]) -> Behind {
        Behind { view: "sales".into(), measure: measure.into(), cell: cell.iter().map(|(k, v)| (k.to_string(), v.map(str::to_string))).collect(), ..Behind::default() }
    }

    /// The measure's rows: the view's FROM and WHERE, its columns and the measure's, its table, `_row_id` and `_version`;
    /// the cell and the condition on the view's columns.
    #[test]
    fn the_rows_behind_a_cell() {
        let d = view("SELECT c.region, o.day, sum(o.amount) AS MEASURE revenue@ FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.status <> 'void'");
        let mut a = ask("revenue", &[("region", Some("'north'")), ("day", None)]);
        a.filter = Some("day > DATE '2026-11-01'".into());
        a.limit = Some(5);
        assert_eq!(sql(&d, &a, &tables()).unwrap(),
            "SELECT * FROM (SELECT 'revenue' AS _measure, c.region AS region, o.day AS day, o.amount AS amount, 'orders' AS _table, o._row_id AS _row_id, \
             o._version AS _version FROM orders o JOIN customers c ON o.customer_id = c.id WHERE (o.status <> 'void')) AS behind \
             WHERE region = 'north' AND day IS NULL AND (day > DATE '2026-11-01') LIMIT 5");
    }

    /// A measure at a changed context gives the rows of the cell its context makes (S3-8): the day before's for a SET of
    /// the day, every region's for ALL region beside the cell's own; a balance (`over_time = 'last'`) the rows at the
    /// cell's last day. In SQL the query's WHERE is the cell. CURRENT of a dimension the cell doesn't name is refused.
    #[tokio::test]
    async fn the_rows_behind_a_measure_at_another_context() {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE orders AS SELECT * FROM (VALUES (DATE '2026-01-05', 'north', 10.0, 1, 1), (DATE '2026-01-05', 'north', 20.0, 2, 1), \
            (DATE '2026-01-05', 'south', 5.0, 3, 1), (DATE '2026-01-06', 'north', 30.0, 4, 2), (DATE '2026-01-06', 'south', 40.0, 5, 2), \
            (DATE '2026-01-07', 'north', 7.0, 6, 3)) AS t(day, region, amount, _row_id, _version)").await.unwrap().collect().await.unwrap();
        let mut d = view("SELECT day, region, sum(amount) AS MEASURE revenue@, pondra_at(revenue, pondra_set(day, pondra_current(day) - INTERVAL '1 day')) AS MEASURE prev@, \
            revenue / pondra_at(revenue, pondra_all(region)) AS MEASURE share@, sum(amount) AS MEASURE balance@ FROM orders");
        d.time = Some("day".into());
        d.over_time = [("balance".to_string(), "last".to_string())].into();
        let tables = HashMap::from([("orders".to_string(), vec!["day".into(), "region".into(), "amount".into()])]);
        let rows = |sql: String| {
            let ctx = &ctx;
            async move {
                let batches = ctx.sql(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
                let mut out: Vec<(String, i64)> = vec![];
                for b in &batches {
                    let m = datafusion::arrow::compute::cast(b.column_by_name("_measure").unwrap(), &datafusion::arrow::datatypes::DataType::Utf8).unwrap();
                    let r = datafusion::arrow::compute::cast(b.column_by_name("_row_id").unwrap(), &datafusion::arrow::datatypes::DataType::Int64).unwrap();
                    let (m, r) = (m.as_any().downcast_ref::<datafusion::arrow::array::StringArray>().unwrap(), r.as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap());
                    out.extend((0..b.num_rows()).map(|i| (m.value(i).to_string(), r.value(i))));
                }
                out.sort();
                out
            }
        };
        let cell = |m: &str, c: &[(&str, &str)]| Behind { view: "sales".into(), measure: m.into(), cell: c.iter().map(|(k, v)| (k.to_string(), Some(v.to_string()))).collect(), ..Behind::default() };
        // the day before's rows: north's on the 5th
        let prev = sql(&d, &cell("prev", &[("day", "DATE '2026-01-06'"), ("region", "'north'")]), &tables).unwrap();
        assert_eq!(rows(prev.clone()).await, vec![("revenue AT (SET day = CURRENT day - INTERVAL '1 day')".to_string(), 1), ("revenue AT (SET day = CURRENT day - INTERVAL '1 day')".to_string(), 2)], "{prev}");
        // a share: the cell's rows, and every region's beside them
        let share = sql(&d, &cell("share", &[("region", "'north'")]), &tables).unwrap();
        let got = rows(share.clone()).await;
        assert_eq!(got.iter().filter(|(m, _)| m == "revenue").map(|(_, r)| *r).collect::<Vec<_>>(), vec![1, 2, 4, 6], "{share}");
        assert_eq!(got.iter().filter(|(m, _)| m == "revenue AT (ALL region)").count(), 6, "{share}");
        // a balance: the rows at north's last day, the 7th
        let balance = sql(&d, &cell("balance", &[("region", "'north'")]), &tables).unwrap();
        assert_eq!(rows(balance.clone()).await, vec![("balance".to_string(), 6)], "{balance}");
        // no day in the cell: which day is the day before isn't known
        let refused = sql(&d, &cell("prev", &[("region", "'north'")]), &tables).unwrap_err().to_string();
        assert!(refused.contains("CURRENT day is the cell's day"), "{refused}");
        // a plain measure's cell still applies to every row at once, as before
        assert!(sql(&d, &cell("revenue", &[("region", "'north'")]), &tables).unwrap().ends_with("AS behind WHERE region = 'north'"));
        // in SQL, the query's WHERE is the cell (its columns named through the call's alias too)
        let mut stmts = crate::parsed::read("SELECT * FROM pondra.rows_behind(sales.prev) AS b WHERE b.day = DATE '2026-01-06' AND region = 'north'").unwrap();
        let d = std::sync::Arc::new(d);
        let views = |n: &str| (n == "sales").then(|| d.clone());
        crate::measures::calls_in(&mut stmts, &views, &tables).unwrap();
        let said = stmts[0].to_string();
        assert_eq!(rows(said.clone()).await.iter().map(|(_, r)| *r).collect::<Vec<_>>(), vec![1, 2], "{said}");
    }

    /// A ratio gives the rows behind each measure it names: a set of rows for each FILTER, the measures reading the same
    /// rows named together.
    #[test]
    fn a_ratio_and_a_filter() {
        let d = view("SELECT region, sum(amount) AS MEASURE revenue@, sum(amount) FILTER (WHERE status = 'paid') AS MEASURE paid@, paid / revenue AS MEASURE share@ FROM orders");
        let tables = HashMap::from([("orders".to_string(), vec!["region".into(), "amount".into(), "status".into()])]);
        let paid = sql(&d, &ask("paid", &[]), &tables).unwrap();
        assert!(paid.starts_with("SELECT * FROM (SELECT 'paid' AS _measure, region AS region, amount AS amount, status AS status, 'orders' AS _table, orders._row_id AS _row_id") && paid.ends_with("FROM orders WHERE (status = 'paid')) AS behind"), "{paid}");
        let share = sql(&d, &ask("share", &[]), &tables).unwrap();
        assert!(share.starts_with("SELECT * FROM (SELECT 'paid' AS _measure,") && share.contains("WHERE (status = 'paid') UNION ALL SELECT 'revenue' AS _measure,") && share.ends_with("FROM orders) AS behind"), "{share}");
        let d = view("SELECT region, sum(amount) AS MEASURE revenue@, count(*) AS MEASURE n@, revenue / n AS MEASURE per_order@ FROM orders");
        let per_order = sql(&d, &ask("per_order", &[]), &tables).unwrap();
        assert!(per_order.starts_with("SELECT * FROM (SELECT 'revenue, n' AS _measure,") && !per_order.contains("UNION ALL"), "{per_order}");
        let d = view("SELECT region, sum(amount) FILTER (WHERE status = 'paid') AS MEASURE paid@, count(*) FILTER (WHERE status = 'void') AS MEASURE void@, void / paid AS MEASURE odd@ FROM orders");
        let odd = sql(&d, &ask("odd", &[]), &tables).unwrap();
        assert!(odd.contains("SELECT 'void' AS _measure") && odd.contains(" UNION ALL SELECT 'paid' AS _measure") && odd.contains("WHERE (status = 'void')"), "{odd}");
    }

    /// A query that selects, filters, joins and groups gives the rows behind its cells as a view would; with no column
    /// named, the rows behind each of its aggregates.
    #[test]
    fn a_query_taken_apart() {
        let q = "SELECT c.region, sum(o.amount) AS revenue, count(*) AS n FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.status <> 'void' GROUP BY 1";
        let d = definition_of(q).unwrap();
        assert_eq!((d.dimensions.len(), d.measures.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>()), (1, vec!["revenue", "n"]));
        let a = Behind { query: Some(q.into()), cell: vec![("region".into(), Some("'north'".into()))], ..Behind::default() };
        let all = sql(&d, &a, &tables()).unwrap();
        assert!(all.starts_with("SELECT * FROM (SELECT 'revenue, n' AS _measure, c.region AS region, o.amount AS amount, 'orders' AS _table, o._row_id") && all.ends_with("AS behind WHERE region = 'north'"), "{all}");
        let one = sql(&d, &Behind { measure: "n".into(), ..a }, &tables()).unwrap();
        assert!(one.starts_with("SELECT * FROM (SELECT 'n' AS _measure, c.region AS region, 'orders' AS _table, o._row_id"), "{one}");
        let by_name = definition_of("SELECT region AS r, sum(amount) AS revenue FROM orders GROUP BY r").unwrap();
        assert_eq!(by_name.dimensions[0].0, "r");
        assert!(definition_of("SELECT region, sum(amount) FROM orders GROUP BY ALL").is_ok());
    }

    /// Anything but select, filter, join and group is refused by name, saying what the query holds.
    #[test]
    fn a_query_that_is_more_is_refused() {
        let refused = |q: &str| definition_of(q).unwrap_err().to_string();
        for (q, holds) in [
            ("WITH t AS (SELECT 1) SELECT sum(amount) FROM orders", "a WITH"),
            ("SELECT region, sum(amount) FROM orders GROUP BY 1 UNION ALL SELECT region, sum(amount) FROM orders GROUP BY 1", "no SELECT of its own"),
            ("SELECT DISTINCT region, sum(amount) FROM orders GROUP BY 1", "a DISTINCT"),
            ("SELECT region, sum(amount) OVER () FROM orders", "a window function"),
            ("SELECT region, sum(amount) FROM orders WHERE id IN (SELECT id FROM customers) GROUP BY 1", "a subquery"),
            ("SELECT region, sum(amount) FROM orders, customers GROUP BY 1", "a FROM list"),
            ("SELECT region, sum(amount) FROM (SELECT * FROM orders) o GROUP BY 1", "which is not a table"),
            ("SELECT region, sum(amount) FROM orders GROUP BY region, status", "GROUP BY status, which is not one of the columns it shows"),
            ("SELECT region, sum(amount) FROM orders GROUP BY ROLLUP (region)", "ROLLUP, CUBE or GROUPING SETS"),
            ("SELECT region, amount FROM orders", "no aggregate"),
            ("SELECT *, sum(amount) FROM orders", "a *"),
            ("SELECT region, sum(amount) FROM orders o RIGHT JOIN customers c ON o.customer_id = c.id GROUP BY 1", "a join other than"),
        ] {
            let err = refused(q);
            assert!(err.contains(holds) && err.contains("selects, filters, joins and groups"), "{q}: {err}");
        }
    }

    /// SQL's call names a view's measure (`sales.revenue`), each of a view's measures (`sales.*`), or a WITH query's column in
    /// scope (`q.revenue`); a WITH query over the view is the view's measure with its WHERE. The call becomes its rows, and
    /// the query's own WHERE is the cell it reads (taken into the call, S3-8).
    #[test]
    fn the_name_a_call_gives() {
        let d = std::sync::Arc::new(view("SELECT c.region, o.day, sum(o.amount) AS MEASURE revenue@, count(*) AS MEASURE n@ FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.status <> 'void'"));
        let found = d.clone();
        let views = move |n: &str| (n == "sales" || n == "crm.sales").then(|| found.clone());
        let run = |sql: &str| -> Result<String> {
            let mut stmts = crate::parsed::read(sql)?;
            crate::measures::calls_in(&mut stmts, &views, &tables())?;
            Ok(stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; "))
        };
        let one = run("SELECT * FROM pondra.rows_behind(sales.revenue) WHERE region = 'north' LIMIT 5").unwrap();
        assert!(one.starts_with("SELECT * FROM (SELECT * FROM (SELECT 'revenue' AS _measure, c.region AS region") && one.ends_with(") AS behind WHERE (region = 'north')) AS rows_behind LIMIT 5"), "{one}");
        let quoted = run("SELECT * FROM pondra.rows_behind('crm.sales.revenue')").unwrap();
        assert!(quoted.contains("SELECT 'revenue' AS _measure"), "{quoted}");
        let each = run("SELECT * FROM pondra.rows_behind(sales.*)").unwrap();
        assert!(each.contains("SELECT 'revenue, n' AS _measure"), "{each}");
        assert_eq!(run("SELECT * FROM pondra.rows_behind(sales)").unwrap(), each, "one name alone is the whole view");
        assert_eq!(run("SELECT * FROM pondra.rows_behind(crm.sales.*)").unwrap(), each);
        let q = run("WITH q AS (SELECT c.region, sum(o.amount) AS revenue FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY 1) \
                     SELECT * FROM pondra.rows_behind(q.revenue) WHERE region = 'north'").unwrap();
        assert!(q.contains("SELECT 'revenue' AS _measure, c.region AS region, o.amount AS amount, 'orders' AS _table") && q.ends_with("AS behind WHERE (region = 'north')) AS rows_behind"), "{q}");
        let over = run("WITH q AS (SELECT region, MEASURE(revenue) AS r FROM sales WHERE day > DATE '2026-11-01' GROUP BY region) SELECT * FROM pondra.rows_behind(q.r)").unwrap();
        assert!(over.contains("SELECT 'revenue' AS _measure") && over.contains("AS behind WHERE (day > DATE '2026-11-01')"), "{over}");
        let refused = |sql: &str| run(sql).unwrap_err().to_string();
        assert!(refused("SELECT * FROM pondra.rows_behind(nope.revenue)").contains("no view with measures or WITH query named nope that"));
        // the last part is the measure: crm.sales is the measure sales of a view crm, never read two ways
        let whole = refused("SELECT * FROM pondra.rows_behind(crm.sales)");
        assert!(whole.contains("named crm that") && whole.contains("crm.sales is a view with measures: pondra.rows_behind(crm.sales.*) gives"), "{whole}");
        assert!(refused("SELECT * FROM (WITH q AS (SELECT region, sum(amount) AS r FROM orders GROUP BY 1) SELECT 1) t, pondra.rows_behind(q.r)").contains("no view with measures or WITH query named q that"), "a WITH query is in scope in its own query only");
        assert!(refused("WITH q AS (SELECT region, MEASURE(revenue) AS r FROM sales GROUP BY region) SELECT * FROM pondra.rows_behind(q.x)").contains("shows no column x holding a measure"));
        assert!(refused("SELECT * FROM pondra.rows_behind(sales.revenue, cell => {'region': 'north'})").contains("no argument cell"));
    }

    /// Refused by name: no such measure or column, two tables' rows, a FROM item that is no table, a bad condition.
    #[test]
    fn refused_by_name() {
        let d = view("SELECT c.region, sum(o.amount * c.id) AS MEASURE odd@, count(*) AS MEASURE n@, sum(o.amount) AS MEASURE revenue@ FROM orders o JOIN customers c ON o.customer_id = c.id");
        let err = |a: Behind| sql(&d, &a, &tables()).unwrap_err().to_string();
        assert!(err(ask("nope", &[])).contains("sales has no measure nope (its measures: odd, n, revenue)"));
        assert!(err(ask("revenue", &[("nope", Some("1"))])).contains("has no column nope to group by (its columns: region)"));
        assert!(err(ask("odd", &[])).contains("reads the rows of orders and customers"));
        assert!(err(Behind { filter: Some("region = 'x' UNION SELECT 1".into()), ..ask("revenue", &[]) }).contains("the condition is one condition"));
        assert!(err(Behind { limit: Some(0), ..ask("revenue", &[]) }).contains("limit is 1 or more"));
        let without = HashMap::from([("customers".to_string(), vec!["id".into(), "region".into()])]);
        assert!(sql(&d, &ask("n", &[]), &without).unwrap_err().to_string().contains("reads orders, which is not a table of this lake"));
    }
}
