//! Rollups (S2-1, the semantic plan's phase 2): a query that aggregates one table, or one join of tables, reads a view kept
//! in each commit that writes the table instead, when the view holds every group and filter the query needs and fewer than
//! half the table's rows. The host says which views are plain enough (`Host::rollups`: an inline GROUP BY view of the table,
//! alone or joined to tables it follows, whose rows are the table's aggregated at the version a statement reads), and this
//! pass reads the query's tree against each one's query as written. The rewrite is a tree's: the query's own parts are moved, never printed and read again. Its
//! answer is the query's: the same rows, column names (`DataFusion`'s, each unnamed aggregate given its own as an alias)
//! and types (a decimal sum cast back to the view's sum's type, a count that is 0 over no rows). A sum or an average of
//! floating point numbers is never rolled up: added in another order, its last bits could differ. An average of integers
//! is the view's sums added exactly (as DECIMAL(38, 0): no total of them overflows) over its count, where avg's own sums
//! in floats (`fvar`): the two agree while a sum stays under 2^53. A distinct count (`approx_distinct`) is the view's sketches of its column unioned (`hll_combine`), and a
//! percentile (`approx_percentile_cont`, `approx_median`) its sketches of the values merged (`approx_percentile_combine`): exactly the
//! table's own. A view that finishes its answers as it reads them (an average, a distinct count) is read by the partial
//! query its table keeps, from its parts (`Rollup::parts`): an average there is its own state (`pondra_mean_parts`)
//! combined, a whole number's or a decimal's, as the query's own answer. `SET rollups = off` turns it off for a session; EXPLAIN shows the
//! view's scan.

use crate::front::{Facts, Front, Rolled, Rollup, TreePass};
use crate::settings::{session, Kind, Setting, Topic, Unset};
use crate::text;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, CastKind, DataType, ExactNumberInfo, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident,
    JoinConstraint, JoinOperator, ObjectName, OrderByKind, Query, SelectItem, SetExpr, Statement, TableFactor, Value,
};
use futures::future::BoxFuture;
use std::collections::{BTreeSet, HashMap};

/// `SET rollups = off`: a session's queries read their tables, never a view in their place (on by default).
pub const SETTINGS: &[Setting] = &[session("rollups", Kind::Bool, Unset::Is("on"))
    .on(Topic::Session, r#"whether a query that aggregates a table may read a grouped view of it that answers it, in the table's place (`on` or `off`)"#)];

/// The pass, after the expander's (a view's or a measure's GROUP BY over a table is read too) and Postgres's casts.
pub fn tree_pass() -> TreePass { TreePass { name: "rollups.read", order: 80, looks: &[], run } }

fn run<'a>(_: &'a (dyn Front + 'static), stmts: &'a mut [Statement], facts: &'a Facts<'_>) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut changed = false;
        if facts.rollups.is_empty() {
            return Ok(changed);
        }
        for st in stmts.iter_mut() {
            let q = match st {
                Statement::Query(q) => q,
                Statement::Explain { statement, .. } => match statement.as_mut() {
                    Statement::Query(q) => q,
                    _ => continue,
                },
                _ => continue,
            };
            if let Some(rolled) = rolled(q, facts) {
                **q = rolled;
                changed = true;
            }
        }
        Ok(changed)
    })
}

/// The aggregates a rollup answers, by name.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Agg {
    Sum,
    Count,
    Avg,
    Min,
    Max,
    /// A distinct count, `approx_distinct(x)`: from a view's sketches of the column (`Sketch`), unioned.
    ApproxDistinct,
    /// A distinct count's sketch, `hll_accumulate(x)`: what a view keeps for one, merged by `hll_combine`.
    Sketch,
    /// A percentile, `approx_percentile_cont(x, p)`: from a view's sketches of the column's values (`Values`), merged.
    Percentile,
    /// `approx_median(x)`, the percentile at 0.5.
    Median,
    /// A percentile's sketch, `approx_percentile_accumulate(x)`: what a view keeps for one, merged by `approx_percentile_combine`.
    Values,
    /// An average's own state, `pondra_mean_parts(x)` (`fvar`): what a view that finishes its averages keeps for one, merged
    /// by itself. Read for an average; a query that asks for the state itself reads the table.
    MeanParts,
}

impl Agg {
    fn of(f: &Function) -> Option<Agg> {
        let [part] = &f.name.0[..] else { return None };
        Some(match part.as_ident()?.value.to_ascii_lowercase().as_str() {
            "sum" => Agg::Sum,
            "count" => Agg::Count,
            "avg" => Agg::Avg,
            "min" => Agg::Min,
            "max" => Agg::Max,
            "approx_distinct" => Agg::ApproxDistinct,
            "hll_accumulate" => Agg::Sketch,
            "approx_percentile_cont" => Agg::Percentile,
            "approx_median" => Agg::Median,
            "approx_percentile_accumulate" => Agg::Values,
            crate::fvar::MEAN_PARTS => Agg::MeanParts,
            _ => return None,
        })
    }

    fn word(self) -> &'static str {
        match self {
            Agg::Sum => "sum",
            Agg::Count => "count",
            Agg::Avg => "avg",
            Agg::Min => "min",
            Agg::Max => "max",
            Agg::ApproxDistinct => "approx_distinct",
            Agg::Sketch => "hll_accumulate",
            Agg::Percentile => "approx_percentile_cont",
            Agg::Median => "approx_median",
            Agg::Values => "approx_percentile_accumulate",
            Agg::MeanParts => crate::fvar::MEAN_PARTS,
        }
    }

    /// Whether a view's column combined as `merge` (`TableMeta::merge`) keeps this aggregate: a sum or a count by a sum
    /// (`count(x)` is kept so), a count also by a count (`count(*)`, kept so to tell a group its rows emptied), a min by
    /// a min, a max by a max, a sketch by hll_combine or approx_percentile_combine, an average's state by itself (an average, a
    /// distinct count and a percentile are read from those).
    fn kept_by(self, merge: &str) -> bool {
        match self {
            Agg::Sum => merge == "sum",
            Agg::Count => merge == "sum" || merge == "count",
            Agg::Avg | Agg::ApproxDistinct | Agg::Percentile | Agg::Median => false,
            Agg::Min => merge == "min",
            Agg::Max => merge == "max",
            Agg::Sketch => merge == "hll_combine",
            Agg::Values => merge == "approx_percentile_combine",
            Agg::MeanParts => merge == crate::fvar::MEAN_PARTS,
        }
    }
}

/// A call of one of the aggregates over one plain column (`None`: `count(*)`): no DISTINCT, FILTER, ORDER BY, window or
/// other argument (C4) but a percentile's own (`finish::percentile`). None for any other call.
fn call<C>(f: &Function, column: impl Fn(&Expr) -> Option<C>) -> Option<(Agg, Option<C>)> {
    let agg = Agg::of(f)?;
    let values = matches!(agg, Agg::Percentile | Agg::Median).then(|| crate::finish::percentile(f));
    let f = match &values {
        Some(of) => &of.as_ref()?.0,
        None => f,
    };
    let FunctionArguments::List(list) = &f.args else { return None };
    let plain = list.duplicate_treatment.is_none() && list.clauses.is_empty() && f.filter.is_none() && f.null_treatment.is_none() && f.over.is_none() && f.within_group.is_empty() && matches!(f.parameters, FunctionArguments::None) && !f.uses_odbc_syntax;
    match (plain, &list.args[..]) {
        (true, [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]) if agg == Agg::Count => Some((agg, None)),
        (true, [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))]) => Some((agg, Some(column(e)?))),
        _ => None,
    }
}

/// The names a relation's columns may be qualified by: its alias, else each last run of its name's parts (`orders`,
/// `public.orders`).
fn qualifiers(name: &ObjectName, alias: Option<&ast::TableAlias>) -> Vec<Vec<String>> {
    if let Some(a) = alias {
        return vec![vec![text::ident(&a.name)]];
    }
    let parts: Vec<String> = text::object(name).split('.').map(str::to_string).collect();
    (0..parts.len()).map(|i| parts[i..].to_vec()).collect()
}

/// A plain table, read as it is now (no version, sample, arguments or column aliases): its name and its alias.
fn plain_table(f: &TableFactor) -> Option<(&ObjectName, Option<&ast::TableAlias>)> {
    match f {
        TableFactor::Table { name, alias, args: None, with_hints, version: None, with_ordinality: false, partitions, json_path: None, sample: None, index_hints, .. }
            if with_hints.is_empty() && partitions.is_empty() && index_hints.is_empty() && alias.as_ref().is_none_or(|a| a.columns.is_empty()) =>
        {
            Some((name, alias.as_ref()))
        }
        _ => None,
    }
}

/// How a relation of a FROM joins the ones before it: the first, an INNER join (JOIN, INNER JOIN), or a LEFT join (LEFT,
/// LEFT OUTER). Not `settings::Kind`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum JoinKind {
    First,
    Inner,
    Left,
}

/// A relation of a FROM: its table (its name inside the lake), the names its columns may be qualified by, how it joins,
/// its ON terms (`Relations::on_terms`) and the columns it has.
#[derive(Clone, Debug)]
struct Relation {
    table: String,
    quals: Vec<Vec<String>>,
    kind: JoinKind,
    on: Vec<Expr>,
    cols: BTreeSet<String>,
}

impl Relation {
    /// A plain table of a FROM as a relation of `kind`, with the columns its types name (`types`, by table).
    fn of(f: &TableFactor, lake: &str, types: &HashMap<String, HashMap<String, String>>, kind: JoinKind) -> Option<Relation> {
        let (name, alias) = plain_table(f)?;
        let table = text::local_in(lake, &text::object(name))?;
        let cols = types.get(&table)?.keys().cloned().collect();
        Some(Relation { quals: qualifiers(name, alias), table, kind, on: vec![], cols })
    }
}

/// The relations of a SELECT's one FROM, in place order (their place is their index).
#[derive(Clone, Debug)]
struct Relations(Vec<Relation>);

impl Relations {
    /// The relations of a FROM of plain tables joined in order, each by a JOIN or an INNER JOIN, or a LEFT or LEFT OUTER
    /// JOIN, with an ON; None for any other (a comma join, a GLOBAL join, RIGHT, FULL, CROSS, USING, NATURAL), and for a
    /// table with no name in the lake or no types (`types`).
    fn of(s: &ast::Select, lake: &str, types: &HashMap<String, HashMap<String, String>>) -> Option<Relations> {
        let [from] = &s.from[..] else { return None };
        let mut rels = Relations(vec![Relation::of(&from.relation, lake, types, JoinKind::First)?]);
        for j in &from.joins {
            let (kind, constraint) = match &j.join_operator {
                JoinOperator::Join(c) | JoinOperator::Inner(c) if !j.global => (JoinKind::Inner, c),
                JoinOperator::Left(c) | JoinOperator::LeftOuter(c) if !j.global => (JoinKind::Left, c),
                _ => return None,
            };
            let JoinConstraint::On(e) = constraint else { return None };
            rels.0.push(Relation::of(&j.relation, lake, types, kind)?);
            let k = rels.0.len() - 1;
            let on = rels.on_terms(e, k)?;
            rels.0[k].on = on;
        }
        Some(rels)
    }

    /// The column an expression reads, as (its relation's place, its name), among the relations up to place `upto`: `q.c`
    /// where exactly one of them has the qualifier `q` and the column `c`, or a bare `c` where exactly one has `c`.
    fn column(&self, e: &Expr, upto: usize) -> Option<(usize, String)> {
        let (hits, c): (Vec<usize>, String) = match e {
            Expr::Identifier(i) => {
                let c = text::ident(i);
                (self.0.iter().enumerate().take(upto + 1).filter(|(_, r)| r.cols.contains(&c)).map(|(p, _)| p).collect(), c)
            }
            Expr::CompoundIdentifier(parts) => {
                let (last, head) = parts.split_last()?;
                let head: Vec<String> = head.iter().map(text::ident).collect();
                let c = text::ident(last);
                (self.0.iter().enumerate().take(upto + 1).filter(|(_, r)| r.quals.contains(&head) && r.cols.contains(&c)).map(|(p, _)| p).collect(), c)
            }
            _ => return None,
        };
        match hits[..] {
            [p] => Some((p, c)),
            _ => None,
        }
    }

    /// The ON terms of relation `upto`, as a rollup compares them: each AND term normalized with the columns of the
    /// relations up to it, an `a = b` of two columns with the smaller name first, and the terms sorted.
    fn on_terms(&self, e: &Expr, upto: usize) -> Option<Vec<Expr>> {
        let mut ts = Vec::new();
        terms(e, &mut ts);
        let mut out = Vec::new();
        for t in &ts {
            let mut n = normalized(t, &|x: &Expr| self.column(x, upto))?;
            if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = &mut n {
                let flip = matches!((&**left, &**right), (Expr::Identifier(a), Expr::Identifier(b)) if a.value > b.value);
                if flip {
                    std::mem::swap(left, right);
                }
            }
            out.push(n);
        }
        out.sort();
        Some(out)
    }

    /// Whether two FROMs join the same tables, in the same order, each by the same kind and the same ON terms.
    fn same_join(&self, other: &Relations) -> bool {
        self.0.len() == other.0.len() && self.0.iter().zip(&other.0).all(|(a, b)| a.table == b.table && a.kind == b.kind && a.on == b.on)
    }

    /// DataFusion's name for an unnamed aggregate of the column `of` (`sum(o.amount)`, `count(*)`), by the qualifier of the
    /// column's relation: what the query's column is called, given to its rewrite as an alias.
    fn df_name(&self, agg: Agg, of: Option<&(usize, String)>) -> String {
        match of {
            Some((p, c)) => format!("{}({}.{c})", agg.word(), self.0[*p].quals[0].join(".")),
            None => format!("{}(*)", agg.word()),
        }
    }
}

/// A SELECT with one FROM of plain tables and nothing that reads its rows otherwise than its GROUP BY does.
fn plain_select(q: &Query) -> Option<&ast::Select> {
    let plain_query = q.with.is_none() && q.locks.is_empty() && q.for_clause.is_none() && q.settings.is_none() && q.format_clause.is_none() && q.pipe_operators.is_empty();
    let SetExpr::Select(s) = q.body.as_ref() else { return None };
    let plain = plain_query
        && s.from.len() == 1
        && s.top.is_none()
        && s.into.is_none()
        && s.exclude.is_none()
        && s.lateral_views.is_empty()
        && s.prewhere.is_none()
        && s.connect_by.is_empty()
        && s.cluster_by.is_empty()
        && s.distribute_by.is_empty()
        && s.sort_by.is_empty()
        && s.named_window.is_empty()
        && s.qualify.is_none()
        && s.value_table_mode.is_none()
        && s.optimizer_hints.is_empty()
        && s.select_modifiers.is_none()
        && !matches!(s.distinct, Some(ast::Distinct::On(_)));
    plain.then_some(s.as_ref())
}

/// The plain columns a GROUP BY names (none for no GROUP BY), each term as `column` reads it (a position through
/// `positioned`), or None for any other grouping (ROLLUP, ALL, an expression).
fn grouped<C>(g: &GroupByExpr, column: impl Fn(&Expr) -> Option<C>) -> Option<Vec<C>> {
    match g {
        GroupByExpr::Expressions(exprs, modifiers) if modifiers.is_empty() => exprs.iter().map(column).collect(),
        _ => None,
    }
}

/// A GROUP BY term as the SELECT item it stands for: a position (`GROUP BY 1`, as BI tools write it and a split view's
/// partial query is kept) is its item's expression, any other term itself. None for a position no item of one holds.
fn positioned(s: &ast::Select, e: &Expr) -> Option<Expr> {
    let Expr::Value(v) = e else { return Some(e.clone()) };
    let Value::Number(n, _) = &v.value else { return None };
    match s.projection.get(n.parse::<usize>().ok()?.checked_sub(1)?)? {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e.clone()),
        _ => None,
    }
}

/// A view's query as a rollup reads it: its groups and its aggregates, each by the column of the view that answers it,
/// and its WHERE (with its columns by their names in the table).
struct Kept<'r> {
    rollup: &'r Rollup,
    /// The view's FROM: the same join as the query's must be this one's (`Relations::same_join`).
    rels: Relations,
    /// A table column the view groups by (its relation's place and name) -> the view's column.
    groups: HashMap<(usize, String), String>,
    /// An aggregate of a table column (None: `count(*)`) -> the view's column and its type.
    aggs: HashMap<(Agg, Option<(usize, String)>), (String, String)>,
    filter: Option<Expr>,
}

/// A view's query read as a rollup of `table` (its name inside the lake), or None where it isn't one: a SELECT of `table`
/// and the tables it joins (as `r.joins` names them, each by a join `Relations::of` reads), no HAVING or DISTINCT; grouped by
/// plain columns it names each of; each aggregate kept by a column that combines as it does (a sum and a count by a sum, a
/// min by a min, a max by a max), and each group a column whose type is the table's now.
fn kept<'r>(r: &'r Rollup, table: &str, lake: &str, types: &HashMap<String, HashMap<String, String>>) -> Option<Kept<'r>> {
    let stmts = crate::parsed::pondra(&r.sql).ok()?;
    let [Statement::Query(q)] = &stmts[..] else { return None };
    let s = plain_select(q)?;
    let rels = Relations::of(s, lake, types)?;
    // (the view follows its source and the tables its text joins, and no others: one whose text joins what it doesn't follow is none)
    let joined: BTreeSet<&String> = rels.0[1..].iter().map(|x| &x.table).collect();
    let follows: BTreeSet<&String> = r.joins.iter().collect();
    if rels.0[0].table != table || joined != follows || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() || s.having.is_some() || s.distinct.is_some() {
        return None;
    }
    let last = rels.0.len() - 1;
    let col = |e: &Expr| rels.column(e, last);
    let now = |c: &(usize, String)| types.get(&rels.0[c.0].table)?.get(&c.1).map(String::as_str);
    let by = grouped(&s.group_by, |e| col(&positioned(s, e)?))?;
    let shown: HashMap<&str, (&str, Option<&str>)> = r.columns.iter().map(|(c, t, m)| (c.as_str(), (t.as_str(), m.as_deref()))).collect();
    let (mut groups, mut aggs) = (HashMap::new(), HashMap::new());
    for item in &s.projection {
        let (e, named) = match item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(text::ident(alias))),
            _ => continue,
        };
        if let Some(c) = col(e) {
            let name = named.unwrap_or_else(|| c.1.clone());
            if by.contains(&c) && shown.get(name.as_str()).is_some_and(|(t, m)| m.is_none() && now(&c) == Some(*t)) {
                groups.insert(c, name);
            }
        } else if let Expr::Function(f) = e {
            let Some((agg, of)) = call(f, col) else { continue };
            let name = named.unwrap_or_else(|| rels.df_name(agg, of.as_ref()));
            match shown.get(name.as_str()) {
                Some((t, Some(m))) if agg.kept_by(m) && alike(agg, t, of.as_ref().and_then(|c| now(c))) => {
                    aggs.insert((agg, of), (name, t.to_string()));
                }
                _ => {}
            }
        }
    }
    // (every group is a column of its rows, or its rows aren't one per group)
    if by.iter().any(|c| !groups.contains_key(c)) {
        return None;
    }
    let filter = match &s.selection {
        Some(w) => Some(normalized(w, &col)?),
        None => None,
    };
    Some(Kept { rollup: r, rels, groups, aggs, filter })
}

/// `e` with each column as its relation's place and name, `"place.name"`: what a view's WHERE, a query's AND term and an
/// ON term are compared as. None where it holds anything but columns, literals and operators (a call, a subquery).
fn normalized(e: &Expr, col: &dyn Fn(&Expr) -> Option<(usize, String)>) -> Option<Expr> {
    let mut e = e.clone();
    let mut ok = true;
    walk(&mut e, &mut |x: &mut Expr| match x {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => match col(x) {
            Some((p, c)) => {
                *x = Expr::Identifier(Ident::with_quote('"', format!("{p}.{c}")));
                Walked::Done
            }
            None => Walked::Refused,
        },
        Expr::Function(_) => Walked::Refused,
        _ => Walked::Go,
    });
    ok &= !refused_in(&e);
    ok.then_some(e)
}

/// What a step of `walk` does with a node: goes into its children, is done with it (its children too), or refuses the
/// whole expression.
enum Walked {
    Go,
    Done,
    Refused,
}

/// A node `walk` refused leaves this mark in its place (`refused_in`), so one walk answers both.
const REFUSED: &str = "pondra rollup refused";

fn refused_in(e: &Expr) -> bool {
    let mut found = false;
    walk(&mut e.clone(), &mut |x: &mut Expr| {
        if matches!(x, Expr::Identifier(i) if i.value == REFUSED && i.quote_style == Some('`')) {
            found = true;
        }
        Walked::Go
    });
    found
}

/// Walks `e` top down through the nodes a rollup may read past (operators, literals, CAST, CASE, IN, BETWEEN, LIKE, IS …),
/// `f` deciding at each one; any other node is refused (a subquery, a window, an array, …).
fn walk(e: &mut Expr, f: &mut dyn FnMut(&mut Expr) -> Walked) {
    match f(e) {
        Walked::Done => return,
        Walked::Refused => {
            *e = Expr::Identifier(Ident::with_quote('`', REFUSED));
            return;
        }
        Walked::Go => {}
    }
    match e {
        Expr::Value(_) | Expr::TypedString(_) => {}
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Function(_) => {}
        Expr::Nested(x) | Expr::UnaryOp { expr: x, .. } | Expr::Cast { expr: x, .. } => walk(x, f),
        Expr::IsNull(x) | Expr::IsNotNull(x) | Expr::IsTrue(x) | Expr::IsNotTrue(x) | Expr::IsFalse(x) | Expr::IsNotFalse(x) | Expr::IsUnknown(x) | Expr::IsNotUnknown(x) => walk(x, f),
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) | Expr::BinaryOp { left: a, right: b, .. } => {
            walk(a, f);
            walk(b, f);
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            walk(expr, f);
            walk(pattern, f);
        }
        Expr::Between { expr, low, high, .. } => {
            walk(expr, f);
            walk(low, f);
            walk(high, f);
        }
        Expr::InList { expr, list, .. } => {
            walk(expr, f);
            list.iter_mut().for_each(|x| walk(x, f));
        }
        Expr::Case { operand, conditions, else_result, .. } => {
            if let Some(o) = operand {
                walk(o, f);
            }
            for w in conditions.iter_mut() {
                walk(&mut w.condition, f);
                walk(&mut w.result, f);
            }
            if let Some(x) = else_result {
                walk(x, f);
            }
        }
        _ => *e = Expr::Identifier(Ident::with_quote('`', REFUSED)),
    }
}

/// The AND terms of a WHERE, through its parentheses.
fn terms(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
            terms(left, out);
            terms(right, out);
        }
        Expr::Nested(x) => terms(x, out),
        _ => out.push(e.clone()),
    }
}

/// The query rewritten to read the fewest-rowed view that answers it, when that view has fewer than half the table's rows;
/// None where no view does (and the query runs as written).
fn rolled(q: &Query, facts: &Facts<'_>) -> Option<Query> {
    let s = plain_select(q)?;
    let [from] = &s.from[..] else { return None };
    let (name, _) = plain_table(&from.relation)?;
    let table = text::local_in(&facts.name, &text::object(name))?;
    let Rolled { rows, views, types } = facts.rollups.get(&table)?;
    let rels = Relations::of(s, &facts.name, types)?;
    // (a request's own rows of a name the query reads, its client's frames or tables, shadow the lake's table: invariant 87)
    if rels.0.iter().any(|r| facts.views.keys().any(|v| text::local_in(&facts.name, v).as_deref() == Some(r.table.as_str()))) {
        return None;
    }
    let last = rels.0.len() - 1;
    let col = |e: &Expr| rels.column(e, last);
    let by = grouped(&s.group_by, |e| col(&positioned(s, e)?))?;
    let mut fits: Vec<(&Kept, Query)> = Vec::new();
    let candidates: Vec<Kept> = views.iter().filter(|r| r.rows.saturating_mul(2) < *rows).filter_map(|r| kept(r, &table, &facts.name, types)).collect();
    for k in candidates.iter().filter(|k| k.rels.same_join(&rels)) {
        if let Some(q) = rewritten(q, s, k, &rels, &by) {
            fits.push((k, q));
        }
    }
    fits.into_iter().min_by_key(|(k, _)| k.rollup.rows).map(|(_, q)| q)
}

/// `q` over view `k` in place of its table, or None where `k` can't answer it. `rels` is `q`'s FROM, which `k`'s has the
/// same join as.
fn rewritten(q: &Query, s: &ast::Select, k: &Kept, rels: &Relations, by: &[(usize, String)]) -> Option<Query> {
    let last = rels.0.len() - 1;
    let col = |e: &Expr| rels.column(e, last);
    if by.iter().any(|c| !k.groups.contains_key(c)) {
        return None;
    }
    // (the view's own WHERE must be one of the query's AND terms, which then goes; every other term reads only its groups)
    let mut kept_terms = Vec::new();
    if let Some(w) = &s.selection {
        terms(w, &mut kept_terms);
    }
    if let Some(f) = &k.filter {
        let at = kept_terms.iter().position(|t| normalized(t, &col).as_ref() == Some(f))?;
        kept_terms.remove(at);
    }
    // (the relation keeps the query's alias, else is called by the table's last name, which every column is then qualified by)
    let (name, alias) = plain_table(&s.from[0].relation)?;
    let qualifier = match alias {
        Some(a) => a.name.clone(),
        None => name.0.last()?.as_ident()?.clone(),
    };
    let at = |c: &str| Expr::CompoundIdentifier(vec![qualifier.clone(), Ident::with_quote('"', c)]);
    let group_at = |e: &Expr| -> Option<Expr> { Some(at(k.groups.get(&col(e)?)?)) };
    let mut where_terms = Vec::new();
    for t in kept_terms {
        let mut t = t.clone();
        let mut refused = false;
        walk(&mut t, &mut |x: &mut Expr| match x {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => match group_at(x) {
                Some(g) => {
                    *x = g;
                    Walked::Done
                }
                None => Walked::Refused,
            },
            Expr::Function(_) => Walked::Refused,
            _ => Walked::Go,
        });
        refused |= refused_in(&t);
        if refused {
            return None;
        }
        where_terms.push(t);
    }
    let aggregated = |x: &mut Expr| -> Walked {
        let Expr::Function(f) = x else { return Walked::Go };
        match call(f, col).and_then(|(agg, of)| rolled_up(f, agg, of, k, &at)) {
            Some(r) => {
                *x = r;
                Walked::Done
            }
            None => Walked::Refused,
        }
    };
    let mut any = false;
    let mut item_walk = |e: &mut Expr, aliases: &[String]| -> bool {
        walk(e, &mut |x: &mut Expr| match x {
            Expr::Identifier(i) if aliases.contains(&text::ident(i)) => Walked::Done, // (ORDER BY an item's own name)
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => match group_at(x) {
                Some(g) => {
                    *x = g;
                    Walked::Done
                }
                None => Walked::Refused,
            },
            Expr::Function(_) => {
                any = true;
                aggregated(x)
            }
            _ => Walked::Go,
        });
        !refused_in(e)
    };
    let mut select = s.clone();
    let mut aliases = Vec::new();
    for item in select.projection.iter_mut() {
        match item {
            SelectItem::ExprWithAlias { expr, alias } => {
                aliases.push(text::ident(alias));
                if !item_walk(expr, &[]) {
                    return None;
                }
            }
            SelectItem::UnnamedExpr(e) => {
                // (an unnamed item keeps the name DataFusion gave it: a column its own, an aggregate `sum(o.amount)`)
                let named = match &*e {
                    Expr::Identifier(_) | Expr::CompoundIdentifier(_) => col(e)?.1,
                    Expr::Function(f) => {
                        let (agg, of) = call(f, col).filter(|(agg, _)| *agg != Agg::Percentile)?; // (one unnamed is named by its number's type too)
                        rels.df_name(agg, of.as_ref())
                    }
                    _ => return None,
                };
                let mut e = e.clone();
                if !item_walk(&mut e, &[]) {
                    return None;
                }
                aliases.push(named.clone());
                *item = SelectItem::ExprWithAlias { expr: e, alias: Ident::with_quote('"', named) };
            }
            _ => return None,
        }
    }
    if let Some(h) = select.having.as_mut() {
        if !item_walk(h, &[]) {
            return None;
        }
    }
    let mut out = q.clone();
    if let Some(o) = out.order_by.as_mut() {
        let OrderByKind::Expressions(exprs) = &mut o.kind else { return None };
        for x in exprs.iter_mut() {
            if x.with_fill.is_some() || !item_walk(&mut x.expr, &aliases) {
                return None;
            }
        }
        if o.interpolate.is_some() {
            return None;
        }
    }
    if !any {
        return None; // (no aggregate: nothing a view's rows answer)
    }
    if let GroupByExpr::Expressions(exprs, _) = &mut select.group_by {
        for e in exprs.iter_mut() {
            *e = group_at(&positioned(s, e)?)?;
        }
    }
    select.selection = where_terms.into_iter().reduce(|a, b| Expr::BinaryOp { left: Box::new(a), op: BinaryOperator::And, right: Box::new(b) });
    let view = match k.rollup.parts {
        true => ObjectName::from(vec![Ident::with_quote('"', format!("{}{}", crate::finish::PARTS, k.rollup.view))]), // (its rows as its table keeps them)
        false => ObjectName::from(k.rollup.view.split('.').map(|p| Ident::with_quote('"', p)).collect::<Vec<_>>()),
    };
    let TableFactor::Table { name: n, alias: a, .. } = &mut select.from[0].relation else { return None };
    *n = view;
    *a = Some(ast::TableAlias { explicit: true, name: qualifier, columns: vec![], at: None });
    select.from[0].joins.clear(); // (every column reads the view now: the join is the view's own)
    out.body = Box::new(SetExpr::Select(Box::new(select)));
    Some(out)
}

/// An aggregate of the query as the view's rows answer it (C3: its type and its value over no rows are the query's), or
/// None where the view keeps none for it.
fn rolled_up(f: &Function, agg: Agg, of: Option<(usize, String)>, k: &Kept, at: &dyn Fn(&str) -> Expr) -> Option<Expr> {
    let kept = |a: Agg| k.aggs.get(&(a, of.clone()));
    let asked = crate::finish::percentile(f);
    let f = asked.as_ref().map_or(f, |(values, _)| values); // (a percentile's call without its WITHIN GROUP)
    let called = |name: &str, args: Vec<Expr>| {
        let mut g = f.clone();
        g.name = ObjectName::from(vec![Ident::new(name)]);
        if let FunctionArguments::List(list) = &mut g.args {
            list.args = args.into_iter().map(|e| FunctionArg::Unnamed(FunctionArgExpr::Expr(e))).collect();
        }
        Expr::Function(g)
    };
    let cast = |e: Expr, data_type: DataType| Expr::Cast { kind: CastKind::Cast, expr: Box::new(e), data_type, array: false, format: None };
    let float = |t: &str| t.starts_with("Float");
    Some(match agg {
        Agg::Sum => {
            let (c, t) = kept(Agg::Sum)?;
            if float(t) {
                return None;
            }
            let sum = called("sum", vec![at(c)]);
            // (a decimal's sum widens again when summed: cast back to the view's sum's type, the query's own)
            match decimal(t) {
                Some((p, s)) => cast(sum, DataType::Decimal(ExactNumberInfo::PrecisionAndScale(p, s))),
                None => sum,
            }
        }
        Agg::Count => {
            let (c, _) = kept(Agg::Count)?;
            let zero = Expr::Value(Value::Number("0".to_string(), false).into());
            called("coalesce", vec![called("sum", vec![at(c)]), zero])
        }
        // (a view that finishes its averages keeps the query's own state: combined, it answers as the query does, type and all)
        Agg::Avg if kept(Agg::MeanParts).is_some() => {
            let (c, _) = kept(Agg::MeanParts)?;
            let avg = Expr::Value(Value::SingleQuotedString("avg".to_string()).into());
            called(crate::fvar::PARTS_ANSWER, vec![called(crate::fvar::MEAN_PARTS, vec![at(c)]), avg])
        }
        Agg::Avg => {
            let ((s, t), (n, _)) = (kept(Agg::Sum)?, kept(Agg::Count)?);
            if float(t) || decimal(t).is_some() {
                return None; // (a decimal's average has a type of its own, and a float's sum may differ in its last bits)
            }
            // (the view's sums added as DECIMAL(38, 0), which no total of them overflows, where a BIGINT's sum past its
            // range is refused and avg answers: then divided as a DOUBLE, avg's own answer while the total stays under 2^53)
            let whole = cast(at(s), DataType::Decimal(ExactNumberInfo::PrecisionAndScale(38, 0)));
            let sum = cast(called("sum", vec![whole]), DataType::Double(ExactNumberInfo::None));
            Expr::BinaryOp { left: Box::new(sum), op: BinaryOperator::Divide, right: Box::new(called("sum", vec![at(n)])) }
        }
        Agg::Min | Agg::Max => {
            let (c, _) = kept(agg)?;
            called(agg.word(), vec![at(c)])
        }
        // (sketches union exactly, in any order: the table's own count and sketch, the empty sketch's 0 over no rows)
        Agg::ApproxDistinct => {
            let (c, _) = kept(Agg::Sketch)?;
            called("hll_estimate", vec![called("hll_combine", vec![at(c)])])
        }
        Agg::Sketch => {
            let (c, _) = kept(Agg::Sketch)?;
            called("hll_combine", vec![at(c)])
        }
        // (a percentile's sketch is a function of the values alone: merged, the table's own, NULL over no rows)
        Agg::Percentile | Agg::Median => {
            let (c, _) = kept(Agg::Values)?;
            let p = Expr::Value(Value::Number(asked.as_ref()?.1.clone(), false).into());
            called("approx_percentile_estimate", vec![called("approx_percentile_combine", vec![at(c)]), p])
        }
        Agg::Values => {
            let (c, _) = kept(Agg::Values)?;
            called("approx_percentile_combine", vec![at(c)])
        }
        Agg::MeanParts => return None,
    })
}

/// Whether a view's column of type `t` answers the query's `agg` of a table column whose type is `now` with the query's own
/// type: a min or a max while it is the column's type today, a decimal's sum while it is the type sum gives that column
/// today (precision + 10, at most the type's most, scale kept). So a column that widened since the view was made (invariant
/// 75), or one of no known type, is read from the table; a count, and an integer's sum (a 64-bit integer either way), are
/// read from the view.
fn alike(agg: Agg, t: &str, now: Option<&str>) -> bool {
    match agg {
        Agg::Min | Agg::Max => now == Some(t),
        Agg::Sum if decimal(t).is_some() => {
            let Some((p, s)) = now.and_then(decimal) else { return false };
            let most = if now.is_some_and(|n| n.starts_with("Decimal256")) { 76 } else { 38 };
            decimal(t) == Some(((p + 10).min(most), s))
        }
        Agg::Sum | Agg::Count | Agg::Avg => true,
        Agg::ApproxDistinct | Agg::Sketch => true, // (a widened column's values hash as they did: `hashes::value_hashes`)
        Agg::Values => now.is_some_and(|n| n != "Float32" && n != "Float16"), // (a REAL's percentile is a REAL, where a sketch answers a DOUBLE)
        Agg::Percentile | Agg::Median => true,
        // (an average's state of whole numbers, exact while its sum stays under 2^53; a DECIMAL(p, s)'s while it keeps the
        // sum type the column has today, DECIMAL(p + 10, s); a float's could differ in its last bits, combined in another order)
        Agg::MeanParts => match now {
            Some(n) if n.starts_with("Decimal128(") => decimal(n).is_some_and(|(p, s)| t.contains(&format!("Decimal128({}, {s})", (p + 10).min(38)))),
            Some(n) => n.starts_with("Int") || n.starts_with("UInt"),
            None => false,
        },
    }
}

/// A decimal's precision and scale from its Arrow type as text (`Decimal128(20, 2)`).
fn decimal(t: &str) -> Option<(u64, i64)> {
    let inner = t.strip_prefix("Decimal128(").or_else(|| t.strip_prefix("Decimal256("))?.strip_suffix(')')?;
    let (p, s) = inner.split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    fn rollup(view: &str, sql: &str, columns: &[(&str, &str, Option<&str>)], rows: u64) -> Rollup {
        Rollup { view: view.into(), sql: sql.into(), columns: columns.iter().map(|(c, t, m)| (c.to_string(), t.to_string(), m.map(str::to_string))).collect(), rows, joins: vec![], parts: false }
    }

    /// `orders`'s columns and their types.
    fn types() -> HashMap<String, String> {
        [("day", "Date32"), ("region", "Utf8"), ("amount", "Decimal128(12, 2)"), ("qty", "Int64"), ("x", "Float64"), ("status", "Utf8"), ("customer", "Int64"), ("discount", "Decimal128(12, 2)")]
            .into_iter()
            .map(|(c, t)| (c.to_string(), t.to_string()))
            .collect()
    }

    /// `orders` (1,000 rows) with a daily rollup by region (100 rows): sums, counts, a min and a max.
    fn daily() -> HashMap<String, Rolled> {
        let r = rollup(
            "sales_daily",
            "SELECT day, region, sum(amount) AS amount, count(*) AS n, count(amount) AS na, min(amount) AS lo, max(amount) AS hi, sum(qty) AS qty, count(qty) AS nq FROM orders GROUP BY day, region",
            &[
                ("day", "Date32", None),
                ("region", "Utf8", None),
                ("amount", "Decimal128(22, 2)", Some("sum")),
                ("n", "Int64", Some("count")), // (as the catalog keeps a count(*): `views.rs`, a group its rows emptied)
                ("na", "Int64", Some("sum")),
                ("lo", "Decimal128(12, 2)", Some("min")),
                ("hi", "Decimal128(12, 2)", Some("max")),
                ("qty", "Int64", Some("sum")),
                ("nq", "Int64", Some("sum")),
            ],
            100,
        );
        HashMap::from([("orders".to_string(), Rolled { rows: 1000, views: vec![r], types: HashMap::from([("orders".to_string(), types())]) })])
    }

    /// The query as the pass leaves it: its text, or None where it reads its table as written.
    fn read(sql: &str, rollups: HashMap<String, Rolled>) -> Option<String> { read_with(sql, rollups, HashMap::new()) }

    /// `read`, with the request's own rows (`Facts::views`: a client's frames or tables, by name).
    fn read_with(sql: &str, rollups: HashMap<String, Rolled>, views: HashMap<String, String>) -> Option<String> {
        let mut stmts = crate::parsed::pondra(sql).expect("parses");
        let facts = Facts {
            name: "lake".into(),
            sql,
            views: &views,
            routines: crate::front::Routines { own: Arc::default(), lake: Arc::default() },
            outside: vec![],
            formats: vec![],
            measure_views: Arc::default(),
            measured: false,
            read_apart: false,
            expands: AtomicBool::new(false),
            from_first: false,
            reshaped: AtomicBool::new(false),
            rollups: Arc::new(rollups),
            any_case: false,
        };
        let Statement::Query(q) = &stmts[0] else { panic!("a query") };
        rolled(q, &facts).map(|q| {
            stmts[0] = Statement::Query(Box::new(q));
            stmts[0].to_string()
        })
    }

    #[test]
    fn a_grouped_query_reads_the_rollup_with_its_names_and_types() {
        let got = read("SELECT region, sum(amount), count(*), avg(qty), min(amount) AS lo FROM orders WHERE day >= DATE '2026-12-01' GROUP BY region ORDER BY sum(amount) DESC", daily());
        assert_eq!(
            got.as_deref(),
            Some(
                "SELECT orders.\"region\" AS \"region\", CAST(sum(orders.\"amount\") AS DECIMAL(22,2)) AS \"sum(orders.amount)\", coalesce(sum(orders.\"n\"), 0) AS \"count(*)\", \
                 CAST(sum(CAST(orders.\"qty\" AS DECIMAL(38,0))) AS DOUBLE) / sum(orders.\"nq\") AS \"avg(orders.qty)\", min(orders.\"lo\") AS lo FROM \"sales_daily\" AS orders \
                 WHERE orders.\"day\" >= DATE '2026-12-01' GROUP BY orders.\"region\" ORDER BY CAST(sum(orders.\"amount\") AS DECIMAL(22,2)) DESC"
            )
        );
    }

    /// S2-3: a view that finishes its answers as it reads them is read by the partial query its table keeps (grouped by
    /// position), from its parts: a distinct count is its sketches unioned, a sketch asked for its sketches combined, an
    /// average its kept state, combined (a whole number's and a decimal's: a float's reads the table).
    #[test]
    fn a_split_views_parts_answer_distinct_counts_and_averages() {
        let rolled = || {
            let r = Rollup {
                parts: true,
                ..rollup(
                    "seen",
                    "SELECT region AS \"region\", hll_accumulate(customer) AS \"__hll_combine_1\", pondra_mean_parts(qty) AS \"__mean_parts_2\", pondra_mean_parts(amount) AS \"__mean_parts_3\", \
                     pondra_mean_parts(x) AS \"__mean_parts_4\", sum(qty) AS \"__sum_5\", count(*) AS \"__count\" FROM orders GROUP BY 1",
                    &[
                        ("region", "Utf8", None),
                        ("__hll_combine_1", "Binary", Some("hll_combine")),
                        ("__mean_parts_2", r#"Struct("count": Int64, "sum": Float64, "sum error": Float64)"#, Some("pondra_mean_parts")),
                        ("__mean_parts_3", r#"Struct("count": Int64, "decimal": Decimal128(22, 2))"#, Some("pondra_mean_parts")),
                        ("__mean_parts_4", r#"Struct("count": Int64, "sum": Float64, "sum error": Float64)"#, Some("pondra_mean_parts")),
                        ("__sum_5", "Int64", Some("sum")),
                        ("__count", "Int64", Some("count")),
                    ],
                    10,
                )
            };
            HashMap::from([("orders".to_string(), Rolled { rows: 1000, views: vec![r], types: HashMap::from([("orders".to_string(), types())]) })])
        };
        let got = read("SELECT approx_distinct(customer) AS n, hll_accumulate(customer), avg(qty), avg(amount) AS a, sum(qty), count(*) FROM orders", rolled());
        assert_eq!(
            got.as_deref(),
            Some(
                "SELECT hll_estimate(hll_combine(orders.\"__hll_combine_1\")) AS n, hll_combine(orders.\"__hll_combine_1\") AS \"hll_accumulate(orders.customer)\", \
                 pondra_parts_answer(pondra_mean_parts(orders.\"__mean_parts_2\"), 'avg') AS \"avg(orders.qty)\", \
                 pondra_parts_answer(pondra_mean_parts(orders.\"__mean_parts_3\"), 'avg') AS a, sum(orders.\"__sum_5\") AS \"sum(orders.qty)\", \
                 coalesce(sum(orders.\"__count\"), 0) AS \"count(*)\" FROM \"parts:seen\" AS orders"
            )
        );
        assert!(read("SELECT avg(x) FROM orders", rolled()).is_none(), "a float's average reads the table");
        assert!(read("SELECT pondra_mean_parts(qty) FROM orders", rolled()).is_none(), "an average's state reads the table");
        assert!(read("SELECT region, approx_distinct(qty) FROM orders GROUP BY region", rolled()).is_none(), "no sketch of qty");
        assert!(read("SELECT region, approx_distinct(customer) FILTER (WHERE qty > 1) FROM orders GROUP BY region", rolled()).is_none(), "a FILTER the view doesn't keep");
    }

    /// A query grouped by position (`GROUP BY 1, 2`, as BI tools send it) reads the view as grouped by those items' columns.
    #[test]
    fn a_query_grouped_by_position_reads_the_rollup() {
        let got = read("SELECT region, day, sum(qty) AS q FROM orders GROUP BY 1, 2 ORDER BY 1", daily());
        assert_eq!(
            got.as_deref(),
            Some("SELECT orders.\"region\" AS \"region\", orders.\"day\" AS \"day\", sum(orders.\"qty\") AS q FROM \"sales_daily\" AS orders GROUP BY orders.\"region\", orders.\"day\" ORDER BY 1")
        );
        assert!(read("SELECT region, sum(qty) FROM orders GROUP BY 2", daily()).is_none(), "a position naming an aggregate");
        assert!(read("SELECT region, sum(qty) FROM orders GROUP BY 3", daily()).is_none(), "a position past the items");
    }

    /// S2-4: a view's sketch of a column's values answers every percentile of it, in either spelling, and a median by its own
    /// name. A percentile with no name, one worked out from every row, and a REAL's (a sketch answers a DOUBLE) read the table.
    #[test]
    fn a_split_views_values_answer_every_percentile() {
        let rolled = |now: &str| {
            let r = Rollup {
                parts: true,
                ..rollup(
                    "spread",
                    "SELECT region AS \"region\", approx_percentile_accumulate(x) AS \"__approx_percentile_combine_1\", count(*) AS \"__count\" FROM orders GROUP BY 1",
                    &[("region", "Utf8", None), ("__approx_percentile_combine_1", "Binary", Some("approx_percentile_combine")), ("__count", "Int64", Some("count"))],
                    10,
                )
            };
            let types = types().into_iter().map(|(c, t)| if c == "x" { (c, now.to_string()) } else { (c, t) }).collect();
            HashMap::from([("orders".to_string(), Rolled { rows: 1000, views: vec![r], types: HashMap::from([("orders".to_string(), types)]) })])
        };
        let combined = "approx_percentile_combine(orders.\"__approx_percentile_combine_1\")";
        let got = read("SELECT approx_percentile_cont(x, 0.9) AS p90, approx_median(x), approx_percentile_cont(0.1) WITHIN GROUP (ORDER BY x) AS p10, approx_percentile_accumulate(x) FROM orders", rolled("Float64"));
        assert_eq!(got, Some(format!(
            "SELECT approx_percentile_estimate({combined}, 0.9) AS p90, approx_percentile_estimate({combined}, 0.5) AS \"approx_median(orders.x)\", \
             approx_percentile_estimate({combined}, 0.1) AS p10, {combined} AS \"approx_percentile_accumulate(orders.x)\" FROM \"parts:spread\" AS orders"
        )));
        for sql in ["SELECT approx_percentile_cont(x, 0.9) FROM orders", "SELECT approx_percentile_cont(0.1) WITHIN GROUP (ORDER BY x DESC) AS p FROM orders", "SELECT approx_percentile_cont(x, qty) AS p FROM orders", "SELECT approx_median(qty) AS m FROM orders"] {
            assert!(read(sql, rolled("Float64")).is_none(), "{sql}");
        }
        assert!(read("SELECT approx_median(x) AS m FROM orders", rolled("Float32")).is_none(), "a REAL's");
    }

    #[test]
    fn an_alias_and_no_group_by_keep_their_names() {
        let got = read("SELECT count(amount), max(o.amount) FROM public.orders o", daily());
        assert_eq!(got.as_deref(), Some("SELECT coalesce(sum(o.\"na\"), 0) AS \"count(o.amount)\", max(o.\"hi\") AS \"max(o.amount)\" FROM \"sales_daily\" AS o"));
    }

    /// What the view can't answer, or answers no cheaper, reads the table: a group or filter it doesn't keep, an aggregate
    /// it has no column for, a call other than the six over a plain column, a subquery, a join, a version, a big view.
    #[test]
    fn what_the_view_cant_answer_reads_the_table() {
        for sql in [
            "SELECT customer, sum(amount) FROM orders GROUP BY customer",
            "SELECT region, sum(amount) FROM orders WHERE customer = 1 GROUP BY region",
            "SELECT region, sum(discount) FROM orders GROUP BY region",
            "SELECT region, count(DISTINCT amount) FROM orders GROUP BY region",
            "SELECT region, sum(amount) FILTER (WHERE qty > 1) FROM orders GROUP BY region",
            "SELECT region, sum(amount * 2) FROM orders GROUP BY region",
            "SELECT region, stddev(amount) FROM orders GROUP BY region",
            "SELECT region, sum(amount) FROM orders WHERE day > now() - INTERVAL '1 day' GROUP BY region",
            "SELECT region, sum(amount) FROM orders WHERE region IN (SELECT r FROM keep) GROUP BY region",
            "SELECT region, sum(amount) FROM orders GROUP BY ROLLUP (region)",
            "SELECT region, sum(amount) FROM orders JOIN regions USING (region) GROUP BY region",
            "SELECT region FROM orders GROUP BY region",
            "SELECT region, sum(amount) OVER () FROM orders",
            "SELECT upper(region), sum(amount) FROM orders GROUP BY region",
            "SELECT region, sum(amount) + 1 FROM orders GROUP BY region",
            "WITH x AS (SELECT 1) SELECT region, sum(amount) FROM orders GROUP BY region",
            "SELECT region, sum(amount) FROM other GROUP BY region",
        ] {
            assert_eq!(read(sql, daily()), None, "{sql}");
        }
        // (a view with half the table's rows or more is read no cheaper)
        let mut big = daily();
        big.get_mut("orders").unwrap().views[0].rows = 500;
        assert_eq!(read("SELECT region, sum(amount) FROM orders GROUP BY region", big), None);
        // (a request's own rows named orders shadow the lake's table, so its views answer nothing: invariant 87)
        let sql = "SELECT region, sum(amount) FROM orders GROUP BY region";
        assert!(read(sql, daily()).is_some(), "the premise: the lake's orders is read from its view");
        assert_eq!(read_with(sql, daily(), HashMap::from([("orders".to_string(), "SELECT 1 AS region, 2 AS amount".to_string())])), None);
    }

    /// A view with a WHERE answers a query with that term among its ANDs, which then goes; the fewest-rowed view that fits
    /// is read.
    #[test]
    fn a_views_where_is_one_of_the_querys_terms_and_the_smallest_view_is_read() {
        let mut r = daily();
        let paid = rollup("paid_by_region", "SELECT region, sum(amount) AS total FROM orders AS x WHERE x.status = 'paid' GROUP BY region", &[("region", "Utf8", None), ("total", "Decimal128(22, 2)", Some("sum"))], 10);
        r.get_mut("orders").unwrap().views.push(paid);
        let got = read("SELECT region, sum(amount) AS s FROM orders WHERE (status = 'paid') AND region <> 'x' GROUP BY region", r.clone());
        assert_eq!(got.as_deref(), Some("SELECT orders.\"region\" AS \"region\", CAST(sum(orders.\"total\") AS DECIMAL(22,2)) AS s FROM \"paid_by_region\" AS orders WHERE orders.\"region\" <> 'x' GROUP BY orders.\"region\""));
        // (without the term, the daily view; with another status, none)
        assert!(read("SELECT region, sum(amount) AS s FROM orders GROUP BY region", r.clone()).is_some_and(|t| t.contains("sales_daily")));
        assert_eq!(read("SELECT region, sum(amount) AS s FROM orders WHERE status = 'open' GROUP BY region", r), None);
    }

    #[test]
    fn a_float_sum_and_a_decimal_average_read_the_table() {
        let r = rollup("f", "SELECT region, sum(x) AS x, count(x) AS n, sum(amount) AS a, count(amount) AS na FROM orders GROUP BY region", &[("region", "Utf8", None), ("x", "Float64", Some("sum")), ("n", "Int64", Some("sum")), ("a", "Decimal128(22, 2)", Some("sum")), ("na", "Int64", Some("sum"))], 10);
        let rollups = || HashMap::from([("orders".to_string(), Rolled { rows: 1000, views: vec![r.clone()], types: HashMap::from([("orders".to_string(), types())]) })]);
        for sql in ["SELECT region, sum(x) FROM orders GROUP BY region", "SELECT region, avg(x) FROM orders GROUP BY region", "SELECT region, avg(amount) FROM orders GROUP BY region"] {
            assert_eq!(read(sql, rollups()), None, "{sql}");
        }
        assert!(read("SELECT region, count(x) FROM orders GROUP BY region", rollups()).is_some());
    }

    /// A decimal column that widened since its view was made sums wider in the query than the view keeps it, and its min is
    /// of its new type, so both are read from the table; its count still from the view.
    #[test]
    fn a_decimal_that_widened_since_its_view_is_read_from_the_table() {
        let (sum, min) = ("SELECT region, sum(amount) FROM orders GROUP BY region", "SELECT region, min(amount) FROM orders GROUP BY region");
        assert!(read(sum, daily()).is_some() && read(min, daily()).is_some(), "the premise: Decimal128(12, 2) sums as the view's Decimal128(22, 2)");
        let mut wide = daily();
        wide.get_mut("orders").unwrap().types.get_mut("orders").unwrap().insert("amount".into(), "Decimal128(14, 2)".into());
        assert_eq!(read(sum, wide.clone()), None);
        assert_eq!(read(min, wide.clone()), None);
        assert!(read("SELECT region, count(amount) FROM orders GROUP BY region", wide).is_some());
    }

    /// `customers`'s columns and their types.
    fn customers() -> HashMap<String, String> {
        [("id", "Int64"), ("region", "Utf8"), ("tier", "Utf8"), ("credit", "Decimal128(12, 2)")].into_iter().map(|(c, t)| (c.to_string(), t.to_string())).collect()
    }

    /// `orders` (1,000 rows) with a view of it joined by `from` (the join and its ON) to `customers`, grouped by the day and
    /// the customer's region, with sums (one of the customer's credit) and a count; `joins` is what it follows.
    fn joined(from: &str, joins: &[&str]) -> HashMap<String, Rolled> {
        let sql = format!("SELECT o.day, c.region, sum(o.amount) AS amount, count(*) AS n, sum(c.credit) AS credit FROM orders o {from} GROUP BY o.day, c.region");
        let columns = [("day", "Date32", None), ("region", "Utf8", None), ("amount", "Decimal128(22, 2)", Some("sum")), ("n", "Int64", Some("count")), ("credit", "Decimal128(22, 2)", Some("sum"))];
        let r = Rollup { joins: joins.iter().map(|j| j.to_string()).collect(), ..rollup("sales_by_region", &sql, &columns, 50) };
        HashMap::from([("orders".to_string(), Rolled { rows: 1000, views: vec![r], types: HashMap::from([("orders".to_string(), types()), ("customers".to_string(), customers())]) })])
    }

    /// A query over the same join reads the view: its ON's sides and aliases as the query writes them, its ON terms in
    /// another order, a sum of the joined table's decimal and a WHERE term on its group.
    #[test]
    fn a_query_over_the_same_join_reads_the_view() {
        let left = "LEFT JOIN customers c ON o.customer = c.id";
        let got = read("SELECT c.region, sum(x.amount) FROM orders AS x LEFT JOIN customers AS c ON c.id = x.customer GROUP BY c.region", joined(left, &["customers"]));
        assert!(got.as_deref().is_some_and(|t| t.contains("\"sales_by_region\"") && t.contains("sum(x.amount)")), "{got:?}");
        let inner = "INNER JOIN customers c ON c.tier = 'gold' AND o.customer = c.id";
        let got = read("SELECT c.region, sum(o.amount) FROM orders o INNER JOIN customers c ON o.customer = c.id AND c.tier = 'gold' GROUP BY c.region", joined(inner, &["customers"]));
        assert!(got.as_deref().is_some_and(|t| t.contains("sales_by_region")), "{got:?}");
        let got = read("SELECT c.region, sum(c.credit) FROM orders o LEFT JOIN customers c ON o.customer = c.id GROUP BY c.region", joined(left, &["customers"]));
        assert!(got.as_deref().is_some_and(|t| t.contains("CAST(sum(") && t.contains("credit")), "{got:?}");
        let got = read("SELECT c.region, sum(o.amount) FROM orders o LEFT JOIN customers c ON o.customer = c.id WHERE c.region <> 'x' GROUP BY c.region", joined(left, &["customers"]));
        assert!(got.as_deref().is_some_and(|t| t.contains("<> 'x'")), "{got:?}");
        // (relation 1 with no alias: called by its name)
        let got = read("SELECT customers.region, sum(o.amount) FROM orders o LEFT JOIN customers ON o.customer = customers.id GROUP BY customers.region", joined(left, &["customers"]));
        assert!(got.is_some_and(|t| t.contains("sales_by_region")));
    }

    /// A query over another join reads the table: another ON, another kind, one more join, the query over orders alone, a
    /// bare name both tables have, RIGHT, FULL, USING, CROSS and NATURAL joins; and a view whose text joins what its `joins`
    /// doesn't name, or whose `facts.views` shadow customers.
    #[test]
    fn a_join_that_differs_reads_the_table() {
        let left = "LEFT JOIN customers c ON o.customer = c.id";
        let q = |join: &str| format!("SELECT c.region, sum(o.amount) FROM orders o {join} GROUP BY c.region");
        let sqls = [
            q("LEFT JOIN customers c ON o.region = c.region"),
            q("INNER JOIN customers c ON o.customer = c.id"),
            q("JOIN customers c ON o.customer = c.id"),
            q("LEFT JOIN customers c ON o.customer = c.id LEFT JOIN customers c2 ON c2.id = o.customer"),
            "SELECT o.day, sum(o.amount) FROM orders o GROUP BY o.day".to_string(),
            "SELECT region, sum(o.amount) FROM orders o LEFT JOIN customers c ON o.customer = c.id GROUP BY region".to_string(),
            q("RIGHT JOIN customers c ON o.customer = c.id"),
            q("FULL JOIN customers c ON o.customer = c.id"),
            q("LEFT JOIN customers c USING (id)"),
            q("CROSS JOIN customers c"),
            q("NATURAL LEFT JOIN customers c"),
        ];
        for sql in &sqls {
            assert_eq!(read(sql, joined(left, &["customers"])), None, "{sql}");
        }
        let sql = q(left);
        assert!(read(&sql, joined(left, &["customers"])).is_some(), "the premise: the same join is read from its view");
        assert_eq!(read(&sql, joined(left, &[])), None, "a view whose text joins what it doesn't follow");
        assert_eq!(read_with(&sql, joined(left, &["customers"]), HashMap::from([("customers".to_string(), "SELECT 1 AS id, 'x' AS region".to_string())])), None);
    }
}
