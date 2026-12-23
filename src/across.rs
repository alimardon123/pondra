//! Drill-across (S3-5, semantic-layer-plan §4.3): views with measures joined to each other on the dimensions they share.
//! Each view's measures are worked out at the query's grain first, and the answers join on the grain, so no row is counted
//! twice. `SELECT region, revenue, tickets FROM sales FULL JOIN support USING (region) GROUP BY region` is read as
//!
//! ```sql
//! SELECT COALESCE(sales.region, support.region) AS region, sales.__pondra_x0 AS revenue, support.__pondra_x1 AS tickets
//! FROM (SELECT region, revenue AS __pondra_x0 FROM sales GROUP BY region) AS sales
//! FULL JOIN (SELECT region, tickets AS __pondra_x1 FROM support GROUP BY region) AS support
//!   ON support.region IS NOT DISTINCT FROM sales.region
//! ```
//!
//! and each side is then a query of one view, rewritten as any is (`measures.rs`). Two dimensions are one when both link to
//! one key by their views' key facts (`Definition::links`). `pondra.bus_matrix()` lists the same links, so the matrix can't
//! disagree with what a join is allowed.

use pondra_base::sorts::Sorts;
use crate::codes::coded;
use crate::measure_views::Definition;
use crate::measures;
use crate::text;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{self, Expr, ObjectName, SelectItem, SetExpr, TableFactor};
use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::Arc;

/// How a join keeps the rows one side lacks: as written.
#[derive(Clone, Copy)]
enum Kind {
    Inner,
    Left,
    Right,
    Full,
}

impl Kind {
    fn written(self) -> &'static str {
        match self {
            Kind::Inner => "JOIN",
            Kind::Left => "LEFT JOIN",
            Kind::Right => "RIGHT JOIN",
            Kind::Full => "FULL JOIN",
        }
    }
}

/// One view of the join: its name as written (a view, or a WITH query that passes one on), the name the query reads it
/// by, its definition, how it joins the ones before it, and the measure uses worked out on it, each as SQL under a hidden
/// name.
struct Side {
    name: ObjectName,
    alias: String,
    d: Arc<Definition>,
    kind: Kind,
    uses: Vec<(String, String)>,
}

/// What a column reference in a drill-across query names.
enum Ref {
    /// A joined dimension: its group.
    Joined(usize),
    /// A measure of one side.
    Measure(usize, String),
    /// A dimension of one side that no join shares.
    Own(usize, String),
}

/// A drill-across query as read: its sides, the dimensions its joins equate, and its grain.
struct Across<'a> {
    sides: Vec<Side>,
    /// The joined dimensions: each group's members, (side, dimension), as USING and ON equate them.
    groups: Vec<Vec<(usize, String)>>,
    /// The groups the query groups by, in order.
    grain: Vec<usize>,
    /// How many hidden names are given.
    made: usize,
    routine: &'a dyn Fn(&str) -> bool,
}

/// Rewrites a query whose one FROM item joins views with measures to each other into the drill-across form, and says
/// whether it did. `found` finds a view with measures by the name a query gives it (a WITH query passing one on, too);
/// `routine` says whether the lake has a function or macro of a name (which `MEASURE` then isn't).
pub(crate) fn rewrite(q: &mut ast::Query, found: &dyn Fn(&ObjectName) -> Option<Arc<Definition>>, routine: &dyn Fn(&str) -> bool) -> Result<bool> {
    let ast::Query { body, order_by, .. } = q;
    let SetExpr::Select(s) = &mut **body else { return Ok(false) };
    let Some(mut a) = joined(s, found, routine)? else { return Ok(false) };
    if s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..))) {
        return Err(coded("0A000", "name the dimensions and measures of views joined to each other: a * can't be used"));
    }
    a.grain_of(s)?;
    // (each side's WHERE: the query's, on the side's own names)
    let kept = (0..a.sides.len()).map(|k| s.selection.as_ref().map(|w| a.kept_on(k, w)).transpose()).collect::<Result<Vec<_>>>()?;
    let outputs: Vec<String> = s.projection.iter().filter_map(output_name).collect();
    for item in s.projection.iter_mut() {
        match item {
            SelectItem::UnnamedExpr(e) => {
                let name = unnamed(e);
                let expr = crate::at::replaced(e, &mut |x| a.outer(x, &[]))?;
                *item = SelectItem::ExprWithAlias { expr, alias: measures::ident_of(&name) };
            }
            SelectItem::ExprWithAlias { expr, .. } => *expr = crate::at::replaced(expr, &mut |x| a.outer(x, &[]))?,
            _ => {}
        }
    }
    let having = s.having.take().map(|h| crate::at::replaced(&h, &mut |x| a.outer(x, &[]))).transpose()?;
    if let Some(e) = s.qualify.as_mut() {
        *e = crate::at::replaced(e, &mut |x| a.outer(x, &outputs))?;
    }
    for e in measures::order_terms(order_by.as_mut()) {
        *e = crate::at::replaced(e, &mut |x| a.outer(x, &outputs))?;
    }
    s.from = vec![a.from(&kept)?];
    s.selection = having; // (a row per group already: what HAVING kept, WHERE keeps)
    s.group_by = ast::GroupByExpr::Expressions(vec![], vec![]);
    Ok(true)
}

/// The sides of a SELECT whose one FROM item joins views with measures to each other, and the dimensions its joins equate,
/// each pair checked to link to one key. None when it joins none, or anything else (one view's refusal says how).
fn joined<'a>(s: &ast::Select, found: &dyn Fn(&ObjectName) -> Option<Arc<Definition>>, routine: &'a dyn Fn(&str) -> bool) -> Result<Option<Across<'a>>> {
    let [item] = s.from.as_slice() else { return Ok(None) };
    if item.joins.is_empty() {
        return Ok(None);
    }
    let view = |f: &TableFactor| -> Option<(ObjectName, String, Arc<Definition>)> {
        let TableFactor::Table { name, alias, args: None, .. } = f else { return None };
        let alias = alias.as_ref().map_or_else(|| measures::last_part(name), |a| text::ident(&a.name));
        Some((name.clone(), alias, found(name)?))
    };
    let Some((name, alias, d)) = view(&item.relation) else { return Ok(None) };
    let mut a = Across { sides: vec![Side { name, alias, d, kind: Kind::Inner, uses: vec![] }], groups: vec![], grain: vec![], made: 0, routine };
    let mut pairs = vec![];
    for j in &item.joins {
        let Some((name, alias, d)) = view(&j.relation) else { return Ok(None) };
        if a.sides.iter().any(|x| x.alias == alias) {
            return Err(coded("42712", format!("{alias} is read twice in one FROM: give each its own alias")));
        }
        use ast::JoinOperator as J;
        let (kind, constraint) = match &j.join_operator {
            J::Join(c) | J::Inner(c) | J::CrossJoin(c) => (Kind::Inner, c),
            J::Left(c) | J::LeftOuter(c) => (Kind::Left, c),
            J::Right(c) | J::RightOuter(c) => (Kind::Right, c),
            J::FullOuter(c) => (Kind::Full, c),
            _ => return Err(coded("0A000", format!("{}: views with measures join each other by JOIN, LEFT, RIGHT or FULL JOIN on the dimensions they share", j.relation))),
        };
        a.sides.push(Side { name, alias, d, kind, uses: vec![] });
        let i = a.sides.len() - 1;
        match constraint {
            ast::JoinConstraint::Using(cols) => {
                for c in cols {
                    pairs.push(a.using(i, &measures::last_part(c))?);
                }
            }
            ast::JoinConstraint::On(e) => {
                for c in crate::at::conjuncts(e) {
                    pairs.push(a.equated(i, &c)?);
                }
            }
            ast::JoinConstraint::None => {}
            ast::JoinConstraint::Natural => return Err(coded("0A000", "NATURAL JOIN of views with measures: name the dimensions they share, USING (region)")),
        }
    }
    for (x, y) in pairs {
        a.check(&x, &y)?;
        a.join(x, y);
    }
    Ok(Some(a))
}

impl Across<'_> {
    /// `USING (c)` of side `i`: its dimension `c`, and the first side before it with one of that name.
    fn using(&self, i: usize, c: &str) -> Result<((usize, String), (usize, String))> {
        let has = |k: usize| self.sides[k].d.dimensions.iter().any(|(n, _)| n == c);
        if !has(i) {
            return Err(coded("42703", format!("USING ({c}): {} has no dimension {c}", self.sides[i].alias)));
        }
        let Some(k) = (0..i).find(|&k| has(k)) else {
            return Err(coded("42703", format!("USING ({c}): no view before {} has a dimension {c}", self.sides[i].alias)));
        };
        Ok(((k, c.to_string()), (i, c.to_string())))
    }

    /// One equality of side `i`'s ON: a dimension of it, and one of a side before it.
    fn equated(&self, i: usize, e: &Expr) -> Result<((usize, String), (usize, String))> {
        let want = || coded("0A000", format!("ON {e}: views with measures join on equal dimensions, ON a.region = b.region"));
        let Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } = e else { return Err(want()) };
        let (l, r) = (self.dimension(i, left)?.ok_or_else(want)?, self.dimension(i, right)?.ok_or_else(want)?);
        match (l.0 == i, r.0 == i) {
            (true, false) => Ok((r, l)),
            (false, true) => Ok((l, r)),
            _ => Err(want()),
        }
    }

    /// The side, among the first `upto + 1`, and the dimension a reference in an ON names.
    fn dimension(&self, upto: usize, e: &Expr) -> Result<Option<(usize, String)>> {
        let Some((q, c)) = parts(e) else {
            return match e {
                Expr::Nested(x) => self.dimension(upto, x),
                _ => Ok(None),
            };
        };
        let named = |k: usize| q.as_ref().is_none_or(|q| *q == self.sides[k].alias);
        let at: Vec<usize> = (0..=upto).filter(|&k| named(k) && self.sides[k].d.dimensions.iter().any(|(n, _)| *n == c)).collect();
        match at.as_slice() {
            [k] => Ok(Some((*k, c))),
            [] => match (0..=upto).find(|&k| named(k) && self.sides[k].d.shown().any(|n| *n == c)) {
                Some(k) => Err(coded("0A000", format!("{}.{c} is a measure: views with measures join on the dimensions they share", self.sides[k].alias))),
                None => Ok(None),
            },
            many => Err(coded("42702", format!("{c} is a dimension of {}: name it by its view, {}.{c}", self.list(many), self.sides[many[0]].alias))),
        }
    }

    /// Two joined dimensions link to one key, or the join is refused, saying which fact is missing.
    fn check(&self, (a, da): &(usize, String), (b, db): &(usize, String)) -> Result<()> {
        let (sa, sb) = (&self.sides[*a], &self.sides[*b]);
        let alter = |s: &Side, dim: &str, key: &str| {
            let (t, c) = key.rsplit_once('.').unwrap_or((key, ""));
            format!("ALTER VIEW {} ADD FOREIGN KEY ({}) REFERENCES {t} ({c}) NOT ENFORCED", s.name, measures::ident_of(dim))
        };
        let why = match (sa.d.link_of(da), sb.d.link_of(db)) {
            (Some(x), Some(y)) if x == y => return Ok(()),
            (Some(x), Some(y)) => format!("{}.{da} links to {x} and {}.{db} to {y}, two dimensions", sa.alias, sb.alias),
            (Some(x), None) => format!("{}.{db} has no link to {x}, as {}.{da} has: {}", sb.alias, sa.alias, alter(sb, db, x)),
            (None, Some(y)) => format!("{}.{da} has no link to {y}, as {}.{db} has: {}", sa.alias, sb.alias, alter(sa, da, y)),
            (None, None) => format!(
                "no fact says {}.{da} and {}.{db} are one dimension. Link each to the key they share: {}, and the same for {}",
                sa.alias,
                sb.alias,
                alter(sa, da, "<table>.<key>"),
                sb.name
            ),
        };
        Err(coded("42P17", format!("views with measures join on dimensions that link to one key: {why}")))
    }

    /// The group of a side's dimension, if it is joined.
    fn group_of(&self, side: usize, dim: &str) -> Option<usize> { self.groups.iter().position(|g| g.iter().any(|(k, n)| *k == side && n == dim)) }

    /// Two dimensions made one group.
    fn join(&mut self, x: (usize, String), y: (usize, String)) {
        match (self.group_of(x.0, &x.1), self.group_of(y.0, &y.1)) {
            (Some(a), Some(b)) if a == b => {}
            (Some(a), Some(b)) => {
                let moved = self.groups.remove(a.max(b));
                self.groups[a.min(b)].extend(moved);
            }
            (Some(a), None) => self.groups[a].push(y),
            (None, Some(b)) => self.groups[b].push(x),
            (None, None) => self.groups.push(vec![x, y]),
        }
    }

    /// A group's dimension on a side: its first, when a join equates two of one side's.
    fn member(&self, g: usize, side: usize) -> Option<&str> { self.groups[g].iter().find(|(k, _)| *k == side).map(|(_, n)| n.as_str()) }

    /// A group's value over the sides before `upto`: the first that has a row for it.
    fn value(&self, g: usize, upto: usize) -> String {
        let parts: Vec<String> = (0..upto).filter_map(|k| Some(format!("{}.{}", measures::ident_of(&self.sides[k].alias), measures::ident_of(self.member(g, k)?)))).collect();
        match parts.as_slice() {
            [one] => one.clone(),
            _ => format!("COALESCE({})", parts.join(", ")),
        }
    }

    /// The sides named, for a message.
    fn list(&self, sides: &[usize]) -> String { sides.iter().map(|&k| self.sides[k].alias.as_str()).collect::<Vec<_>>().join(" and ") }

    /// What a column reference names: a joined dimension, a measure of one side, or a dimension of one side alone.
    fn named(&self, e: &Expr) -> Result<Option<Ref>> {
        let Some((q, c)) = parts(e) else { return Ok(None) };
        let sides: Vec<usize> = (0..self.sides.len()).filter(|&k| q.as_ref().is_none_or(|q| *q == self.sides[k].alias)).collect();
        let groups: Vec<usize> = (0..self.groups.len()).filter(|&g| self.groups[g].iter().any(|(k, n)| sides.contains(k) && *n == c)).collect();
        match groups.as_slice() {
            [g] => return Ok(Some(Ref::Joined(*g))),
            [] => {}
            _ => return Err(coded("42702", format!("{c} names two joined dimensions: name it by its view, {}.{c}", self.sides[sides[0]].alias))),
        }
        let with = |measure: bool| -> Vec<usize> {
            sides.iter().copied().filter(|&k| (if measure { &self.sides[k].d.measures } else { &self.sides[k].d.dimensions }).iter().any(|(n, _)| *n == c)).collect()
        };
        match with(true).as_slice() {
            [k] => return Ok(Some(Ref::Measure(*k, c))),
            [] => {}
            many => return Err(coded("42702", format!("{c} is a measure of {}: name it by its view, {}.{c}", self.list(many), self.sides[many[0]].alias))),
        }
        Ok(with(false).first().map(|&k| Ref::Own(k, c)))
    }

    /// The query's grain: the joined dimensions its GROUP BY names (or, without one, those its items name), each joined on
    /// every side.
    fn grain_of(&mut self, s: &ast::Select) -> Result<()> {
        let items: Vec<Option<&Expr>> = s
            .projection
            .iter()
            .map(|i| match i {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
                _ => None,
            })
            .collect();
        let written: Vec<Expr> = match &s.group_by {
            ast::GroupByExpr::Expressions(exprs, mods) if !mods.is_empty() || exprs.iter().any(|e| matches!(e, Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_))) => {
                return Err(coded("0A000", "views with measures joined to each other group by their joined dimensions: ROLLUP, CUBE and GROUPING SETS aren't taken yet"));
            }
            ast::GroupByExpr::Expressions(exprs, _) if !exprs.is_empty() => exprs.clone(),
            // (no GROUP BY, or ALL: the items that name a joined dimension)
            _ => items.iter().flatten().filter(|e| matches!(self.named(e), Ok(Some(Ref::Joined(_))))).map(|e| (*e).clone()).collect(),
        };
        for e in &written {
            let term = match e {
                Expr::Value(v) => match &v.value {
                    ast::Value::Number(n, _) => n.parse::<usize>().ok().and_then(|n| items.get(n.checked_sub(1)?).copied().flatten()).unwrap_or(e),
                    _ => e,
                },
                _ => e,
            };
            let g = match self.named(term)? {
                Some(Ref::Joined(g)) => g,
                Some(Ref::Own(k, c)) => return Err(self.own("GROUP BY", k, &c)),
                Some(Ref::Measure(_, m)) => return Err(coded("42803", format!("measure {m} can't group rows: group by a dimension instead"))),
                None => return Err(coded("0A000", format!("GROUP BY {e}: views with measures joined to each other group by the dimensions they are joined on"))),
            };
            if !self.grain.contains(&g) {
                self.grain.push(g);
            }
        }
        for &g in &self.grain {
            if let Some(k) = (0..self.sides.len()).find(|&k| self.member(g, k).is_none()) {
                let n = &self.groups[g][0].1;
                return Err(coded("0A000", format!("GROUP BY {n}: {} isn't joined on {n}: join it USING ({n}) too", self.sides[k].alias)));
            }
        }
        Ok(())
    }

    /// A side's own column, which no join shares, refused where the query names it, with the WITH query that names it alone.
    fn own(&self, clause: &str, k: usize, c: &str) -> anyhow::Error {
        let s = &self.sides[k];
        coded(
            "0A000",
            format!(
                "{clause} {}.{c}: {c} is a dimension of {} alone, and views with measures joined to each other are filtered and grouped by the dimensions they share. Filter {} alone first: WITH {}_kept AS (SELECT * FROM {} WHERE {c} = …) SELECT … FROM {}_kept JOIN …",
                s.alias, s.alias, s.alias, s.alias, s.name, s.alias
            ),
        )
    }

    /// The query's WHERE as side `k` keeps it: each joined dimension by the side's own name for it.
    fn kept_on(&self, k: usize, w: &Expr) -> Result<Expr> {
        crate::at::replaced(w, &mut |x| {
            if parts(x).is_none() {
                return Ok(None);
            }
            match self.named(x)? {
                Some(Ref::Joined(g)) => match self.member(g, k) {
                    Some(n) => Ok(Some(Expr::Identifier(measures::ident_of(n)))),
                    None => Err(coded("0A000", format!("WHERE {x}: {} isn't joined on it, so it can't be filtered by it: join it USING ({}) too", self.sides[k].alias, self.groups[g][0].1))),
                },
                Some(Ref::Measure(_, m)) => Err(coded("42803", format!("measure {m} has no value per row: filter it in HAVING"))),
                Some(Ref::Own(j, c)) => Err(self.own("WHERE", j, &c)),
                None => Err(coded("42703", format!("WHERE {x}: no dimension the views share is named so"))),
            }
        })
    }

    /// A part of an item, HAVING, QUALIFY or ORDER BY over the sides' answers: a measure use worked out on its side (and
    /// read by its hidden name), a joined dimension as its value. `outputs`: the query's own column names, which ORDER BY
    /// may name.
    fn outer(&mut self, e: &Expr, outputs: &[String]) -> Result<Option<Expr>> {
        if let Some(m) = crate::at::at_measure(e) {
            let k = self.side_of(m)?;
            return Ok(Some(self.used(k, e)));
        }
        if let Some(arg) = self.measure_arg(e) {
            return match self.named(arg)? {
                Some(Ref::Measure(k, m)) => Ok(Some(self.used(k, &Expr::Identifier(measures::ident_of(&m))))),
                _ => Err(coded("42703", format!("{e}: {arg} is no measure of {}", self.list(&(0..self.sides.len()).collect::<Vec<_>>())))),
            };
        }
        if measures::is_aggregate_call(e) {
            return Err(coded("0A000", format!("{e} over views with measures joined to each other: name a measure of one of them, which is worked out on its own rows")));
        }
        if let Expr::Identifier(i) = e {
            if outputs.contains(&text::ident(i)) {
                return Ok(None);
            }
        }
        if parts(e).is_none() {
            return Ok(None);
        }
        match self.named(e)? {
            Some(Ref::Joined(g)) if self.grain.contains(&g) => Ok(Some(crate::expander::parse_expr(&self.value(g, self.sides.len()))?)),
            Some(Ref::Joined(g)) => Err(coded("42803", format!("{e} must be in GROUP BY: it is the dimension {} the views share", self.groups[g][0].1))),
            Some(Ref::Measure(k, m)) => Ok(Some(self.used(k, &Expr::Identifier(measures::ident_of(&m))))),
            Some(Ref::Own(k, c)) => Err(self.own("SELECT", k, &c)),
            None => Err(coded("42703", format!("{e} is no dimension or measure of {}", self.list(&(0..self.sides.len()).collect::<Vec<_>>())))),
        }
    }

    /// The argument of `MEASURE(x)`, `AGG(x)` or `AGGREGATE(x)`, when `e` is one (and no function of the lake's own).
    fn measure_arg<'e>(&self, e: &'e Expr) -> Option<&'e Expr> {
        let Expr::Function(f) = e else { return None };
        let name = text::object(&f.name);
        if (self.routine)(&name) {
            return None;
        }
        measures::measure_arg(e)
    }

    /// The side whose measure a use at a changed context reads.
    fn side_of(&self, m: &Expr) -> Result<usize> {
        if let Some(inner) = crate::at::at_measure(m) {
            return self.side_of(inner);
        }
        let m = self.measure_arg(m).unwrap_or(m);
        match self.named(m)? {
            Some(Ref::Measure(k, _)) => Ok(k),
            _ => Err(coded("42601", format!("AT (…) follows a measure, and {m} is none of {}'s", self.list(&(0..self.sides.len()).collect::<Vec<_>>())))),
        }
    }

    /// A measure use worked out on side `k`, under a hidden name, read as `side.name`.
    fn used(&mut self, k: usize, e: &Expr) -> Expr {
        let alias = self.sides[k].alias.clone();
        let mut e = e.clone();
        // (its view's name dropped: the side reads its view alone)
        let _ = crate::walk::visit_expressions_mut(&mut e, |x: &mut Expr| {
            if let Expr::CompoundIdentifier(p) = x {
                if let [q, c] = p.as_slice() {
                    if text::ident(q) == alias {
                        *x = Expr::Identifier(c.clone());
                    }
                }
            }
            ControlFlow::<()>::Continue(())
        });
        let sql = crate::text::print(&e);
        let hidden = match self.sides[k].uses.iter().find(|(u, _)| *u == sql) {
            Some((_, h)) => h.clone(),
            None => {
                let h = format!("__pondra_x{}", self.made);
                self.made += 1;
                self.sides[k].uses.push((sql, h.clone()));
                h
            }
        };
        Expr::CompoundIdentifier(vec![measures::ident_of(&alias), ast::Ident::new(hidden)])
    }

    /// The FROM: each side at the grain, with its WHERE, joined to the ones before it on the grain as written.
    fn from(&self, kept: &[Option<Expr>]) -> Result<ast::TableWithJoins> {
        let mut sql = String::from("SELECT 1 FROM ");
        for (k, side) in self.sides.iter().enumerate() {
            let alias = measures::ident_of(&side.alias);
            let q = self.side_query(k, kept[k].as_ref());
            if k == 0 {
                sql.push_str(&format!("({q}) AS {alias}"));
                continue;
            }
            let on: Vec<String> = self.grain.iter().filter_map(|&g| Some(format!("{alias}.{} IS NOT DISTINCT FROM {}", measures::ident_of(self.member(g, k)?), self.value(g, k)))).collect();
            let on = if on.is_empty() { "TRUE".to_string() } else { on.join(" AND ") };
            sql.push_str(&format!(" {} ({q}) AS {alias} ON {on}", side.kind.written()));
        }
        let q = crate::expander::parse_query(&sql)?;
        match *q.body {
            SetExpr::Select(s) => s.from.into_iter().next().ok_or_else(|| anyhow::anyhow!("a drill-across FROM")),
            _ => Err(anyhow::anyhow!("a drill-across FROM")),
        }
    }

    /// One side's query: its view at the grain, its measure uses under their hidden names.
    fn side_query(&self, k: usize, kept: Option<&Expr>) -> String {
        let side = &self.sides[k];
        let dims: Vec<String> = self.grain.iter().filter_map(|&g| Some(measures::ident_of(self.member(g, k)?).to_string())).collect();
        let items: Vec<String> = dims.iter().cloned().chain(side.uses.iter().map(|(u, h)| format!("{u} AS {h}"))).collect();
        if items.is_empty() {
            return "SELECT 1 AS __pondra_one".to_string(); // (a side the query reads nothing of: one row, so a join keeps the others)
        }
        let w = kept.map(|w| format!(" WHERE {}", crate::text::print(w))).unwrap_or_default();
        let g = if dims.is_empty() { String::new() } else { format!(" GROUP BY {}", dims.join(", ")) };
        format!("SELECT {} FROM {}{w}{g}", items.join(", "), side.name)
    }
}

/// A column reference's qualifier (if any) and column.
fn parts(e: &Expr) -> Option<(Option<String>, String)> {
    match e {
        Expr::Identifier(c) => Some((None, text::ident(c))),
        Expr::CompoundIdentifier(p) => match p.as_slice() {
            [.., q, c] => Some((Some(text::ident(q)), text::ident(c))),
            _ => None,
        },
        _ => None,
    }
}

/// The name an item gives its column.
fn output_name(i: &SelectItem) -> Option<String> {
    match i {
        SelectItem::ExprWithAlias { alias, .. } => Some(text::ident(alias)),
        SelectItem::UnnamedExpr(e) => Some(unnamed(e)),
        _ => None,
    }
}

/// The name of an item without an alias: a column's, a measure's for `MEASURE(m)`, else the expression as written.
fn unnamed(e: &Expr) -> String {
    if let Some((_, c)) = parts(e) {
        return c;
    }
    if let Some((_, m)) = measures::measure_arg(e).and_then(parts) {
        return m;
    }
    crate::at::shown(&e.to_string())
}

// `pondra.bus_matrix()` (Trellis T6).

/// `pondra.bus_matrix()`: the views with measures as rows, the keys their dimensions link to as columns (a key by its
/// table's name, or `table.column` when two keys of one table are linked), each cell the dimension that links to it.
/// From the same links a drill-across joins on (`Definition::links`). `seen`: the views the asker may read.
pub(crate) fn matrix(views: &HashMap<String, Arc<Definition>>, seen: &dyn Fn(&str) -> bool) -> String {
    let mut rows: Vec<(&String, &Arc<Definition>)> = views.iter().filter(|(n, _)| seen(n)).collect();
    rows.order_by(|a, b| a.0.cmp(b.0));
    let keys: BTreeSet<&str> = rows.iter().flat_map(|(_, d)| d.links.iter().map(|(_, k)| k.as_str())).collect();
    let table = |k: &str| k.rsplit_once('.').map_or(k, |(t, _)| t).to_string();
    let column = |k: &str| match keys.iter().filter(|x| table(x) == table(k)).count() {
        1 => table(k),
        _ => k.to_string(),
    };
    let quoted = |c: &str| format!("\"{}\"", c.replace('"', "\"\""));
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let names: Vec<String> = ["view".to_string(), "measures".to_string()].into_iter().chain(keys.iter().map(|k| column(k))).map(|c| quoted(&c)).collect();
    if rows.is_empty() {
        return format!("SELECT {} WHERE false", names.iter().map(|n| format!("CAST(NULL AS VARCHAR) AS {n}")).collect::<Vec<_>>().join(", "));
    }
    let values: Vec<String> = rows
        .iter()
        .map(|(n, d)| {
            let measures = d.shown().map(String::as_str).collect::<Vec<_>>().join(", ");
            let cells = keys.iter().map(|k| {
                let dims: Vec<&str> = d.links.iter().filter(|(_, x)| x == k).map(|(n, _)| n.as_str()).collect();
                if dims.is_empty() { "CAST(NULL AS VARCHAR)".to_string() } else { lit(&dims.join(", ")) }
            });
            format!("({})", [lit(n), lit(&measures)].into_iter().chain(cells).collect::<Vec<_>>().join(", "))
        })
        .collect();
    format!("SELECT * FROM (VALUES {}) AS bus_matrix ({})", values.join(", "), names.join(", "))
}

/// Does a statement read `pondra.bus_matrix(…)`?
pub(crate) fn matrix_asked(stmts: &[ast::Statement]) -> bool {
    stmts.iter().any(|s| {
        crate::walk::visit_relations(s, |n| if text::object(n).eq_ignore_ascii_case("pondra.bus_matrix") { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
    })
}

/// Each `pondra.bus_matrix()` the statements read, as its rows (`matrix`).
pub(crate) fn matrix_in(stmts: &mut [ast::Statement], views: &HashMap<String, Arc<Definition>>, seen: &dyn Fn(&str) -> bool) -> Result<bool> {
    struct Calls<'a> {
        sql: &'a str,
        changed: bool,
    }
    impl ast::VisitorMut for Calls<'_> {
        type Break = anyhow::Error;
        fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<anyhow::Error> {
            let TableFactor::Table { name, args: Some(args), alias, .. } = t else { return ControlFlow::Continue(()) };
            if !text::object(name).eq_ignore_ascii_case("pondra.bus_matrix") {
                return ControlFlow::Continue(());
            }
            if !args.args.is_empty() {
                return ControlFlow::Break(coded("42601", "pondra.bus_matrix() takes no arguments: it lists every view with measures you may read"));
            }
            let q = match crate::expander::parse_query(self.sql) {
                Ok(q) => q,
                Err(e) => return ControlFlow::Break(e),
            };
            let alias = alias.take().or_else(|| Some(ast::TableAlias { explicit: true, name: ast::Ident::new("bus_matrix"), columns: vec![], at: None }));
            *t = TableFactor::Derived { lateral: false, subquery: Box::new(q), alias, sample: None };
            self.changed = true;
            ControlFlow::Continue(())
        }
    }
    let sql = matrix(views, seen);
    let mut calls = Calls { sql: &sql, changed: false };
    for stmt in stmts.iter_mut() {
        if let ControlFlow::Break(e) = crate::walk::visit_mut(stmt, &mut calls) {
            return Err(e);
        }
    }
    Ok(calls.changed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    fn view(sql: &str, links: &[(&str, &str)]) -> Arc<Definition> {
        let stored = crate::parsed::read(sql).expect("reads").iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; ");
        let mut d = Definition::parse(&stored).expect("parses").expect("has measures");
        d.links = links.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
        Arc::new(d)
    }

    /// The rows of an answer, each as text, sorted: its column names aside.
    async fn rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches).expect("formats").to_string();
        let mut lines: Vec<String> = text.lines().skip(3).filter(|l| !l.starts_with('+')).map(|l| l.split('|').map(str::trim).collect::<Vec<_>>().join("|")).collect();
        lines.sort();
        lines
    }

    /// Two views with measures joined on a dimension both link to one key: each view's measures at the query's grain, the
    /// answers joined as the join is written; a WHERE on the shared dimension filters both; a measure at another context
    /// is worked out on its own view. Joins no fact allows, and a view's own column in WHERE or GROUP BY, are refused by
    /// name; `pondra.bus_matrix()` lists the same links.
    #[tokio::test]
    async fn views_with_measures_join_at_the_querys_grain() {
        let ctx = SessionContext::new();
        // (north sells 30 and has 3 tickets; south sells 5 and has none; east has 1 ticket and no sales)
        for t in [
            "CREATE TABLE o AS SELECT * FROM (VALUES ('north', 'web', 10.0), ('north', 'shop', 20.0), ('south', 'web', 5.0)) AS t(region, channel, amount)",
            "CREATE TABLE k AS SELECT * FROM (VALUES ('north', 1), ('north', 2), ('north', 3), ('east', 4)) AS t(area, id)",
        ] {
            ctx.sql(t).await.expect("made").collect().await.expect("made");
        }
        let sales = view("SELECT region, channel, sum(amount) AS MEASURE revenue, count(*) AS MEASURE orders FROM o", &[("region", "regions.code")]);
        let support = view("SELECT area, count(*) AS MEASURE tickets FROM k", &[("area", "regions.code")]);
        let loose = view("SELECT area, count(*) AS MEASURE calls FROM k", &[]);
        let other = view("SELECT area, count(*) AS MEASURE visits FROM k", &[("area", "areas.id")]);
        let views: HashMap<String, Arc<Definition>> = [("sales", &sales), ("support", &support), ("loose", &loose), ("other", &other)].into_iter().map(|(n, d)| (n.to_string(), d.clone())).collect();
        let run = |sql: &str| -> Result<String> {
            let mut stmts = crate::parsed::read(sql)?;
            let found = |n: &ObjectName| views.get(&text::object(n)).cloned();
            measures::rewrite_with(&mut stmts, &found, &|_: &str| false)?;
            Ok(stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; "))
        };
        for (query, by_hand) in [
            ("SELECT region, revenue, tickets FROM sales FULL JOIN support ON sales.region = support.area GROUP BY region",
             "SELECT * FROM (VALUES ('north', 30.0, 3), ('south', 5.0, NULL), ('east', NULL, 1))"),
            ("SELECT s.region, s.revenue, t.tickets FROM sales s JOIN support t ON s.region = t.area GROUP BY s.region", "SELECT 'north', 30.0, 3"),
            ("SELECT region, revenue, tickets FROM sales LEFT JOIN support ON region = area GROUP BY region",
             "SELECT * FROM (VALUES ('north', 30.0, 3), ('south', 5.0, NULL))"),
            ("SELECT area, MEASURE(sales.revenue), MEASURE(support.tickets) FROM sales RIGHT JOIN support ON region = area GROUP BY 1",
             "SELECT * FROM (VALUES ('north', 30.0, 3), ('east', NULL, 1))"),
            // (a WHERE on the shared dimension filters both views; an expression over both; the items' dimension groups)
            ("SELECT area, revenue / tickets AS per_ticket FROM sales FULL JOIN support ON region = area WHERE area <> 'south'",
             "SELECT * FROM (VALUES ('north', 10.0), ('east', CAST(NULL AS DOUBLE)))"),
            ("SELECT revenue, tickets FROM sales JOIN support ON region = area", "SELECT 35.0, 4"),
            ("SELECT region, revenue / revenue AT (ALL region) AS share, tickets FROM sales JOIN support ON region = area GROUP BY region",
             "SELECT 'north', 30.0 / 35.0, 3"),
            ("SELECT region, revenue FROM sales FULL JOIN support ON region = area GROUP BY region HAVING tickets > 2 ORDER BY revenue DESC LIMIT 5",
             "SELECT 'north', 30.0"),
        ] {
            let sql = run(query).unwrap_or_else(|e| panic!("{query}: {e}"));
            assert_eq!(rows(&ctx, &sql).await, rows(&ctx, by_hand).await, "{query}\n{sql}");
        }
        let refused = |sql: &str| run(sql).expect_err(sql).to_string();
        let r = refused("SELECT region, revenue, calls FROM sales JOIN loose ON region = area GROUP BY region");
        assert!(r.contains("loose.area has no link to regions.code, as sales.region has: ALTER VIEW loose ADD FOREIGN KEY (area) REFERENCES regions (code) NOT ENFORCED"), "{r}");
        let r = refused("SELECT area, calls, visits FROM loose JOIN other USING (area) GROUP BY area");
        assert!(r.contains("loose.area has no link to areas.id, as other.area has"), "{r}");
        let r = refused("SELECT region, revenue, visits FROM sales JOIN other ON region = area GROUP BY region");
        assert!(r.contains("sales.region links to regions.code and other.area to areas.id, two dimensions"), "{r}");
        let r = refused("SELECT region, revenue, tickets FROM sales JOIN support ON region = area WHERE channel = 'web' GROUP BY region");
        assert!(r.contains("WHERE sales.channel: channel is a dimension of sales alone") && r.contains("WITH sales_kept AS (SELECT * FROM sales WHERE channel = …)"), "{r}");
        let r = refused("SELECT channel, revenue, tickets FROM sales JOIN support ON region = area GROUP BY channel");
        assert!(r.contains("GROUP BY sales.channel"), "{r}");
        assert!(refused("SELECT region, revenue FROM sales JOIN support ON region = area WHERE revenue > 1 GROUP BY region").contains("measure revenue has no value per row"));
        assert!(refused("SELECT region, count(*) FROM sales JOIN support ON region = area GROUP BY region").contains("count(*) over views with measures joined to each other"));
        assert!(refused("SELECT * FROM sales JOIN support ON region = area").contains("a * can't be used"));
        assert!(refused("SELECT region, revenue FROM sales JOIN support ON region < area GROUP BY region").contains("join on equal dimensions"));
        assert!(refused("SELECT region, revenue FROM sales JOIN support ON region = area JOIN support ON region = area GROUP BY region").contains("support is read twice"));
        // (a view joined to a table is one view's question, refused as before)
        assert!(refused("SELECT region, revenue FROM sales JOIN o USING (region) GROUP BY region").contains("reads its view alone"));
        // the bus matrix: a row per view, a column per key, each cell the dimension that links to it
        let m = matrix(&views, &|n| n != "other");
        assert_eq!(rows(&ctx, &format!("SELECT \"view\", measures, regions FROM ({m})")).await, ["|loose|calls||", "|sales|revenue, orders|region|", "|support|tickets|area|"]);
        assert!(!m.contains("areas"), "{m}");
        assert_eq!(rows(&ctx, &matrix(&views, &|_| false)).await.len(), 0);
    }
}
