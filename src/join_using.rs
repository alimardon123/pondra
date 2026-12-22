//! `a RIGHT JOIN b USING (k)`, `a FULL JOIN b USING (k)` and the same joins NATURAL, as Postgres and DuckDB answer them.
//! Such a join has one column `k`: the right side's (RIGHT), or whichever side has the row (FULL). DataFusion reads the left
//! side's for it, so a row only the right side has showed a NULL key, and a WHERE, a GROUP BY or the next join by `k` lost
//! it. A SELECT over one is written out here: each USING and NATURAL of its FROM as an ON, `k` alone as what it is
//! (`coalesce(a.k, b.k)`), and `*` as its columns, which are asked for first (`asks`). The order stays: the one column stands
//! where the left side has it. A FROM of other joins only is left as written.
use crate::asks::{Ask, Asking, Asks, Column};
use crate::text::ident;
use anyhow::{bail, Result};
use datafusion::sql::sqlparser::ast::*;
use std::collections::HashMap;
use std::ops::ControlFlow;

/// The front's look, by the text.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "join_using.forms", order: 33, words: vec!["using", "natural"], marks: vec![], literals: false, run: crate::passes::Run::Wants(|sql| crate::text::has_word_ci(sql, &["right", "full"])) }
}

pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "join_using.rewrite", order: 57, looks: &["join_using.forms"], run: tree } }

fn tree<'a>(host: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut joins = Joins::default();
        crate::asks::walk(host, stmts, &mut joins).await?;
        Ok(joins.changed)
    })
}

/// A column a FROM gives: the name a SELECT reads it by, and what it is. That is one table's column, or, for a column
/// USING made of two, each side's that may hold it, the first with a value.
#[derive(Clone)]
struct Given {
    name: String,
    of: Vec<Expr>,
    /// Is it one USING made, which has no table?
    one: bool,
}

impl Given {
    fn value(&self) -> Expr {
        match self.of.as_slice() {
            [e] => e.clone(),
            of => crate::text::function("coalesce", of.to_vec()),
        }
    }
}

#[derive(Default)]
struct Joins {
    asks: Asks,
    /// The columns of each SELECT the walk is inside, one list for each table of its FROM (`tables`); none for one left as written.
    selects: Vec<Option<Vec<Vec<Given>>>>,
    /// What each query the walk is inside reads by name alone, once its one SELECT is written out.
    queries: Vec<HashMap<String, Expr>>,
    changed: bool,
}

impl Asking for Joins {
    fn asks(&mut self) -> &mut Asks { &mut self.asks }
}

impl VisitorMut for Joins {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.enter(q);
        self.queries.push(HashMap::new());
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.leave();
        let names = self.queries.pop().unwrap_or_default();
        // (an ORDER BY of one SELECT reads its FROM's columns too; a UNION's, or a query's in parentheses, only the answer's)
        if let (false, SetExpr::Select(s), Some(OrderBy { kind: OrderByKind::Expressions(keys), .. })) = (names.is_empty(), &*q.body, &mut q.order_by) {
            let answered: Vec<String> = s.projection.iter().filter_map(answers).collect();
            for k in keys {
                if !matches!(&k.expr, Expr::Identifier(i) if answered.contains(&ident(i))) {
                    alone(&mut k.expr, &names);
                }
            }
        }
        ControlFlow::Continue(())
    }

    /// A join in parentheses with a name, `(a FULL JOIN b USING (k)) AS j`, is a query of all its columns.
    fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<anyhow::Error> {
        if let TableFactor::NestedJoin { table_with_joins, alias: alias @ Some(_) } = t {
            if wants(table_with_joins) {
                let all = SelectItem::Wildcard(WildcardAdditionalOptions::default());
                let q = crate::text::query_of(crate::text::select_of(vec![all], vec![(**table_with_joins).clone()], None));
                *t = TableFactor::Derived { lateral: false, subquery: Box::new(q), alias: alias.take(), sample: None };
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
        if !s.from.iter().any(wants) {
            self.selects.push(None);
            return ControlFlow::Continue(());
        }
        let mut tables = Vec::new();
        s.from.iter_mut().for_each(|t| tables_of(t, &mut tables));
        // (one probe for all: its columns come table by table, each under the name the SELECT reads it by)
        let probe = self.asks.over(format!("SELECT * FROM {} LIMIT 0", tables.iter().map(|t| crate::text::print(&**t)).collect::<Vec<_>>().join(" CROSS JOIN ")));
        let n = tables.len();
        let given = match self.asks.ask(|| Ask::Columns(probe)).map(|cols| by_table(cols, n)).transpose() {
            Ok(given) => given,
            Err(e) => return ControlFlow::Break(e),
        };
        self.selects.push(given);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
        let Some(tables) = self.selects.pop().flatten() else { return ControlFlow::Continue(()) };
        self.changed = true;
        match written(s, tables) {
            Ok(names) => {
                if let Some(q) = self.queries.last_mut() {
                    *q = names;
                }
                ControlFlow::Continue(())
            }
            Err(e) => ControlFlow::Break(e),
        }
    }
}

/// Does a FROM item join by a RIGHT or a FULL JOIN whose condition is USING or NATURAL?
fn wants(t: &TableWithJoins) -> bool {
    let nested = |t: &TableFactor| matches!(t, TableFactor::NestedJoin { table_with_joins, alias: None } if wants(table_with_joins));
    nested(&t.relation)
        || t.joins.iter().any(|j| nested(&j.relation) || matches!(&j.join_operator, JoinOperator::Right(c) | JoinOperator::RightOuter(c) | JoinOperator::FullOuter(c) if matches!(c, JoinConstraint::Using(_) | JoinConstraint::Natural)))
}

/// The tables and subqueries a FROM item joins, in order, those of a join in parentheses too. A subquery with no name gets
/// one, since its columns are written with it from now on.
fn tables_of<'a>(t: &'a mut TableWithJoins, out: &mut Vec<&'a mut TableFactor>) {
    for t in std::iter::once(&mut t.relation).chain(t.joins.iter_mut().map(|j| &mut j.relation)) {
        match t {
            TableFactor::NestedJoin { table_with_joins, alias: None } => tables_of(table_with_joins, out),
            t => {
                if let TableFactor::Derived { alias: alias @ None, .. } = t {
                    *alias = Some(TableAlias { explicit: true, name: Ident::new(format!("__side{}", out.len())), columns: vec![], at: None });
                }
                out.push(t);
            }
        }
    }
}

/// The probe's columns by table.
fn by_table(cols: Vec<Column>, tables: usize) -> Result<Vec<Vec<Given>>> {
    let mut out: Vec<(String, Vec<Given>)> = Vec::new();
    for c in cols {
        let table = c.table.unwrap_or_default();
        let given = Given { of: vec![Expr::CompoundIdentifier(vec![Ident::with_quote('"', &table), Ident::with_quote('"', &c.name)])], name: c.name, one: false };
        match out.last_mut() {
            Some((t, cols)) if *t == table => cols.push(given),
            _ => out.push((table, vec![given])),
        }
    }
    if out.len() != tables || out.iter().any(|(t, _)| t.is_empty()) {
        bail!(crate::codes::coded("0A000", "a RIGHT or FULL JOIN … USING needs a name for each table it joins; give each one an alias (FROM a AS x FULL JOIN b AS y USING (k))"));
    }
    Ok(out.into_iter().map(|(_, cols)| cols).collect())
}

/// Writes out a SELECT over such joins; what each name it reads alone is, for its query's ORDER BY.
fn written(s: &mut Select, tables: Vec<Vec<Given>>) -> Result<HashMap<String, Expr>> {
    if crate::friendly::by_place(s) {
        bail!(crate::codes::coded("0A000", "COLUMNS(…) and #n over a RIGHT or FULL JOIN … USING aren't supported; name the columns, or join with ON"));
    }
    let mut tables = tables.into_iter();
    let mut all = Vec::new();
    for t in s.from.iter_mut() {
        all.extend(joined(t, &mut tables)?);
    }
    let names = by_name(&all);
    let from = std::mem::take(&mut s.from); // (its conditions are written, and its subqueries read their own FROMs)
    let mut items = Vec::new();
    for mut item in std::mem::take(&mut s.projection) {
        match &mut item {
            SelectItem::Wildcard(o) => {
                items.extend(crate::friendly::star(o, all.iter().map(|g| (g.name.clone(), g.value())))?.into_iter().map(|i| match i {
                    // (a table's own column under its own name needs none, and two tables may each have one)
                    SelectItem::ExprWithAlias { expr: Expr::CompoundIdentifier(p), alias } if !one(&all, &alias) && p.last().is_some_and(|c| c.value == alias.value) => SelectItem::UnnamedExpr(Expr::CompoundIdentifier(p)),
                    i => i,
                }));
                continue;
            }
            // (a column of the answer keeps the name it was written as)
            SelectItem::UnnamedExpr(e) => {
                let was = if let Expr::Identifier(i) = &*e { ident(i) } else { e.to_string() };
                if alone(e, &names) {
                    item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::with_quote('"', was) };
                }
            }
            _ => {}
        }
        items.push(item);
    }
    s.projection = items;
    alone(s, &names);
    s.from = from;
    Ok(names)
}

/// Is a column of this name one USING made?
fn one(all: &[Given], name: &Ident) -> bool { all.iter().any(|g| g.one && g.name == name.value) }

/// What each column USING made is, by its name: the ones a name alone reads. One that another column shares its name with is
/// read by neither, as Postgres has it: the planner refuses the name as ambiguous.
fn by_name(all: &[Given]) -> HashMap<String, Expr> {
    all.iter().filter(|g| g.one && all.iter().filter(|o| o.name == g.name).count() == 1).map(|g| (g.name.clone(), g.value())).collect()
}

/// A FROM item's columns, its joins' conditions written as ON.
fn joined(t: &mut TableWithJoins, tables: &mut std::vec::IntoIter<Vec<Given>>) -> Result<Vec<Given>> {
    let mut side = |t: &mut TableFactor| match t {
        TableFactor::NestedJoin { table_with_joins, alias: None } => joined(table_with_joins, tables),
        _ => Ok(tables.next().unwrap_or_default()),
    };
    let mut left = side(&mut t.relation)?;
    for j in t.joins.iter_mut() {
        let right = side(&mut j.relation)?;
        left = join(&mut j.join_operator, left, right)?;
    }
    Ok(left)
}

/// The columns of `left` joined with `right`, the condition written as ON.
fn join(op: &mut JoinOperator, mut left: Vec<Given>, mut right: Vec<Given>) -> Result<Vec<Given>> {
    use JoinOperator::*;
    enum Of {
        Left,
        Right,
        Both,
    }
    let holds = match op {
        Right(_) | RightOuter(_) => Of::Right,
        FullOuter(_) => Of::Both,
        _ => Of::Left,
    };
    let (one_sided, right_sided) = (matches!(op, Semi(_) | LeftSemi(_) | Anti(_) | LeftAnti(_)), matches!(op, RightSemi(_) | RightAnti(_)));
    let condition = match op {
        Join(c) | Inner(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c) | FullOuter(c) | CrossJoin(c) | Semi(c) | LeftSemi(c) | RightSemi(c) | Anti(c) | LeftAnti(c) | RightAnti(c) | StraightJoin(c) => Some(c),
        AsOf { constraint: JoinConstraint::Using(_) | JoinConstraint::Natural, .. } => {
            bail!(crate::codes::coded("0A000", "an ASOF JOIN … USING beside a RIGHT or FULL JOIN … USING isn't supported; write its keys with ON"))
        }
        _ => None,
    };
    let names: Vec<String> = match &condition {
        Some(JoinConstraint::Using(names)) => names.iter().filter_map(|n| n.0.last().and_then(|p| p.as_ident()).map(ident)).collect(),
        Some(JoinConstraint::Natural) => left.iter().filter(|l| right.iter().any(|r| r.name == l.name)).map(|l| l.name.clone()).collect(),
        _ => {
            let both: Vec<Given> = left.iter().chain(&right).cloned().collect();
            alone(op, &by_name(&both));
            return Ok(if one_sided { left } else if right_sided { right } else { both });
        }
    };
    let mut on: Option<Expr> = None;
    for name in names {
        let (l, r) = (place(&left, &name, "left")?, place(&right, &name, "right")?);
        let same = Expr::BinaryOp { left: Box::new(left[l].value()), op: BinaryOperator::Eq, right: Box::new(right[r].value()) };
        on = Some(match on {
            None => same,
            Some(on) => Expr::BinaryOp { left: Box::new(on), op: BinaryOperator::And, right: Box::new(same) },
        });
        if right_sided {
            continue;
        }
        let other = right.remove(r);
        let given = &mut left[l];
        given.one = true;
        match holds {
            Of::Left => {}
            Of::Right => given.of = other.of,
            Of::Both => given.of.extend(other.of),
        }
    }
    if let Some(c) = condition {
        *c = JoinConstraint::On(on.unwrap_or_else(|| Expr::value(Value::Boolean(true)))); // (NATURAL with no name in common)
    }
    if right_sided {
        return Ok(right);
    }
    if !one_sided {
        left.append(&mut right);
    }
    Ok(left)
}

/// Where a side of a join has USING's column.
fn place(cols: &[Given], name: &str, side: &str) -> Result<usize> {
    let mut at = cols.iter().enumerate().filter(|(_, c)| c.name == name).map(|(i, _)| i);
    match (at.next(), at.next()) {
        (Some(i), None) => Ok(i),
        (None, _) => bail!(crate::codes::coded("42703", format!("column \"{name}\" specified in USING clause does not exist in {side} table"))),
        _ => bail!(crate::codes::coded("42702", format!("common column name \"{name}\" appears more than once in {side} table"))),
    }
}

/// The name an item gives its column, when the item says it.
fn answers(i: &SelectItem) -> Option<String> {
    match i {
        SelectItem::ExprWithAlias { alias, .. } => Some(ident(alias)),
        SelectItem::UnnamedExpr(Expr::Identifier(i)) => Some(ident(i)),
        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(p)) => p.last().map(ident),
        _ => None,
    }
}

/// Each of `names` read alone in `node`, outside its subqueries (whose FROMs come first) and where no lambda's parameter
/// has the name, as what it is; whether any was.
fn alone(node: &mut impl VisitMut, names: &HashMap<String, Expr>) -> bool {
    struct Alone<'a> {
        names: &'a HashMap<String, Expr>,
        depth: usize,
        params: Vec<String>,
        any: bool,
    }
    impl VisitorMut for Alone<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.depth += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
            if let Expr::Lambda(l) = e {
                self.params.extend(crate::friendly::lambda_params(l));
            }
            ControlFlow::Continue(())
        }

        fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
            match e {
                Expr::Lambda(l) => self.params.truncate(self.params.len() - crate::friendly::lambda_params(l).len()),
                Expr::Identifier(i) if self.depth == 0 && !self.params.contains(&i.value.to_lowercase()) => {
                    if let Some(is) = self.names.get(&ident(i)) {
                        (*e, self.any) = (is.clone(), true);
                    }
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut a = Alone { names, depth: 0, params: vec![], any: false };
    if !names.is_empty() {
        let _ = crate::walk::visit_mut(node, &mut a);
    }
    a.any
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `sql` written out, with each table's columns as given (`a: id x, b: id y`), in the FROMs' order.
    fn out(sql: &str, tables: &[&str]) -> Result<String> {
        let mut stmts = crate::parsed::read(sql)?;
        let cols = |t: &&str| {
            let (table, cols) = t.split_once(':').unwrap();
            cols.split_whitespace().map(|c| Column { table: Some(table.into()), name: c.into(), numeric: false, sql_type: String::new(), nullable: true, fields: vec![] }).collect::<Vec<_>>()
        };
        // (as many SELECTs as `|` parts)
        let answers = tables.iter().map(|q| q.split(',').map(|t| t.trim()).collect::<Vec<_>>().iter().flat_map(cols).collect()).collect();
        let mut j = Joins { asks: Asks::answered(answers), ..Default::default() };
        for s in stmts.iter_mut() {
            if let ControlFlow::Break(e) = crate::walk::visit_mut(s, &mut j) {
                return Err(e);
            }
        }
        let text = crate::text::print(&stmts[0]);
        assert_eq!(crate::parsed::read(&text)?[0].to_string(), stmts[0].to_string(), "{text}");
        Ok(text.replace('"', ""))
    }

    #[test]
    fn the_one_column_is_the_right_sides_or_either_sides() {
        let two = &["a: id x, b: id y"][..];
        for (sql, want) in [
            ("SELECT id, x, y FROM a RIGHT JOIN b USING (id)", "SELECT b.id AS id, x, y FROM a RIGHT JOIN b ON a.id = b.id"),
            ("SELECT * FROM a FULL JOIN b USING (id)", "SELECT coalesce(a.id, b.id) AS id, a.x, b.y FROM a FULL JOIN b ON a.id = b.id"),
            ("SELECT * FROM a NATURAL FULL JOIN b", "SELECT coalesce(a.id, b.id) AS id, a.x, b.y FROM a FULL JOIN b ON a.id = b.id"),
            ("SELECT a.*, b.id FROM a FULL JOIN b USING (id) WHERE id > 1 ORDER BY id", "SELECT a.*, b.id FROM a FULL JOIN b ON a.id = b.id WHERE coalesce(a.id, b.id) > 1 ORDER BY id"),
            ("SELECT id + 1, count(*) FROM a FULL JOIN b USING (id) GROUP BY id HAVING id < 9 ORDER BY id + 1, id", "SELECT coalesce(a.id, b.id) + 1 AS id + 1, count(*) FROM a FULL JOIN b ON a.id = b.id GROUP BY coalesce(a.id, b.id) HAVING coalesce(a.id, b.id) < 9 ORDER BY coalesce(a.id, b.id) + 1, coalesce(a.id, b.id)"),
            // (a lambda's own `id`, a subquery's, and an ORDER BY of the answer's name)
            ("SELECT x AS id, list_transform(y, id -> id + 1), (SELECT max(id) FROM c) FROM a FULL JOIN b USING (id) ORDER BY id", "SELECT x AS id, list_transform(y, id -> id + 1), (SELECT max(id) FROM c) FROM a FULL JOIN b ON a.id = b.id ORDER BY id"),
            ("SELECT * EXCLUDE (id, y) REPLACE (x + id AS x) FROM a RIGHT JOIN b USING (id)", "SELECT x + b.id AS x FROM a RIGHT JOIN b ON a.id = b.id"),
            // (left as written: DataFusion has these right)
            ("SELECT * FROM a LEFT JOIN b USING (id)", "SELECT * FROM a LEFT JOIN b USING(id)"),
            ("SELECT * FROM a FULL JOIN b ON a.id = b.id", "SELECT * FROM a FULL JOIN b ON a.id = b.id"),
        ] {
            assert_eq!(out(sql, two).unwrap(), want, "{sql}");
        }
    }

    #[test]
    fn a_chain_joins_by_the_one_column() {
        let three = &["a: id x, b: id y, c: id z"][..];
        for (sql, want) in [
            ("SELECT * FROM a FULL JOIN b USING (id) FULL JOIN c USING (id)", "SELECT coalesce(a.id, b.id, c.id) AS id, a.x, b.y, c.z FROM a FULL JOIN b ON a.id = b.id FULL JOIN c ON coalesce(a.id, b.id) = c.id"),
            ("SELECT id FROM a RIGHT JOIN b USING (id) LEFT JOIN c USING (id)", "SELECT b.id AS id FROM a RIGHT JOIN b ON a.id = b.id LEFT JOIN c ON b.id = c.id"),
            ("SELECT id FROM a FULL JOIN (b JOIN c USING (id)) USING (id)", "SELECT coalesce(a.id, b.id) AS id FROM a FULL JOIN (b JOIN c ON b.id = c.id) ON a.id = b.id"),
            ("SELECT * FROM a FULL JOIN b USING (id) JOIN c ON id = z", "SELECT coalesce(a.id, b.id) AS id, a.x, b.y, c.id, c.z FROM a FULL JOIN b ON a.id = b.id JOIN c ON id = z"),
            ("SELECT * FROM a FULL JOIN b USING (id) SEMI JOIN c USING (id)", "SELECT coalesce(a.id, b.id) AS id, a.x, b.y FROM a FULL JOIN b ON a.id = b.id SEMI JOIN c ON coalesce(a.id, b.id) = c.id"),
        ] {
            assert_eq!(out(sql, three).unwrap(), want, "{sql}");
        }
        let code = |sql: &str, t: &str| crate::codes::of(&out(sql, &[t]).unwrap_err());
        assert_eq!(code("SELECT 1 FROM a FULL JOIN b USING (nope)", "a: id, b: id"), "42703");
        assert_eq!(code("SELECT 1 FROM (a JOIN b ON true) FULL JOIN c USING (id)", "a: id, b: id, c: id"), "42702");
        assert_eq!(code("SELECT 1 FROM f(1) FULL JOIN b USING (id)", "b: id"), "0A000");
    }

    #[test]
    fn a_subquery_or_a_join_with_a_name_is_a_table_of_its_own() {
        // (the join in parentheses has a name, so it is a query, which is asked after the FROM it stands in)
        assert_eq!(
            out("SELECT j.id FROM (a FULL JOIN b USING (id)) AS j RIGHT JOIN c USING (id)", &["j: id x y, c: id", "a: id x, b: id y"]).unwrap(),
            "SELECT j.id FROM (SELECT coalesce(a.id, b.id) AS id, a.x, b.y FROM a FULL JOIN b ON a.id = b.id) AS j RIGHT JOIN c ON j.id = c.id"
        );
        assert_eq!(
            out("SELECT id FROM (SELECT 1 AS id) RIGHT JOIN b USING (id)", &["__side0: id, b: id"]).unwrap(),
            "SELECT b.id AS id FROM (SELECT 1 AS id) AS __side0 RIGHT JOIN b ON __side0.id = b.id"
        );
    }
}
