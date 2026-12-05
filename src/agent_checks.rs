//! The checks on a query's SQL (semantic S3-7): what a query may say that its answer doesn't mean, told as a notice, or
//! refused under `MEASURE_CHECKS ERROR`. Two are looked for here. An aggregate that counts a row of one table once per row
//! of another it joins to (a fan-out: `sum(o.amount)` over `orders o JOIN lines l ON l.order_id = o.id`, where
//! `lines.order_id` is a foreign key to `orders.id`, so each order is counted once per line). And an aggregate that is,
//! by its text, a measure a view with measures already has (`sum(amount)` over `orders` when `sales` has
//! `sum(amount) AS MEASURE revenue` over `orders`): the answer is right, but the measure is the one to ask for.
//! Only key facts say a join is one to many, so a join no fact speaks of is never told. The pass never changes the tree.

use crate::front::{Facts, Front, TreePass};
use crate::measures::{last_part, Definition};
use crate::table_record::{Constraint, Kind};
use crate::text;
use crate::users::Checks;
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, DuplicateTreatment, Expr, JoinConstraint, JoinOperator, Select, SelectItem, SetExpr, Statement, TableFactor, Visitor};
use futures::future::BoxFuture;
use regex::Regex;
use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

/// The aggregates that count each of a row's values once per row they meet, so a join that repeats a row counts it again
/// (`fan_out`), and that a measure may be the hand-computed form of (`hand_measures`). `min`, `max` and the rest say the
/// same whatever is repeated, so they are not here.
const COUNTING: &[&str] = &["sum", "avg", "count", "string_agg", "array_agg", "listagg", "group_concat"];

/// The look of `tree_pass`: a text with a JOIN (or a comma between two FROM items) and a call of one of `COUNTING`.
pub(crate) fn look() -> crate::passes::Pass {
    // (`from` is a trigger too: a comma join has no word of its own, so every FROM text is asked, and the look says yes only to a join or a comma between items with a call)
    crate::passes::Pass { name: "agent_checks.joins", order: 46, words: vec!["join", "from"], marks: vec![], run: crate::passes::Run::Wants(joins) }
}

/// Does `sql` join two things and call one of `COUNTING`? A comma between two items after a FROM counts as a join.
fn joins(sql: &str) -> bool {
    static CALL: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!(r"(?i)\b({})\s*\(", COUNTING.join("|"))).expect("a regex"));
    static JOINED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bjoin\b|\bfrom\s+[^;()]*?\w\s*,\s*\w").expect("a regex"));
    CALL.is_match(sql) && JOINED.is_match(sql)
}

/// The pass (`agent_checks.check`): it reads each query of the statements and tells what `fan_out` and `hand_measures`
/// find in it, under the lake's `MEASURE_CHECKS` level (`Checks`): a notice for each, or the first refused with SQLSTATE 42000.
pub(crate) fn tree_pass() -> TreePass {
    TreePass { name: "agent_checks.check", order: 17, looks: &["agent_checks.joins"], run: tree }
}

fn tree<'a, 'f>(front: &'a (dyn Front + 'static), stmts: &'a mut [Statement], facts: &'a Facts<'f>) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let level = front.measure_checks();
        if matches!(level, Checks::Off) {
            return Ok(false);
        }
        let mut found = Vec::new();
        for stmt in stmts.iter() {
            if !matches!(stmt, Statement::Query(_)) {
                continue;
            }
            let mut selects = Selects(vec![]);
            let _ = crate::walk::visit(stmt, &mut selects); // (every SELECT of the query: its CTEs and subqueries too)
            for select in &selects.0 {
                // (a join's keys are read only where there are two items to join)
                let tables: BTreeSet<String> = items(select).into_iter().filter_map(|(_, t)| t).collect();
                let keyed = if tables.len() >= 2 { front.key_facts(tables).await? } else { HashMap::new() };
                found.extend(fan_out(select, &keyed));
                if !facts.measure_views.is_empty() {
                    found.extend(hand_measures(select, &facts.measure_views));
                }
            }
        }
        match level {
            Checks::Off => Ok(false),
            Checks::Notice => {
                for msg in found {
                    crate::routines::heard(crate::answer::Notice::warning(msg));
                }
                Ok(false)
            }
            Checks::Error => match found.into_iter().next() {
                Some(msg) => Err(crate::codes::coded("42000", msg)),
                None => Ok(false),
            },
        }
    })
}

/// Every SELECT of a statement, each as a copy, in the order the walk meets them.
struct Selects(Vec<Select>);

impl Visitor for Selects {
    type Break = ();

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        self.0.push(select.clone());
        ControlFlow::Continue(())
    }
}

/// The FROM items of a select, each by the name the query knows it by (its alias, or its table's last name part), with
/// the table it reads when it is a plain table (`orders o` is `o`, of `orders`). A derived table reads no table.
fn items(select: &Select) -> Vec<(String, Option<String>)> {
    select
        .from
        .iter()
        .flat_map(|f| std::iter::once(&f.relation).chain(f.joins.iter().map(|j| &j.relation)))
        .filter_map(|r| match r {
            TableFactor::Table { name, alias, args, .. } => {
                let known = alias.as_ref().map(|a| text::ident(&a.name)).unwrap_or_else(|| last_part(name));
                Some((known, args.is_none().then(|| text::object(name))))
            }
            TableFactor::Derived { alias: Some(a), .. } => Some((text::ident(&a.name), None)),
            _ => None,
        })
        .collect()
}

/// The last part of a table's name as text (`orders` of `public.orders`), unquoted.
fn last_name(table: &str) -> &str { table.rsplit('.').next().unwrap_or(table).trim_matches('"') }

/// Finding 1: an aggregate over the one side of a one-to-many join. Each equality of two qualified columns (a join's ON, or a
/// WHERE's of a comma join) is read both ways, and `facts` says which way is one to many (`one_to_many`); an aggregate that
/// reads only the one side's columns is then told, since the join repeats each of its rows once per row of the many side.
fn fan_out(select: &Select, facts: &HashMap<String, Vec<Constraint>>) -> Vec<String> {
    let items = items(select);
    let table_of = |alias: &str| items.iter().find(|(n, _)| n == alias).and_then(|(_, t)| t.clone());
    let mut conds: Vec<&Expr> = vec![];
    for from in &select.from {
        for join in &from.joins {
            if let Some(on) = joined_on(&join.join_operator) {
                conjuncts(on, &mut conds);
            }
        }
    }
    if let (Some(w), true) = (&select.selection, select.from.len() >= 2) {
        conjuncts(w, &mut conds);
    }
    let equal: Vec<((String, String), (String, String))> = conds.into_iter().filter_map(equality).collect();
    let mut edges: Vec<Edge> = vec![];
    for ((a, ac), (b, bc)) in &equal {
        let (Some(ta), Some(tb)) = (table_of(a.as_str()), table_of(b.as_str())) else { continue };
        if a == b {
            continue;
        }
        if one_to_many(facts, &ta, ac, &tb, bc) {
            edges.push(Edge { one: a.clone(), one_table: ta.clone(), key: ac.clone(), many_table: tb.clone(), fk: bc.clone() });
        }
        if one_to_many(facts, &tb, bc, &ta, ac) {
            edges.push(Edge { one: b.clone(), one_table: tb, key: bc.clone(), many_table: ta, fk: ac.clone() });
        }
    }
    let mut calls = vec![];
    for e in projected(select).into_iter().chain(select.having.iter()) {
        counting_calls(e, &mut calls);
    }
    let mut out = vec![];
    for f in &calls {
        let Some(alias) = one_alias(f) else { continue };
        if let Some(edge) = edges.iter().find(|e| e.one == alias) {
            out.push(format!(
                "{f} counts each {} row once per {} row: {}.{} is a foreign key to {}.{} (one to many). Add it up before the join, or ask a measure view",
                edge.one_table, edge.many_table, edge.many_table, edge.fk, edge.one_table, edge.key
            ));
        }
    }
    out
}

/// A one-to-many join found by `fan_out`: `one` (of `one_table`, joined on its `key`) to `many_table` on its `fk`.
struct Edge {
    one: String,
    one_table: String,
    key: String,
    many_table: String,
    fk: String,
}

/// Whether `one_table.key = many_table.fk` joins each row of `one_table` to many rows of `many_table`: `one_table` has a
/// PRIMARY KEY or UNIQUE of exactly `key`, and `many_table` a FOREIGN KEY of exactly `fk` that references it, and holds no
/// key of its own on `fk`. Only such facts say so: a join no fact speaks of is not one to many.
fn one_to_many(facts: &HashMap<String, Vec<Constraint>>, one_table: &str, key: &str, many_table: &str, fk: &str) -> bool {
    let keyed = |table: &str, col: &str| {
        facts.get(table).is_some_and(|fs| fs.iter().any(|c| matches!(c.kind, Kind::PrimaryKey | Kind::Unique) && same_cols(&c.columns, &[col])))
    };
    let refers = facts.get(many_table).is_some_and(|fs| {
        fs.iter().any(|c| {
            c.kind == Kind::ForeignKey
                && same_cols(&c.columns, &[fk])
                && matches!(&c.references, Some((t, cols)) if last_name(t).eq_ignore_ascii_case(last_name(one_table)) && same_cols(cols, &[key]))
        })
    });
    keyed(one_table, key) && refers && !keyed(many_table, fk)
}

/// Whether a constraint's columns are exactly `want`, in order, names aside of case.
fn same_cols(have: &[String], want: &[&str]) -> bool {
    have.len() == want.len() && have.iter().zip(want).all(|(h, w)| h.eq_ignore_ascii_case(w))
}

/// The condition of a join that has one, for the joins that match a row on it (inner, left, right, full, and a plain JOIN).
fn joined_on(op: &JoinOperator) -> Option<&Expr> {
    match op {
        JoinOperator::Join(JoinConstraint::On(e))
        | JoinOperator::Inner(JoinConstraint::On(e))
        | JoinOperator::Left(JoinConstraint::On(e))
        | JoinOperator::LeftOuter(JoinConstraint::On(e))
        | JoinOperator::Right(JoinConstraint::On(e))
        | JoinOperator::RightOuter(JoinConstraint::On(e))
        | JoinOperator::FullOuter(JoinConstraint::On(e)) => Some(e),
        _ => None,
    }
}

/// The parts of a condition joined by AND, each one left as it is.
fn conjuncts<'e>(e: &'e Expr, out: &mut Vec<&'e Expr>) {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        Expr::Nested(inner) => conjuncts(inner, out),
        _ => out.push(e),
    }
}

/// `a.x = b.y` as its two sides, each a (alias, column) pair in text's form, when both sides are qualified columns.
fn equality(e: &Expr) -> Option<((String, String), (String, String))> {
    let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = e else { return None };
    Some((qualified(left)?, qualified(right)?))
}

/// A column qualified by one name (`o.id`), as (name, column) in text's form.
fn qualified(e: &Expr) -> Option<(String, String)> {
    match e {
        Expr::CompoundIdentifier(p) if p.len() == 2 => Some((text::ident(&p[0]), text::ident(&p[1]))),
        _ => None,
    }
}

/// The expressions a select's items show (`SELECT a, b AS c`).
fn projected(select: &Select) -> Vec<&Expr> {
    select
        .projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
            _ => None,
        })
        .collect()
}

/// The calls of `COUNTING` in an expression, each not DISTINCT and not over a subquery (`count(DISTINCT x)` counts a
/// value once, whatever it meets; `count(*)` reads no column and is none of its items either).
fn counting_calls(e: &Expr, out: &mut Vec<ast::Function>) {
    let _ = crate::walk::visit_expressions(e, |x| {
        if let Expr::Function(f) = x {
            let name = text::object(&f.name).to_lowercase();
            let distinct = matches!(&f.args, ast::FunctionArguments::List(l) if matches!(l.duplicate_treatment, Some(DuplicateTreatment::Distinct)));
            if COUNTING.contains(&name.as_str()) && matches!(&f.args, ast::FunctionArguments::List(_)) && !distinct {
                out.push(f.clone());
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// The one alias every column of an aggregate's arguments is qualified by, when there is one and no column is bare (a
/// bare column could be of any item, so the pass can't tell which one an aggregate reads).
fn one_alias(f: &ast::Function) -> Option<String> {
    let e = Expr::Function(f.clone());
    let (mut quals, mut bare) = (BTreeSet::new(), false);
    let _ = crate::walk::visit_expressions(&e, |x| {
        match x {
            Expr::Identifier(_) => bare = true,
            Expr::CompoundIdentifier(p) if p.len() == 2 => {
                quals.insert(text::ident(&p[0]));
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    match (bare, quals.len()) {
        (false, 1) => quals.into_iter().next(),
        _ => None,
    }
}

/// Finding 2: an aggregate over one table `t` whose text, with every qualifier cut, is a measure's expression of a view
/// with measures over `t` alone (no FROM but `t`, no WHERE of its own). A query that reads such a view itself is not told.
fn hand_measures(select: &Select, views: &HashMap<String, Arc<Definition>>) -> Vec<String> {
    let [from] = select.from.as_slice() else { return vec![] };
    let TableFactor::Table { name, args: None, .. } = &from.relation else { return vec![] };
    if !from.joins.is_empty() {
        return vec![];
    }
    let table = text::object(name);
    if views.keys().any(|v| v.eq_ignore_ascii_case(&table)) {
        return vec![];
    }
    let mut names: Vec<&String> = views.keys().collect();
    names.sort(); // (a view's name, so the words come in the same order every time)
    let mut calls = vec![];
    for e in projected(select) {
        counting_calls(e, &mut calls);
    }
    let mut out = vec![];
    for call in &calls {
        let want = cut(&Expr::Function(call.clone()));
        for view in &names {
            let Some(def) = views.get(*view) else { continue };
            if !over_alone(def, last_name(&table)) {
                continue;
            }
            for (m, e) in &def.measures {
                if cut(e) == want {
                    out.push(format!("{call} over {table} is the measure {m} of {view}: SELECT MEASURE({m}) … FROM {view}"));
                }
            }
        }
    }
    out
}

/// Whether a view with measures reads `table` alone, with no WHERE of its own.
fn over_alone(def: &Definition, table: &str) -> bool {
    match def.select.from.as_slice() {
        [only] => {
            only.joins.is_empty()
                && matches!(&only.relation, TableFactor::Table { name, args: None, .. } if last_name(&text::object(name)) == table)
                && def.select.selection.is_none()
        }
        _ => false,
    }
}

/// An expression's text with every qualified column cut to its last part, in lower case: what a measure and a call of it
/// are compared by (`sum(o.amount)` and `sum(amount)` are both `sum(amount)`).
fn cut(e: &Expr) -> String {
    let mut e = e.clone();
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        let last = match &*x {
            Expr::CompoundIdentifier(p) => p.last().cloned(),
            _ => None,
        };
        if let Some(last) = last {
            *x = Expr::Identifier(last);
        }
        ControlFlow::<()>::Continue(())
    });
    e.to_string().to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    /// The one SELECT of `sql`.
    fn select(sql: &str) -> Select {
        let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).expect("parses");
        match stmts.pop() {
            Some(Statement::Query(q)) => match *q.body {
                SetExpr::Select(s) => *s,
                _ => panic!("a SELECT: {sql}"),
            },
            _ => panic!("a query: {sql}"),
        }
    }

    fn key(kind: Kind, cols: &[&str]) -> Constraint {
        Constraint { name: "k".into(), kind, columns: cols.iter().map(|c| c.to_string()).collect(), references: None, enforced: true }
    }

    fn fk(cols: &[&str], table: &str, refs: &[&str]) -> Constraint {
        Constraint {
            name: "fk".into(),
            kind: Kind::ForeignKey,
            columns: cols.iter().map(|c| c.to_string()).collect(),
            references: Some((table.to_string(), refs.iter().map(|c| c.to_string()).collect())),
            enforced: false,
        }
    }

    /// `orders` with a key on `id`, and `lines` with a foreign key `order_id` to it.
    fn orders_and_lines() -> HashMap<String, Vec<Constraint>> {
        HashMap::from([
            ("orders".to_string(), vec![key(Kind::PrimaryKey, &["id"])]),
            ("lines".to_string(), vec![fk(&["order_id"], "orders", &["id"])]),
        ])
    }

    const JOIN: &str = "SELECT {} FROM orders o JOIN lines l ON l.order_id = o.id";

    fn fan(sql: &str, facts: &HashMap<String, Vec<Constraint>>) -> Vec<String> { fan_out(&select(sql), facts) }

    #[test]
    fn a_sum_over_the_one_side_of_a_foreign_key_join_is_told() {
        let facts = orders_and_lines();
        let found = fan(&JOIN.replace("{}", "sum(o.amount)"), &facts);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].starts_with("sum(o.amount) counts each orders row once per lines row: lines.order_id is a foreign key to orders.id"));
        assert_eq!(fan(&JOIN.replace("{}", "avg(o.amount), string_agg(o.code, ',')"), &facts).len(), 2);
    }

    #[test]
    fn a_sum_over_the_many_side_or_a_min_or_a_distinct_count_is_not_told() {
        let facts = orders_and_lines();
        assert!(fan(&JOIN.replace("{}", "sum(l.qty)"), &facts).is_empty());
        assert!(fan(&JOIN.replace("{}", "max(o.amount)"), &facts).is_empty());
        assert!(fan(&JOIN.replace("{}", "count(DISTINCT o.id)"), &facts).is_empty());
        assert!(fan(&JOIN.replace("{}", "count(*)"), &facts).is_empty());
    }

    #[test]
    fn a_join_no_key_fact_speaks_of_is_not_told() {
        let facts = HashMap::from([("orders".to_string(), vec![key(Kind::PrimaryKey, &["id"])])]);
        assert!(fan(&JOIN.replace("{}", "sum(o.amount)"), &facts).is_empty());
        assert!(fan(&JOIN.replace("{}", "sum(o.amount)"), &HashMap::new()).is_empty());
    }

    #[test]
    fn a_comma_join_with_a_where_equality_is_told() {
        let facts = orders_and_lines();
        let found = fan("SELECT sum(o.amount) FROM orders o, lines l WHERE l.order_id = o.id", &facts);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(fan("SELECT sum(o.amount) FROM orders o, lines l WHERE l.qty > 1", &facts).is_empty());
    }

    /// `sales`, a view with a measure over `orders` alone.
    fn sales() -> HashMap<String, Arc<Definition>> {
        let stored = crate::parsed::read("SELECT region, sum(amount) AS MEASURE revenue FROM orders")
            .expect("reads")
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>()
            .join("; ");
        HashMap::from([("sales".to_string(), Arc::new(Definition::parse(&stored).expect("parses").expect("has measures")))])
    }

    #[test]
    fn a_hand_computed_measure_is_told_with_its_view() {
        let found = hand_measures(&select("SELECT region, sum(o.amount) FROM orders o GROUP BY region"), &sales());
        assert_eq!(found, vec!["sum(o.amount) over orders is the measure revenue of sales: SELECT MEASURE(revenue) … FROM sales".to_string()]);
    }

    #[test]
    fn a_sum_over_another_table_or_a_read_of_the_view_is_not_told() {
        assert!(hand_measures(&select("SELECT sum(amount) FROM lines"), &sales()).is_empty());
        assert!(hand_measures(&select("SELECT sum(amount) FROM sales"), &sales()).is_empty());
    }
}
