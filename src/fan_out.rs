//! A total that a join counts twice, one of the checks on a query's SQL (`agent_checks`): an aggregate that reads only rows of
//! a table that the FROM repeats, once per row of another (`sum(o.amount)` over `orders o JOIN lines l ON l.order_id = o.id`,
//! where `lines.order_id` is a foreign key to `orders.id`, so each order is counted once per line).
//!
//! Which table's row each column is read from is followed from the FROM up (`Walk`): through an alias, a WITH query, a
//! subquery, a `*`, and an item worked out from one row's columns (`o.amount * 2 AS a`), so `amount`, `o.amount` and `a` are
//! one table's column, however the query says it. The join may be said by ON, USING, NATURAL or a WHERE's equality, and by way
//! of a third column (`a.x = b.x AND b.x = c.x`). Rows that were grouped, made distinct, numbered or joined by a set operation
//! are no table's any more, and nor are a view's: nothing is said of them. Only key facts say that a join is one to many.
use crate::agent_checks::{counting, last_name};
use crate::table_record::{Constraint, Kind};
use crate::text;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, Expr, GroupByExpr, JoinConstraint, JoinOperator, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, TableAlias, TableFactor, TableWithJoins, Visitor};
use std::collections::{BTreeMap, HashMap};
use std::ops::ControlFlow;

/// The key facts of a statement's tables, each by the name the statement has for it, and the columns of those that have facts.
pub(crate) type Facts = HashMap<String, Vec<Constraint>>;
pub(crate) type Columns = HashMap<String, Vec<String>>;

/// What the check finds in a query, or in the query that a write or a CREATE TABLE … AS runs: a sentence for each such total.
pub(crate) fn found(stmt: &Statement, facts: &Facts, columns: &Columns) -> Vec<String> {
    let mut walk = Walk { facts, columns, ctes: vec![], tables: vec![], repeated: HashMap::new(), found: vec![] };
    walk.reads(stmt);
    walk.found
}

/// The rows of a table as one place of the statement reads them (`Walk::tables`).
type Row = usize;

/// What a column of a relation is read from: the row, and that table's own column where it is one and not worked out from some.
type Of = Option<(Row, Option<String>)>;

/// A relation: its columns that are known, and the row it is where it is a table (whose columns may not be known).
#[derive(Clone, Default)]
struct Rows {
    cols: Vec<Col>,
    table: Option<Row>,
}

#[derive(Clone)]
struct Col {
    name: String,
    of: Of,
    /// One of the two columns of a USING or a NATURAL JOIN, which a bare name reads as one: neither table's alone.
    merged: bool,
}

/// An item of a FROM, by the name the query has for it.
type Item = (String, Rows);

/// Columns that a query's joins and its WHERE make equal, each a row's own.
type Equal = Vec<Vec<(Row, String)>>;

struct Walk<'f> {
    facts: &'f Facts,
    columns: &'f Columns,
    /// The WITH queries in scope, the innermost last.
    ctes: Vec<Item>,
    /// The table of each `Row`.
    tables: Vec<String>,
    /// The rows that a join repeats: per row of which other, and why.
    repeated: HashMap<Row, (Row, String)>,
    found: Vec<String>,
}

impl Walk<'_> {
    fn query(&mut self, q: &Query) -> Rows {
        let outside = self.ctes.len();
        for cte in q.with.iter().flat_map(|w| &w.cte_tables) {
            let name = text::ident(&cte.alias.name);
            let itself = self.ctes.len();
            self.ctes.push((name.clone(), Rows::default())); // (a recursive one reads its own rows, which are no table's)
            let rows = renamed(self.query(&cte.query), Some(&cte.alias));
            self.ctes.truncate(itself);
            self.ctes.push((name, rows));
        }
        let rows = self.body(&q.body);
        self.ctes.truncate(outside);
        rows
    }

    fn body(&mut self, body: &SetExpr) -> Rows {
        match body {
            SetExpr::Select(s) => self.select(s),
            SetExpr::Query(q) => self.query(q),
            SetExpr::SetOperation { left, right, .. } => {
                let rows = self.body(left);
                self.body(right);
                nobodys(rows)
            }
            other => {
                self.reads(other); // (a VALUES' subqueries, a write under a WITH)
                Rows::default()
            }
        }
    }

    fn select(&mut self, s: &Select) -> Rows {
        let (mut items, mut equal) = (vec![], vec![]);
        for from in &s.from {
            items.extend(self.joined(from, &mut equal));
        }
        if let Some(on) = &s.selection {
            self.equalities(on, &items, &mut equal);
        }
        self.told(&equal);
        let mut calls: Vec<ast::Function> = s.projection.iter().flat_map(|item| self.reads(item)).collect();
        calls.extend(s.having.iter().flat_map(|e| self.reads(e)));
        s.selection.iter().chain(&s.qualify).for_each(|e| drop(self.reads(e)));
        for call in calls {
            if let Some((_, why)) = self.counted_twice(&call, &items) {
                self.found.push(format!("{call} {why}. Add it up before the join, or ask a measure view"));
            }
        }
        let rows = Rows { cols: s.projection.iter().flat_map(|item| self.shown(item, &items)).collect(), table: None };
        let grouped = !matches!(&s.group_by, GroupByExpr::Expressions(keys, sets) if keys.is_empty() && sets.is_empty());
        let one_each = s.distinct.is_none() && !grouped && s.having.is_none() && s.qualify.is_none() && !s.projection.iter().any(gathers);
        if one_each { rows } else { nobodys(rows) }
    }

    /// The items of one FROM element, each join's sides from the left; what its joins make equal goes to `equal`.
    fn joined(&mut self, from: &TableWithJoins, equal: &mut Equal) -> Vec<Item> {
        let mut left = self.factor(&from.relation, equal);
        for join in &from.joins {
            let mut right = self.factor(&join.relation, equal);
            self.reads(&join.join_operator); // (its condition's own subqueries)
            use JoinOperator::*;
            let constraint = match &join.join_operator {
                Join(c) | Inner(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c) | FullOuter(c) | CrossJoin(c) | StraightJoin(c) => Some(c),
                Semi(_) | LeftSemi(_) | Anti(_) | LeftAnti(_) => continue, // (they repeat no row, and show the left side alone)
                RightSemi(_) | RightAnti(_) => {
                    left = right;
                    continue;
                }
                _ => None, // (an ASOF JOIN finds one row for each)
            };
            let both: Vec<String> = match constraint {
                Some(JoinConstraint::Using(names)) => names.iter().map(crate::measures::last_part).collect(),
                Some(JoinConstraint::Natural) => right.iter().flat_map(|(_, r)| &r.cols).filter(|c| left.iter().flat_map(|(_, l)| &l.cols).any(|l| l.name == c.name)).map(|c| c.name.clone()).collect(),
                _ => vec![],
            };
            for name in &both {
                let own = |items: &mut Vec<Item>| -> Vec<(Row, String)> {
                    let mut own = vec![];
                    for (_, rows) in items {
                        match rows.cols.iter_mut().find(|c| c.name == *name) {
                            Some(c) => {
                                c.merged = true;
                                own.extend(c.of.clone().and_then(|(row, column)| Some((row, column?))));
                            }
                            None => own.extend(rows.table.filter(|_| rows.cols.is_empty()).map(|row| (row, name.clone()))),
                        }
                    }
                    own
                };
                let mut each = own(&mut left);
                each.extend(own(&mut right));
                each.windows(2).for_each(|two| same(equal, two[0].clone(), two[1].clone()));
            }
            left.extend(right);
            if let Some(JoinConstraint::On(on)) = constraint {
                self.equalities(on, &left, equal);
            }
        }
        left
    }

    fn factor(&mut self, f: &TableFactor, equal: &mut Equal) -> Vec<Item> {
        match f {
            TableFactor::Table { name, alias, args: None, .. } => {
                let bare = crate::measures::last_part(name);
                let rows = match self.ctes.iter().rev().find(|(cte, _)| name.0.len() == 1 && *cte == bare) {
                    Some((_, rows)) => {
                        let rows = rows.clone();
                        self.again(rows)
                    }
                    None => self.table(text::object(name)),
                };
                vec![(alias.as_ref().map_or(bare, |a| text::ident(&a.name)), renamed(rows, alias.as_ref()))]
            }
            TableFactor::Derived { subquery, alias, .. } => {
                let rows = self.query(subquery);
                vec![(alias.as_ref().map(|a| text::ident(&a.name)).unwrap_or_default(), renamed(rows, alias.as_ref()))]
            }
            TableFactor::NestedJoin { table_with_joins, alias } => {
                let items = self.joined(table_with_joins, equal);
                match alias {
                    None => items,
                    Some(a) => vec![(text::ident(&a.name), renamed(Rows { cols: all(&items), table: None }, Some(a)))],
                }
            }
            other => {
                self.reads(other);
                vec![]
            }
        }
    }

    /// The rows of the table `name`, read at one more place.
    fn table(&mut self, name: String) -> Rows {
        let row = self.tables.len();
        let cols = self.columns.get(&name).into_iter().flatten().map(|c| Col { name: c.clone(), of: Some((row, Some(c.clone()))), merged: false }).collect();
        self.tables.push(name);
        Rows { cols, table: Some(row) }
    }

    /// A WITH query's rows, read at one more place: rows of their own, repeated where the query's own joins repeat them.
    fn again(&mut self, mut rows: Rows) -> Rows {
        let mut new: BTreeMap<Row, Row> = BTreeMap::new();
        for (row, _) in rows.cols.iter_mut().filter_map(|c| c.of.as_mut()) {
            *row = *new.entry(*row).or_insert_with(|| {
                self.tables.push(self.tables[*row].clone());
                self.tables.len() - 1
            });
        }
        for (old, row) in new {
            if let Some(per) = self.repeated.get(&old).cloned() {
                self.repeated.insert(row, per);
            }
        }
        rows
    }

    /// Notes the equalities of two rows' own columns that `on` asks for beside all else it asks.
    fn equalities(&self, on: &Expr, items: &[Item], equal: &mut Equal) {
        match on {
            Expr::Nested(e) => self.equalities(e, items, equal),
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                self.equalities(left, items, equal);
                self.equalities(right, items, equal);
            }
            Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
                let own = |e| read(e, items).and_then(|(row, column)| Some((row, column?)));
                if let (Some(l), Some(r)) = (own(left), own(right)) {
                    same(equal, l, r);
                }
            }
            _ => {}
        }
    }

    /// Notes the rows that joins on `equal` repeat, as the key facts say.
    fn told(&mut self, equal: &Equal) {
        let mut pairs: BTreeMap<(Row, Row), Vec<(&str, &str)>> = BTreeMap::new();
        for class in equal {
            for (one, key) in class {
                for (many, fk) in class.iter().filter(|(many, _)| many != one) {
                    pairs.entry((*one, *many)).or_default().push((key, fk));
                }
            }
        }
        for ((one, many), on) in pairs {
            if let Some(why) = self.one_to_many(&self.tables[one], &self.tables[many], &on) {
                self.repeated.entry(one).or_insert((many, why));
            }
        }
    }

    /// Whether a join of the tables `one` and `many` on the columns `on` (a pair each: `one`'s, `many`'s) finds many rows of
    /// `many` for a row of `one`, and why: a FOREIGN KEY of `many` names a PRIMARY KEY or UNIQUE of `one`, all its columns are
    /// joined so, and no key of `many` is among the columns joined on.
    fn one_to_many(&self, one: &str, many: &str, on: &[(&str, &str)]) -> Option<String> {
        let keys = |table: &str| self.facts.get(table).into_iter().flatten().filter(|c| matches!(c.kind, Kind::PrimaryKey | Kind::Unique));
        let is = |a: &str, b: &str| a.eq_ignore_ascii_case(b);
        if keys(many).any(|k| k.columns.iter().all(|c| on.iter().any(|(_, fk)| is(c, fk)))) {
            return None;
        }
        self.facts.get(many)?.iter().filter(|c| c.kind == Kind::ForeignKey).find_map(|c| {
            let (table, refs) = c.references.as_ref()?;
            let joined = refs.len() == c.columns.len() && c.columns.iter().zip(refs).all(|(fk, key)| on.iter().any(|(k, f)| is(k, key) && is(f, fk)));
            let keyed = || keys(one).any(|k| k.columns.len() == refs.len() && k.columns.iter().all(|c| refs.iter().any(|r| is(c, r))));
            let said = |cols: &[String]| if let [one] = cols { one.clone() } else { format!("({})", cols.join(", ")) };
            let (one, many) = (last_name(one), last_name(many)); // (as the query most likely wrote it: a session's path writes `orders` in full)
            (is(last_name(table), one) && joined && keyed())
                .then(|| format!("counts each {one} row once per {many} row: {many}.{} is a foreign key to {one}.{} (one to many)", said(&c.columns), said(refs)))
        })
    }

    /// Whether `call` reads nothing but rows that the joins repeat, one of them per row of a table it doesn't read: that and why.
    fn counted_twice(&self, call: &ast::Function, items: &[Item]) -> Option<(Row, String)> {
        let mut rows = columns_of(call, items)?;
        rows.dedup();
        let per: Option<Vec<_>> = rows.iter().map(|row| self.repeated.get(row)).collect();
        per?.into_iter().find(|(many, _)| !rows.contains(many)).cloned()
    }

    /// Walks each query inside `node`, and gives the totals that `node` asks for outside of them.
    fn reads<N: ast::Visit>(&mut self, node: &N) -> Vec<ast::Function> {
        struct Within<'w, 'f> {
            walk: &'w mut Walk<'f>,
            depth: usize,
            calls: Vec<ast::Function>,
        }
        impl Visitor for Within<'_, '_> {
            type Break = ();
            fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
                if self.depth == 0 {
                    self.walk.query(q);
                }
                self.depth += 1;
                ControlFlow::Continue(())
            }
            fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
                self.depth -= 1;
                ControlFlow::Continue(())
            }
            fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
                match e {
                    Expr::Function(f) if self.depth == 0 && counting(f) => self.calls.push(f.clone()),
                    _ => {}
                }
                ControlFlow::Continue(())
            }
        }
        let mut within = Within { walk: self, depth: 0, calls: vec![] };
        let _ = crate::walk::visit(node, &mut within);
        within.calls
    }

    /// The columns that an item of a select over `items` gives.
    fn shown(&self, item: &SelectItem, items: &[Item]) -> Vec<Col> {
        let col = |name: String, e: &Expr| {
            let of = read(e, items).or_else(|| match columns_of(e, items)?[..] {
                [row] => Some((row, None)),
                _ => None,
            });
            vec![Col { name, of, merged: false }]
        };
        match item {
            SelectItem::UnnamedExpr(e @ Expr::Identifier(i)) => col(text::ident(i), e),
            SelectItem::UnnamedExpr(e @ Expr::CompoundIdentifier(p)) => col(p.last().map(text::ident).unwrap_or_default(), e),
            SelectItem::ExprWithAlias { expr, alias } => col(text::ident(alias), expr),
            SelectItem::Wildcard(o) => left_of(all(items), o),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                let name = crate::measures::last_part(n);
                let cols = items.iter().find(|(item, _)| *item == name).map(|(_, rows)| rows.cols.clone()).unwrap_or_default();
                left_of(cols.into_iter().map(|c| Col { merged: false, ..c }).collect(), o)
            }
            _ => vec![],
        }
    }
}

/// The columns that `*` gives over `items`; the one of a USING is neither side's.
fn all(items: &[Item]) -> Vec<Col> {
    let mut out: Vec<Col> = vec![];
    for col in items.iter().flat_map(|(_, rows)| &rows.cols) {
        match col.merged {
            true if out.iter().any(|c| c.name == col.name) => {}
            true => out.push(Col { name: col.name.clone(), of: None, merged: false }),
            false => out.push(col.clone()),
        }
    }
    out
}

/// What a star's own words leave of `cols` as they are: a column that they name is another one, or none.
fn left_of(mut cols: Vec<Col>, words: &ast::WildcardAdditionalOptions) -> Vec<Col> {
    let words = words.to_string();
    if !words.is_empty() {
        cols.retain(|c| !text::mentions(&words, &c.name));
    }
    cols
}

/// Notes in `equal` that two columns are the same.
fn same(equal: &mut Equal, a: (Row, String), b: (Row, String)) {
    let mut class = vec![a, b];
    let apart = std::mem::take(equal);
    for with in apart {
        match with.iter().any(|c| class.contains(c)) {
            true => class.extend(with),
            false => equal.push(with),
        }
    }
    class.sort_unstable();
    class.dedup();
    equal.push(class);
}

/// Whether an item of a select is worked out from more rows than its own: a total or a window.
fn gathers(item: &SelectItem) -> bool {
    let (SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) = item else { return false };
    crate::walk::visit_expressions(e, |x| match x {
        Expr::Function(f) if f.over.is_some() || crate::measure_views::is_aggregate(&text::object(&f.name).to_lowercase()) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// `rows` under an alias that may name its first columns anew.
fn renamed(mut rows: Rows, alias: Option<&TableAlias>) -> Rows {
    let names: Vec<String> = alias.into_iter().flat_map(|a| &a.columns).map(|c| text::ident(&c.name)).collect();
    if !names.is_empty() {
        rows.table = None; // (its columns go by these names alone)
        rows.cols.iter_mut().zip(names).for_each(|(col, name)| col.name = name);
    }
    rows
}

/// `rows`, each one no table's: made of several, or of one that isn't told from the others of its table.
fn nobodys(mut rows: Rows) -> Rows {
    rows.cols.iter_mut().for_each(|c| c.of = None);
    rows
}

/// What the column `e` is read from, among `items`: an item's own column, a bare name that one item alone has, or a STRUCT's field.
fn read(e: &Expr, items: &[Item]) -> Of {
    let parts: Vec<String> = match e {
        Expr::Identifier(i) => vec![text::ident(i)],
        Expr::CompoundIdentifier(p) => p.iter().map(text::ident).collect(),
        _ => return None,
    };
    let one = |mut found: Vec<&Col>| match (found.pop(), found.is_empty()) {
        (Some(col), true) => col.of.clone(),
        _ => None,
    };
    for at in 0..parts.len() - 1 {
        let mut named = items.iter().filter(|(name, _)| *name == parts[at]);
        if let (Some((_, rows)), None) = (named.next(), named.next()) {
            let of = match rows.table {
                Some(row) => Some((row, Some(parts[at + 1].clone()))),
                None => one(rows.cols.iter().filter(|c| c.name == parts[at + 1]).collect()),
            };
            return if at + 2 == parts.len() { of } else { of.map(|(row, _)| (row, None)) };
        }
    }
    let of = one(items.iter().flat_map(|(_, rows)| &rows.cols).filter(|c| c.name == parts[0] && !c.merged).collect());
    if parts.len() == 1 { of } else { of.map(|(row, _)| (row, None)) }
}

/// The rows that the columns of `node` are read from, in order, each once; None where one isn't known, there is none, or it asks
/// a query, or a total or window of other rows than the item's own.
fn columns_of<N: ast::Visit>(node: &N, items: &[Item]) -> Option<Vec<Row>> {
    struct Reads<'i> {
        items: &'i [Item],
        rows: Vec<Row>,
    }
    impl Visitor for Reads<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> { ControlFlow::Break(()) }
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                match read(e, self.items) {
                    Some((row, _)) => self.rows.push(row),
                    None => return ControlFlow::Break(()),
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut reads = Reads { items, rows: vec![] };
    if crate::walk::visit(node, &mut reads).is_break() || reads.rows.is_empty() {
        return None;
    }
    reads.rows.sort_unstable();
    reads.rows.dedup();
    Some(reads.rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(kind: Kind, cols: &[&str]) -> Constraint {
        Constraint { name: "k".into(), kind, columns: cols.iter().map(|c| c.to_string()).collect(), references: None, enforced: true, on: None, full: false, index: false, id: String::new(), held: Default::default() }
    }

    fn fk(cols: &[&str], table: &str, refs: &[&str]) -> Constraint {
        Constraint {
            name: "fk".into(),
            kind: Kind::ForeignKey,
            columns: cols.iter().map(|c| c.to_string()).collect(),
            references: Some((table.to_string(), refs.iter().map(|c| c.to_string()).collect())),
            enforced: false,
            on: None,
            full: false,
            index: false,
            id: String::new(),
            held: Default::default(),
        }
    }

    /// `orders` with a key on `id`, and `lines` with a foreign key `order_id` to it.
    fn orders_and_lines() -> Facts {
        HashMap::from([
            ("orders".to_string(), vec![key(Kind::PrimaryKey, &["id"])]),
            ("lines".to_string(), vec![fk(&["order_id"], "orders", &["id"])]),
        ])
    }

    /// Those, `bills` and `parts` joined on a column of one name, and `packs`, each of a line (`order_id`, `line`).
    fn shop() -> Facts {
        let mut facts = orders_and_lines();
        facts.insert("bills".into(), vec![key(Kind::PrimaryKey, &["bill"])]);
        facts.insert("parts".into(), vec![fk(&["bill"], "bills", &["bill"])]);
        facts.insert("lines".into(), vec![key(Kind::PrimaryKey, &["order_id", "line"]), fk(&["order_id"], "orders", &["id"])]);
        facts.insert("packs".into(), vec![fk(&["order_id", "line"], "lines", &["order_id", "line"])]);
        facts
    }

    fn fan(sql: &str, facts: &Facts) -> Vec<String> {
        let columns = [("orders", "id amount code"), ("lines", "order_id line qty"), ("bills", "bill fee"), ("parts", "bill n"), ("packs", "order_id line kg")]
            .map(|(table, cols)| (table.to_string(), cols.split(' ').map(String::from).collect()));
        crate::parsed::pondra(sql).expect("parses").iter().flat_map(|s| found(s, facts, &HashMap::from(columns.clone()))).collect()
    }

    const JOIN: &str = "SELECT {} FROM orders o JOIN lines l ON l.order_id = o.id";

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

    /// However the query says the column and the join: the same total, told once each.
    #[test]
    fn a_total_is_told_however_its_column_and_its_join_are_said() {
        for sql in [
            "SELECT sum(amount) FROM orders o JOIN lines l ON l.order_id = o.id",
            "SELECT sum(orders.amount) FROM orders JOIN lines ON order_id = id",
            "SELECT sum(amount * 2 + 1) FROM lines JOIN orders ON (id = order_id AND qty > 1)",
            "SELECT sum(fee) FROM bills JOIN parts USING (bill)",
            "SELECT avg(b.fee) FROM bills b LEFT JOIN parts p USING (bill)",
            "SELECT sum(fee) FROM bills NATURAL JOIN parts",
            "SELECT sum(o.amount) FROM orders o CROSS JOIN lines l WHERE l.order_id = o.id AND l.qty > 1",
            "WITH o AS (SELECT * FROM orders) SELECT sum(o.amount) FROM o JOIN lines l ON l.order_id = o.id",
            "WITH o AS (SELECT id AS k, amount * 2 AS a FROM orders), l (k) AS (SELECT order_id FROM lines) SELECT sum(a) FROM o JOIN l USING (k)",
            "SELECT sum(s) FROM (SELECT o.amount AS s FROM orders o JOIN lines l ON l.order_id = o.id) t",
            "SELECT sum(t.amount) FROM (SELECT o.*, l.qty FROM orders o JOIN lines l ON l.order_id = o.id) t WHERE qty > 1",
            "WITH j AS (SELECT * FROM orders JOIN lines ON order_id = id) SELECT sum(amount) FROM j",
            "SELECT (SELECT sum(amount) FROM orders JOIN lines ON order_id = id)",
            "SELECT 1 WHERE EXISTS (SELECT count(code) FROM orders JOIN lines ON order_id = id)",
            "SELECT code, sum(qty) FROM orders JOIN lines ON order_id = id GROUP BY code HAVING sum(amount) > 1",
            "SELECT sum(o.amount) FROM (orders o JOIN lines l ON l.order_id = o.id)",
            "CREATE TABLE t AS SELECT sum(amount) FROM orders JOIN lines ON order_id = id",
            "SELECT sum(qty) FROM lines l JOIN packs p ON p.order_id = l.order_id AND p.line = l.line",
            "SELECT sum(o.amount) FROM orders o JOIN lines l ON l.order_id = o.id JOIN packs p USING (order_id, line)",
        ] {
            let found = fan(sql, &shop());
            assert_eq!(found.len(), 1, "{sql}: {found:?}");
        }
        let both = "SELECT sum(l.qty) FROM lines l JOIN packs p USING (order_id, line)";
        assert_eq!(fan(both, &shop()), ["sum(l.qty) counts each lines row once per packs row: packs.(order_id, line) is a foreign key to lines.(order_id, line) (one to many). Add it up before the join, or ask a measure view"]);
        // (two tables' rows, of which the lines repeat the orders and the packs the lines: each pack counts both)
        assert_eq!(fan("SELECT sum(o.amount * l.qty) FROM orders o JOIN lines l ON l.order_id = o.id JOIN packs p USING (order_id, line)", &shop()).len(), 1);
    }

    /// A row that the query grouped, made distinct, numbered or chose is no longer the table's; nor is a column that no one
    /// table is known to have.
    #[test]
    fn a_right_total_is_never_told() {
        for sql in [
            "SELECT sum(qty) FROM orders JOIN lines ON order_id = id",
            "SELECT sum(n) FROM bills JOIN parts USING (bill)",
            "SELECT count(bill) FROM bills JOIN parts USING (bill)",
            "SELECT sum(amount * qty) FROM orders JOIN lines ON order_id = id",
            "SELECT sum(nope) FROM orders JOIN lines ON order_id = id",
            "SELECT sum(amount) FROM orders JOIN lines ON qty = id",
            "SELECT sum(amount) FROM orders JOIN lines ON order_id = id OR qty = 1",
            "WITH l AS (SELECT order_id, sum(qty) AS q FROM lines GROUP BY order_id) SELECT sum(amount) FROM orders JOIN l ON order_id = id",
            "WITH l AS (SELECT DISTINCT order_id FROM lines) SELECT sum(amount) FROM orders JOIN l ON order_id = id",
            "SELECT sum(amount) FROM orders JOIN (SELECT order_id FROM lines UNION SELECT order_id FROM lines) l ON order_id = id",
            "SELECT sum(amount) FROM (SELECT DISTINCT o.id, o.amount FROM orders o JOIN lines l ON l.order_id = o.id) t",
            "SELECT sum(a) FROM (SELECT max(amount) AS a FROM orders JOIN lines ON order_id = id GROUP BY id) t",
            "SELECT sum(amount) FROM (SELECT o.*, row_number() OVER (PARTITION BY o.id) AS n FROM orders o JOIN lines l ON l.order_id = o.id) t WHERE n = 1",
            "SELECT sum(amount) FROM (SELECT o.* FROM orders o JOIN lines l ON l.order_id = o.id QUALIFY row_number() OVER (PARTITION BY o.id) = 1) t",
            "WITH lines AS (SELECT 1 AS order_id) SELECT sum(amount) FROM orders JOIN lines ON order_id = id",
            "SELECT sum(amount) FROM orders WHERE EXISTS (SELECT 1 FROM lines WHERE order_id = id)",
            "SELECT sum(amount) FROM orders LEFT SEMI JOIN lines ON order_id = id",
            "SELECT (SELECT sum(amount) FROM orders) FROM orders o JOIN lines ON order_id = id",
            "WITH o AS (SELECT * FROM orders) SELECT (SELECT sum(amount) FROM o), count(*) FROM o JOIN lines ON order_id = id",
            "WITH RECURSIVE lines AS (SELECT 1 AS order_id UNION ALL SELECT order_id + 1 FROM lines JOIN orders ON order_id = id) SELECT sum(amount) FROM orders JOIN lines ON order_id = id",
            "SELECT sum(amount) FROM (SELECT * REPLACE (1 AS amount) FROM orders) o JOIN lines ON order_id = id",
        ] {
            let found = fan(sql, &shop());
            assert!(found.is_empty(), "{sql}: {found:?}");
        }
    }

    /// A session on a branch (an agent's, `bot_agent`) has its names written in full by its path, and is told of them as it
    /// wrote them.
    #[test]
    fn names_that_a_session_path_writes_in_full_are_told_as_written() {
        let facts = HashMap::from([
            ("bot_agent.public.orders".to_string(), vec![key(Kind::PrimaryKey, &["id"])]),
            ("bot_agent.public.lines".to_string(), vec![fk(&["order_id"], "orders", &["id"])]),
        ]);
        let found = fan("SELECT sum(o.amount) FROM bot_agent.public.orders o JOIN bot_agent.public.lines l ON l.order_id = o.id", &facts);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].starts_with("sum(o.amount) counts each orders row once per lines row: lines.order_id is a foreign key to orders.id"), "{found:?}");
    }
}
