//! What an ALTER TABLE asks of a table's columns, and the words its refusals say: a node changes its catalog entry
//! (`ddl::alter_column`, `write::alter_spec`), reading the statement and naming its faults here. Every form is a node's
//! member (a page too, ADR-072), so every form says the same thing.
use crate::text::ident;
use datafusion::sql::sqlparser::ast;
use std::ops::ControlFlow;

/// Is `e` NULL, through parentheses and casts? `DEFAULT NULL` is no default.
pub fn is_null(e: &ast::Expr) -> bool {
    match e {
        ast::Expr::Value(v) => matches!(v.value, ast::Value::Null),
        ast::Expr::Nested(e) | ast::Expr::Cast { expr: e, .. } => is_null(e),
        _ => false,
    }
}

/// Does an ADD COLUMN owe the rows already there a value: NOT NULL, a DEFAULT that isn't NULL, or an identity? A table
/// takes a new column only as NULL in the rows it has (`owes_rows`).
pub fn fills_existing(c: &ast::ColumnDef) -> bool {
    let owes = c.options.iter().any(|o| match &o.option {
        ast::ColumnOption::NotNull => true,
        ast::ColumnOption::Default(e) => !is_null(e),
        _ => false,
    });
    owes || !matches!(super::create::identity_of(c), Ok(None))
}

/// What an ADD COLUMN declares besides its type, NULL and a NULL default, which a column added to a table doesn't take:
/// a CHECK, a key, UNIQUE, a reference, a collation. None when it declares none.
pub fn beside_type(c: &ast::ColumnDef) -> Option<String> {
    c.options.iter().find(|o| !matches!(&o.option, ast::ColumnOption::Null | ast::ColumnOption::NotNull | ast::ColumnOption::Default(_))).map(|o| o.option.to_string())
}

/// The refusal of an ADD COLUMN that owes the rows already there a value (`fills_existing`).
pub fn owes_rows(table: &str, column: &str) -> String {
    format!("ALTER TABLE {table} ADD COLUMN {column} … NOT NULL, DEFAULT or an identity: the rows already there would have no value for it (add it, then UPDATE {table} SET {column} = …)")
}

/// The refusal of an ADD COLUMN that declares `what` besides its type (`beside_type`).
pub fn not_alone(table: &str, column: &str, what: &str) -> String {
    format!("ALTER TABLE {table} ADD COLUMN {column} … {what}: a column added to a table takes its type alone (add it, then ALTER TABLE {table} ADD CONSTRAINT …)")
}

/// A column added, or renamed, under a name the table has.
pub fn has_column(table: &str, column: &str) -> String { format!("{table} already has a column {column}") }

/// A column dropped or renamed that the table doesn't have.
pub fn no_column(table: &str, column: &str) -> String { format!("{table} has no column {column}") }

/// A drop of a column the table is laid out by: its key (`role` "key"), or a node's partition, TTL or order column.
pub fn stays(table: &str, column: &str, role: &str) -> String { format!("{column} is {table}'s {role} column: it stays") }

/// A drop of the table's last column.
pub fn last_column(table: &str, column: &str) -> String { format!("{column} is {table}'s last column (DROP TABLE {table})") }

/// A column renamed, dropped or retyped while `readers` (`view v`, …) name the table's columns, with Postgres's code for a
/// column a view uses: 2BP01 for a drop, 0A000 for a rename or a type.
pub fn used_by(table: &str, readers: &[String], drop: bool) -> anyhow::Error {
    let words = match readers {
        [one] => format!("{table} is used by {one}, which names its columns: drop it first"),
        _ => format!("{table} is used by {}, which name its columns: drop them first", readers.join(", ")),
    };
    crate::codes::coded(if drop { "2BP01" } else { "0A000" }, words)
}

/// The column `from` named `to` wherever `node` (a CHECK's condition, a whole CREATE TABLE) names it in an expression: a
/// CHECK's condition, and a key's or a UNIQUE's columns, which sqlparser holds as expressions. A column's own definition
/// names it apart (`ColumnDef::name`), so a caller renames that one itself.
pub fn rename_column_in<V: ast::VisitMut>(node: &mut V, from: &str, to: &str) {
    let _ = crate::walk::visit_expressions_mut(node, |x| {
        let named = match x {
            ast::Expr::Identifier(i) => Some(i),
            ast::Expr::CompoundIdentifier(parts) => parts.last_mut(),
            _ => None,
        };
        if let Some(i) = named.filter(|i| ident(i) == from) {
            *i = ast::Ident::with_quote('"', to); // (quoted: the name as it is, whatever its case or words)
        }
        ControlFlow::<()>::Continue(())
    });
}

/// Whether `node` (a CHECK's condition, a UNIQUE's columns) names the column `column` in an expression.
pub fn names_column<V: ast::Visit>(node: &V, column: &str) -> bool {
    crate::walk::visit_expressions(node, |x| match x {
        ast::Expr::Identifier(i) if ident(i) == column => ControlFlow::Break(()),
        ast::Expr::CompoundIdentifier(parts) if parts.last().is_some_and(|i| ident(i) == column) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// A CHECK's condition once its column `from` is named `to` (`RENAME COLUMN`), as Postgres's checks follow a rename: the
/// condition keeps reading the column it read. A condition that doesn't parse is left as it is.
pub fn check_renamed(condition: &str, from: &str, to: &str) -> String {
    let Some(mut e) = condition_of(condition) else { return condition.to_string() };
    rename_column_in(&mut e, from, to);
    e.to_string()
}

/// Whether a CHECK's condition reads the column `column`: a drop of the column takes the check with it, as in Postgres.
pub fn check_reads(condition: &str, column: &str) -> bool { condition_of(condition).is_some_and(|e| names_column(&e, column)) }

/// A CHECK's condition, read back from its text: the whole text, or None.
fn condition_of(text: &str) -> Option<ast::Expr> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
    let mut parser = Parser::new(&GenericDialect {}).try_with_sql(text).ok()?;
    let condition = parser.parse_expr().ok()?;
    (parser.peek_token().token == Token::EOF).then_some(condition) // (an expression is read up to where it ends: the rest must be nothing)
}

/// Does this query read some table's columns by position: a `*` (`t.*`, `* EXCLUDE …`) or DuckDB's `COLUMNS(…)`, whose
/// columns come in the table's order? Read by its tokens, so any of Pondra's statements is read, and a `*` that multiplies
/// or counts (`count(*)`) is not one. A table's column moved (`ALTER COLUMN c AFTER b`) would move such a query's columns.
pub fn by_position(sql: &str) -> bool {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let Some(tokens) = crate::text::tokens(sql) else { return true }; // (unread: taken as one)
    let tokens = tokens.solid_refs();
    let word = |t: Option<&&Token>, w: &str| matches!(t, Some(Token::Word(x)) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    (0..tokens.len()).any(|i| match tokens[i] {
        Token::Mul => i == 0 || matches!(tokens[i - 1], Token::Comma | Token::Period) || ["SELECT", "DISTINCT", "ALL"].iter().any(|w| word(tokens.get(i - 1), w)),
        Token::Word(_) => word(tokens.get(i), "COLUMNS") && tokens.get(i + 1) == Some(&&Token::LParen),
        _ => false,
    })
}

/// Whether SQL text `sql` (a view's) may read column `column` of a table it reads: it won't parse (we can't tell), reads
/// columns by position or takes them all (`by_position`, and what that misses: a wildcard select item under DISTINCT ON,
/// a join's NATURAL, a table alias with a column list `AS x(a, b)`, PIVOT or UNPIVOT, `TABLE t`), names it in a join's
/// `USING (…)`, or names it as an identifier or as any part of a compound one (`t.a`, a struct's `a.f`). A name another
/// table's column has too counts: cautious, so an ALTER is refused rather than a view broken.
pub fn reads_column(sql: &str, column: &str) -> bool {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let Ok(statements) = Parser::parse_sql(&GenericDialect {}, sql) else { return true };
    by_position(sql) || statements.iter().any(|s| crate::walk::visit(s, &mut Reads { column }).is_break())
}

/// What `reads_column` looks for in a parsed statement: the column's name, as SQL resolves the names it is given.
struct Reads<'a> {
    column: &'a str,
}

impl Reads<'_> {
    /// Whether a join's constraint names the column: NATURAL, or a USING list that has it.
    fn joins(&self, joins: &[ast::Join]) -> bool {
        joins.iter().any(|j| match join_constraint(&j.join_operator) {
            Some(ast::JoinConstraint::Natural) => true,
            Some(ast::JoinConstraint::Using(names)) => names.iter().any(|n| n.0.iter().any(|p| p.as_ident().is_some_and(|i| ident(i) == self.column))),
            _ => false,
        })
    }
}

/// The constraint a join holds, if its kind holds one (a CROSS APPLY holds none).
fn join_constraint(op: &ast::JoinOperator) -> Option<&ast::JoinConstraint> {
    use ast::JoinOperator::*;
    match op {
        Join(c) | Inner(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c) | FullOuter(c) | CrossJoin(c) | Semi(c) | LeftSemi(c)
        | RightSemi(c) | Anti(c) | LeftAnti(c) | RightAnti(c) | StraightJoin(c) => Some(c),
        AsOf { constraint, .. } => Some(constraint),
        CrossApply | OuterApply | ArrayJoin | LeftArrayJoin | InnerArrayJoin => None,
    }
}

impl ast::Visitor for Reads<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
        stop(matches!(*query.body, ast::SetExpr::Table(_))) // (TABLE t: every column)
    }

    fn pre_visit_select(&mut self, select: &ast::Select) -> ControlFlow<()> {
        let wildcard = select.projection.iter().any(|i| matches!(i, ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)));
        stop(wildcard || select.from.iter().any(|t| self.joins(&t.joins)))
    }

    fn pre_visit_table_factor(&mut self, factor: &ast::TableFactor) -> ControlFlow<()> {
        let names = match factor {
            ast::TableFactor::Table { alias, .. } => alias.as_ref().is_some_and(|a| !a.columns.is_empty()),
            ast::TableFactor::Pivot { .. } | ast::TableFactor::Unpivot { .. } => true,
            ast::TableFactor::NestedJoin { table_with_joins, .. } => self.joins(&table_with_joins.joins),
            _ => false,
        };
        stop(names)
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
        let names = match expr {
            ast::Expr::Identifier(i) => ident(i) == self.column,
            ast::Expr::CompoundIdentifier(parts) => parts.iter().any(|p| ident(p) == self.column),
            _ => false,
        };
        stop(names)
    }
}

/// `Break` when `hit`: a walk for `reads_column` ends at its first hit.
fn stop(hit: bool) -> ControlFlow<()> {
    if hit { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
}

/// Why `column` of view `name` (`kind`: VIEW or MATERIALIZED VIEW) can't move in its query, and the way that always
/// works: the view made again with its columns listed in the order wanted.
pub fn cant_move(name: &str, column: &str, why: &str, kind: &str) -> anyhow::Error {
    let again = if kind == "VIEW" { "" } else { " (its rows worked out again)" };
    crate::codes::coded("0A000", format!("{column} can't move in {name}'s query: {why}. CREATE OR REPLACE {kind} {name} AS … with its columns in the order you want{again}"))
}

/// `sql` (a query) with each table in its FROM that `is` names read as `columns`, in their order: `FROM t AS u` becomes
/// `FROM (SELECT c1, c2, … FROM t) AS u`. Its `*`, `u.*`, EXCLUDE and COLUMNS(…) then list t's columns in that order
/// whatever order t lists them in later, and nothing else about the query changes: its names and what it reads are the
/// same. What reads t by position and keeps what it read stays as it was so while t's columns move (`ddl::keep_readers`).
/// A table read so already is left as it is. None: nothing to change, or `sql` doesn't read back.
pub fn frozen(sql: &str, is: &dyn Fn(&str) -> bool, columns: &[String]) -> Option<String> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let mut q = Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut p| p.parse_query()).ok()?;
    let list = columns.iter().map(|c| crate::objects::ident(c)).collect::<Vec<_>>().join(", ");
    let mut changed = false;
    query(&mut q, is, &list, &mut changed);
    return changed.then(|| q.to_string());

    fn query(q: &mut ast::Query, is: &dyn Fn(&str) -> bool, list: &str, changed: &mut bool) {
        for cte in q.with.iter_mut().flat_map(|w| w.cte_tables.iter_mut()) {
            query(&mut cte.query, is, list, changed);
        }
        body(&mut q.body, is, list, changed);
    }
    fn body(b: &mut ast::SetExpr, is: &dyn Fn(&str) -> bool, list: &str, changed: &mut bool) {
        match b {
            ast::SetExpr::Select(s) => s.from.iter_mut().for_each(|t| joined(t, is, list, changed)),
            ast::SetExpr::Query(q) => query(q, is, list, changed),
            ast::SetExpr::SetOperation { left, right, .. } => {
                body(left, is, list, changed);
                body(right, is, list, changed);
            }
            _ => {}
        }
    }
    fn joined(t: &mut ast::TableWithJoins, is: &dyn Fn(&str) -> bool, list: &str, changed: &mut bool) {
        factor(&mut t.relation, is, list, changed);
        t.joins.iter_mut().for_each(|j| factor(&mut j.relation, is, list, changed));
    }
    fn factor(f: &mut ast::TableFactor, is: &dyn Fn(&str) -> bool, list: &str, changed: &mut bool) {
        match f {
            ast::TableFactor::Table { name, alias, args: None, version: None, sample: None, .. } if is(&crate::text::object(name)) => {
                let text = format!("SELECT * FROM (SELECT {list} FROM {name}) AS t");
                let read = datafusion::sql::sqlparser::parser::Parser::new(&datafusion::sql::sqlparser::dialect::GenericDialect {}).try_with_sql(&text).and_then(|mut p| p.parse_query());
                let Ok(q) = read else { return };
                let ast::SetExpr::Select(mut s) = *q.body else { return };
                let Some(mut t) = s.from.pop() else { return };
                // (its own alias, with any names for its columns; else the table's own name, as its columns are known by)
                let ast::TableFactor::Derived { alias: Some(a), .. } = &mut t.relation else { return };
                match alias {
                    Some(was) => (a.name, a.columns) = (was.name.clone(), was.columns.clone()),
                    None => match name.0.last().and_then(|p| p.as_ident()) {
                        Some(last) => a.name = last.clone(),
                        None => return,
                    },
                }
                *f = t.relation;
                *changed = true;
            }
            ast::TableFactor::Derived { subquery, .. } if !read_so(subquery, is) => query(subquery, is, list, changed),
            ast::TableFactor::NestedJoin { table_with_joins, .. } => joined(table_with_joins, is, list, changed),
            _ => {}
        }
    }
    /// `SELECT a, b, … FROM t`, t one `is` names: a table read as its columns were (by `frozen` before).
    fn read_so(q: &ast::Query, is: &dyn Fn(&str) -> bool) -> bool {
        let ast::SetExpr::Select(s) = q.body.as_ref() else { return false };
        let named = s.projection.iter().all(|i| matches!(i, ast::SelectItem::UnnamedExpr(ast::Expr::Identifier(_))));
        named && s.selection.is_none() && matches!(s.from.as_slice(), [ast::TableWithJoins { relation: ast::TableFactor::Table { name, .. }, joins }] if joins.is_empty() && is(&crate::text::object(name)))
    }
}

/// `sql` (a query) with `extra` left out of each `*` of its own select list (`* EXCLUDE (…)`, joined to one it has): the
/// columns added to what a materialized view made with a `*` reads, which it hasn't, so that SHOW CREATE makes the same
/// view again (`ddl::keep_readers`, which proves it). None: no `*` there, or `sql` doesn't read back.
pub fn excluding(sql: &str, extra: &[String]) -> Option<String> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let mut q = Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut p| p.parse_query()).ok()?;
    let mut changed = false;
    body(&mut q.body, extra, &mut changed);
    return changed.then(|| q.to_string());

    fn body(b: &mut ast::SetExpr, extra: &[String], changed: &mut bool) {
        match b {
            ast::SetExpr::Select(s) => {
                for item in &mut s.projection {
                    let (ast::SelectItem::Wildcard(o) | ast::SelectItem::QualifiedWildcard(_, o)) = item else { continue };
                    let mut out = match o.opt_exclude.take() {
                        Some(ast::ExcludeSelectItem::Single(n)) => vec![n],
                        Some(ast::ExcludeSelectItem::Multiple(n)) => n,
                        None => vec![],
                    };
                    let quoted = |c: &String| if crate::objects::ident(c) == *c { ast::Ident::new(c) } else { ast::Ident::with_quote('"', c) };
                    out.extend(extra.iter().map(|c| ast::ObjectName::from(vec![quoted(c)])));
                    o.opt_exclude = Some(ast::ExcludeSelectItem::Multiple(out));
                    *changed = true;
                }
            }
            ast::SetExpr::Query(q) => body(&mut q.body, extra, changed),
            ast::SetExpr::SetOperation { left, right, .. } => {
                body(left, extra, changed);
                body(right, extra, changed);
            }
            _ => {}
        }
    }
}

/// A view's query with its outputs in a new order (`ALTER VIEW v ALTER COLUMN c AFTER b`): `order[i]` is the place, in
/// the outputs as they are, of the one that comes `i`-th. Each SELECT list is put in that order (every branch of a
/// UNION, INTERSECT or EXCEPT, and every row of a VALUES, so their columns still pair up), and what names an output by
/// its place follows it (`ORDER BY 2`, `GROUP BY 1`); a `SELECT *` of one subquery moves that subquery's outputs and its
/// alias's names. Nothing else in the query changes. Err: why this query can't be moved so (its outputs come from a
/// table's `*`, a branch matched BY NAME, an ORDER BY ALL, …), for the caller to say with the way round it. The caller
/// proves the result (`ddl::place_view_column`: it plans to the same columns, in the new order).
pub fn moved(sql: &str, order: &[usize]) -> Result<String, String> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let mut q = Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut p| p.parse_query()).map_err(|e| format!("its query doesn't read back ({e})"))?;
    query(&mut q, order)?;
    return Ok(q.to_string());

    fn query(q: &mut ast::Query, order: &[usize]) -> Result<(), String> {
        body(&mut q.body, order)?;
        // (`ORDER BY ALL` is read as a column `all` here, and made positions as the query runs: `friendly::order_by_all`)
        let all = |e: &ast::Expr| matches!(e, ast::Expr::Identifier(i) if i.quote_style.is_none() && i.value.eq_ignore_ascii_case("all"));
        match q.order_by.as_mut().map(|o| &mut o.kind) {
            Some(ast::OrderByKind::All(_)) => Err("its ORDER BY ALL sorts by the columns in their order: write them out (ORDER BY a, b, …)".into()),
            Some(ast::OrderByKind::Expressions(by)) if matches!(by.as_slice(), [b] if all(&b.expr)) => Err("its ORDER BY ALL sorts by the columns in their order: write them out (ORDER BY a, b, …)".into()),
            Some(ast::OrderByKind::Expressions(by)) => by.iter_mut().try_for_each(|b| place(&mut b.expr, order)),
            None => Ok(()),
        }
    }
    fn body(b: &mut ast::SetExpr, order: &[usize]) -> Result<(), String> {
        use ast::SetQuantifier as Q;
        match b {
            ast::SetExpr::Select(s) => select(s, order),
            ast::SetExpr::Query(q) => query(q, order),
            ast::SetExpr::SetOperation { set_quantifier: Q::ByName | Q::AllByName | Q::DistinctByName, .. } => Err("its branches are matched BY NAME, in the first one's order".into()),
            ast::SetExpr::SetOperation { left, right, .. } => body(left, order).and_then(|_| body(right, order)),
            ast::SetExpr::Values(v) => v.rows.iter_mut().try_for_each(|r| put(&mut r.content, order)),
            _ => Err("its query isn't a SELECT".into()),
        }
    }
    fn select(s: &mut ast::Select, order: &[usize]) -> Result<(), String> {
        let star = |i: &ast::SelectItem| matches!(i, ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..));
        if s.exclude.is_some() || s.projection.iter().any(|i| matches!(i, ast::SelectItem::ExprWithAliases { .. })) {
            return Err("its SELECT list doesn't name one column an item".into());
        }
        if s.projection.iter().any(star) {
            // (`SELECT * FROM (subquery) [AS] x [(names)]`: the subquery's outputs are its outputs, as it lists them)
            let plain = |o: &ast::WildcardAdditionalOptions| o.opt_ilike.is_none() && o.opt_exclude.is_none() && o.opt_except.is_none() && o.opt_replace.is_none() && o.opt_rename.is_none();
            let one = matches!(s.projection.as_slice(), [ast::SelectItem::Wildcard(o)] if plain(o)) && s.from.len() == 1 && s.from[0].joins.is_empty();
            let Some(ast::TableFactor::Derived { subquery, alias, .. }) = s.from.first_mut().map(|f| &mut f.relation).filter(|_| one) else {
                return Err("its `*` lists the columns of what it reads, in their order".into());
            };
            query(subquery, order)?;
            if let Some(a) = alias.as_mut().filter(|a| !a.columns.is_empty()) {
                put(&mut a.columns, order)?;
            }
        } else {
            put(&mut s.projection, order)?;
        }
        match &mut s.group_by {
            ast::GroupByExpr::Expressions(by, _) => by.iter_mut().try_for_each(|e| place(e, order)),
            ast::GroupByExpr::All(_) => Ok(()), // (every column that isn't an aggregate: the same set in any order)
        }
    }
    /// `items` in `order`: as many as there are outputs, or it isn't one item a column.
    fn put<T: Clone>(items: &mut Vec<T>, order: &[usize]) -> Result<(), String> {
        if items.len() != order.len() {
            return Err("its SELECT list doesn't name one column an item".into());
        }
        *items = order.iter().map(|&i| items[i].clone()).collect();
        Ok(())
    }
    /// An output named by its place (`ORDER BY 2`): the place it has now.
    fn place(e: &mut ast::Expr, order: &[usize]) -> Result<(), String> {
        if let ast::Expr::Value(v) = e {
            if let ast::Value::Number(n, _) = &mut v.value {
                if let Some(was) = n.parse::<usize>().ok().and_then(|n| n.checked_sub(1)).filter(|&n| n < order.len()) {
                    *n = (order.iter().position(|&i| i == was).expect("a permutation") + 1).to_string();
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_column_added_is_left_out_of_a_star_by_name() {
        let f = |sql: &str, extra: &[&str]| super::excluding(sql, &extra.iter().map(|c| c.to_string()).collect::<Vec<_>>());
        assert_eq!(f("SELECT * FROM t WHERE g > 0", &["z"]).as_deref(), Some("SELECT * EXCLUDE (z) FROM t WHERE g > 0"));
        assert_eq!(f("SELECT *, x + y AS s FROM t", &["z", "W"]).as_deref(), Some("SELECT * EXCLUDE (z, \"W\"), x + y AS s FROM t"));
        assert_eq!(f("SELECT * EXCLUDE (y) FROM t", &["z"]).as_deref(), Some("SELECT * EXCLUDE (y, z) FROM t"));
        assert_eq!(f("SELECT u.* FROM t AS u UNION ALL SELECT * FROM v", &["z"]).as_deref(), Some("SELECT u.* EXCLUDE (z) FROM t AS u UNION ALL SELECT * EXCLUDE (z) FROM v"));
        assert_eq!(f("SELECT g, x FROM t", &["z"]), None);
    }

    #[test]
    fn a_table_read_by_position_is_read_as_its_columns_were() {
        let t = |n: &str| n == "t";
        let cols = ["g".to_string(), "x".to_string(), "Y".to_string()];
        let f = |sql: &str| super::frozen(sql, &t, &cols);
        assert_eq!(f("SELECT * FROM t WHERE g > 0").as_deref(), Some("SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS t WHERE g > 0"));
        assert_eq!(f("SELECT u.*, v.n FROM t AS u JOIN v ON u.g = v.g").as_deref(), Some("SELECT u.*, v.n FROM (SELECT g, x, \"Y\" FROM t) AS u JOIN v ON u.g = v.g"));
        assert_eq!(f("SELECT * FROM t AS u (p, q, r)").as_deref(), Some("SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS u (p, q, r)"));
        assert_eq!(f("SELECT * FROM (SELECT * FROM t) AS pv").as_deref(), Some("SELECT * FROM (SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS t) AS pv")); // (a view written in)
        assert_eq!(f("WITH w AS (SELECT * EXCLUDE (x) FROM t) SELECT * FROM w UNION ALL SELECT * FROM t").as_deref(),
            Some("WITH w AS (SELECT * EXCLUDE (x) FROM (SELECT g, x, \"Y\" FROM t) AS t) SELECT * FROM w UNION ALL SELECT * FROM (SELECT g, x, \"Y\" FROM t) AS t"));
        let once = f("SELECT * FROM t").unwrap();
        assert_eq!(super::frozen(&once, &t, &["x".to_string(), "g".to_string()]), None); // (read so already: as it was)
        assert_eq!(f("SELECT * FROM u"), None);
        assert_eq!(f("SELECT * FROM t.t"), None); // (another schema's)
    }

    #[test]
    fn a_query_reads_columns_by_position_with_a_star_or_columns() {
        for sql in ["SELECT * FROM t", "SELECT a, * FROM t", "SELECT t.* FROM t JOIN u ON true", "SELECT DISTINCT * FROM t", "SELECT * EXCLUDE (a) FROM t",
            "WITH x AS (SELECT * FROM t) SELECT a FROM x", "SELECT COLUMNS('a|b') FROM t", "SELECT a FROM t UNION ALL SELECT * FROM u"] {
            assert!(by_position(sql), "{sql}");
        }
        for sql in ["SELECT a, b FROM t", "SELECT count(*) FROM t", "SELECT a * b, 2 * a FROM t", "SELECT '*' AS s, a FROM t", "SELECT a FROM t -- *", "SELECT x.columns FROM t x"] {
            assert!(!by_position(sql), "{sql}");
        }
    }

    #[test]
    fn a_view_reads_a_column_it_names_or_takes_all_of() {
        let r = |sql: &str, column: &str| super::reads_column(sql, column);
        assert!(r("SELECT a FROM t", "a"));
        assert!(!r("SELECT b FROM t", "a"));
        assert!(r("SELECT t.a FROM t", "a"));
        assert!(r("SELECT id FROM t WHERE a > 0", "a"));
        assert!(r("SELECT id FROM t GROUP BY a", "a"));
        assert!(r("SELECT id FROM t ORDER BY a", "a"));
        assert!(r("SELECT abs(a) FROM t", "a"));
        assert!(r("SELECT * FROM t", "a"));
        assert!(r("SELECT t.* FROM t", "a"));
        assert!(!r("SELECT count(*) FROM t", "a"));
        assert!(r("SELECT COLUMNS('x') FROM t", "a"));
        assert!(r("SELECT DISTINCT ON (b) * FROM t", "a"));
        assert!(r("SELECT id FROM t NATURAL JOIN u", "a"));
        assert!(r("SELECT id FROM t JOIN u USING (a)", "a"));
        assert!(r("SELECT id FROM t LEFT JOIN u USING (a)", "a"));
        assert!(r("SELECT id FROM t AS x(p, a)", "a"));
        assert!(r("SELECT s.f FROM t", "s"));
        assert!(!r("SELECT id FROM t", "s"));
        assert!(r("SELECT id FROM t PIVOT (count(id) FOR b IN ('x'))", "a"));
        assert!(r("TABLE t", "a"));
        assert!(r("SELECT id FROM t UNION ALL SELECT * FROM u", "a"));
        assert!(r("SELECT id FROM (SELECT a FROM t) s", "a"));
        assert!(!r("SELECT \"A\" FROM t", "a"));
        assert!(r("SELECT \"A\" FROM t", "A"));
        assert!(!r("SELECT a FROM t", "A"));
        assert!(r("not sql (", "a"));
    }

    use super::*;

    #[test]
    fn a_check_follows_its_columns_rename_and_goes_with_its_drop() {
        assert_eq!(check_renamed("n > 0", "n", "m"), "\"m\" > 0");
        assert_eq!(check_renamed("t.n > 0 AND nn < 2", "n", "Big One"), "t.\"Big One\" > 0 AND nn < 2");
        assert_eq!(check_renamed("\"N\" > 0", "n", "m"), "\"N\" > 0"); // (a quoted N is another column)
        assert_eq!(check_renamed("not sql (", "n", "m"), "not sql (");
        assert!(check_reads("n > 0 AND m < 3", "m"));
        assert!(check_reads("abs(t.m) < 3", "m"));
        assert!(!check_reads("nm > 0", "m"));
        assert!(!check_reads("'m' <> name", "m"));
    }

    #[test]
    fn a_views_outputs_move_with_what_names_them_by_place() {
        use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
        let read = |sql: &str| Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut p| p.parse_query()).unwrap().to_string();
        for (sql, order, want) in [
            ("SELECT a, b AS x, c + 1 FROM t", vec![2, 0, 1], "SELECT c + 1, a, b AS x FROM t"),
            ("SELECT a, b, count(*) FROM t GROUP BY 1, 2 ORDER BY 3 DESC, 1 LIMIT 5", vec![2, 0, 1], "SELECT count(*), a, b FROM t GROUP BY 2, 3 ORDER BY 1 DESC, 2 LIMIT 5"),
            ("SELECT a, b FROM t UNION ALL SELECT c, d FROM u ORDER BY 2", vec![1, 0], "SELECT b, a FROM t UNION ALL SELECT d, c FROM u ORDER BY 1"),
            ("SELECT a, b FROM t EXCEPT (SELECT c, d FROM u)", vec![1, 0], "SELECT b, a FROM t EXCEPT (SELECT d, c FROM u)"),
            ("VALUES (1, 'x'), (2, 'y')", vec![1, 0], "VALUES ('x', 1), ('y', 2)"),
            ("SELECT * FROM (VALUES (1, 'x')) AS v (n, s)", vec![1, 0], "SELECT * FROM (VALUES ('x', 1)) AS v (s, n)"),
            ("SELECT * FROM (SELECT a, b FROM t ORDER BY 1) AS s", vec![1, 0], "SELECT * FROM (SELECT b, a FROM t ORDER BY 2) AS s"),
            ("WITH w AS (SELECT * FROM t) SELECT a, b FROM w GROUP BY ALL", vec![1, 0], "WITH w AS (SELECT * FROM t) SELECT b, a FROM w GROUP BY ALL"),
            ("SELECT a, b FROM t ORDER BY a + 1, 9", vec![1, 0], "SELECT b, a FROM t ORDER BY a + 1, 9"),
        ] {
            assert_eq!(moved(sql, &order).as_deref(), Ok(read(want).as_str()), "{sql}");
        }
        for sql in ["SELECT * FROM t", "SELECT a, * FROM t", "SELECT t.* FROM t", "SELECT a, b FROM t ORDER BY ALL", "SELECT a, b FROM t ORDER BY ALL DESC LIMIT 2", "SELECT * FROM (SELECT a, b FROM t ORDER BY all) s", "SELECT a, b FROM t UNION BY NAME SELECT b, a FROM u",
            "SELECT * EXCLUDE (c) FROM (SELECT a, b, c FROM t) s", "SELECT * FROM (SELECT a FROM t) x JOIN (SELECT b FROM u) y ON true", "SELECT a FROM t", "INSERT INTO t VALUES (1, 2)"] {
            assert!(moved(sql, &[1, 0]).is_err(), "{sql}");
        }
    }

    #[test]
    fn an_added_column_takes_its_type_alone_and_null_in_the_rows_there() {
        let column = |sql: &str| {
            use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
            let Ok(statements) = Parser::parse_sql(&GenericDialect {}, &format!("ALTER TABLE t ADD COLUMN {sql}")) else { panic!("{sql}") };
            let ast::Statement::AlterTable(a) = &statements[0] else { panic!("{sql}") };
            let ast::AlterTableOperation::AddColumn { column_def, .. } = &a.operations[0] else { panic!("{sql}") };
            column_def.clone()
        };
        for (sql, owes) in [("c INT", false), ("c INT NULL", false), ("c INT DEFAULT NULL", false), ("c INT NOT NULL", true), ("c INT DEFAULT 7", true), ("c INT GENERATED ALWAYS AS IDENTITY", true)] {
            assert_eq!(fills_existing(&column(sql)), owes, "{sql}");
        }
        assert_eq!(beside_type(&column("c INT DEFAULT NULL")), None);
        assert_eq!(beside_type(&column("c INT CHECK (c > 0)")).as_deref(), Some("CHECK (c > 0)"));
        assert!(beside_type(&column("c INT UNIQUE")).is_some());
    }
}
