//! `EXPLAIN` of a write: `EXPLAIN INSERT`, `UPDATE`, `DELETE`, `MERGE` and `CREATE TABLE … AS` say the plan of the query whose rows the
//! write takes, and write nothing.
//!
//! The front's tree pass puts that query in the write's place, so every door, FORMAT and node explains it as any other:
//!
//! - an INSERT and a CREATE TABLE … AS: their query, or their VALUES;
//! - an UPDATE: the table's rows as they would be, `SELECT t.* REPLACE (v + 1 AS v) FROM t, others WHERE …`;
//! - a DELETE: the rows it takes, each once however many rows of a USING match it (an EXISTS);
//! - a MERGE: the source joined to the table, with the rows of either side that its clauses are for.
//!
//! What the write itself would be refused for is refused here where its text or its columns say it. EXPLAIN ANALYZE would have to run it.
use crate::asks::{Ask, Asks};
use crate::rules::rows;
use crate::text::{print, query_of, select_of};
use anyhow::{ensure, Result};
use datafusion::sql::sqlparser::ast::{
    self, AssignmentTarget, DescribeAlias, Expr, Join, JoinConstraint, JoinOperator, MergeClauseKind, ObjectName, Query, ReplaceSelectElement, ReplaceSelectItem, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, Statement, TableFactor, TableObject, TableWithJoins, VisitorMut, WildcardAdditionalOptions,
};
use std::ops::ControlFlow;

/// The front's look (`passes.rs`): an EXPLAIN with a word that writes.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "explain_writes.asked", order: 11, words: vec!["explain"], marks: vec![], literals: false, run: crate::passes::Run::Wants(asked) }
}

fn asked(sql: &str) -> bool { crate::explain::asked(sql) && crate::text::has_word_ci(sql, &["insert", "update", "delete", "merge", "create"]) }

/// The front's tree pass: after BY NAME's columns are listed, before any that reads a query.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "explain_writes.read", order: 9, looks: &["explain_writes.asked"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut explained = Explained::default();
        crate::asks::walk(front, stmts, &mut explained).await?;
        Ok(explained.any)
    })
}

/// Puts a write's query in its place, once an INSERT's table has said its columns.
#[derive(Default)]
struct Explained {
    asks: Asks,
    any: bool,
}

impl crate::asks::Asking for Explained {
    fn asks(&mut self) -> &mut Asks { &mut self.asks }
}

impl VisitorMut for Explained {
    type Break = anyhow::Error;

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<anyhow::Error> {
        let Statement::Explain { describe_alias: DescribeAlias::Explain, analyze, statement, options, .. } = s else { return ControlFlow::Continue(()) };
        // (`EXPLAIN (ANALYZE) …`: an option, on unless it says off)
        let asked = |o: &ast::UtilityOption| o.name.value.eq_ignore_ascii_case("analyze") && !o.arg.as_ref().is_some_and(|a| ["false", "off", "0"].contains(&a.to_string().trim_matches('\'').to_lowercase().as_str()));
        match self.explained(*analyze || options.iter().flatten().any(asked), statement) {
            Ok(()) => ControlFlow::Continue(()),
            Err(e) => ControlFlow::Break(e),
        }
    }
}

impl Explained {
    fn explained(&mut self, analyze: bool, s: &mut Statement) -> Result<()> {
        let Some((with, mut write)) = written(s) else { return Ok(()) };
        let what = crate::text::first_words(&print(&write), 1).join(" ");
        ensure!(!analyze, crate::codes::coded("0A000", format!("EXPLAIN ANALYZE would run the {what} it explains: write EXPLAIN {what} … for its plan, or run it and read what it took in pondra.history")));
        crate::rules::said::set_apart(&mut write)?;
        crate::rules::said::unread(&write)?;
        let into = match &write {
            Statement::Insert(ast::Insert { table: TableObject::TableName(name), columns, .. }) => Some((name.clone(), columns.clone())),
            _ => None,
        };
        let mut query = rows_of(write);
        if with.is_some() {
            query = Query { with, ..query_of(SetExpr::Query(Box::new(query))) };
        }
        if let Some((table, columns)) = into {
            // (a table or a column there is none of is refused as the INSERT is, and so is a query of another width)
            let list = if columns.is_empty() { "*".to_string() } else { columns.iter().map(print).collect::<Vec<_>>().join(", ") };
            let ours = self.asks.ask(|| Ask::Columns(format!("SELECT {list} FROM {} LIMIT 0", print(&table))));
            let given = self.asks.ask(|| Ask::Columns(format!("SELECT * FROM ({}) AS __written LIMIT 0", print(&query))));
            let (Some(ours), Some(given)) = (ours, given) else { return Ok(()) };
            let filled = columns.is_empty() && given.len() < ours.len(); // (the columns past a shorter row take their DEFAULTs)
            ensure!(given.len() == ours.len() || filled, rows::width_refused(&crate::text::object(&table), ours.len(), given.len()));
        }
        *s = Statement::Query(Box::new(query));
        self.any = true;
        Ok(())
    }
}

/// What Postgres's EXPLAIN of a write says over the plan of its rows.
#[cfg_attr(not(feature = "doors"), allow(dead_code))]
pub(crate) enum Said {
    /// `Update on t`: what it does, and to which table.
    Write(String),
    /// Nothing: a CREATE TABLE … AS is explained as its query, this one.
    Query(String),
}

/// What Postgres's EXPLAIN says of the write `sql`, an EXPLAIN, explains; none where it explains no write.
#[cfg_attr(not(feature = "doors"), allow(dead_code))]
pub(crate) fn said(sql: &str) -> Option<Said> {
    if !asked(sql) {
        return None;
    }
    let stmts = crate::parsed::read(sql).ok()?;
    let [Statement::Explain { describe_alias: DescribeAlias::Explain, analyze: false, statement, .. }] = &stmts[..] else { return None };
    let to = |does: &str, table: &TableFactor| match table {
        TableFactor::Table { name, .. } => Some(Said::Write(format!("{does} on {}", crate::text::object(name)))),
        _ => None,
    };
    match written(statement)?.1 {
        Statement::Insert(ast::Insert { table: TableObject::TableName(name), .. }) => Some(Said::Write(format!("Insert on {}", crate::text::object(&name)))),
        Statement::Update(u) => to("Update", &u.table.relation),
        Statement::Delete(ast::Delete { from: ast::FromTable::WithFromKeyword(from) | ast::FromTable::WithoutKeyword(from), .. }) => to("Delete", &from.first()?.relation),
        Statement::Merge(m) => to("Merge", &m.table),
        Statement::CreateTable(ast::CreateTable { query: Some(q), .. }) => Some(Said::Query(print(&*q))),
        _ => None,
    }
}

/// The write that `s` is, with the WITH it stands after.
fn written(s: &Statement) -> Option<(Option<ast::With>, Statement)> {
    match s {
        Statement::Query(q) => match q.body.as_ref() {
            SetExpr::Insert(w) | SetExpr::Update(w) | SetExpr::Delete(w) | SetExpr::Merge(w) => Some((q.with.clone(), w.clone())),
            _ => None,
        },
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_) => Some((None, s.clone())),
        Statement::CreateTable(c) if c.query.is_some() => Some((None, s.clone())),
        _ => None,
    }
}

/// The query whose rows `write` (one that `written` gives) takes.
fn rows_of(write: Statement) -> Query {
    match write {
        Statement::Insert(i) => i.source.map_or_else(|| query_of(select_of(vec![SelectItem::UnnamedExpr(null())], vec![], None)), |mut q| {
            if let SetExpr::Values(v) = q.body.as_mut() {
                v.rows.iter_mut().flat_map(|r| r.content.iter_mut()).for_each(given);
            }
            *q
        }),
        Statement::Update(u) => {
            let set = u.assignments.into_iter().filter_map(|mut a| {
                given(&mut a.value);
                let AssignmentTarget::ColumnName(ObjectName(parts)) = a.target else { return None }; // (each column apart: `set_apart`)
                Some(Box::new(ReplaceSelectElement { expr: a.value, column_name: parts.last()?.as_ident()?.clone(), as_keyword: true }))
            });
            let row = whole(&u.table.relation, Some(ReplaceSelectItem { items: set.collect() }).filter(|r| !r.items.is_empty()));
            let beside = match u.from {
                Some(ast::UpdateTableFromKind::BeforeSet(f) | ast::UpdateTableFromKind::AfterSet(f)) => f,
                None => vec![],
            };
            query_of(select_of(vec![row], std::iter::once(u.table).chain(beside).collect(), u.selection))
        }
        Statement::Delete(d) => {
            let (ast::FromTable::WithFromKeyword(from) | ast::FromTable::WithoutKeyword(from)) = d.from;
            let row = from.first().map(|t| whole(&t.relation, None));
            let taken = match d.using {
                Some(using) => Some(Expr::Exists { subquery: Box::new(query_of(select_of(vec![SelectItem::UnnamedExpr(null())], using, d.selection))), negated: false }),
                None => d.selection,
            };
            query_of(select_of(row.into_iter().collect(), from, taken))
        }
        Statement::Merge(m) => {
            let on = JoinConstraint::On(*m.on);
            let has = |of: fn(&MergeClauseKind) -> bool| m.clauses.iter().any(|c| of(&c.clause_kind));
            let join = match (has(|k| matches!(k, MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget)), has(|k| matches!(k, MergeClauseKind::NotMatchedBySource))) {
                (true, true) => JoinOperator::FullOuter(on),
                (true, false) => JoinOperator::Left(on),
                (false, true) => JoinOperator::Right(on),
                (false, false) => JoinOperator::Inner(on),
            };
            let from = TableWithJoins { relation: m.source, joins: vec![Join { relation: m.table, global: false, join_operator: join }] };
            query_of(select_of(vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())], vec![from], None))
        }
        Statement::CreateTable(ast::CreateTable { query: Some(q), .. }) => *q,
        _ => unreachable!("`written` gives no other"),
    }
}

/// Every column of the table a write names, `t.*`, those it sets with their new values.
fn whole(table: &TableFactor, opt_replace: Option<ReplaceSelectItem>) -> SelectItem {
    let options = WildcardAdditionalOptions { opt_replace, ..Default::default() };
    match crate::by_name::called(table) {
        Some(t) => SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(t)), options),
        None => SelectItem::Wildcard(options),
    }
}

/// A value as a query has it: a DEFAULT, which only a write knows, as NULL.
fn given(value: &mut Expr) {
    if rows::holds_default(value) {
        *value = rows::with_default_tree(value, "NULL").unwrap_or_else(|_| null());
    }
}

fn null() -> Expr { Expr::Value(ast::Value::Null.into()) }

#[cfg(test)]
mod tests {
    use super::*;

    /// The query each write's EXPLAIN explains.
    #[test]
    fn a_writes_query() {
        for (write, query) in [
            ("INSERT INTO t (a, b) SELECT x, y FROM u", "SELECT x, y FROM u"),
            ("INSERT INTO t VALUES (1, DEFAULT), (2, 'b')", "VALUES (1, NULL), (2, 'b')"),
            ("INSERT INTO t DEFAULT VALUES", "SELECT NULL"),
            ("UPDATE t SET v = v + 1, w = DEFAULT WHERE id = 3", "SELECT t.* REPLACE (v + 1 AS v, NULL AS w) FROM t WHERE id = 3"),
            ("UPDATE s.t AS x SET v = u.v FROM u, w WHERE x.id = u.id", "SELECT x.* REPLACE (u.v AS v) FROM s.t AS x, u, w WHERE x.id = u.id"),
            ("UPDATE t SET (a, b) = (1, 2)", "SELECT t.* REPLACE (1 AS a, 2 AS b) FROM t"),
            ("DELETE FROM t", "SELECT t.* FROM t"),
            ("DELETE FROM t USING u WHERE t.id = u.id", "SELECT t.* FROM t WHERE EXISTS (SELECT NULL FROM u WHERE t.id = u.id)"),
            ("MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN DELETE", "SELECT * FROM u INNER JOIN t ON t.id = u.id"),
            ("MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id) VALUES (u.id)", "SELECT * FROM u LEFT JOIN t ON t.id = u.id"),
            ("MERGE INTO t USING u ON t.id = u.id WHEN NOT MATCHED BY SOURCE THEN DELETE", "SELECT * FROM u RIGHT JOIN t ON t.id = u.id"),
            ("CREATE TABLE x AS SELECT * FROM t", "SELECT * FROM t"),
        ] {
            let stmt = crate::parsed::read(write).unwrap().remove(0);
            let (_, mut stmt) = written(&stmt).unwrap();
            crate::rules::said::set_apart(&mut stmt).unwrap();
            assert_eq!(print(&rows_of(stmt)), query, "{write}");
        }
        for other in ["SELECT 1", "TRUNCATE t", "CREATE TABLE x (a INT)"] {
            assert!(written(&crate::parsed::read(other).unwrap().remove(0)).is_none(), "{other}");
        }
    }
}
