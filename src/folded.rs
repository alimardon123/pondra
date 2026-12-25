//! A name written without quotes is in lower case, whatever letters it is written in, as Postgres's lexer reads it. The planner
//! reads most names so, but not a table function's (`FROM GENERATE_SERIES(1, 3)`) nor those a star leaves out or replaces
//! (`* EXCLUDE (Id)`), and the front's passes compare names and expressions with each other. So the front reads a statement again
//! with those names in lower case (`text::folded`) before a pass looks at it, and a stored body where it puts one in (`body`).
use datafusion::sql::sqlparser::ast::{ExcludeSelectItem, Ident, RenameSelectItem, Select, SelectItem, Statement, TableFactor, Visitor, WildcardAdditionalOptions};
use std::borrow::Cow;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// The front's look (`passes.rs`): capitals where the planner would read a name as written (`Exact`).
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "folded.exact", order: 4, words: vec!["from", "using", "exclude", "except", "replace", "rename"], marks: vec![], literals: false, run: crate::passes::Run::Wants(wanted) }
}

fn wanted(sql: &str) -> bool {
    static CALLED: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r"(?s)\b(?i:from|using)\b(?:.*(?i:,|\bjoin\b|\blateral\b))?\s*[\w.]*[A-Z]\w*\s*\("));
    static STARRED: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r"\*\s*(?i:exclude|except|replace|rename)\b"));
    let capitals = || sql.bytes().any(|b| b.is_ascii_uppercase());
    CALLED.is_match(sql) || STARRED.is_match(sql) && capitals()
}

/// A stored body as it is read: its names in lower case.
pub(crate) fn body(sql: &str) -> Cow<'_, str> { crate::text::folded(sql).map_or(Cow::Borrowed(sql), Cow::Owned) }

/// `stmts`, `sql`'s parse, read again with their names in lower case. Whether that says anything the planner would have read
/// otherwise. (A definition keeps the text it was written with: a view's or a macro's is read by `body`, and a materialized view's
/// only where the planner would misread it, so one made again by the same text is the same.)
pub(crate) fn read(sql: &str, stmts: &mut [Statement]) -> bool {
    let Some(lower) = crate::text::folded(sql) else { return false };
    let Ok(lower) = crate::parsed::pondra(&lower) else { return false };
    let mut changed = false;
    for (stmt, mut read) in stmts.iter_mut().zip(lower) {
        let exact = crate::walk::visit(stmt, &mut Exact).is_break();
        match stmt {
            Statement::CreateView(v) if !v.materialized || !exact => continue,
            Statement::CreateView(_) | Statement::CreateTable(_) => {
                changed |= crate::headings::made(std::slice::from_mut(stmt)); // (its columns are headed as they were written)
                crate::headings::kept(stmt, &mut read);
            }
            Statement::Query(_) | Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_) | Statement::Explain { .. } => {}
            _ => continue,
        }
        changed |= exact;
        *stmt = read;
    }
    changed
}

/// Stops at a name with capitals, written without quotes, that the planner reads as written.
struct Exact;

impl Visitor for Exact {
    type Break = ();

    fn pre_visit_table_factor(&mut self, f: &TableFactor) -> ControlFlow<()> {
        let name = match f {
            TableFactor::Table { name, args: Some(_), .. } | TableFactor::Function { name, .. } => name,
            _ => return ControlFlow::Continue(()),
        };
        stop(name.0.iter().filter_map(|p| p.as_ident()).any(capitals))
    }

    fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> { stop(s.projection.iter().any(of_star)) }

    fn pre_visit_statement(&mut self, s: &Statement) -> ControlFlow<()> {
        let returning = match s {
            Statement::Insert(i) => &i.returning,
            Statement::Update(u) => &u.returning,
            Statement::Delete(d) => &d.returning,
            _ => &None,
        };
        stop(returning.iter().flatten().any(of_star))
    }
}

fn stop(found: bool) -> ControlFlow<()> { if found { ControlFlow::Break(()) } else { ControlFlow::Continue(()) } }

fn capitals(i: &Ident) -> bool { crate::text::ident(i) != i.value }

/// Whether an item is a star whose options name a column so.
fn of_star(item: &SelectItem) -> bool {
    let (SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o)) = item else { return false };
    let WildcardAdditionalOptions { opt_exclude, opt_except, opt_replace, opt_rename, .. } = o;
    let excluded = match opt_exclude {
        Some(ExcludeSelectItem::Single(n)) => std::slice::from_ref(n),
        Some(ExcludeSelectItem::Multiple(ns)) => &ns[..],
        None => &[],
    };
    let renamed = match opt_rename {
        Some(RenameSelectItem::Single(p)) => std::slice::from_ref(p),
        Some(RenameSelectItem::Multiple(ps)) => &ps[..],
        None => &[],
    };
    excluded.iter().flat_map(|n| &n.0).filter_map(|p| p.as_ident()).any(capitals)
        || opt_except.iter().flat_map(|e| std::iter::once(&e.first_element).chain(&e.additional_elements)).any(capitals)
        || opt_replace.iter().flat_map(|r| &r.items).any(|r| capitals(&r.column_name))
        || renamed.iter().any(|r| capitals(&r.ident) || capitals(&r.alias))
}

#[cfg(test)]
mod tests {
    fn read(sql: &str) -> (bool, String) {
        let mut stmts = crate::parsed::pondra(sql).unwrap();
        let changed = super::read(sql, &mut stmts);
        (changed, stmts.iter().map(crate::text::print).collect::<Vec<_>>().join("; "))
    }

    #[test]
    fn a_name_the_planner_reads_as_written_is_looked_for() {
        for sql in [
            "SELECT * FROM GENERATE_SERIES(1, 3)",
            "SELECT * FROM t JOIN Range(3) ON true",
            "SELECT * FROM t, LATERAL Unnest(t.l)",
            "SELECT * FROM t, u, Range(3)",
            "MERGE INTO t USING Range(3) AS r ON t.a = r.value WHEN MATCHED THEN DELETE",
            "SELECT * EXCLUDE (Id) FROM t",
            "SELECT t.* replace (1 AS X) FROM t",
            "DELETE FROM t RETURNING * EXCLUDE (Id)",
        ] {
            assert!(super::wanted(sql), "{sql}");
            assert!(read(sql).0, "{sql}");
        }
        for sql in ["SELECT Y, SUM(X) FROM T WHERE X > 1", "SELECT * FROM range(3)", "SELECT 1"] {
            assert!(!super::wanted(sql), "{sql}");
            assert!(!read(sql).0, "{sql}");
        }
    }

    /// A definition's text stays, and a made table's columns are headed as they were written.
    #[test]
    fn a_statement_is_read_in_lower_case() {
        for (sql, want) in [
            ("SELECT A.B, \"C\", 'D' FROM Tab A", "SELECT a.b, \"C\", 'D' FROM tab a"),
            ("CREATE TABLE T AS SELECT Sum(X), Y FROM U", "CREATE TABLE t AS SELECT sum(x) AS \"Sum(X)\", y FROM u"),
            ("CREATE VIEW V AS SELECT X FROM T", "CREATE VIEW V AS SELECT X FROM T"),
            ("CREATE MATERIALIZED VIEW V AS SELECT X FROM T", "CREATE MATERIALIZED VIEW V AS SELECT X FROM T"),
            ("CREATE MATERIALIZED VIEW V AS SELECT * EXCLUDE (X) FROM T", "CREATE MATERIALIZED VIEW v AS SELECT * EXCLUDE (x) FROM t"),
        ] {
            assert_eq!(read(sql).1, want, "{sql}");
        }
    }
}
