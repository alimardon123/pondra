//! A `WINDOW` clause's windows, read where they are used. DataFusion reads `OVER w` only in the select list and drops the
//! PARTITION BY of `OVER (w ORDER BY id)`, so each call takes its window's whole resolved spec here, frame included, and
//! each definition stands alone: `WINDOW w2 AS (w ORDER BY x)` copies `w`, as Postgres and DuckDB do. The refusals are
//! Postgres's: a copy may not override a PARTITION BY or an ORDER BY, nor copy a window that has a frame.
//!
//! A SELECT's windows are seen by its own expressions and by its query's ORDER BY, and by nothing under a subquery, which
//! has its own `WINDOW`. The walk counts a depth for each query and each select, and keeps the windows of a select only
//! at its depth: a call sees the innermost SELECT's, and any other depth's name is no window (42704).

use anyhow::Result;
use datafusion::sql::sqlparser::ast::{
    self, Expr, Ident, NamedWindowDefinition, NamedWindowExpr, Query, Select, SetExpr, VisitorMut, WindowSpec, WindowType,
};
use std::ops::ControlFlow;

/// A window of a SELECT: its name as `text::ident` compares it, and its resolved spec (no name of its own).
type Window = (String, WindowSpec);

/// The windows of a SELECT, kept while the walk is at `depth`.
struct Scope {
    depth: usize,
    windows: Vec<Window>,
}

/// The walk of a statement: the depth it is at, the scopes of the SELECTs above it that have windows, and whether it changed.
#[derive(Default)]
struct Named {
    depth: usize,
    scopes: Vec<Scope>,
    changed: bool,
}

/// Replaces each window call that names a window (`OVER w`, `OVER (w …)`) by the window's resolved spec, and empties each
/// `WINDOW` clause. True when it changed something; a statement with no window name is walked once and left as it is.
pub fn rewrite(stmt: &mut ast::Statement) -> Result<bool> {
    let mut named = Named::default();
    match crate::walk::visit_mut(stmt, &mut named) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(named.changed),
    }
}

impl VisitorMut for Named {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<anyhow::Error> {
        self.depth += 1;
        // (the walk reaches a query's ORDER BY after its body, whose windows are gone by then: its calls are read here)
        if let (SetExpr::Select(select), Some(order)) = (&*query.body, &mut query.order_by) {
            if !select.named_window.is_empty() {
                let windows = match definitions(&select.named_window) {
                    Ok(windows) => windows,
                    Err(e) => return ControlFlow::Break(e),
                };
                if let ControlFlow::Break(e) = crate::walk::visit_mut(order, &mut Calls { windows: &windows, depth: 0 }) {
                    return ControlFlow::Break(e);
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<anyhow::Error> {
        self.depth += 1;
        if select.named_window.is_empty() {
            return ControlFlow::Continue(());
        }
        self.changed = true;
        let defs = std::mem::take(&mut select.named_window);
        select.window_before_qualify = false; // (the parser's note of a WINDOW clause it read first)
        match definitions(&defs) {
            Ok(windows) => {
                self.scopes.push(Scope { depth: self.depth, windows });
                ControlFlow::Continue(())
            }
            Err(e) => ControlFlow::Break(e),
        }
    }

    fn post_visit_select(&mut self, _: &mut Select) -> ControlFlow<anyhow::Error> {
        if self.scopes.last().is_some_and(|s| s.depth == self.depth) {
            self.scopes.pop();
        }
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        // (a call under a subquery finds no scope at its depth, so a name there is 42704 unless that subquery has its own)
        let windows: &[Window] = match self.scopes.last() {
            Some(s) if s.depth == self.depth => &s.windows,
            _ => &[],
        };
        match call(e, windows) {
            Ok(true) => {
                self.changed = true;
                ControlFlow::Continue(())
            }
            Ok(false) => ControlFlow::Continue(()),
            Err(err) => ControlFlow::Break(err),
        }
    }
}

/// The calls in a query's ORDER BY, read against its body's windows. A subquery in it has its own scope, so its calls are
/// left to the walk (`depth`).
struct Calls<'a> {
    windows: &'a [Window],
    depth: usize,
}

impl VisitorMut for Calls<'_> {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        if self.depth > 0 {
            return ControlFlow::Continue(());
        }
        match call(e, self.windows) {
            Ok(_) => ControlFlow::Continue(()),
            Err(err) => ControlFlow::Break(err),
        }
    }
}

/// A `WINDOW` clause's definitions, each resolved in order: a copy of an earlier one takes that one's spec.
fn definitions(defs: &[NamedWindowDefinition]) -> Result<Vec<Window>> {
    let mut out: Vec<Window> = Vec::with_capacity(defs.len());
    for NamedWindowDefinition(name, expr) in defs {
        let key = crate::text::ident(name);
        if out.iter().any(|(k, _)| *k == key) {
            return Err(crate::codes::coded("42P20", format!("window \"{}\" is already defined", name.value)));
        }
        let spec = match expr {
            // (Postgres refuses a copy by name alone; the copy must write its spec, so the one it copies is seen)
            NamedWindowExpr::NamedWindow(w) => {
                return Err(crate::codes::coded(
                    "0A000",
                    format!("WINDOW {} AS {}: write WINDOW {} AS ({})", name.value, w.value, name.value, w.value),
                ));
            }
            NamedWindowExpr::WindowSpec(spec) => match &spec.window_name {
                Some(w) => copy(find(&out, w)?, spec, w)?,
                None => spec.clone(),
            },
        };
        out.push((key, spec));
    }
    Ok(out)
}

/// The window `name` names, among `windows` (a name not there is 42704).
fn find<'a>(windows: &'a [Window], name: &Ident) -> Result<&'a WindowSpec> {
    let key = crate::text::ident(name);
    windows
        .iter()
        .find(|(k, _)| *k == key)
        .map(|(_, spec)| spec)
        .ok_or_else(|| crate::codes::coded("42704", format!("window \"{}\" does not exist", name.value)))
}

/// `spec`, written `(w …)`, as a copy of the window `base` (named `name`) that adds to it: the PARTITION BY and the ORDER BY
/// of `base` if it has one, else `spec`'s, and `spec`'s frame. Postgres refuses what would override either, or copy a frame.
fn copy(base: &WindowSpec, spec: &WindowSpec, name: &Ident) -> Result<WindowSpec> {
    let w = &name.value;
    if !base.partition_by.is_empty() && !spec.partition_by.is_empty() {
        return Err(crate::codes::coded("42P20", format!("cannot override PARTITION BY clause of window \"{w}\"")));
    }
    if !base.order_by.is_empty() && !spec.order_by.is_empty() {
        return Err(crate::codes::coded("42P20", format!("cannot override ORDER BY clause of window \"{w}\"")));
    }
    if base.window_frame.is_some() {
        return Err(crate::codes::coded("42P20", format!("cannot copy window \"{w}\" because it has a frame clause")));
    }
    Ok(WindowSpec {
        window_name: None,
        partition_by: if base.partition_by.is_empty() { spec.partition_by.clone() } else { base.partition_by.clone() },
        order_by: if base.order_by.is_empty() { spec.order_by.clone() } else { base.order_by.clone() },
        window_frame: spec.window_frame.clone(),
    })
}

/// `e`, if it is a window call that names a window among `windows`, with the window's resolved spec in its place. True when it
/// did. A name no window of `windows` has is 42704.
fn call(e: &mut Expr, windows: &[Window]) -> Result<bool> {
    let Expr::Function(f) = e else { return Ok(false) };
    let spec = match &f.over {
        Some(WindowType::NamedWindow(w)) => find(windows, w)?.clone(),
        Some(WindowType::WindowSpec(spec)) => match &spec.window_name {
            Some(w) => copy(find(windows, w)?, spec, w)?,
            None => return Ok(false),
        },
        None => return Ok(false),
    };
    f.over = Some(WindowType::WindowSpec(spec));
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(sql: &str) -> ast::Statement { crate::parsed::generic(sql).expect("parses").remove(0) }

    /// `sql` is rewritten to `want`, which prints, reads back and parses to the same text.
    fn rewritten(sql: &str, want: &str) {
        let mut stmt = parse(sql);
        assert!(rewrite(&mut stmt).expect("rewrites"), "changed: {sql}");
        let printed = crate::text::sql(&stmt);
        assert_eq!(printed, want, "from {sql}");
        assert!(crate::parsed::reads_back(&stmt), "reads back: {printed}");
        assert_eq!(parse(&printed).to_string(), stmt.to_string(), "parses to itself: {printed}");
    }

    /// `sql` is refused with `code` and `message`.
    fn refused(sql: &str, code: &str, message: &str) {
        let mut stmt = parse(sql);
        let err = rewrite(&mut stmt).expect_err(sql);
        assert_eq!(crate::codes::of(&err), code, "code of {sql}");
        assert_eq!(err.to_string(), message, "message of {sql}");
    }

    #[test]
    fn the_partition_of_a_named_window_is_kept() {
        rewritten(
            "SELECT sum(x) OVER (w ORDER BY id) FROM t WINDOW w AS (PARTITION BY g)",
            "SELECT sum(x) OVER (PARTITION BY g ORDER BY id) FROM t",
        );
        rewritten("SELECT lag(x) OVER (w ORDER BY id) FROM t WINDOW w AS (PARTITION BY g)", "SELECT lag(x) OVER (PARTITION BY g ORDER BY id) FROM t");
        rewritten("SELECT sum(x) OVER w FROM t WINDOW w AS (PARTITION BY g ORDER BY x)", "SELECT sum(x) OVER (PARTITION BY g ORDER BY x) FROM t");
    }

    #[test]
    fn a_plain_copy_and_a_frame_in_the_spec() {
        rewritten("SELECT sum(x) OVER (w) FROM t WINDOW w AS (PARTITION BY g ORDER BY x)", "SELECT sum(x) OVER (PARTITION BY g ORDER BY x) FROM t");
        rewritten(
            "SELECT sum(x) OVER (w ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t WINDOW w AS (PARTITION BY g)",
            "SELECT sum(x) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
        );
        rewritten(
            "SELECT sum(x) OVER w FROM t WINDOW w AS (PARTITION BY g ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            "SELECT sum(x) OVER (PARTITION BY g ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
        );
    }

    #[test]
    fn names_compare_as_sql_does() {
        rewritten("SELECT sum(x) OVER W FROM t WINDOW w AS (PARTITION BY g)", "SELECT sum(x) OVER (PARTITION BY g) FROM t");
        rewritten(r#"SELECT sum(x) OVER "W" FROM t WINDOW "W" AS (PARTITION BY g)"#, r#"SELECT sum(x) OVER (PARTITION BY g) FROM t"#);
        refused(r#"SELECT sum(x) OVER w FROM t WINDOW "W" AS (PARTITION BY g)"#, "42704", r#"window "w" does not exist"#);
        refused(r#"SELECT sum(x) OVER ("W") FROM t WINDOW w AS (PARTITION BY g)"#, "42704", r#"window "W" does not exist"#);
    }

    #[test]
    fn two_windows_and_copies_of_earlier_ones() {
        rewritten(
            "SELECT sum(x) OVER a, sum(y) OVER b FROM t WINDOW a AS (PARTITION BY g), b AS (PARTITION BY h ORDER BY x)",
            "SELECT sum(x) OVER (PARTITION BY g), sum(y) OVER (PARTITION BY h ORDER BY x) FROM t",
        );
        rewritten(
            "SELECT sum(x) OVER w2 FROM t WINDOW w AS (PARTITION BY g), w2 AS (w ORDER BY x)",
            "SELECT sum(x) OVER (PARTITION BY g ORDER BY x) FROM t",
        );
    }

    #[test]
    fn the_refusals() {
        refused(
            "SELECT sum(x) OVER (w PARTITION BY h) FROM t WINDOW w AS (PARTITION BY g)",
            "42P20",
            r#"cannot override PARTITION BY clause of window "w""#,
        );
        refused(
            "SELECT sum(x) OVER (w ORDER BY id) FROM t WINDOW w AS (ORDER BY x)",
            "42P20",
            r#"cannot override ORDER BY clause of window "w""#,
        );
        refused(
            "SELECT sum(x) OVER (w) FROM t WINDOW w AS (ORDER BY x ROWS UNBOUNDED PRECEDING)",
            "42P20",
            r#"cannot copy window "w" because it has a frame clause"#,
        );
        refused(
            "SELECT 1 FROM t WINDOW w AS (PARTITION BY g), w2 AS (w ORDER BY x), w2 AS (PARTITION BY h)",
            "42P20",
            r#"window "w2" is already defined"#,
        );
        refused(
            "SELECT 1 FROM t WINDOW w AS (PARTITION BY g), w AS (PARTITION BY h)",
            "42P20",
            r#"window "w" is already defined"#,
        );
        refused("SELECT sum(x) OVER w FROM t", "42704", r#"window "w" does not exist"#);
        refused("SELECT sum(x) OVER (w ORDER BY id) FROM t", "42704", r#"window "w" does not exist"#);
        refused(
            "SELECT 1 FROM t WINDOW w2 AS (w), w AS (PARTITION BY g)",
            "42704",
            r#"window "w" does not exist"#,
        );
        refused("SELECT 1 FROM t WINDOW w2 AS w, w AS (PARTITION BY g)", "0A000", "WINDOW w2 AS w: write WINDOW w2 AS (w)");
    }

    #[test]
    fn calls_in_expressions_and_arguments() {
        rewritten(
            "SELECT 1 + sum(x) OVER (w ORDER BY id) FROM t WINDOW w AS (PARTITION BY g)",
            "SELECT 1 + sum(x) OVER (PARTITION BY g ORDER BY id) FROM t",
        );
        rewritten("SELECT abs(sum(x) OVER w) FROM t WINDOW w AS (PARTITION BY g)", "SELECT abs(sum(x) OVER (PARTITION BY g)) FROM t");
    }

    #[test]
    fn the_query_order_by_qualify_and_having() {
        rewritten(
            "SELECT id FROM t WINDOW w AS (PARTITION BY g) ORDER BY sum(x) OVER w",
            "SELECT id FROM t ORDER BY sum(x) OVER (PARTITION BY g)",
        );
        rewritten(
            "SELECT id FROM t WINDOW w AS (PARTITION BY g) QUALIFY row_number() OVER w = 1",
            "SELECT id FROM t QUALIFY row_number() OVER (PARTITION BY g) = 1",
        );
        rewritten(
            "SELECT g FROM t GROUP BY g HAVING sum(x) OVER w > 1 WINDOW w AS (PARTITION BY g)",
            "SELECT g FROM t GROUP BY g HAVING sum(x) OVER (PARTITION BY g) > 1",
        );
    }

    #[test]
    fn a_subquery_has_its_own_windows() {
        refused("SELECT (SELECT sum(x) OVER w FROM u) FROM t WINDOW w AS (PARTITION BY g)", "42704", r#"window "w" does not exist"#);
        refused("SELECT id FROM t WINDOW w AS (PARTITION BY g) ORDER BY (SELECT sum(x) OVER w FROM u)", "42704", r#"window "w" does not exist"#);
        rewritten(
            "SELECT (SELECT sum(x) OVER w FROM u WINDOW w AS (PARTITION BY h)) FROM t WINDOW w AS (PARTITION BY g)",
            "SELECT (SELECT sum(x) OVER (PARTITION BY h) FROM u) FROM t",
        );
    }

    #[test]
    fn set_operation_arms_and_ctes_have_their_own() {
        rewritten(
            "SELECT sum(x) OVER w FROM t WINDOW w AS (PARTITION BY g) UNION ALL SELECT sum(x) OVER w FROM u WINDOW w AS (PARTITION BY h)",
            "SELECT sum(x) OVER (PARTITION BY g) FROM t UNION ALL SELECT sum(x) OVER (PARTITION BY h) FROM u",
        );
        refused(
            "SELECT sum(x) OVER w FROM t WINDOW w AS (PARTITION BY g) UNION ALL SELECT sum(x) OVER w FROM u",
            "42704",
            r#"window "w" does not exist"#,
        );
        rewritten(
            "WITH c AS (SELECT sum(x) OVER w FROM t WINDOW w AS (PARTITION BY g)) SELECT * FROM c",
            "WITH c AS (SELECT sum(x) OVER (PARTITION BY g) FROM t) SELECT * FROM c",
        );
    }

    #[test]
    fn a_statement_with_no_window_name_is_left_alone() {
        for sql in [
            "SELECT sum(x) OVER (PARTITION BY g ORDER BY id) FROM t",
            "SELECT id FROM t WHERE id IN (SELECT sum(x) OVER () FROM u) ORDER BY id",
            "UPDATE t SET a = 1 WHERE b = 2",
        ] {
            let mut stmt = parse(sql);
            assert!(!rewrite(&mut stmt).expect("walks"), "{sql}");
            assert_eq!(crate::text::sql(&stmt), crate::text::sql(&parse(sql)));
        }
    }
}
