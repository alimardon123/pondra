//! A window says all it means before DataFusion plans it. Its planner takes less from the text than SQL does (55.1), and each
//! gave a wrong answer without a word (12-22):
//!
//! - `OVER (w ORDER BY id)` and `WINDOW w2 AS (w ORDER BY id)` begin from the window `w` names: the planner read the rest and
//!   left out w's PARTITION BY and ORDER BY. Here each call gets its window written out, by Postgres's rules (a window's
//!   PARTITION BY and ORDER BY aren't overridden, one with a frame isn't built on), also one in the query's ORDER BY,
//!   which the planner looks past.
//! - A window with an ORDER BY and no frame runs to the last row that ties with its own. The planner tells such rows apart
//!   where the ORDER BY's column is a key of the FROM (`true_keys.rs`), though ROLLUP, CUBE and GROUPING SETS repeat it: in
//!   a SELECT with one of those the frame is written out.

use crate::codes::coded;
use crate::text;
use anyhow::{ensure, Result};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Expr, GroupByExpr, Ident, NamedWindowDefinition, NamedWindowExpr, Query, Select, SetExpr, VisitorMut, WindowFrame, WindowSpec, WindowType};
use std::ops::ControlFlow;

/// Whether `sql` may have a window to write out.
pub fn wanted(sql: &str) -> bool {
    text::has_word_ci(sql, &["window", "rollup", "cube", "grouping"]) && text::has_word_ci(sql, &["over"])
}

/// Each window call of `stmt` with its whole window.
pub fn made(stmt: &mut Statement) -> Result<()> {
    match stmt {
        Statement::Statement(s) => match crate::walk::visit_mut(s.as_mut(), &mut Whole::default()) {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(()),
        },
        Statement::Explain(e) => made(&mut e.statement),
        _ => Ok(()),
    }
}

/// What the window calls of one SELECT read from it.
#[derive(Default)]
struct Around {
    /// Its WINDOW clause, each whole.
    named: Vec<(String, WindowSpec)>,
    /// It repeats a key of its FROM (ROLLUP and its like).
    repeats: bool,
}

impl Around {
    fn of(s: &Select) -> Result<Around> {
        let mut around = Around::default();
        for NamedWindowDefinition(name, window) in &s.named_window {
            let name = text::ident(name);
            ensure!(around.named.iter().all(|(n, _)| *n != name), coded("42P20", format!("window \"{name}\" is already defined")));
            let spec = match window {
                NamedWindowExpr::NamedWindow(other) => around.find(other)?.clone(),
                NamedWindowExpr::WindowSpec(spec) => around.whole(spec.clone())?,
            };
            around.named.push((name, spec));
        }
        around.repeats = match &s.group_by {
            GroupByExpr::All(with) => !with.is_empty(),
            GroupByExpr::Expressions(by, with) => !with.is_empty() || by.iter().any(|e| matches!(e, Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_))),
        };
        Ok(around)
    }

    fn find(&self, name: &Ident) -> Result<&WindowSpec> {
        let name = text::ident(name);
        self.named.iter().find(|(n, _)| *n == name).map(|(_, w)| w).ok_or_else(|| coded("42704", format!("window \"{name}\" does not exist")))
    }

    /// `spec` with what the window it begins from says.
    fn whole(&self, mut spec: WindowSpec) -> Result<WindowSpec> {
        let Some(name) = spec.window_name.take() else { return Ok(spec) };
        let from = self.find(&name)?;
        let kept = |clause: &str| coded("42P20", format!("cannot override {clause} clause of window \"{}\"", text::ident(&name)));
        ensure!(spec.partition_by.is_empty(), kept("PARTITION BY"));
        ensure!(spec.order_by.is_empty() || from.order_by.is_empty(), kept("ORDER BY"));
        ensure!(from.window_frame.is_none(), coded("42P20", format!("cannot copy window \"{0}\" because it has a frame clause: write OVER {0}, or leave the frame out of {0}", text::ident(&name))));
        spec.partition_by.clone_from(&from.partition_by);
        if spec.order_by.is_empty() {
            spec.order_by.clone_from(&from.order_by);
        }
        Ok(spec)
    }

    fn call(&self, window: WindowType) -> Result<WindowType> {
        let mut spec = match window {
            WindowType::NamedWindow(name) => self.find(&name)?.clone(),
            WindowType::WindowSpec(spec) => self.whole(spec)?,
        };
        if self.repeats && !spec.order_by.is_empty() && spec.window_frame.is_none() {
            spec.window_frame = Some(WindowFrame::default()); // (RANGE UNBOUNDED PRECEDING, SQL's own)
        }
        Ok(WindowType::WindowSpec(spec))
    }
}

/// The walk: the SELECTs a call stands in, the innermost last. A query's ORDER BY stands in its SELECT.
#[derive(Default)]
struct Whole(Vec<Around>);

impl Whole {
    fn enter(&mut self, around: Result<Around>) -> ControlFlow<anyhow::Error> {
        match around {
            Ok(a) => self.0.push(a),
            Err(e) => return ControlFlow::Break(e),
        }
        ControlFlow::Continue(())
    }

    fn leave(&mut self) -> ControlFlow<anyhow::Error> {
        self.0.pop();
        ControlFlow::Continue(())
    }
}

impl VisitorMut for Whole {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.enter(match q.body.as_ref() {
            SetExpr::Select(s) => Around::of(s),
            _ => Ok(Around::default()),
        })
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> { self.leave() }

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<anyhow::Error> {
        let around = Around::of(s);
        s.named_window.clear(); // (each call has its own now)
        self.enter(around)
    }

    fn post_visit_select(&mut self, _: &mut Select) -> ControlFlow<anyhow::Error> { self.leave() }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<anyhow::Error> {
        if let (Expr::Function(f), Some(around)) = (e, self.0.last()) {
            match f.over.take().map(|w| around.call(w)).transpose() {
                Ok(over) => f.over = over,
                Err(e) => return ControlFlow::Break(e),
            }
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::sql::parser::DFParser;

    fn made(sql: &str) -> Result<String, String> {
        assert!(super::wanted(sql), "{sql}");
        let mut stmt = DFParser::parse_sql(sql).unwrap().pop_front().unwrap();
        super::made(&mut stmt).map(|()| stmt.to_string()).map_err(|e| format!("{} {e}", crate::codes::of(&e)))
    }

    #[test]
    fn each_call_has_its_whole_window() {
        for (sql, want) in [
            ("SELECT sum(x) OVER (w ORDER BY id) FROM t WINDOW w AS (PARTITION BY g)", "SELECT sum(x) OVER (PARTITION BY g ORDER BY id) FROM t"),
            ("SELECT sum(x) OVER W, max(x) OVER (\"w\" ROWS 1 PRECEDING) FROM t WINDOW w AS (ORDER BY id)", "SELECT sum(x) OVER (ORDER BY id), max(x) OVER (ORDER BY id ROWS 1 PRECEDING) FROM t"),
            ("SELECT sum(x) OVER b FROM t WINDOW a AS (PARTITION BY g), b AS (a ORDER BY id) ORDER BY max(x) OVER a", "SELECT sum(x) OVER (PARTITION BY g ORDER BY id) FROM t ORDER BY max(x) OVER (PARTITION BY g)"),
            // (a subquery's windows are its own, and a set operation's sides each theirs)
            ("SELECT sum(x) OVER w, (SELECT max(y) OVER w FROM u WINDOW w AS (ORDER BY y)) FROM t WINDOW w AS (ORDER BY id)", "SELECT sum(x) OVER (ORDER BY id), (SELECT max(y) OVER (ORDER BY y) FROM u) FROM t"),
            ("SELECT sum(x) OVER w FROM t WINDOW w AS (ORDER BY a) UNION ALL SELECT sum(x) OVER w FROM t WINDOW w AS (ORDER BY b)", "SELECT sum(x) OVER (ORDER BY a) FROM t UNION ALL SELECT sum(x) OVER (ORDER BY b) FROM t"),
            // (a frame only where the SELECT repeats its keys, and none is written)
            ("SELECT sum(n) OVER (ORDER BY id), sum(n) OVER (ORDER BY id ROWS 1 PRECEDING), sum(n) OVER () FROM t GROUP BY ROLLUP (id)", "SELECT sum(n) OVER (ORDER BY id RANGE UNBOUNDED PRECEDING), sum(n) OVER (ORDER BY id ROWS 1 PRECEDING), sum(n) OVER () FROM t GROUP BY ROLLUP (id)"),
            ("SELECT sum(n) OVER (ORDER BY id) FROM (SELECT id FROM t GROUP BY CUBE (id)) q", "SELECT sum(n) OVER (ORDER BY id) FROM (SELECT id FROM t GROUP BY CUBE (id)) q"),
        ] {
            let plain = |s: &str| s.replace(" AS q", " q"); // (either way an alias is printed)
            assert_eq!(made(sql).map(|m| plain(&m)), Ok(plain(want)), "{sql}");
        }
    }

    #[test]
    fn a_window_is_refused_as_postgres_refuses_it() {
        for (over, windows, want) in [
            ("(w ORDER BY id)", "w AS (ORDER BY g)", "42P20 cannot override ORDER BY clause of window \"w\""),
            ("(w PARTITION BY g)", "w AS (ORDER BY g)", "42P20 cannot override PARTITION BY clause of window \"w\""),
            ("(w)", "w AS (ORDER BY g ROWS 1 PRECEDING)", "42P20 cannot copy window \"w\" because it has a frame clause"),
            ("nope", "w AS (ORDER BY g)", "42704 window \"nope\" does not exist"),
            ("w", "w AS (ORDER BY g), w AS (ORDER BY id)", "42P20 window \"w\" is already defined"),
        ] {
            let refused = made(&format!("SELECT sum(x) OVER {over} FROM t WINDOW {windows}")).unwrap_err();
            assert!(refused.starts_with(want), "{refused}");
        }
    }
}
