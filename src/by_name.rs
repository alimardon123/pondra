//! DuckDB's and Spark's `INSERT INTO t BY NAME query`: each of the query's columns into the table's column of its name, as an
//! INSERT that lists them. The parser reads the two words as a column list of one column no table has (`NAMED`, `marked`, by
//! `friendly.spelled`'s hook), so the statement is a tree like any other wherever it stands (alone, in a PREPARE or an EXPLAIN,
//! after a WITH, with ON CONFLICT or RETURNING); this pass lists the query's columns there. `BY POSITION` is an INSERT's own way.
use anyhow::{anyhow, Result};
use datafusion::sql::sqlparser::ast::{Ident, Insert, ObjectName, Query, Statement, VisitorMut};
use datafusion::sql::sqlparser::keywords::Keyword as K;
use datafusion::sql::sqlparser::tokenizer::Token;
use std::ops::ControlFlow;

use crate::asks::{Ask, Asks};
use pondra_base::dialect::{Piece, Rest, Splice};

/// The column list a BY NAME stands as until its query's columns are known.
const NAMED: &str = "pondra_by_name";

/// The front's look (`passes.rs`): BY NAME, and an INSERT.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "by_name.wanted", order: 9, words: vec![], marks: vec![&["by", "name"]], literals: false, run: crate::passes::Run::Wants(wanted) }
}

fn wanted(sql: &str) -> bool { crate::text::has_word_ci(sql, &["insert"]) }

/// The front's tree pass (`front::Trees`): before any that reads an INSERT's columns.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "by_name.listed", order: 7, looks: &["by_name.wanted"], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let mut listed = Listed::default();
        crate::asks::walk(front, stmts, &mut listed).await?;
        Ok(listed.any)
    })
}

/// The splice for the words after an INSERT INTO's table, whose name starts at `from`: BY NAME's column list, or nothing for BY
/// POSITION.
pub(crate) fn marked(r: &Rest, from: usize) -> Option<Splice> {
    let mut at = from + r.is(from, K::TABLE) as usize;
    while matches!(r.token(at + 1), Token::Period) {
        at += 2;
    }
    let by = if r.is(at + 1, K::AS) { at + 3 } else { at + 1 }; // (`INSERT INTO t AS x BY NAME …`)
    let list = match () {
        _ if !matches!(r.token(at), Token::Word(_)) || !r.is(by, K::BY) => return None,
        _ if r.named(by + 1, "name") => vec![Piece::Text(format!("({NAMED})"))],
        _ if r.named(by + 1, "position") => vec![],
        _ => return None,
    };
    Some(r.splice(by, by + 2, list))
}

/// Lists each BY NAME's columns, once its query has said them.
#[derive(Default)]
struct Listed {
    asks: Asks,
    any: bool,
}

impl crate::asks::Asking for Listed {
    fn asks(&mut self) -> &mut Asks { &mut self.asks }
}

impl VisitorMut for Listed {
    type Break = anyhow::Error;

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.enter(q);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
        self.asks.leave();
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<anyhow::Error> {
        let Statement::Insert(Insert { columns, source: Some(rows), .. }) = s else { return ControlFlow::Continue(()) };
        if !matches!(columns.as_slice(), [c] if crate::text::object(c) == NAMED) {
            return ControlFlow::Continue(());
        }
        let probe = self.asks.over(format!("SELECT * FROM ({}) AS __by_name LIMIT 0", crate::text::print(&**rows)));
        if let Some(cols) = self.asks.ask(|| Ask::Columns(probe)) {
            if cols.is_empty() {
                return ControlFlow::Break(anyhow!("INSERT … BY NAME: the query has no columns to match by name"));
            }
            *columns = cols.iter().map(|c| ObjectName::from(Ident::with_quote('"', &c.name))).collect();
            self.any = true;
        }
        ControlFlow::Continue(())
    }
}
