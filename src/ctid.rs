//! Postgres's `ctid`, the place a row has in its table, as `_row_id`: scripts that take a duplicate out name their rows by it
//! (`DELETE FROM t WHERE ctid NOT IN (SELECT min(ctid) FROM t GROUP BY k)`, `WHERE a.ctid < b.ctid`), and Pondra's own id does what
//! they ask of it. It is a number, not `(0,1)`, and a row keeps it through an UPDATE. Asked only of a query that was refused: a
//! table's own column of the name comes first.
use datafusion::sql::sqlparser::ast::{Ident, SelectItem, SetExpr, Statement};
use datafusion::sql::sqlparser::tokenizer::Token;

use crate::text;

const CTID: &str = "ctid";

/// Whether `said`, the planner's refusal of `sql`, may be of the name.
pub(crate) fn refused(sql: &str, said: &str) -> bool { crate::whole_rows::refused(said) && text::has_word_ci(sql, &[CTID]) }

/// `sql` with the name written `_row_id` wherever it stands, the query's own items still called `ctid`. None where it stands nowhere.
pub(crate) fn written(sql: &str) -> Option<String> {
    let is = |t: &Token| matches!(t, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(CTID));
    let edits: Vec<_> = text::tokens(sql)?.solid().into_iter().filter(|t| is(t.token)).map(|t| (t.start, t.end, text::ROW_ID.to_string())).collect();
    if edits.is_empty() {
        return None;
    }
    let mut stmts = crate::parsed::generic(&text::spliced(sql, edits)?).ok()?;
    if let [Statement::Query(q)] = &mut stmts[..] {
        named(&mut q.body);
    }
    Some(text::text_kept(stmts))
}

/// Each item of `body`'s list that is the column, called by the name it was asked by.
fn named(body: &mut SetExpr) {
    match body {
        SetExpr::Select(s) => {
            for item in &mut s.projection {
                if let SelectItem::UnnamedExpr(e) = item {
                    if text::column_of(e).is_some_and(|c| c.value == text::ROW_ID) {
                        *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::new(CTID) };
                    }
                }
            }
        }
        SetExpr::SetOperation { left, .. } => named(left),
        SetExpr::Query(q) => named(&mut q.body),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_rows_place_is_its_row_id() {
        for (sql, reads) in [
            ("SELECT ctid, t.CTID, id FROM t ORDER BY ctid", "SELECT _row_id AS ctid, t._row_id AS ctid, id FROM t ORDER BY _row_id"),
            ("SELECT count(*) FROM t a JOIN t b ON a.ctid < b.ctid", "SELECT count(*) FROM t AS a JOIN t AS b ON a._row_id < b._row_id"),
            ("SELECT n FROM t WHERE ctid IN (SELECT ctid FROM t LIMIT 1) AND s <> 'ctid'", "SELECT n FROM t WHERE _row_id IN (SELECT _row_id FROM t LIMIT 1) AND s <> 'ctid'"),
        ] {
            assert!(super::refused(sql, "Schema error: No field named ctid."), "{sql}");
            assert_eq!(super::written(sql).as_deref(), Some(reads));
        }
        assert_eq!(super::written("SELECT \"ctid\", 'ctid' FROM t"), None);
        assert!(!super::refused("SELECT ctids FROM t", "No field named ctids."));
    }
}
