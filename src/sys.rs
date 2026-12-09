//! System columns in SQL: `SELECT *` leaves them out, and a query that names one gets them (`SELECT _row_id, * FROM t`),
//! as `planned` and `hide` rewrite it. The names a lake hides are here too: a table's replaced rows (`deleted`), and the
//! staged table a `CREATE OR REPLACE TABLE` builds (`staged`). The columns themselves, and their stamps, are `row_stamps.rs`'s.
use std::borrow::Cow;
use crate::text::NAMES;

/// Does `sql` name a system column? A word match, for an error's text (`App::query`); a statement's are its names
/// (`mentioned::columns`).
pub fn mentioned(sql: &str) -> bool {
    sql.to_lowercase().split(|c: char| !(c.is_alphanumeric() || c == '_')).any(|w| NAMES.contains(&w))
}

/// SQL as a node plans it: each ASOF JOIN as the LEFT JOIN that carries its marker (`asof::as_of`), and `*` without the
/// system columns (`hide`).
pub fn planned(sql: &str) -> anyhow::Result<Cow<'_, str>> {
    Ok(match crate::asof::as_of(sql)? {
        Cow::Borrowed(s) => hide(s), // (and `*` without the system columns)
        Cow::Owned(s) => Cow::Owned(hide(&s).into_owned()),
    })
}

/// `*` without the system columns, in a query that names one (so they are in its tables):
/// `SELECT *, _row_id FROM t` shows the table's columns and `_row_id` once. Only a SELECT from one
/// table is rewritten; over a join, `*` shows each table's system columns too.
/// A keyed table's `_deleted` too, which reads leave out unless a query names it
/// (`query::named`): `SELECT *, _deleted FROM t` shows it once.
pub fn hide(sql: &str) -> Cow<'_, str> {
    let (system, deleted) = crate::mentioned::columns(sql); // (as the session gives the tables theirs: `query::session_reading`)
    if !system && !deleted {
        return Cow::Borrowed(sql);
    }
    let Ok(mut stmts) = crate::parsed::generic(sql) else { return Cow::Borrowed(sql) }; // (the front's, or a look's: `parsed.rs`)
    match hide_tree(&mut stmts, system, deleted) {
        true => Cow::Owned(crate::text::text_kept(stmts)), // (kept as its parse: the engine plans from it, `parsed::keep`)
        false => Cow::Borrowed(sql),
    }
}

/// `hide` over a parse whose text names a system column (`system`) or `_deleted` (`mentioned::columns`): whether it
/// changed it.
fn hide_tree(stmts: &mut Vec<datafusion::sql::sqlparser::ast::Statement>, system: bool, deleted: bool) -> bool {
    use datafusion::sql::sqlparser::ast::*;
    use std::ops::ControlFlow;
    struct Hide {
        ctes: Vec<String>,
        changed: bool,
        names: Vec<&'static str>,
    }
    impl VisitorMut for Hide {
        type Break = ();
        fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
            self.ctes.extend(q.with.iter().flat_map(|w| &w.cte_tables).map(|c| c.alias.name.value.to_lowercase()));
            let SetExpr::Select(s) = q.body.as_mut() else { return ControlFlow::Continue(()) };
            let [TableWithJoins { relation: TableFactor::Table { name, .. }, joins }] = &s.from[..] else { return ControlFlow::Continue(()) };
            let cte = name.0.len() == 1 && name.0[0].as_ident().is_some_and(|i| self.ctes.contains(&i.value.to_lowercase()));
            if !joins.is_empty() || cte {
                return ControlFlow::Continue(());
            }
            for item in &mut s.projection {
                let (SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o)) = item else { continue };
                if o.opt_exclude.is_none() && o.opt_except.is_none() {
                    o.opt_exclude = Some(ExcludeSelectItem::Multiple(self.names.iter().map(|n| ObjectName::from(vec![Ident::new(*n)])).collect()));
                    self.changed = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let names = NAMES.iter().copied().filter(|_| system).chain(deleted.then_some("_deleted")).collect();
    let mut v = Hide { ctes: vec![], changed: false, names };
    let _ = crate::walk::visit_mut(stmts, &mut v);
    v.changed
}

/// `planned` over the front's statement (phase 6, step 8): its tree, when the front made one, rewritten as `planned`
/// rewrites the text (ASOF JOIN, `*` without the system columns) and never printed and parsed again. The text that goes
/// with it is the tree's (what a caller shows, sends another node or keeps in its history). With no tree the text is
/// `planned`'s, and the engine parses it once.
pub fn planned_front(front: &crate::front::Expanded) -> anyhow::Result<crate::front::Expanded> {
    let Some(Ok(stmts)) = front.tree.as_deref() else {
        return Ok(crate::front::Expanded::of_text(planned(&front.text)?.into_owned()));
    };
    let (system, deleted) = crate::mentioned::columns(&front.text);
    let (asof, hide) = (crate::asof::asked(&front.text), system || deleted);
    if !asof && !hide {
        return Ok(front.clone());
    }
    let mut stmts = stmts.clone();
    let changed = (asof && crate::asof::as_of_tree(&mut stmts)?) | (hide && hide_tree(&mut stmts, system, deleted));
    Ok(match changed {
        true => crate::front::Expanded { text: crate::text::text_kept(stmts.clone()), tree: Some(std::sync::Arc::new(Ok(stmts))), sent: front.sent.and(crate::codes::Places::Tree) }, // (its text printed as `text_kept` prints it: `- -3` stays itself)
        false => front.clone(),
    })
}

/// The table holding a table's replaced rows (`{t}$deleted`, with UPDATE, DELETE and MERGE on an
/// append table): the lake's own, never listed or queried by name. (`$`: no name a user gives
/// has one, and object stores take it as it is.)
pub fn deleted(table: &str) -> String { format!("{table}$deleted") }

pub fn hidden(table: &str) -> bool { table.contains('$') }

/// The name a `CREATE OR REPLACE TABLE` builds its new table under while the statement runs, until
/// `replace::replace` puts it in the old one's place (`$`: a name no user gives, as with `deleted`). It
/// depends on the job, so a statement's retry finds the table its first try made.
pub fn staged(table: &str, job: &str) -> String { format!("{table}$new-{}", &crate::users::sha256(job)[..8]) }

/// A staged table a transaction's CREATE TABLE … AS made (step 10, T8: `txn::made_as`), by its `made_by`: its job is the
/// transaction's (`txn:…`), never a statement's. Its COMMIT renames it to the name the transaction gave it
/// (`ddl::renamable`), and it is given a folder of its own (`write::table_def`), not the live table's a replace's takes.
pub fn staged_in_txn(name: &str, made_by: Option<&str>) -> bool { staged_for(name).is_some() && made_by.is_some_and(|m| m.starts_with("txn:")) }

pub use crate::text::staged_for; // (the table a staged name is for: `text.rs`, where the catalog reads it too)
pub use crate::row_stamps::{at_commit, columns, derive, holds, stamp, stamp_stream, time, with_sys};

/// Is a staged table left behind (a node died between its define and its replace) and old enough to
/// let go? `made_ms` is when it was made; a replace takes seconds, so `secs` (PONDRA_STAGED_SECS) is
/// far past any statement still running.
pub fn stale_staged(name: &str, made_ms: u64, now_ms: u64, ms: u64) -> bool {
    staged_for(name).is_some() && now_ms.saturating_sub(made_ms) >= ms
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `planned` writes, `*` without the system columns or an ASOF JOIN as the LEFT JOIN that carries its marker, is
    /// kept as its parse (`text::text_kept`): the engine plans from that tree and parses the text no more (step 8, 9c).
    #[test]
    fn a_planned_text_is_kept_as_its_parse() {
        crate::context::sync_scope(|| for sql in ["SELECT *, _row_id FROM t", "SELECT * FROM t WHERE _deleted", "SELECT * FROM trades t ASOF JOIN quotes q MATCH_CONDITION (t.ts >= q.ts) ON t.sym = q.sym"] {
            let out = planned(sql).unwrap();
            assert_ne!(out, sql, "rewritten");
            let kept = crate::parsed::already(&out).unwrap_or_else(|| panic!("not kept: {out}"));
            let stmts = kept.as_ref().as_ref().unwrap();
            assert_eq!(stmts.iter().map(crate::text::sql).collect::<Vec<_>>().join(";\n"), out, "kept as what it prints");
        });
        assert!(matches!(planned("SELECT * FROM t").unwrap(), Cow::Borrowed(_)), "nothing to do: as written");
    }

    #[test]
    fn staged_names_are_per_job_and_read_back() {
        let a = staged("s.t", "job-1");
        assert_eq!(a, staged("s.t", "job-1"), "a retry finds its own staged table");
        assert_ne!(a, staged("s.t", "job-2"));
        assert_eq!(staged_for(&a), Some("s.t"));
        assert_eq!(staged_for("t"), None);
        assert_eq!(staged_for("t$new-zz"), None, "eight hex digits, as `staged` makes them");
        assert_eq!(staged_for("t$deleted"), None);
    }

    #[test]
    fn a_staged_table_is_stale_only_past_its_time() {
        let name = staged("t", "job-1");
        assert!(!stale_staged(&name, 1_000, 1_000 + 86_399_999, 86_400_000));
        assert!(stale_staged(&name, 1_000, 1_000 + 86_400_000, 86_400_000));
        assert!(!stale_staged("t", 0, u64::MAX, 86_400_000), "a table that isn't staged is never stale");
    }
}
