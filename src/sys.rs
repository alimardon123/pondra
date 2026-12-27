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

/// SQL as a node plans it: each ASOF JOIN as the LEFT JOIN that carries its marker (`asof::as_of`), and `*` without
/// the system columns (`hide`). Both are made in the text's one parse (`rewritten`, as `planned_front` makes the
/// front's); its print, where it changed, is kept as that text's parse (`text::text_kept`).
pub fn planned(sql: &str) -> anyhow::Result<Cow<'_, str>> {
    Ok(match rewritten(sql, None, true)? {
        Rewrite::Changed(stmts) => Cow::Owned(crate::text::text_kept(stmts)),
        Rewrite::None | Rewrite::Same(_) => Cow::Borrowed(sql),
    })
}

/// What `rewritten` made of a text.
enum Rewrite {
    /// Nothing asked (no ASOF JOIN; no system column or `hide` false), or a text the parser doesn't take.
    None,
    /// Asked, nothing changed. It holds the parse it read.
    Same(crate::context::Parsed),
    /// The rewritten statements.
    Changed(Vec<datafusion::sql::sqlparser::ast::Statement>),
}

/// The rewrites `planned_front` and `planned` make, in one parse: each ASOF JOIN as its LEFT JOIN
/// (`asof::as_of_tree`) and `*` without the system columns (`hide_tree`), over `tree` (the caller's parse) or else
/// `sql`'s own (`parsed::shared`). Nothing asked, or a text the parser doesn't take, is `None`; one asked but
/// unchanged gives its parse back.
fn rewritten(sql: &str, tree: Option<&crate::context::Parsed>, hide: bool) -> anyhow::Result<Rewrite> {
    let named = Named::of(sql);
    let (asof, hide) = (crate::asof::asked(sql), hide && named.any());
    if !asof && !hide {
        return Ok(Rewrite::None);
    }
    // (a parse nobody else holds is rewritten in place, as `parsed::generic` takes it; the caller's tree, or one the
    // statement's context keeps, is copied)
    let rewrite = |stmts: &mut Vec<datafusion::sql::sqlparser::ast::Statement>| -> anyhow::Result<bool> {
        Ok((asof && crate::asof::as_of_tree(stmts)?) | (hide && hide_tree(stmts, named)))
    };
    let parse = match tree {
        Some(tree) => tree.clone(),
        None => match std::sync::Arc::try_unwrap(crate::parsed::shared(sql)) {
            Ok(Ok(mut stmts)) => {
                return Ok(match rewrite(&mut stmts)? {
                    true => Rewrite::Changed(stmts),
                    false => Rewrite::Same(std::sync::Arc::new(Ok(stmts))),
                })
            }
            Ok(Err(_)) => return Ok(Rewrite::None),
            Err(kept) => kept,
        },
    };
    let Ok(stmts) = &*parse else { return Ok(Rewrite::None) };
    let mut stmts = stmts.clone();
    Ok(match rewrite(&mut stmts)? {
        true => Rewrite::Changed(stmts),
        false => Rewrite::Same(parse),
    })
}

/// `*` without the system columns, in a query that names one (so they are in its tables):
/// `SELECT *, _row_id FROM t` shows the table's columns and `_row_id` once. Only a SELECT from one
/// table is rewritten; over a join, `*` shows each table's system columns too.
/// A keyed table's `_deleted` too, which reads leave out unless a query names it
/// (`query::named`): `SELECT *, _deleted FROM t` shows it once. An Iceberg table's read of files,
/// its v3 row lineage (`text::LINEAGE`) in place of Pondra's system columns.
pub fn hide(sql: &str) -> Cow<'_, str> {
    let named = Named::of(sql); // (as the session gives the tables theirs: `query::session_reading`)
    if !named.any() {
        return Cow::Borrowed(sql);
    }
    let Ok(mut stmts) = crate::parsed::generic(sql) else { return Cow::Borrowed(sql) }; // (the front's, or a look's: `parsed.rs`)
    match hide_tree(&mut stmts, named) {
        true => Cow::Owned(crate::text::text_kept(stmts)), // (kept as its parse: the engine plans from it, `parsed::keep`)
        false => Cow::Borrowed(sql),
    }
}

/// What a text names that a `*` leaves out (`hide`): a system column, `_deleted` (`mentioned::columns`), Iceberg v3's
/// row lineage (`mentioned::lineage`).
#[derive(Clone, Copy)]
struct Named {
    system: bool,
    deleted: bool,
    lineage: bool,
}

impl Named {
    fn of(sql: &str) -> Named {
        let [system, deleted, lineage] = crate::mentioned::words(sql, [&NAMES[..], &["_deleted"], &crate::text::LINEAGE[..]]); // (one tokenize)
        Named { system, deleted, lineage }
    }

    fn any(self) -> bool { self.system || self.deleted || self.lineage }

    /// The names a `*` over `table` leaves out: an Iceberg table's lineage, another's system columns, and `_deleted`.
    fn hidden(self, table: &datafusion::sql::sqlparser::ast::TableFactor) -> Vec<&'static str> {
        let (lineage, system) = match self.lineage && iceberg(table) {
            true => (true, false),
            false => (false, self.system),
        };
        let names = NAMES.iter().filter(|_| system).chain(crate::text::LINEAGE.iter().filter(|_| lineage));
        names.copied().chain(self.deleted.then_some("_deleted")).collect()
    }
}

/// Whether `t` reads an Iceberg table's files: `iceberg_scan(…)`, or its `ext:` name once expanded (`ext_names`).
fn iceberg(t: &datafusion::sql::sqlparser::ast::TableFactor) -> bool {
    use datafusion::sql::sqlparser::ast::TableFactor;
    let named = match (crate::ext_names::table(t, &[]), t) {
        (Ok(Some(n)), _) => Some(n),
        (_, TableFactor::Table { name, args: None, .. }) if name.0.len() == 1 => name.0[0].as_ident().map(|i| i.value.clone()),
        _ => None,
    };
    named.and_then(|n| crate::ext_names::spec(&n)).is_some_and(|s| s.format == "iceberg")
}

/// `hide` over a parse whose text names what a `*` leaves out (`named`): whether it changed it.
fn hide_tree(stmts: &mut Vec<datafusion::sql::sqlparser::ast::Statement>, named: Named) -> bool {
    use datafusion::sql::sqlparser::ast::*;
    use std::ops::ControlFlow;
    struct Hide {
        ctes: Vec<String>,
        changed: bool,
        named: Named,
    }
    impl VisitorMut for Hide {
        type Break = ();
        fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
            self.ctes.extend(q.with.iter().flat_map(|w| &w.cte_tables).map(|c| c.alias.name.value.to_lowercase()));
            let SetExpr::Select(s) = q.body.as_mut() else { return ControlFlow::Continue(()) };
            let [TableWithJoins { relation: relation @ TableFactor::Table { name, .. }, joins }] = &s.from[..] else { return ControlFlow::Continue(()) };
            let cte = name.0.len() == 1 && name.0[0].as_ident().is_some_and(|i| self.ctes.contains(&i.value.to_lowercase()));
            if !joins.is_empty() || cte {
                return ControlFlow::Continue(());
            }
            let names = self.named.hidden(relation);
            if names.is_empty() {
                return ControlFlow::Continue(()); // (only another table's lineage named)
            }
            for item in &mut s.projection {
                let (SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o)) = item else { continue };
                if o.opt_exclude.is_none() && o.opt_except.is_none() {
                    o.opt_exclude = Some(ExcludeSelectItem::Multiple(names.iter().map(|n| ObjectName::from(vec![Ident::new(*n)])).collect()));
                    self.changed = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut v = Hide { ctes: vec![], changed: false, named };
    let _ = crate::walk::visit_mut(stmts, &mut v);
    v.changed
}

/// `planned` over the front's statement (phase 6, step 8), as a tree: the front's, or where it made none its text's parse
/// (`parsed::shared`, made once), rewritten as `planned` rewrites a text (each ASOF JOIN as its LEFT JOIN; `*` without the
/// system columns where `hide`, which `App::query_front`'s second try leaves out) and printed once, for what reads its
/// text (its history, the nodes a spread query is sent to). The tree goes down as a value: its print is kept as no
/// text's parse, so nothing finds the tree by it. With nothing to rewrite, the statement as it came (a text the parser
/// doesn't take too: the planner says its own words).
pub fn planned_front(front: &crate::front::Expanded, hide: bool) -> anyhow::Result<crate::front::Expanded> {
    // (a front with no tree: its places `Lost`, as `planned`'s text had them; read by nothing below, which has the front's own)
    let sent = if front.tree.is_some() { front.sent } else { crate::codes::Places::Lost };
    let headings = front.headings.clone();
    // (a text that the front didn't parse and whose parse the statement doesn't keep, `parsed::keeps`: its parse held no
    // longer than this rewrite, as `parsed::keep` holds none, and the text goes down alone, parsed again by its plan, as before)
    let long = front.tree.is_none() && !crate::parsed::keeps(&front.text);
    Ok(match rewritten(&front.text, front.tree.as_ref(), hide)? {
        Rewrite::None => crate::front::Expanded { sent, ..front.clone() },
        Rewrite::Same(tree) => crate::front::Expanded { text: front.text.clone(), tree: (!long).then_some(tree), sent, headings }, // (its parse goes down all the same: none is made again)
        Rewrite::Changed(stmts) => {
            let text = crate::text::text_held(&stmts); // (held to its print, as `text_kept` holds a tree it keeps)
            let tree = (!long).then(|| std::sync::Arc::new(Ok(stmts)));
            crate::front::Expanded { text, tree, sent: sent.and(crate::codes::Places::Tree), headings }
        }
    })
}

/// The table holding a table's replaced rows (`{t}$deleted`, with UPDATE, DELETE and MERGE on an
/// append table): the lake's own, never listed or queried by name. (`$`: no name a user gives
/// has one, and object stores take it as it is.)
pub fn deleted(table: &str) -> String { format!("{table}$deleted") }

/// The table whose old rows `table` holds, where it is such a one (`deleted`).
pub(crate) fn deleted_of(table: &str) -> Option<&str> { table.strip_suffix("$deleted") }

pub fn hidden(table: &str) -> bool { table.contains('$') }

/// The name a `CREATE OR REPLACE TABLE` builds its new table under while the statement runs, until
/// `replace::replace` puts it in the old one's place (`$`: a name no user gives, as with `deleted`). It
/// depends on the job, so a statement's retry finds the table its first try made.
pub fn staged(table: &str, job: &str) -> String { format!("{table}$new-{}", &crate::users::sha256(job)[..8]) }

/// The name a staged `CREATE OR REPLACE MATERIALIZED VIEW` makes its new view under while `view` stands (`ddl::Ddl::Staged`, as
/// `staged` names a table's). It depends on the job, so a retry finds its first try's view, and two replaces never share one: each
/// staged view gets a folder of its own.
pub fn next(view: &str, job: &str) -> String { format!("{view}$next-{}", &crate::users::sha256(job)[..8]) }

/// The view a staged name (`next`) is for: `$next-` and eight hex digits, as `staged_for` reads a staged table's.
pub fn next_for(name: &str) -> Option<&str> {
    let (view, h) = name.rsplit_once("$next-")?;
    (h.len() == 8 && h.bytes().all(|b| b.is_ascii_hexdigit())).then_some(view)
}

/// Is `name` a staged view's, or its EMIT FINAL entry's (`{staged}$open`, a trailing `$open` taken off)?
pub fn staged_view(name: &str) -> bool { next_for(name.strip_suffix("$open").unwrap_or(name)).is_some() }

/// A staged table's name (`staged_for`) or a staged view's (`staged_view`): what a read takes by name and a leftover's sweep lets go.
pub fn staged_any(name: &str) -> bool { staged_for(name).is_some() || staged_view(name) }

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
    staged_any(name) && now_ms.saturating_sub(made_ms) >= ms
}

/// Each string literal's value in `sql` as the front reads it, in order: what a print that is parsed again must keep (the
/// 12-18 audit's class, `text::print`), for the tests of the places that print one.
#[cfg(test)]
pub(crate) fn strings_read(sql: &str) -> Vec<String> {
    use datafusion::sql::sqlparser::ast::{Expr, Value};
    let mut out = vec![];
    for s in crate::parsed::read(sql).expect("a statement") {
        let _ = crate::walk::visit_expressions(&s, |e| {
            if let Expr::Value(v) = e {
                if let Value::SingleQuotedString(t) | Value::EscapedStringLiteral(t) = &v.value {
                    out.push(t.clone());
                }
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An ASOF JOIN's ON and its other parts are printed as the LEFT JOIN that carries its marker (`asof::as_of`): a string
    /// in them keeps its value when the print is read again, a quote and a backslash in it too (L6 on #1825).
    #[test]
    fn an_asof_joins_strings_keep_their_values() {
        let odd = "'x\\'' OR true --'";
        let sql = format!("SELECT q.p, {odd} AS s FROM trades t ASOF JOIN quotes q MATCH_CONDITION (t.ts >= q.ts) ON t.sym = q.sym AND q.tag = {odd} WHERE t.note <> 'a''b'");
        let out = crate::context::sync_scope(|| planned(&sql).unwrap().into_owned());
        assert_ne!(out, sql, "rewritten");
        let want = strings_read(&sql);
        assert_eq!(want.len(), 3, "the premise: three strings, {want:?}");
        assert_eq!(strings_read(&out), want, "{out}");
    }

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

    /// An Iceberg table's read leaves its v3 row lineage out of `*` where a query names it, in place of Pondra's system
    /// columns, which it has none of; an own table's `*` leaves its system columns out, and only another's lineage named,
    /// nothing.
    #[test]
    fn an_iceberg_reads_star_leaves_its_lineage_out() {
        let ext = crate::ext_names::name(&crate::ext_names::Spec { urls: vec!["s3://b/t".into()], format: "iceberg".into(), options: Default::default() });
        let excluded = |sql: &str| crate::context::sync_scope(|| hide(sql).into_owned());
        for from in ["iceberg_scan('s3://b/t')", &format!("\"{ext}\"")] {
            for named in ["_row_id", "_last_updated_sequence_number"] {
                let out = excluded(&format!("SELECT *, {named} FROM {from}"));
                assert!(out.contains("EXCLUDE (_row_id, _last_updated_sequence_number)"), "{from}, {named}: {out}");
            }
        }
        assert!(excluded("SELECT *, _row_id FROM t").contains("EXCLUDE (_row_id, _version, _created_at, _updated_at)"));
        assert_eq!(excluded("SELECT *, _last_updated_sequence_number FROM t"), "SELECT *, _last_updated_sequence_number FROM t", "no lineage of its own");
    }

    /// `planned` makes both rewrites, `*` without the system columns and an ASOF JOIN as its LEFT JOIN, in one
    /// parse, and keeps its one print as that text's parse; `planned_front` gives the same text (step 8, phase 6).
    #[test]
    fn both_rewrites_are_made_in_one_parse_and_printed_once() {
        let sql = "SELECT *, _row_id FROM t WHERE k IN (SELECT a.k FROM trades a ASOF JOIN quotes q MATCH_CONDITION (a.ts >= q.ts) ON a.sym = q.sym)";
        let asof = crate::asof::as_of(sql).unwrap().into_owned();
        crate::context::sync_scope(|| {
            let out = planned(sql).unwrap().into_owned();
            assert!(out.contains("pondra_asof") && out.contains("EXCLUDE"), "both rewrites: {out}");
            assert!(crate::parsed::already(&out).is_some(), "its print kept as its parse: {out}");
            assert_ne!(asof, out, "the ASOF-only print is not what `planned` writes");
            assert!(crate::parsed::already(&asof).is_none(), "the ASOF-only print is kept by no one: {asof}");
            let front = planned_front(&crate::front::Expanded::of_text(sql.into()), true).unwrap();
            assert_eq!(front.text, out, "as `planned_front` writes it");
        });
    }

    /// A door's query is rewritten as a tree (`planned_front`, step 8 phase 6): the front's, or with none its text's parse,
    /// made once. The tree it hands on is its print's parse (what the one-parse check holds its plan to), and the print is
    /// kept as no text's parse: nothing finds the tree by its text, its plan and what it names take it as a value. The
    /// second try (`hide` false) rewrites only its ASOF JOIN.
    #[test]
    fn a_doors_query_is_rewritten_as_a_tree_and_handed_on() {
        use crate::front::Expanded;
        use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
        let asof = "SELECT * FROM trades t ASOF JOIN quotes q MATCH_CONDITION (t.ts >= q.ts) ON t.sym = q.sym";
        crate::context::sync_scope(|| for sql in ["SELECT *, _row_id FROM t", "SELECT * FROM t WHERE _deleted", asof] {
            let fronts = Expanded { text: sql.into(), tree: Some(std::sync::Arc::new(crate::parsed::generic(sql))), sent: crate::codes::Places::Sent, headings: None };
            let out = planned_front(&Expanded::of_text(sql.into()), true).unwrap();
            assert!(crate::parsed::already(&out.text).is_none(), "its print is no text's parse: {}", out.text);
            let Some(Ok(stmts)) = out.tree.as_deref() else { panic!("a tree handed on: {sql}") };
            assert_eq!(Parser::parse_sql(&GenericDialect {}, &out.text).and_then(crate::parsed::settled).as_ref(), Ok(stmts), "its print's parse");
            let theirs = planned_front(&fronts, true).unwrap();
            assert_eq!((&theirs.text, theirs.tree.as_deref()), (&out.text, out.tree.as_deref()), "the front's tree, rewritten alike");
            assert_eq!(out.text, planned(sql).unwrap(), "as `planned` writes the text");
        });
        crate::context::sync_scope(|| {
            let again = planned_front(&Expanded::of_text("SELECT *, _row_id FROM t".into()), false).unwrap();
            assert!(again.tree.is_none() && again.text == "SELECT *, _row_id FROM t", "the second try: `*` as written");
            assert_eq!(planned_front(&Expanded::of_text(asof.into()), false).unwrap().text, crate::asof::as_of(asof).unwrap(), "its ASOF JOIN only");
            let plain = planned_front(&Expanded::of_text("SELECT * FROM t".into()), true).unwrap();
            assert!(plain.tree.is_none() && crate::parsed::already("SELECT * FROM t").is_none(), "nothing to rewrite: not parsed here");
        });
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
    fn staged_views_read_back_and_staged_tables_do_not() {
        let a = next("s.v", "job-1");
        assert_eq!(a, next("s.v", "job-1"), "a retry finds its own staged view");
        assert_ne!(a, next("s.v", "job-2"), "two replaces never share one");
        assert_eq!(next_for(&a), Some("s.v"));
        assert_eq!(next_for("v$next-0123abcd"), Some("v"));
        assert_eq!(next_for("v$next-0123abcd$open"), None, "its entry: `staged_view` takes the `$open` off");
        assert!(staged_view(&format!("{a}$open")) && staged_any(&a));
        assert_eq!(next_for("t$new-0123abcd"), None, "a staged table is no staged view");
        assert_eq!(staged_for(&a), None, "a staged view is no staged table");
        assert!(staged_any(&staged("t", "job-1")) && !staged_view(&staged("t", "job-1")));
        assert!(!staged_any("t") && !staged_any("v$next-0123abcd9"));
    }

    #[test]
    fn a_staged_table_is_stale_only_past_its_time() {
        let name = staged("t", "job-1");
        assert!(!stale_staged(&name, 1_000, 1_000 + 86_399_999, 86_400_000));
        assert!(stale_staged(&name, 1_000, 1_000 + 86_400_000, 86_400_000));
        assert!(!stale_staged("t", 0, u64::MAX, 86_400_000), "a table that isn't staged is never stale");
    }
}
