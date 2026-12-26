//! A name written without quotes is in lower case, whatever letters it is written in, as Postgres's lexer reads it. The planner
//! reads most names so, but takes a table function's (`FROM GENERATE_SERIES(1, 3)`) and those a star leaves out, replaces or
//! renames (`* REPLACE (C + 1 AS C)`) as they are written, and the front's passes compare names and expressions with each other
//! (`SELECT DISTINCT -V AS V … ORDER BY -v`). So the front reads a statement again with its names in lower case (`text::folded`)
//! before a pass looks at it, and a stored body where it puts one in (`body`).
use datafusion::sql::sqlparser::ast::{ExcludeSelectItem, Expr, Ident, ObjectName, ObjectNamePart, Query, RenameSelectItem, Select, SelectItem, Statement, TableFactor, VisitorMut, WildcardAdditionalOptions};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::Token;
use std::borrow::Cow;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// The front's look (`passes.rs`): capitals in a name the planner takes as it is written.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "folded.capitals", order: 4, words: vec!["from", "using", "exclude", "except", "replace", "rename", "unpivot"], marks: vec![], literals: false, run: crate::passes::Run::Wants(wanted) }
}

/// A stored body as it is read: its names in lower case.
pub(crate) fn body(sql: &str) -> Cow<'_, str> {
    let bare = crate::brackets::body(sql);
    let keyed = match &bare {
        Some(bare) => Cow::Owned(crate::dotted_keys::body(bare).into_owned()),
        None => crate::dotted_keys::body(sql),
    };
    crate::text::folded(&keyed).map_or(keyed, Cow::Owned)
}

/// `stmts`, `sql`'s parse, with their names in lower case. Whether that says anything the planner would have read otherwise. (A
/// definition keeps the text it was written with but for those: a view's and a macro's is read by `body`. A materialized view's
/// query is a statement, run as it was made; its clauses and the names of the functions it calls are shown as written.)
pub(crate) fn read(sql: &str, stmts: &mut [Statement]) -> bool {
    let Some(lower) = crate::text::folded(sql) else { return false };
    let mut changed = fold(stmts);
    let Ok(lower) = crate::parsed::pondra(&lower) else { return changed };
    for (stmt, mut read) in stmts.iter_mut().zip(lower) {
        changed |= labelled(stmt, &mut read);
        match stmt {
            Statement::CreateView(v) if !v.materialized => continue,
            Statement::CreateTable(_) | Statement::CreateView(_) => {
                changed |= crate::headings::within(stmt) | crate::headings::made(std::slice::from_mut(stmt)); // (its columns are headed as they were written)
                crate::headings::kept(stmt, &mut read);
                if let (Statement::CreateView(v), Statement::CreateView(read)) = (&mut *stmt, &mut read) {
                    called_as(&mut v.query, &mut read.query);
                    std::mem::swap(&mut v.query, &mut read.query);
                    continue;
                }
            }
            Statement::Query(_) | Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_) | Statement::Explain { .. } | Statement::Prepare { .. } | Statement::Declare { .. } => {
                changed |= crate::headings::within(stmt);
                crate::headings::kept(stmt, &mut read);
            }
            _ => continue,
        }
        *stmt = read;
    }
    changed
}

/// Gives the functions that `read` calls in its expressions the names `written` has for them, the same query before its names were
/// put in lower case.
fn called_as(written: &mut Query, read: &mut Query) {
    fn each(q: &mut Query, mut f: impl FnMut(&mut ObjectName)) {
        let _ = crate::walk::visit_expressions_mut(q, |e| {
            if let Expr::Function(call) = e {
                f(&mut call.name);
            }
            ControlFlow::<()>::Continue(())
        });
    }
    let mut names = std::collections::VecDeque::new();
    each(written, |name| names.push_back(name.clone()));
    each(read, |name| *name = names.pop_front().unwrap_or_else(|| name.clone()));
}

/// The names an UNPIVOT gives its columns (`jan AS January`) are values of its rows: quoted in `written`, so that they are read as
/// they stand, and in `read`, the same statement with its names in lower case. Whether there was one with a capital.
fn labelled(written: &mut Statement, read: &mut Statement) -> bool {
    struct Labels<F>(F);
    impl<F: FnMut(&mut Ident)> VisitorMut for Labels<F> {
        type Break = ();
        fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Unpivot { columns, .. } = t {
                columns.iter_mut().filter_map(|c| c.alias.as_mut()).for_each(&mut self.0);
            }
            ControlFlow::Continue(())
        }
    }
    let (mut labels, mut capitals) = (std::collections::VecDeque::new(), false);
    let _ = crate::walk::visit_mut(written, &mut Labels(|name: &mut Ident| {
        if name.quote_style.is_none() && name.value.contains(char::is_uppercase) {
            (*name, capitals) = (Ident::with_quote('"', &*name.value), true);
        }
        labels.push_back(name.clone());
    }));
    if capitals {
        let _ = crate::walk::visit_mut(read, &mut Labels(|name: &mut Ident| *name = labels.pop_front().unwrap_or_else(|| name.clone())));
    }
    capitals
}

/// `stmts`, with the names the planner takes as they are written in lower case. Whether any was written otherwise.
fn fold(stmts: &mut [Statement]) -> bool {
    let mut names = Names(false);
    for s in stmts.iter_mut() {
        let _ = crate::walk::visit_mut(s, &mut names);
    }
    names.0
}

fn wanted(sql: &str) -> bool {
    static CALLED: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r"(?s)\b(?i:from|using)\b.*[A-Z]\w*\s*\("));
    static STARRED: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r"\*\s*(?i:exclude|except|replace|rename)\b"));
    static NAMED: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r"(?i)\bunpivot\b"));
    (STARRED.is_match(sql) || NAMED.is_match(sql)) && sql.bytes().any(|b| b.is_ascii_uppercase()) || CALLED.is_match(sql) && called(sql)
}

/// Whether a function with capitals in its name is called where a FROM or a USING names a table. (`COUNT(…)` in a list isn't
/// one, so a statement written in capitals is not read as a tree for that.)
fn called(sql: &str) -> bool {
    let Some(tokens) = crate::text::tokens(sql) else { return false };
    let tokens = tokens.solid_refs();
    let word = |i: usize, among: &[&str]| matches!(tokens.get(i), Some(Token::Word(w)) if w.quote_style.is_none() && among.iter().any(|x| w.value.eq_ignore_ascii_case(x)));
    // (for each bracket still open, whether its commas part tables)
    let mut tables = vec![false];
    for (i, token) in tokens.iter().enumerate() {
        let parts = tables.last().copied().unwrap_or(false);
        let next = match token {
            Token::RParen => {
                tables.pop();
                continue;
            }
            Token::LParen => {
                // (a FROM's own brackets: `FROM (Range(3) CROSS JOIN t)`)
                let own = i > 0 && (starts(&word, i - 1) || parts && matches!(tokens[i - 1], Token::Comma | Token::LParen));
                tables.push(own);
                own
            }
            Token::Comma => parts,
            _ => {
                if let Some(t) = tables.last_mut() {
                    *t = word(i, &["from", "using"]) || parts && !word(i, &["select", "where", "group", "having", "order", "limit"]);
                }
                starts(&word, i)
            }
        };
        if next && capitals_called(&tokens[i + 1..]) {
            return true;
        }
    }
    false
}

/// Whether a table's name may stand after the word at `i`.
fn starts(word: &impl Fn(usize, &[&str]) -> bool, i: usize) -> bool { word(i, &["from", "using", "join", "lateral", "apply"]) }

/// Whether `tokens` begin with a call whose name has capitals out of quotes: `Range(`, `s.Range(`, not `VALUES (`.
fn capitals_called(tokens: &[&Token]) -> bool {
    let mut any = false;
    if matches!(tokens.first(), Some(Token::Word(w)) if matches!(w.keyword, Keyword::VALUES | Keyword::SELECT | Keyword::LATERAL | Keyword::TABLE | Keyword::ONLY)) {
        return false;
    }
    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::Word(w) if i % 2 == 0 => any |= w.quote_style.is_none() && w.value.bytes().any(|b| b.is_ascii_uppercase()),
            Token::Period if i % 2 == 1 => {}
            Token::LParen if i % 2 == 1 => return any,
            _ => return false,
        }
    }
    false
}

/// Puts such names in lower case.
struct Names(bool);

impl Names {
    fn ident(&mut self, i: &mut Ident) {
        let read = crate::text::ident(i);
        if read != i.value {
            i.value = read;
            self.0 = true;
        }
    }

    fn name(&mut self, n: &mut ObjectName) {
        for part in &mut n.0 {
            if let ObjectNamePart::Identifier(i) = part {
                self.ident(i);
            }
        }
    }

    /// The names a star's options give.
    fn star(&mut self, item: &mut SelectItem) {
        let (SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o)) = item else { return };
        let WildcardAdditionalOptions { opt_exclude, opt_except, opt_replace, opt_rename, .. } = o;
        match opt_exclude {
            Some(ExcludeSelectItem::Single(n)) => self.name(n),
            Some(ExcludeSelectItem::Multiple(ns)) => ns.iter_mut().for_each(|n| self.name(n)),
            None => {}
        }
        if let Some(e) = opt_except {
            std::iter::once(&mut e.first_element).chain(&mut e.additional_elements).for_each(|i| self.ident(i));
        }
        opt_replace.iter_mut().flat_map(|r| &mut r.items).for_each(|r| self.ident(&mut r.column_name));
        let renamed = match opt_rename {
            Some(RenameSelectItem::Single(p)) => std::slice::from_mut(p),
            Some(RenameSelectItem::Multiple(ps)) => &mut ps[..],
            None => &mut [],
        };
        for r in renamed {
            self.ident(&mut r.ident);
            self.ident(&mut r.alias);
        }
    }
}

impl VisitorMut for Names {
    type Break = ();

    fn pre_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<()> {
        if let TableFactor::Table { name, args: Some(_), .. } | TableFactor::Function { name, .. } = f {
            self.name(name);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<()> {
        s.projection.iter_mut().for_each(|i| self.star(i));
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<()> {
        let returning = match s {
            Statement::Insert(i) => &mut i.returning,
            Statement::Update(u) => &mut u.returning,
            Statement::Delete(d) => &mut d.returning,
            _ => return ControlFlow::Continue(()),
        };
        returning.iter_mut().flatten().for_each(|i| self.star(i));
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    fn folded(sql: &str) -> (bool, String) {
        let mut stmts = crate::parsed::pondra(sql).unwrap();
        let changed = super::fold(&mut stmts);
        (changed, stmts.iter().map(crate::text::print).collect::<Vec<_>>().join("; "))
    }

    /// A definition's text stays, and a made table's columns are headed as they were written.
    #[test]
    fn a_statement_is_read_in_lower_case() {
        for (sql, want) in [
            ("SELECT A.B, \"C\", 'D' FROM Tab A", (false, "SELECT a.b, \"C\", 'D' FROM tab a")),
            ("SELECT * EXCLUDE (X) FROM Tab", (true, "SELECT * EXCLUDE (x) FROM tab")),
            ("CREATE TABLE T AS SELECT Sum(X), Y FROM U", (true, "CREATE TABLE t AS SELECT sum(x) AS \"Sum(X)\", y FROM u")),
            ("CREATE VIEW V AS SELECT X FROM T", (false, "CREATE VIEW V AS SELECT X FROM T")),
            ("CREATE MATERIALIZED VIEW V AS SELECT * EXCLUDE (X) FROM T", (true, "CREATE MATERIALIZED VIEW V AS SELECT * EXCLUDE (x) FROM t")),
            ("CREATE MATERIALIZED VIEW V AS SELECT A, Sum(X) FROM T GROUP BY A", (true, "CREATE MATERIALIZED VIEW V AS SELECT a, Sum(x) AS \"Sum(X)\" FROM t GROUP BY a")),
            ("SELECT * FROM T UNPIVOT (V FOR N IN (Jan AS January, Feb))", (true, "SELECT * FROM t UNPIVOT(v FOR n IN (jan AS \"January\", feb))")),
            ("CREATE VIEW W AS SELECT * FROM T UNPIVOT (V FOR N IN (Jan AS January))", (true, "CREATE VIEW W AS SELECT * FROM T UNPIVOT(V FOR N IN (Jan AS \"January\"))")),
            ("PREPARE P AS SELECT A FROM T", (false, "PREPARE p AS SELECT a FROM t")),
        ] {
            let mut stmts = crate::parsed::pondra(sql).unwrap();
            let changed = super::read(sql, &mut stmts);
            assert_eq!((changed, crate::text::print(&stmts[0]).as_str()), want, "{sql}");
        }
    }

    /// What the look finds is what is folded, and nothing else in the statement moves.
    #[test]
    fn a_name_the_planner_reads_as_written_is_put_in_lower_case() {
        for (sql, want) in [
            ("SELECT X FROM GENERATE_SERIES(1, 3)", "SELECT X FROM generate_series(1, 3)"),
            ("SELECT * FROM T JOIN Range(3) ON true", "SELECT * FROM T JOIN range(3) ON true"),
            ("SELECT * FROM t, u AS U(A, B), S.Range(3)", "SELECT * FROM t, u AS U (A, B), s.range(3)"),
            ("SELECT * FROM (Range(3) CROSS JOIN t)", "SELECT * FROM (range(3) CROSS JOIN t)"),
            ("SELECT (SELECT max(V) FROM t, /* a */ Range(3)) FROM t", "SELECT (SELECT max(V) FROM t, range(3)) FROM t"),
            ("MERGE INTO t USING Range(3) AS r ON t.a = r.value WHEN MATCHED THEN DELETE", "MERGE INTO t USING range(3) AS r ON t.a = r.value WHEN MATCHED THEN DELETE"),
            ("SELECT * EXCLUDE (Id) FROM T", "SELECT * EXCLUDE (id) FROM T"),
            ("SELECT t.* replace (X + 1 AS X) FROM t", "SELECT t.* REPLACE (X + 1 AS x) FROM t"),
            ("SELECT * RENAME (A AS \"B\") FROM t", "SELECT * RENAME (a AS \"B\") FROM t"),
            ("DELETE FROM t RETURNING * EXCLUDE (Id)", "DELETE FROM t RETURNING * EXCLUDE (id)"),
        ] {
            assert!(super::wanted(sql), "{sql}");
            assert_eq!(folded(sql), (true, want.to_string()));
        }
        for sql in [
            "SELECT Y, SUM(X) FROM T WHERE X > ABS(Y) GROUP BY Y",
            "SELECT * FROM (SELECT A, COUNT(*) FROM T WHERE A IN (1, ABS(B)) GROUP BY A, LOWER(B)) AS X (A, B), U ORDER BY A, ABS(B)",
            "SELECT * FROM T JOIN U USING (A, B), V WHERE COALESCE(A, B) = 1",
            "SELECT * FROM (VALUES (1), (2)) AS V (A) JOIN LATERAL (SELECT (A + 1) AS B) AS L ON true",
            "SELECT * FROM (SELECT (A) FROM VALUES (1) AS V (A))",
            "SELECT * FROM \"Range\"(3)",
            "SELECT * EXCLUDE (\"Id\") FROM t",
            "SELECT * FROM range(3)",
        ] {
            assert!(!super::called(sql), "{sql}");
            assert!(!folded(sql).0, "{sql}");
        }
    }
}
