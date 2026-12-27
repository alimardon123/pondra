//! Brackets round a name are no part of it: `(id)::text`, `ORDER BY (k)`, `max((t.v))`. Postgres's and DuckDB's parsers drop them;
//! ours keeps them in the tree, and a pass that looks for a column, or an item's name, met something else: `CREATE TABLE u AS
//! SELECT (id)::text FROM t` made a column `t.id`, and `WHERE (b) IS NOT NULL` of a joined table's row was true of every row. So
//! the front takes them off before anything reads the tree (`off`), and a stored body's where it puts one in (`folded::body`).
//!
//! They stay where the name would be read otherwise without them: `(address).city` is a field of the column `address`, and
//! `address.city` would be a column of a table; so for `(address).*`.
use datafusion::sql::sqlparser::ast::*;
use std::ops::ControlFlow;

/// The front's look (`passes.rs`), which `off` answers before the tree passes.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "brackets.names", order: 0, words: WORDS.to_vec(), marks: vec![], literals: false, run: crate::passes::Run::Wants(wanted) }
}

/// The words one of which a statement that `off` reads has where it reads a name: a bulk INSERT's rows aren't looked at.
const WORDS: [&str; 6] = ["select", "from", "set", "where", "merge", "returning"];

/// Whether a name may stand in brackets of its own, or a place of an ORDER BY, a GROUP BY or a DISTINCT ON.
pub(crate) fn wanted(sql: &str) -> bool { bracketed(sql, false) && crate::text::has_word_ci(sql, &WORDS) }

/// `wanted`, whatever the text's words; `body`: a stored one, which may be an expression alone and begin with such a bracket.
fn bracketed(sql: &str, body: bool) -> bool {
    /// The words an expression may follow (after any other a bracket opens a call's arguments, or a list of names).
    const BEFORE: &[&str] = &[
        "select", "all", "distinct", "by", "where", "and", "or", "not", "on", "when", "then", "else", "case", "having", "qualify", "between", "symmetric", "asymmetric", "like", "ilike", "to",
        "glob", "is", "in", "from", "for", "set", "returning", "escape", "any", "some", "limit", "offset", "first", "next", "top", "rows", "div", "xor", "regexp", "rlike", "return", "zone",
        "placing", "both", "leading", "trailing",
    ];
    let mut code = std::borrow::Cow::Borrowed(sql); // (its comments, which may stand anywhere, taken out)
    if sql.contains("--") || sql.contains("/*") {
        let mut kept = String::with_capacity(sql.len());
        crate::text::stretches(sql, |stretch, at| match stretch {
            crate::text::Stretch::Comment => kept.push(' '),
            _ => kept.push_str(&sql[at]),
        });
        code = kept.into();
    }
    let sql = &*code;
    let letter = |c: char| c.is_alphanumeric() || c == '_' || c == '$' || !c.is_ascii();
    // (past a name and its dots: `a`, `"T".a`; the rest of the text, and whether it was a number)
    let past_name = |mut rest: &str| -> Option<(usize, bool)> {
        let (whole, number) = (rest.len(), rest.starts_with(|c: char| c.is_ascii_digit()));
        loop {
            let after = match rest.strip_prefix('"') {
                Some(quoted) => &quoted[quoted.find('"')? + 1..],
                None => rest.trim_start_matches(letter),
            };
            if after.len() == rest.len() {
                return None;
            }
            rest = after.trim_start();
            match rest.strip_prefix('.') {
                Some(more) => rest = more.trim_start(),
                None => return Some((whole - rest.len(), number)),
            }
        }
    };
    let mut places = None; // (asked once: is there a BY or a DISTINCT, whose items may be places?)
    sql.match_indices('(').any(|(at, _)| {
        let inside = sql[at + 1..].trim_start();
        let Some((len, number)) = past_name(inside) else { return false };
        if !inside[len..].starts_with(')') || number && !*places.get_or_insert_with(|| crate::text::has_word_ci(sql, &["by", "distinct"])) {
            return false;
        }
        let before = sql[..at].trim_end();
        match before.chars().next_back() {
            None => body,
            Some('"' | ')' | ']' | '`') => false,
            Some(c) if letter(c) => {
                let word = &before[before.trim_end_matches(letter).len()..];
                BEFORE.iter().any(|w| w.eq_ignore_ascii_case(word))
            }
            Some(_) => true,
        }
    })
}

/// `sql`, a stored body (a query or an expression), with no brackets round its names; None where it has none.
pub(crate) fn body(sql: &str) -> Option<String> {
    if !bracketed(sql, true) {
        return None;
    }
    if crate::expander::is_query(sql) {
        let mut stmts = crate::parsed::pondra(sql).ok()?;
        return off(&mut stmts).then(|| crate::text::text(&stmts));
    }
    let (mut e, mut names) = (crate::parsed::expression(sql).ok()?, Names::default());
    let _ = crate::walk::visit_mut(&mut e, &mut names);
    names.changed.then(|| e.to_string())
}

/// Takes the brackets off the names of `stmts` that read rows or write them (a definition with no query keeps its text). Whether
/// there were any.
pub(crate) fn off(stmts: &mut [Statement]) -> bool {
    let mut names = Names::default();
    for s in stmts {
        let reads = match s {
            Statement::CreateTable(t) => t.query.is_some(),
            Statement::Query(_) | Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_) | Statement::CreateView(_) => true,
            Statement::Explain { .. } | Statement::Prepare { .. } | Statement::Declare { .. } => true,
            _ => false,
        };
        if reads {
            let _ = crate::walk::visit_mut(s, &mut names);
        }
    }
    names.changed
}

#[derive(Default)]
struct Names {
    changed: bool,
    /// Where the expressions stand whose brackets stay, met before they are.
    kept: Vec<usize>,
}

impl Names {
    /// `e` without the brackets round it, where it is as `bare` says.
    fn open(&mut self, e: &mut Expr, bare: fn(&Expr) -> bool) {
        let mut inner = &*e;
        while let Expr::Nested(x) = inner {
            inner = x;
        }
        if matches!(e, Expr::Nested(_)) && bare(inner) {
            *e = inner.clone();
            self.changed = true;
        }
    }

    fn keep(&mut self, e: &Expr) { self.kept.push(std::ptr::from_ref(e) as usize); }
}

/// A place of a select list, `ORDER BY (1)`.
fn place(e: &Expr) -> bool { matches!(e, Expr::Value(v) if matches!(v.value, Value::Number(..))) }

fn name(e: &Expr) -> bool {
    match e {
        Expr::Identifier(i) => i.quote_style.is_some() || !i.value.eq_ignore_ascii_case("default"), // (`SET n = (DEFAULT)` is refused)
        Expr::CompoundIdentifier(_) => true,
        _ => false,
    }
}

impl VisitorMut for Names {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        if let Some(OrderBy { kind: OrderByKind::Expressions(all), .. }) = &mut q.order_by {
            all.iter_mut().for_each(|o| self.open(&mut o.expr, place));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut Select) -> ControlFlow<()> {
        if let GroupByExpr::Expressions(all, _) = &mut s.group_by {
            all.iter_mut().for_each(|e| self.open(e, place));
        }
        if let Some(Distinct::On(all)) = &mut s.distinct {
            all.iter_mut().for_each(|e| self.open(e, place));
        }
        for item in &s.projection {
            if let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(e), _) = item {
                self.keep(e);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        match e {
            Expr::Nested(_) => match self.kept.iter().position(|at| *at == std::ptr::from_ref(&*e) as usize) {
                Some(i) => _ = self.kept.swap_remove(i),
                None => self.open(e, name),
            },
            Expr::CompoundFieldAccess { root, access_chain } if matches!(access_chain.first(), Some(AccessExpr::Dot(_))) => self.keep(root),
            Expr::JsonAccess { value, .. } => self.keep(value),
            Expr::Interval(i) => self.keep(&i.value),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    /// Each statement as the step writes it; an empty text: as it was.
    const CASES: &[(&str, &str)] = &[
        ("SELECT (id)::text, ((t.n))::int, (\"T\".a), upper((s)) FROM t", "SELECT id::text, t.n::int, \"T\".a, upper(s) FROM t"),
        ("SELECT a FROM t WHERE (a) = 1 AND NOT (b) IS NULL OR (c) IN ((d), 2)", "SELECT a FROM t WHERE a = 1 AND NOT b IS NULL OR c IN (d, 2)"),
        ("SELECT DISTINCT ON ((a), (2)) a, b FROM t GROUP BY (a), (2) HAVING (a) > 1 ORDER BY (1), (b) DESC", "SELECT DISTINCT ON (a, 2) a, b FROM t GROUP BY a, 2 HAVING a > 1 ORDER BY 1, b DESC"),
        ("SELECT count(*) FROM t GROUP BY GROUPING SETS (((a)), ((b)), ())", "SELECT count(*) FROM t GROUP BY GROUPING SETS ((a), (b), ())"),
        ("SELECT sum((x)) OVER (PARTITION BY (a) ORDER BY (b)) FROM t JOIN u ON (t.a) = (u.a)", "SELECT sum(x) OVER (PARTITION BY a ORDER BY b) FROM t JOIN u ON t.a = u.a"),
        ("SELECT /* so */ ( /* it */ id -- is\n ) FROM t", "SELECT id FROM t"),
        ("UPDATE t SET n = (m) WHERE (id) = 1 RETURNING (n)::text", "UPDATE t SET n = m WHERE id = 1 RETURNING n::text"),
        ("DELETE FROM t WHERE (id) = 1", "DELETE FROM t WHERE id = 1"),
        ("INSERT INTO t SELECT (a) FROM u ON CONFLICT (id) DO UPDATE SET n = (excluded.n)", "INSERT INTO t SELECT a FROM u ON CONFLICT (id) DO UPDATE SET n = excluded.n"),
        ("MERGE INTO t USING u ON (t.id) = (u.id) WHEN MATCHED AND (u.gone) THEN DELETE", "MERGE INTO t USING u ON t.id = u.id WHEN MATCHED AND u.gone THEN DELETE"),
        ("CREATE TABLE u AS SELECT (id)::text FROM t", "CREATE TABLE u AS SELECT id::text FROM t"),
        ("CREATE VIEW v AS SELECT (id)::text FROM t", "CREATE VIEW v AS SELECT id::text FROM t"),
        ("PREPARE p AS SELECT (id)::text FROM t", "PREPARE p AS SELECT id::text FROM t"),
        ("SELECT ((address)).city FROM t", "SELECT (address).city FROM t"),
        // (a field of a column, which would be a column of a table; what isn't a name; a definition with no query)
        ("SELECT (address).city, (address).* FROM t", ""),
        ("SELECT (a + 1)::text, (f(a)), (1), INTERVAL (n) DAY FROM t WHERE b IN (a) ORDER BY (a + 1)", ""),
        ("UPDATE t SET n = (DEFAULT) WHERE id = 1", ""),
        ("CREATE TABLE t (a INT, CHECK ((a) > 0))", ""),
        ("SELECT f(a) FROM t JOIN u USING (id)", ""),
    ];

    #[test]
    fn a_name_is_read_without_the_brackets_round_it() {
        for (sql, want) in CASES {
            let mut stmts = crate::parsed::pondra(sql).unwrap();
            let as_was = crate::text::text(&stmts);
            assert_eq!(super::off(&mut stmts), !want.is_empty(), "{sql}");
            let wrote = crate::text::text(&stmts);
            assert_eq!(wrote, if want.is_empty() { as_was } else { crate::text::text(&crate::parsed::pondra(want).unwrap()) }, "{sql}");
            assert!(want.is_empty() || super::wanted(sql), "the look sees it: {sql}");
        }
    }

    /// Most statements have brackets, and none round a name of its own: they aren't read as a tree for it.
    #[test]
    fn the_look_passes_over_calls_and_lists_of_names() {
        for sql in [
            "SELECT count(id), max (n), f(t.a, 1) FROM t JOIN u USING (id) WHERE a = f(b) AND (a + 1) * 2 > (3) AND (SELECT 1) = 1",
            "INSERT INTO t (id) VALUES (1), (2) ON CONFLICT (id) DO UPDATE SET n = (excluded.n + 1)",
            "INSERT INTO t VALUES (1), (2), ('select (a)')",
            "WITH q (a) AS (SELECT 1) SELECT * FROM q AS r (b) -- (a)",
        ] {
            assert!(!super::wanted(crate::text::shape_always(sql).as_str()), "{sql}");
        }
        for (body, want) in [("(x)::int + 1", Some("x::int + 1")), ("SELECT (x)::int", Some("SELECT x::int")), ("(x).a", None), ("(x + 1) * 2", None), ("SELECT (n + 1) FROM t", None)] {
            assert_eq!(super::body(body).map(|b| b.to_lowercase()).as_deref(), want.map(|w| if w.starts_with("SELECT") { w.to_lowercase() } else { w.to_string() }).as_deref(), "{body}");
        }
    }
}
