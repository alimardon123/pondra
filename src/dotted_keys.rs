//! `payload.userId`, `e.payload.geo.cityName`: a key of a JSON column, or a field of a STRUCT, read by a dot, as DuckDB reads it.
//! A name without quotes is read in lower case (`folded.rs`), which a key is not: `payload.userId` was NULL, with no word. So the
//! front puts the keys in quotes as they are written, before a name is folded, and where what reads the item may name it (a
//! subquery's, a table's or a view's column, an ORDER BY) names it by its last key, in lower case where that has no quotes.
//!
//! Which part of such a name is the column, its first part tells: the name of a table or an alias of the statement has its column
//! after it, and any other is the column itself. (A column named as a table of the statement is read as the table.)
use crate::text::ident;
use datafusion::sql::sqlparser::ast::*;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::Token;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// The front's look (`passes.rs`), which `read` answers before the tree passes.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "dotted_keys.quoted", order: 1, words: vec!["from", "set"], marks: vec![], literals: false, run: crate::passes::Run::Wants(wanted) }
}

/// Whether a name of two parts or more may have a key: its first part isn't seen to be a table's name or an alias, or a dot reads a
/// field of a subscript's value (`items[1].name`).
pub fn wanted(sql: &str) -> bool {
    static DOTTED: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r#"[\w"\]]\s*\.\s*[\p{L}_"]"#));
    if !DOTTED.is_match(sql) || !crate::text::has_word_ci(sql, &["from", "set"]) {
        return false;
    }
    let Some(tokens) = crate::text::tokens(sql) else { return false };
    let solid = tokens.solid_refs();
    if solid.windows(3).any(|w| matches!(w, [Token::RBracket, Token::Period, Token::Word(_)])) {
        return true;
    }
    let word = |i: usize| match solid.get(i) {
        Some(Token::Word(w)) => Some(w),
        _ => None,
    };
    let named = |w: &datafusion::sql::sqlparser::tokenizer::Word| if w.quote_style.is_some() { w.value.clone() } else { w.value.to_ascii_lowercase() };
    let keyword = |i: usize| word(i).filter(|w| w.quote_style.is_none()).map(|w| w.keyword);
    let (mut heads, mut tables) = (vec![], BTreeSet::new());
    // Of the statement, and of each bracket open around the word: whether it is a query, whose FROM names tables (the one of
    // `extract(year FROM payload.madeAt)` names none), and whether the word is in its list, where an alias is a column's.
    let mut around = vec![(true, false)];
    let mut table_from = None;
    let mut i = 0;
    while i < solid.len() {
        let (query, listed) = *around.last().expect("the statement");
        let Some(first) = word(i) else {
            match solid[i] {
                Token::LParen => around.push((matches!(keyword(i + 1), Some(Keyword::SELECT | Keyword::FROM | Keyword::WITH)), listed)),
                Token::RParen if around.len() > 1 => drop(around.pop()),
                _ => {}
            }
            i += 1;
            continue;
        };
        match keyword(i) {
            Some(Keyword::SELECT | Keyword::RETURNING) => around.last_mut().expect("the statement").1 = true,
            // (`a IS DISTINCT FROM payload.userId`)
            Some(Keyword::FROM) if query && i.checked_sub(1).and_then(keyword) != Some(Keyword::DISTINCT) => {
                around.last_mut().expect("the statement").1 = false;
                table_from = Some(i + 1);
            }
            _ => {}
        }
        let from = i;
        while matches!(solid.get(i + 1), Some(Token::Period)) && word(i + 2).is_some() {
            i += 2;
        }
        let before = from.checked_sub(1).map(|b| solid[b]);
        let table = match before {
            Some(Token::Word(b)) if b.quote_style.is_none() => match b.keyword {
                Keyword::FROM => table_from == Some(from),
                Keyword::NoKeyword | Keyword::AS => !listed,
                k => matches!(k, Keyword::JOIN | Keyword::UPDATE | Keyword::INTO | Keyword::USING),
            },
            Some(Token::Word(_) | Token::RParen) => !listed,
            _ => false,
        };
        if table && first.keyword == Keyword::NoKeyword {
            tables.insert(named(word(i).expect("the last part")));
        } else if i > from && !matches!(before, Some(Token::Period)) {
            heads.push((named(first), (i - from) / 2));
        }
        i += 1;
    }
    // (`t.a.b` is a key of the column `a`, or the table `t.a`'s column)
    heads.iter().any(|(head, dots)| *dots > 1 || !tables.contains(head))
}

/// `sql`, a stored body, with its keys in quotes, as `read` puts them in a statement's.
pub(crate) fn body(sql: &str) -> Cow<'_, str> {
    let written = || {
        if crate::expander::is_query(sql) {
            let mut stmts = crate::parsed::pondra(sql).ok()?;
            return read(&mut stmts).then(|| crate::text::text(&stmts));
        }
        let mut e = crate::parsed::expression(sql).ok()?;
        let mut keys = Keys { in_query: 1, ..Default::default() };
        let _ = crate::walk::visit_mut(&mut e, &mut keys);
        keys.changed.then(|| e.to_string())
    };
    if wanted(sql) || bare(sql) { written().map_or(Cow::Borrowed(sql), Cow::Owned) } else { Cow::Borrowed(sql) }
}

/// Whether `sql`, a function's body with no FROM (`d.userId`), may have a key.
fn bare(sql: &str) -> bool {
    static KEY: LazyLock<regex::Regex> = LazyLock::new(|| crate::text::look(r"\w\s*\.\s*\w*[A-Z]"));
    !crate::text::has_word_ci(sql, &["from", "set"]) && KEY.is_match(sql)
}

/// `stmts` with the keys their dotted names say in quotes, and their items that are a key named by it. Whether there were any.
pub(crate) fn read(stmts: &mut [Statement]) -> bool {
    let mut any = false;
    for s in stmts {
        let mut keys = Keys::default();
        let _ = crate::walk::visit(s, &mut Tables(&mut keys.tables));
        keys.in_query = usize::from(matches!(s, Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_)));
        // (an answer's own columns are headed by their keys as it is: `headings.rs`)
        keys.answer = matches!(s, Statement::Query(_));
        let _ = crate::walk::visit_mut(s, &mut keys);
        any |= keys.changed;
    }
    any
}

/// The names that a statement's tables have, and its aliases.
struct Tables<'a>(&'a mut BTreeSet<String>);

impl Visitor for Tables<'_> {
    type Break = ();

    fn pre_visit_statement(&mut self, s: &Statement) -> ControlFlow<()> {
        if let Statement::Insert(i) = s {
            self.0.extend(["excluded".to_string()]);
            self.0.extend(i.table_alias.as_ref().map(|a| ident(&a.alias)));
            if let TableObject::TableName(name) = &i.table {
                self.0.extend(name.0.last().and_then(|p| p.as_ident()).map(ident));
            }
        }
        self.0.extend(["old".to_string(), "new".to_string()]); // (RETURNING's)
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        self.0.extend(q.with.iter().flat_map(|w| &w.cte_tables).map(|c| ident(&c.alias.name)));
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, f: &TableFactor) -> ControlFlow<()> {
        use TableFactor as F;
        let (F::Table { alias, .. } | F::Derived { alias, .. } | F::TableFunction { alias, .. } | F::Function { alias, .. } | F::UNNEST { alias, .. }
        | F::JsonTable { alias, .. } | F::OpenJsonTable { alias, .. } | F::NestedJoin { alias, .. } | F::Pivot { alias, .. } | F::Unpivot { alias, .. }
        | F::MatchRecognize { alias, .. } | F::XmlTable { alias, .. } | F::SemanticView { alias, .. }) = f;
        let own = match f {
            F::Table { name, .. } | F::Function { name, .. } => name.0.last().and_then(|p| p.as_ident()).map(ident),
            F::UNNEST { .. } => Some("unnest".to_string()),
            _ => None,
        };
        if let (F::Table { name, .. }, None) = (f, alias) {
            if let [.., schema, table] = &name.0[..] {
                self.0.extend(schema.as_ident().zip(table.as_ident()).map(|(s, t)| format!("{}.{}", ident(s), ident(t))));
            }
        }
        self.0.extend(alias.as_ref().map(|a| ident(&a.name)).or(own));
        ControlFlow::Continue(())
    }
}

/// Puts the keys in quotes, and names the items that are one.
#[derive(Default)]
struct Keys {
    tables: BTreeSet<String>,
    /// How many queries (or the write itself) are around what is looked at: a definition's options aren't in one.
    in_query: usize,
    /// How many FROM items around it take names of tables, or rows of a pattern, as what they are given.
    given: usize,
    /// Whether the next SELECT is the answer's own.
    answer: bool,
    changed: bool,
}

impl Keys {
    /// How many of `parts` name the column, its table before it; what is after them is a path of keys. (`js.js.Low` is a key of
    /// the column `js` of a table `js`; only where the FROM says `js.js` itself are two names its table's.)
    fn column(&self, parts: &[&Ident]) -> usize {
        let is = |n: &usize| self.tables.contains(&ident(parts[n - 1]));
        let all = 1..parts.len().min(4);
        let schema = |n: &usize| *n > 1 && self.tables.contains(&format!("{}.{}", ident(parts[n - 2]), ident(parts[n - 1])));
        all.clone().find(schema).or_else(|| all.clone().find(is)).map_or(1, |n| n + 1)
    }

    /// The key that `e` reads by a dot, as a name: the last of its path.
    fn key(&self, e: &Expr) -> Option<Ident> {
        let named = |i: &Ident| Ident::with_quote('"', ident(i));
        match e {
            Expr::Cast { expr, .. } | Expr::Nested(expr) => self.key(expr),
            Expr::CompoundIdentifier(parts) => {
                let parts: Vec<&Ident> = parts.iter().collect();
                (self.column(&parts) < parts.len()).then(|| named(parts[parts.len() - 1]))
            }
            Expr::CompoundFieldAccess { access_chain, .. } => match access_chain.last()? {
                AccessExpr::Dot(Expr::Identifier(i)) => Some(named(i)),
                _ => None,
            },
            _ => None,
        }
    }

    fn quoted(&mut self, i: &mut Ident) {
        if ident(i) != i.value {
            self.changed = true;
            i.quote_style = Some('"');
        }
    }

    /// Names the items of `s` that are a key, where nothing else of its list may have the name.
    fn named(&mut self, s: &mut Select, reads: &dyn Fn(&str) -> bool) {
        let all = s.projection.iter().any(|i| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)));
        let names: Vec<Option<String>> = s.projection.iter().map(|i| match i {
            SelectItem::ExprWithAlias { alias, .. } => Some(ident(alias)),
            SelectItem::UnnamedExpr(e) => self.key(e).map(|k| k.value).or_else(|| crate::text::column_of(e).map(ident)),
            _ => None,
        }).collect();
        for (at, item) in s.projection.iter_mut().enumerate() {
            let SelectItem::UnnamedExpr(e) = item else { continue };
            let Some(alias) = self.key(e).filter(|k| !all && reads(&k.value) && names.iter().flatten().filter(|n| **n == k.value).count() == 1) else { continue };
            debug_assert!(names[at].is_some());
            *item = SelectItem::ExprWithAlias { expr: std::mem::replace(e, Expr::value(Value::Null)), alias };
            self.changed = true;
        }
    }
}

/// Whether a FROM item is given what its columns are read of (`unnest(payload.tags)`), and not a table's name or a pattern's rows.
fn reads(f: &TableFactor) -> bool {
    match f {
        TableFactor::Table { name, args: Some(_), .. } | TableFactor::Function { name, .. } => {
            let name = name.0.last().and_then(|p| p.as_ident()).map(ident).unwrap_or_default();
            ["json", "unnest", "flatten", "explode", "range", "generate_series", "regexp_", "string_"].iter().any(|n| name.starts_with(n))
        }
        TableFactor::TableFunction { .. } | TableFactor::MatchRecognize { .. } | TableFactor::SemanticView { .. } => false,
        _ => true,
    }
}

impl VisitorMut for Keys {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        self.in_query += 1;
        let own = std::mem::take(&mut self.answer);
        // (the names an answer's ORDER BY reads, which is after its list)
        let mut read = BTreeSet::new();
        if own {
            let _ = crate::walk::visit_expressions(&q.order_by, |e| {
                if let Expr::Identifier(i) = e {
                    read.insert(ident(i));
                }
                ControlFlow::<()>::Continue(())
            });
        }
        let mut body = &mut *q.body;
        // (a UNION's columns are its first query's)
        while let SetExpr::Query(_) | SetExpr::SetOperation { .. } = body {
            body = match body {
                SetExpr::Query(q) => &mut q.body,
                SetExpr::SetOperation { left, .. } => left,
                other => other,
            };
        }
        if let SetExpr::Select(s) = body {
            if own {
                let _ = crate::walk::visit_expressions(&s.group_by, |e| {
                    if let Expr::Identifier(i) = e {
                        read.insert(ident(i));
                    }
                    ControlFlow::<()>::Continue(())
                });
            }
            self.named(s, &|name| !own || read.contains(name));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.in_query -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<()> {
        self.given += usize::from(!reads(f));
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<()> {
        self.given -= usize::from(!reads(f));
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if self.in_query == 0 || self.given > 0 {
            return ControlFlow::Continue(());
        }
        match e {
            Expr::CompoundIdentifier(parts) => {
                let from = self.column(&parts.iter().collect::<Vec<_>>());
                parts.iter_mut().skip(from).for_each(|i| self.quoted(i));
            }
            // (`payload.tags[1].key`: the names before the first bracket, then those after it)
            Expr::CompoundFieldAccess { root, access_chain } => {
                let mut parts: Vec<&Ident> = match &**root {
                    Expr::Identifier(i) => vec![i],
                    _ => vec![],
                };
                let of_name = !parts.is_empty();
                let dots = access_chain.iter().map_while(|a| match a {
                    AccessExpr::Dot(Expr::Identifier(i)) => Some(i),
                    _ => None,
                });
                parts.extend(dots);
                let from = if of_name { self.column(&parts) - 1 } else { 0 };
                for a in access_chain.iter_mut().skip(from) {
                    if let AccessExpr::Dot(Expr::Identifier(i)) = a {
                        self.quoted(i);
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    /// Each statement as the step writes it; an empty text: as it was.
    const CASES: &[(&str, &str)] = &[
        ("SELECT doc.userId FROM ev", "SELECT doc.\"userId\" FROM ev"),
        ("SELECT doc.userid, st.low FROM ev", ""),
        ("SELECT EV.Doc.userId, e.Geo.cityName FROM ev JOIN s.x AS E ON E.Id = ev.Id", "SELECT EV.Doc.\"userId\", e.Geo.\"cityName\" FROM ev JOIN s.x AS E ON E.Id = ev.Id"),
        ("SELECT public.ev.Doc, public.ev.Doc.Id FROM ev", "SELECT public.ev.Doc, public.ev.Doc.\"Id\" FROM ev"),
        ("SELECT doc.Tags[1].Key, o.Tags[1].Key FROM ev, o", "SELECT doc.\"Tags\"[1].\"Key\", o.Tags[1].\"Key\" FROM ev, o"),
        ("SELECT id FROM ev WHERE doc.userId::INT = 5 ORDER BY doc.Geo.Lat", "SELECT id FROM ev WHERE doc.\"userId\"::INT = 5 ORDER BY doc.\"Geo\".\"Lat\""),
        ("SELECT * FROM ev, unnest(doc.Tags) AS u, pondra.diff(s.Orders, s.Old)", "SELECT * FROM ev, unnest(doc.\"Tags\") AS u, pondra.diff(s.Orders, s.Old)"),
        // (a table called as its column is, and one called as its schema is)
        ("SELECT js.js.Low, js.js.Items[0].Name FROM fd js", "SELECT js.js.\"Low\", js.js.\"Items\"[0].\"Name\" FROM fd js"),
        ("SELECT ev.ev.Doc, ev.ev.Doc.Low FROM ev.ev", "SELECT ev.ev.Doc, ev.ev.Doc.\"Low\" FROM ev.ev"),
        ("UPDATE ev SET id = doc.Id WHERE ev.Id = 1", "UPDATE ev SET id = doc.\"Id\" WHERE ev.Id = 1"),
        ("INSERT INTO ev AS x VALUES (1) ON CONFLICT (id) DO UPDATE SET n = excluded.N + x.N", ""),
        // (named by its last key where something may name it)
        ("SELECT q.userId FROM (SELECT doc.userId, st.Low::TEXT, id FROM ev) AS q", "SELECT q.userId FROM (SELECT doc.\"userId\" AS \"userid\", st.\"Low\"::TEXT AS \"low\", id FROM ev) AS q"),
        ("WITH q AS (SELECT doc.\"Id\" FROM ev UNION ALL SELECT 1) SELECT * FROM q", "WITH q AS (SELECT doc.\"Id\" AS \"Id\" FROM ev UNION ALL SELECT 1) SELECT * FROM q"),
        ("SELECT doc.kind, count(*) FROM ev GROUP BY kind ORDER BY 2", "SELECT doc.kind AS \"kind\", count(*) FROM ev GROUP BY kind ORDER BY 2"),
        ("SELECT doc.userId FROM ev ORDER BY userId", "SELECT doc.\"userId\" AS \"userid\" FROM ev ORDER BY userId"),
        ("CREATE TABLE t AS SELECT doc.low FROM ev", "CREATE TABLE t AS SELECT doc.low AS \"low\" FROM ev"),
        ("CREATE VIEW v AS SELECT doc.Low, ev.id FROM ev", "CREATE VIEW v AS SELECT doc.\"Low\" AS \"low\", ev.id FROM ev"),
        // (a column named by an alias, the FROM of a function or of a comparison, a key's first letter outside ASCII)
        ("WITH e AS (SELECT body AS doc FROM raw) SELECT doc.userId FROM e", "WITH e AS (SELECT body AS doc FROM raw) SELECT doc.\"userId\" FROM e"),
        ("SELECT doc.userId FROM (SELECT v::jsonb AS doc FROM raw) q", "SELECT doc.\"userId\" FROM (SELECT v::jsonb AS doc FROM raw) q"),
        ("SELECT doc.userId FROM (SELECT coalesce(v, w) doc FROM raw) q", "SELECT doc.\"userId\" FROM (SELECT coalesce(v, w) doc FROM raw) q"),
        ("SELECT doc.userId FROM (SELECT v doc, \"W\" x FROM raw) q", "SELECT doc.\"userId\" FROM (SELECT v doc, \"W\" x FROM raw) q"),
        ("SELECT extract(year FROM doc.madeAt) FROM ev", "SELECT extract(year FROM doc.\"madeAt\") FROM ev"),
        ("SELECT id FROM ev WHERE id IS DISTINCT FROM doc.userId", "SELECT id FROM ev WHERE id IS DISTINCT FROM doc.\"userId\""),
        ("SELECT doc.ÖdemeNo FROM ev", "SELECT doc.\"ÖdemeNo\" FROM ev"),
        // (two of a name, a star, a table's own column)
        ("SELECT * FROM (SELECT doc.id, id FROM ev) q", ""),
        ("SELECT * FROM (SELECT doc.id, * FROM ev) q", ""),
        ("SELECT * FROM (SELECT a.id, b.id AS n FROM a JOIN b ON a.id = b.id) q", ""),
        ("SELECT * FROM t MATCH_RECOGNIZE (ORDER BY id MEASURES up.Id AS i PATTERN (up+) DEFINE up AS up.Price > 1) AS m", ""),
        ("CREATE TABLE t (id INT) WITH (topic = my.Topic)", ""),
    ];

    #[test]
    fn a_key_read_by_a_dot_is_as_it_is_written() {
        for (sql, want) in CASES {
            let mut stmts = crate::parsed::pondra(sql).unwrap();
            let want = if want.is_empty() { sql } else { want };
            let as_was = crate::text::text(&stmts);
            assert_eq!(super::read(&mut stmts), want != sql, "{sql}");
            let wrote = crate::text::text(&stmts);
            assert_eq!(wrote, if want == sql { as_was } else { crate::text::text(&crate::parsed::pondra(want).unwrap()) }, "{sql}");
            assert!(want == sql || super::wanted(sql), "the look sees it: {sql}");
        }
    }

    /// A statement whose names are its tables' columns is not read as a tree for it.
    #[test]
    fn the_look_passes_over_tables_and_aliases() {
        for sql in [
            "SELECT o.Id, c.Name FROM Orders o JOIN \"C\" AS c ON o.CustomerId = c.Id WHERE o.Total > 1.5",
            "SELECT orders.Id FROM orders JOIN sales.items USING (id) WHERE items.N > 1",
            "UPDATE orders SET n = orders.n + 1",
            "SELECT o.Id AS n, count(*) c FROM (SELECT Id FROM orders) AS o GROUP BY o.Id HAVING count(o.Id) > 1",
            "WITH a AS (SELECT x.Id AS i FROM x) SELECT a.I, b.N FROM a, (SELECT * FROM y) b WHERE extract(year FROM b.At) = 2026",
            "DELETE FROM orders USING c WHERE orders.Id = c.Id RETURNING orders.Id AS gone",
            "SELECT 'a.B', x FROM t",
        ] {
            assert!(!super::wanted(sql), "{sql}");
        }
        for (body, want) in [("doc.userId", "doc.\"userId\""), ("SELECT d.Id", "SELECT d.\"Id\""), ("x * 1.5", "x * 1.5"), ("SELECT o.Id FROM orders o", "SELECT o.Id FROM orders o")] {
            assert_eq!(super::body(body), want);
        }
    }
}
