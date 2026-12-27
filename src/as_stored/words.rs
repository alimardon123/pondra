//! The names of a statement no parse of the front reads, which is taken by its words (`words.rs`): `COPY INTO t FROM 'f'`,
//! `ALTER TABLE t ADD COLUMN c INT AFTER n`, `ANALYZE t (n), u`, `EXPLAIN DROP TABLE t CASCADE`, `REFRESH MATERIALIZED VIEW v`. Each
//! is what the word before it says, a relation, a new column or a column of the relations named, and is written in the text.
use super::*;
use crate::text::{spliced, tokens, Solid};
use datafusion::sql::sqlparser::{ast::GrantObjects, keywords::Keyword};

/// The first words of the statements that may be read so. (A query's text is its own passes' first: `PIVOT t ON g`.)
const HEADS: [&str; 16] =
    ["alter", "analyze", "copy", "create", "desc", "describe", "drop", "explain", "grant", "refresh", "restore", "revoke", "show", "summarize", "undrop", "vacuum"];

/// The words a relation's name comes after.
const OF: [&str; 12] = ["analyze", "desc", "describe", "from", "into", "join", "on", "only", "summarize", "table", "vacuum", "view"];

/// `sql` with its names as they are stored, where it is a statement the front reads by its words; None where nothing changes. Asked
/// before the front's first look at the text.
pub(crate) async fn read<H: crate::front::Host + ?Sized>(host: &H, sql: &str) -> Result<Option<String>> {
    let head = crate::text::head(sql);
    if !HEADS.contains(&head.as_str()) || host.schemas().await?.is_none() {
        return Ok(None);
    }
    if matches!(head.as_str(), "alter" | "create") {
        // (`PARTITION BY day(ts)`, `TTL seen + INTERVAL '1 hour'`: as the options the parser reads, whose columns the tree's walk
        // writes; and a measure's name in quotes, since the parser reads a bare one in lower case)
        let options = crate::layout::clauses(sql).unwrap_or(std::borrow::Cow::Borrowed(sql));
        let named = tokens(&options).map(|t| Text(t.solid()).measures()).filter(|m| !m.is_empty()).and_then(|m| spliced(&options, m));
        if let (Some(text), _) | (None, std::borrow::Cow::Owned(text)) = (named, options) {
            return Ok(Some(text));
        }
    }
    // (a statement in another, `outer` its first words: what an EXPLAIN says of a CREATE or a DROP, the table CREATE OR ALTER makes)
    let words = crate::text::first_words(sql, 3);
    let begins = |with: &[&str]| crate::text::begins(&words, with);
    let outer = match () {
        _ if ["CREATE", "DROP"].iter().any(|made| begins(&["EXPLAIN", made])) => 1,
        _ if begins(&["EXPLAIN", "ANALYZE", "CREATE"]) => 2,
        _ if begins(&["CREATE", "OR", "ALTER"]) => 3,
        _ if head == "explain" => return Ok(None),
        _ => 0,
    };
    let parsed = match outer {
        0 => crate::parsed::pondra(sql),
        3 => crate::parsed::pondra(&format!("CREATE {}", rest(sql, 3))),
        n => crate::parsed::pondra(rest(sql, n)),
    };
    match parsed {
        // (the columns of the table there is, in any letters, are its own)
        Ok(mut stmts) if outer == 3 => {
            let Some(known) = asked(host, |names| stmts.iter().for_each(|stmt| _ = names.statement(&mut stmt.clone()))).await? else { return Ok(None) };
            let mut changed = false;
            for stmt in &mut stmts {
                changed |= altered(stmt, &known) | written(stmt, &known)?;
            }
            Ok(changed.then(|| format!("CREATE OR ALTER {}", rest(&crate::text::text(&stmts), 1))))
        }
        Ok(mut stmts) if outer > 0 => {
            let written = rewrite(host, &mut stmts).await?.then(|| crate::text::text(&stmts));
            Ok(written.map(|t| format!("{} {t}", words[..outer].join(" "))))
        }
        // (one the front parses: its tree is written there; SHOW CREATE is answered before)
        Ok(_) if head != "show" => Ok(None),
        _ if head == "create" || outer > 0 => Ok(None),
        _ => {
            let Some(known) = asked(host, |names| _ = in_words(names, sql)).await? else { return Ok(None) };
            let mut names = Names::over(&known);
            let written = in_words(&mut names, sql);
            names.refused.map_or(Ok(written), Err)
        }
    }
}

/// `sql` after its first `n` words.
fn rest(sql: &str, n: usize) -> &str { tokens(sql).and_then(|t| t.solid().get(n).map(|s| s.start)).map_or("", |at| &sql[at..]) }

/// The columns of CREATE OR ALTER TABLE that the table has, as it spells them. Whether any changed.
fn altered(stmt: &mut Statement, known: &Known) -> bool {
    let Statement::CreateTable(t) = stmt else { return false };
    let mut names = Names::over(known);
    let (_, Some(cols)) = names.stored(&mut t.name) else { return false };
    let table = Rel::new(vec![], Some(cols));
    for c in &mut t.columns {
        if matches!(one(std::slice::from_ref(&table), &c.name), Found::As(_)) {
            names.star_ident(&mut c.name, &table);
        }
    }
    names.changed
}

/// `sql` with its names as they are stored, or None where each is.
fn in_words(names: &mut Names, sql: &str) -> Option<String> {
    if let Some((grant, rows)) = crate::users::rows_of(sql) {
        return names.granted_rows(grant, rows);
    }
    let edits = names.words(sql);
    if edits.is_empty() { None } else { spliced(sql, edits) }
}

/// A name in the text: its tokens, from the first to the one after its last.
type Path = std::ops::Range<usize>;

impl Names<'_> {
    /// `grant`, a GRANT's or a REVOKE's text before its WHERE, and `rows`, that condition of the one table it names.
    fn granted_rows(&mut self, grant: &str, rows: &str) -> Option<String> {
        let mut stmts = crate::parsed::pondra(grant).ok()?;
        let [stmt] = &mut stmts[..] else { return None };
        self.statement(stmt);
        let on = match stmt {
            Statement::Grant(g) => g.objects.as_mut(),
            Statement::Revoke(r) => r.objects.as_mut(),
            _ => None,
        };
        let Some(GrantObjects::Tables(tables)) = on else { return None };
        let [table] = &mut tables[..] else { return None };
        let (names, cols) = self.stored(table);
        let rows = self.expressions(rows, &Rel::new(names, cols));
        self.changed.then(|| format!("{} WHERE {rows}", crate::text::print(stmt)))
    }

    /// The names of `sql` that are written otherwise as they are stored, each as an edit of the text.
    fn words(&mut self, sql: &str) -> Vec<(usize, usize, String)> {
        let Some(tokens) = tokens(sql) else { return vec![] };
        let text = Text(tokens.solid());
        let paths = text.paths();
        let (mut edits, mut star, mut list) = (vec![], Rel::new(vec![], Some(vec![])), false);
        let (mut columns, mut new) = (vec![], vec![]);
        for at in &paths {
            let (before, first) = (text.before(at.start), text.word(at.start));
            if first == "if" && ["exists", "not"].contains(&text.word(at.end).as_str()) {
                continue;
            }
            if text.depth(at.start) == 0 {
                // (`ANALYZE t (n), u`: a list of relations goes on)
                list = !OF.contains(&first.as_str()) && (OF.contains(&before.as_str()) || (list && text.is(at.start.wrapping_sub(1), &Token::Comma)));
            }
            match before.as_str() {
                _ if list && text.depth(at.start) == 0 => {
                    let mut name = text.name(at);
                    let (names, cols) = self.stored(&mut name);
                    star.names = names;
                    star.columns.iter_mut().for_each(|all| all.extend(cols.iter().flatten().cloned()));
                    edits.extend(text.edit(at, name.to_string()));
                }
                "schema" => {
                    let mut name = text.name(at);
                    self.last_schema(&mut name);
                    edits.extend(text.edit(at, name.to_string()));
                }
                "as" | "tag" => {} // (a new name, a tag's)
                "add" => {} // (what is added: a COLUMN, a QUESTION)
                "column" if text.word(text.head(at.start).wrapping_sub(2)) == "add" => new.push(at),
                "to" if ["column", "rename"].contains(&text.word(at.start.wrapping_sub(3)).as_str()) => new.push(at),
                // (a table's or a view's: a connection's name, a task's is no name of these)
                "to" if text.word(at.start.wrapping_sub(2)) == "rename" && star.names.is_empty() => {}
                "to" if text.word(at.start.wrapping_sub(2)) == "rename" => {
                    let mut name = text.name(at);
                    self.renamed_to(&mut name, &star.names.clone());
                    edits.extend(text.edit(at, name.to_string()));
                }
                _ => columns.push(at),
            }
        }
        for at in columns {
            let of_one = ["column", "after", "before", "by"].contains(&text.before(at.start).as_str()) || text.depth(at.start) > 0;
            let of_new = new.iter().any(|n| n.end == at.start); // (a new column's type)
            if of_new || text.key(at.start) || text.files(at.start) || text.is(at.end, &Token::LParen) || !(of_one || text.plain(at.start)) {
                continue;
            }
            let mut name = text.name(at);
            if let [ObjectNamePart::Identifier(i)] = &mut name.0[..] {
                if matches!(one(std::slice::from_ref(&star), i), Found::As(_)) {
                    self.star_ident(i, &star);
                    edits.extend(text.edit(at, name.to_string()));
                }
            }
        }
        for at in new {
            let mut name = text.name(at);
            if let [ObjectNamePart::Identifier(i)] = &mut name.0[..] {
                self.spelt(i);
                edits.extend(text.edit(at, name.to_string()));
            }
        }
        edits
    }
}

/// A statement's tokens, but its spaces.
struct Text<'a>(Vec<Solid<'a>>);

impl Text<'_> {
    fn is(&self, i: usize, t: &Token) -> bool { self.0.get(i).is_some_and(|s| s.token == t) }

    /// The word at `i` in lower case; none for one in quotes, or for any other token.
    fn word(&self, i: usize) -> String {
        match self.0.get(i).map(|s| s.token) {
            Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_lowercase(),
            _ => String::new(),
        }
    }

    /// Whether the word at `i` is none of SQL's, or in quotes.
    fn plain(&self, i: usize) -> bool { matches!(self.0.get(i).map(|s| s.token), Some(Token::Word(w)) if w.quote_style.is_some() || w.keyword == Keyword::NoKeyword) }

    /// Where the words `IF [NOT] EXISTS` before `i` start; `i` where there are none.
    fn head(&self, i: usize) -> usize {
        let back = |k: usize| self.word(i.wrapping_sub(k));
        match () {
            _ if back(1) == "exists" && back(2) == "if" => i - 2,
            _ if back(1) == "exists" && back(2) == "not" && back(3) == "if" => i - 3,
            _ => i,
        }
    }

    /// The word before `i`, and before an IF [NOT] EXISTS.
    fn before(&self, i: usize) -> String { self.word(self.head(i).wrapping_sub(1)) }

    /// How many parentheses are open at `i`.
    fn depth(&self, i: usize) -> usize {
        self.0[..i].iter().fold(0usize, |d, s| match s.token {
            Token::LParen => d + 1,
            Token::RParen => d.saturating_sub(1),
            _ => d,
        })
    }

    /// Whether `i` is an option's key: `WITH (binding = 'name')`, `RESET (retention)`.
    fn key(&self, i: usize) -> bool {
        let open = (0..i).rev().find(|&j| self.is(j, &Token::LParen));
        open.map(|j| self.word(j.wrapping_sub(1))).is_some_and(|of| of == "reset" || self.is(i + 1, &Token::Eq) && ["with", "set", "options"].contains(&of.as_str()))
    }

    /// Whether `i` is in the query of a COPY INTO, whose names are its files'.
    fn files(&self, i: usize) -> bool { self.word(0) == "copy" && (0..i).any(|j| self.is(j, &Token::LParen) && self.word(j.wrapping_sub(1)) == "from") }

    /// The edits that quote each `AS MEASURE Revenue`.
    fn measures(&self) -> Vec<(usize, usize, String)> {
        let named = (2..self.0.len()).filter(|&i| self.word(i - 2) == "as" && self.word(i - 1) == "measure");
        named.filter_map(|i| match self.0[i].token {
            Token::Word(w) if w.quote_style.is_none() && !crate::text::plain(&w.value) && !crate::text::ends_a_name(&w.value) => Some((self.0[i].start, self.0[i].end, Ident::with_quote('"', &w.value).to_string())),
            _ => None,
        }).collect()
    }

    /// The names, `x` or `s.t`.
    fn paths(&self) -> Vec<Path> {
        let (mut out, mut i) = (vec![], 0);
        while i < self.0.len() {
            let from = i;
            i += 1;
            if !matches!(self.0[from].token, Token::Word(_)) {
                continue;
            }
            while self.is(i, &Token::Period) && matches!(self.0.get(i + 1).map(|s| s.token), Some(Token::Word(_))) {
                i += 2;
            }
            out.push(from..i);
        }
        out
    }

    fn name(&self, at: &Path) -> ObjectName {
        let words = self.0[at.clone()].iter().filter_map(|s| if let Token::Word(w) = s.token { Some(w) } else { None });
        ObjectName(words.map(|w| ObjectNamePart::Identifier(Ident { quote_style: w.quote_style, ..Ident::new(w.value.clone()) })).collect())
    }

    /// The edit that writes `with` in the place of `at`; None where it is so.
    fn edit(&self, at: &Path, with: String) -> Option<(usize, usize, String)> {
        (self.name(at).to_string() != with).then(|| (self.0[at.start].start, self.0[at.end - 1].end, with))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_measure_is_named_as_it_is_spelt() {
        for (sql, want) in [
            ("SELECT sum(x) as Measure Revenue, count(*) AS MEASURE Orders WITH (label = 'n') FROM t", r#"SELECT sum(x) as Measure "Revenue", count(*) AS MEASURE "Orders" WITH (label = 'n') FROM t"#),
            // (in lower case or in quotes already, and an alias `measure`)
            (r#"SELECT sum(x) AS MEASURE revenue, 1 AS MEASURE "Per Order", x AS Measure FROM t AS MEASURE JOIN u"#, r#"SELECT sum(x) AS MEASURE revenue, 1 AS MEASURE "Per Order", x AS Measure FROM t AS MEASURE JOIN u"#),
        ] {
            assert_eq!(spliced(sql, Text(tokens(sql).unwrap().solid()).measures()).as_deref(), Some(want));
        }
    }

    #[test]
    fn a_statement_read_by_its_words_names_what_is_stored() {
        let mut apart = vec![];
        for (sql, want) in [
            // a relation after its word, IF EXISTS between them or not; a list of them; a column in parentheses
            ("ANALYZE orders (customerid), customers", r#"ANALYZE "Orders" ("CustomerID"), "Customers""#),
            ("vacuum  Orders ;", r#"vacuum  "Orders" ;"#),
            ("DROP MATERIALIZED VIEW IF EXISTS SALES.orders PURGE", r#"DROP MATERIALIZED VIEW IF EXISTS sales."Orders" PURGE"#),
            ("REFRESH MATERIALIZED VIEW ORDERS", r#"REFRESH MATERIALIZED VIEW "Orders""#),
            ("UNDROP TABLE crm.Gone", r#"UNDROP TABLE "Crm".gone"#),
            ("SHOW TAGS ON TABLE orders", r#"SHOW TAGS ON TABLE "Orders""#),
            // a load: its table, the columns it fills, and not what its files name
            ("COPY INTO orders FROM 'a/*.csv' WITH (header = true)", r#"COPY INTO "Orders" FROM 'a/*.csv' WITH (header = true)"#),
            ("COPY INTO orders FROM (SELECT customerid, orders FROM 'a.csv')", r#"COPY INTO "Orders" FROM (SELECT customerid, orders FROM 'a.csv')"#),
            // a new column as it is written, beside one that is there; its type is no column
            ("ALTER TABLE orders ADD COLUMN Total2 INT AFTER total", r#"ALTER TABLE "Orders" ADD COLUMN "Total2" INT AFTER "Total""#),
            ("ALTER TABLE orders ADD COLUMN IF NOT EXISTS Note total FIRST", r#"ALTER TABLE "Orders" ADD COLUMN IF NOT EXISTS "Note" total FIRST"#),
            ("ALTER TABLE orders ALTER COLUMN total SET TAG Total", r#"ALTER TABLE "Orders" ALTER COLUMN "Total" SET TAG Total"#),
            ("ALTER MATERIALIZED VIEW orders RENAME TO Totals", r#"ALTER MATERIALIZED VIEW "Orders" RENAME TO "Totals""#),
            ("ALTER VIEW orders RENAME COLUMN total TO Sum", r#"ALTER VIEW "Orders" RENAME COLUMN "Total" TO "Sum""#),
            // (a connection's name is none of these)
            ("ALTER CONNECTION drop_zone RENAME TO Landing", "ALTER CONNECTION drop_zone RENAME TO Landing"),
            // a grant's condition, over its table; a role is no column
            ("GRANT SELECT ON orders TO total WHERE TOTAL > 0", r#"GRANT SELECT ON "Orders" TO total WHERE "Total" > 0"#),
            ("REVOKE SELECT (total) ON orders FROM u WHERE x = 'a, b'", r#"REVOKE SELECT ("Total") ON "Orders" FROM u WHERE x = 'a, b'"#),
            // an option's key is no column
            ("ALTER TABLE x SET (n = 'n', binding = 'name')", "ALTER TABLE x SET (n = 'n', binding = 'name')"),
            ("ALTER TABLE orders RESET (total, x)", r#"ALTER TABLE "Orders" RESET (total, x)"#),
            // names that are as they are stored, and none that is there
            ("ANALYZE lower (p)", "ANALYZE lower (p)"),
            (r#"VACUUM "Orders""#, r#"VACUUM "Orders""#),
            ("VACUUM Nosuch", "VACUUM nosuch"),
        ] {
            let known = crate::as_stored::tests::known();
            let got = in_words(&mut Names::over(&known), sql).unwrap_or_else(|| sql.to_string());
            if got != want {
                apart.push(format!("{sql}\n  {got}\n  {want}"));
            }
        }
        assert!(apart.is_empty(), "{}", apart.join("\n"));
    }
}
