//! The languages a statement may be written in (step 8, PR 7; ADR-075 §4a): each turns its text into Pondra's tree, so
//! the planner, the rights and the tree passes see one language, and a language picks only the parser. Pondra's SQL is the
//! core's (`pondra`, `engine::ENGINE`); Spark SQL is the `spark` extension's (`sparksql.rs`). A session picks one with
//! `SET language = 'spark'` (`set.rs`); a query in another is that language's table function in a FROM (`spark_sql('…')`,
//! `inline`), and an expression in another its expression function (`spark_expr('a / 2')`), found here by their names.
use anyhow::Result;
use datafusion::sql::sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr, SetExpr, Statement, TableFactor, VisitorMut};
use std::ops::ControlFlow;

/// A language: what it is called, and its text as Pondra's statements.
pub struct Language {
    /// Its name, as `SHOW language` answers.
    pub name: &'static str,
    /// The other names `SET language` takes for it (`databricks`, Spark SQL's), in lower case.
    pub names: &'static [&'static str],
    /// Its text, read with its grammar and turned into Pondra's statements.
    pub parse: fn(&str) -> Result<Vec<Statement>>,
    /// Its text as `parse` reads it, with the session's settings a host sends after it, in the language's order, NULL for
    /// one not sent (Spark's: the time zone, then the map key policy, `spark_sql('…', 'America/Los_Angeles', 'LAST_WIN')`,
    /// which pondra.spark sends where its session's differ from Spark's defaults): None, its text reads none.
    pub settled: Option<fn(&str, &[Option<&str>]) -> Result<Vec<Statement>>>,
    /// The table function whose argument is a query in it, in lower case (`spark_sql`): None, it has none.
    pub inline: Option<&'static str>,
    /// The function whose argument is an expression in it, in lower case (`spark_expr`): None, it has none. A host that
    /// builds its queries in Pondra's SQL (pondra.spark) puts a user's expression text in this, so the language's own front
    /// reads it, not a copy of its rules.
    pub expr: Option<&'static str>,
    /// What it is, in a few words, for the languages listed where one is asked for by a name none has.
    pub about: &'static str,
}

/// The registry's languages section.
#[derive(Default)]
pub struct Languages(Vec<&'static Language>);

impl crate::registry::Section for Languages {
    const NAME: &'static str = "languages";

    /// Two languages can't answer to one name, nor share a table function, and each table function has a look whose
    /// trigger is its name, for the front's tree pass that inlines it (`inline_tree` runs only where one is written).
    fn check(&self, r: &crate::registry::Registry) -> Result<(), String> {
        let mut seen = std::collections::HashSet::new();
        for l in &self.0 {
            for n in std::iter::once(l.name).chain(l.names.iter().copied()).chain(l.inline).chain(l.expr) {
                if n != n.to_ascii_lowercase() || !seen.insert(n) {
                    return Err(format!("{n}: a language's name or table function is lower case and no other language's"));
                }
            }
            for (f, kind) in l.inline.iter().map(|f| (f, "table function")).chain(l.expr.iter().map(|f| (f, "expression function"))) {
                if !r.find::<crate::passes::Passes>().is_some_and(|p| p.marked(f)) {
                    return Err(format!("{}'s {kind} {f} has no look that it triggers", l.name));
                }
            }
        }
        Ok(())
    }
}

impl Languages {
    pub fn add(&mut self, l: &'static Language) {
        self.0.push(l);
    }

    /// The language that answers to this name, in any case.
    pub fn named(&self, n: &str) -> Option<&'static Language> {
        let n = n.trim().to_ascii_lowercase();
        self.0.iter().copied().find(|l| l.name == n || l.names.contains(&n.as_str()))
    }

    /// The languages by name, each with what it is: `pondra (Pondra's SQL) or spark (Spark SQL)`.
    pub fn listed(&self) -> String {
        let mut all = self.0.iter().map(|l| format!("{} ({})", l.name, l.about)).collect::<Vec<_>>();
        all.sort();
        match all.split_last() {
            Some((last, [])) => last.clone(),
            Some((last, rest)) => format!("{} or {last}", rest.join(", ")),
            None => String::new(),
        }
    }

    fn of_function(&self, f: &str) -> Option<&'static Language> {
        self.0.iter().copied().find(|l| l.inline == Some(f))
    }

    fn of_expr(&self, f: &str) -> Option<&'static Language> {
        self.0.iter().copied().find(|l| l.expr == Some(f))
    }
}

/// The section of this build's registry.
pub fn get() -> &'static Languages {
    crate::registry::get().section::<Languages>()
}

/// Every language's table function in a FROM (`spark_sql('…')`), replaced by its query as that language reads it: a
/// statement that names none is given back as it is. What comes after reads the query as Pondra's SQL: the door places its
/// names (`path::door`), a routine's call binds its parameters (`routines::bind`), and the front expands it (`front.rs`, a
/// text pass of the language's extension that runs this).
pub fn inline(sql: &str) -> Result<String> {
    if !calls(sql) {
        return Ok(sql.to_string());
    }
    let Ok(mut stmts) = crate::parsed::generic(sql) else { return Ok(sql.to_string()) }; // (its own error later, as written)
    Ok(match inline_tree(&mut stmts)? {
        true => crate::text::text_kept(stmts), // (kept as its print's parse: the door and the binder read the tree)
        false => sql.to_string(),
    })
}

/// Whether `sql` may call a language's table function (`spark_sql`) or expression function (`spark_expr`): its name is in it.
pub fn calls(sql: &str) -> bool { get().0.iter().flat_map(|l| l.inline.into_iter().chain(l.expr)).any(|f| crate::text::contains_ci(sql, f)) }

/// Each language's table function in a FROM of `stmts` replaced by its query, and each of its expression functions by its
/// expression, as `inline` does to a text: whether there was one. The front's tree pass (`sparksql::tree_pass`) runs it on the statement's tree.
pub fn inline_tree(stmts: &mut [Statement]) -> Result<bool> {
    let mut found = Found { languages: get(), any: false };
    for s in stmts.iter_mut() {
        if let ControlFlow::Break(e) = crate::walk::visit_mut(s, &mut found) {
            return Err(e);
        }
    }
    Ok(found.any)
}

struct Found {
    languages: &'static Languages,
    any: bool,
}

/// The string a language's function is given (`spark_sql('…')`, `spark_expr('…')`), and the session's settings after it
/// where there are some (`Language::settled`), each a string or NULL: None, anything else.
fn the_text(args: &[FunctionArg]) -> Option<(&String, Vec<Option<&str>>)> {
    let (text, settings) = args.split_first()?;
    Some((a_string(text)?, settings.iter().map(setting).collect::<Option<_>>()?))
}

/// A setting after a language's text: a string, or NULL for one not given (None: anything else).
fn setting(a: &FunctionArg) -> Option<Option<&str>> {
    match a {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))) if matches!(v.value, ast::Value::Null) => Some(None),
        a => a_string(a).map(|s| Some(s.as_str())),
    }
}

fn a_string(a: &FunctionArg) -> Option<&String> {
    match a {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))) => match &v.value {
            ast::Value::SingleQuotedString(s) | ast::Value::DollarQuotedString(ast::DollarQuotedString { value: s, .. }) => Some(s),
            _ => None,
        },
        _ => None,
    }
}

/// Text in language `l`, given to its function `f`, as Pondra's statements: in the session's settings where some are given.
fn read(l: &Language, f: &str, text: &str, settings: &[Option<&str>]) -> Result<Vec<Statement>> {
    match (settings, l.settled) {
        ([], _) => (l.parse)(text),
        (settings, Some(settled)) => settled(text, settings),
        (_, None) => anyhow::bail!("{f} takes one string: {} reads no session settings", l.name),
    }
}

/// An expression in language `l` (the argument of its expression function `f`), as Pondra's: read as the one item of a
/// `SELECT` and turned as the language turns a query's, an alias dropped (its caller names the column). Anything more than
/// one expression (a FROM, a second item) is refused, so the text can't reach past the expression it stands for.
fn expression(l: &Language, f: &str, text: &str, settings: &[Option<&str>]) -> Result<Expr> {
    let one = || anyhow::anyhow!("{f} takes one expression: {f}('a / 2')");
    let mut stmts = read(l, f, &format!("SELECT {text}"), settings)?;
    let (1, Statement::Query(q)) = (stmts.len(), stmts.remove(0)) else { return Err(one()) };
    let SetExpr::Select(s) = q.body.as_ref() else { return Err(one()) };
    let [item] = &s.projection[..] else { return Err(one()) };
    if q.to_string() != format!("SELECT {item}") {
        return Err(one());
    }
    match item {
        ast::SelectItem::UnnamedExpr(x) | ast::SelectItem::ExprWithAlias { expr: x, .. } => Ok(x.clone()),
        _ => Err(one()),
    }
}

impl Found {
    /// The query of a language's table function in a FROM, as Pondra's (None: another table).
    fn query(&self, t: &TableFactor) -> Option<Result<ast::Query>> {
        let TableFactor::Table { name, args: Some(args), .. } = t else { return None };
        let f = crate::text::object(name);
        let l = self.languages.of_function(&f)?;
        let Some((text, settings)) = the_text(&args.args) else { return Some(Err(anyhow::anyhow!("{f} takes the query as a string: {f}('SELECT …')"))) };
        Some(read(l, &f, text, &settings).and_then(|mut stmts| {
            anyhow::ensure!(stmts.len() == 1, "{f} takes one query, not {}", stmts.len());
            match stmts.remove(0) {
                Statement::Query(q) => Ok(*q),
                _ => anyhow::bail!("{f} takes a query (SELECT, WITH, VALUES): other statements are Pondra's SQL"),
            }
        }))
    }
}

impl VisitorMut for Found {
    type Break = anyhow::Error;

    /// `SELECT * FROM spark_sql('…')` alone is that query itself, so its ORDER BY holds (a subquery's sort is dropped, as
    /// SQL does, and Spark may sort by a column it leaves out). A WITH before it, the names its text reads (pondra.spark's
    /// `spark.sql('… {df} …', df=df)` and temporary views), stays the query's: its CTEs first, then the query's own.
    fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<Self::Break> {
        let SetExpr::Select(s) = q.body.as_ref() else { return ControlFlow::Continue(()) };
        let [from] = &s.from[..] else { return ControlFlow::Continue(()) };
        let bare = ast::Query { with: None, ..q.clone() };
        if !from.joins.is_empty() || bare.to_string() != format!("SELECT * FROM {}", from.relation) {
            return ControlFlow::Continue(());
        }
        match self.query(&from.relation) {
            Some(Ok(mut to)) => {
                if let Some(mut with) = q.with.take() {
                    if let Some(own) = to.with.take() {
                        let named = |w: &ast::With| w.cte_tables.iter().map(|c| c.alias.name.value.to_lowercase()).collect::<Vec<_>>();
                        // (a name both define, or a WITH RECURSIVE on one side only, which would change how the other's names
                        // resolve: the query stays in its FROM, as before)
                        if own.recursive != with.recursive || named(&own).iter().any(|n| named(&with).contains(n)) {
                            q.with = Some(with);
                            return ControlFlow::Continue(());
                        }
                        with.recursive |= own.recursive;
                        with.cte_tables.extend(own.cte_tables);
                    }
                    to.with = Some(with);
                }
                *q = to;
                self.any = true;
                ControlFlow::Continue(())
            }
            Some(Err(e)) => ControlFlow::Break(e),
            None => ControlFlow::Continue(()),
        }
    }

    /// A language's expression function (`spark_expr('a / 2')`) replaced by its expression as that language reads it, in
    /// parentheses: the statement around it is Pondra's.
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(call) = e else { return ControlFlow::Continue(()) };
        let f = crate::text::object(&call.name);
        let Some(l) = self.languages.of_expr(&f) else { return ControlFlow::Continue(()) };
        let text = match &call.args {
            ast::FunctionArguments::List(list) if list.duplicate_treatment.is_none() && list.clauses.is_empty() && call.over.is_none() && call.filter.is_none() => the_text(&list.args),
            _ => None,
        };
        let Some((text, settings)) = text else { return ControlFlow::Break(anyhow::anyhow!("{f} takes the expression as a string: {f}('a / 2')")) };
        match expression(l, &f, text, &settings) {
            Ok(x) => {
                *e = Expr::Nested(Box::new(x));
                self.any = true;
                ControlFlow::Continue(())
            }
            Err(err) => ControlFlow::Break(err),
        }
    }

    fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<Self::Break> {
        match self.query(t) {
            Some(Ok(q)) => {
                let TableFactor::Table { name, alias, .. } = t else { unreachable!() };
                let alias = alias.clone().or_else(|| Some(ast::TableAlias { explicit: true, name: ast::Ident::new(crate::text::object(name)), columns: vec![], at: None }));
                *t = TableFactor::Derived { lateral: false, subquery: Box::new(q), alias, sample: None };
                self.any = true;
                ControlFlow::Continue(())
            }
            Some(Err(e)) => ControlFlow::Break(e),
            None => ControlFlow::Continue(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{BuiltIn, Registry};

    fn none(_: &str) -> Result<Vec<Statement>> { Ok(vec![]) }

    #[test]
    fn a_name_is_one_languages() {
        static A: Language = Language { name: "a", names: &["b"], parse: none, settled: None, inline: None, expr: None, about: "A" };
        static B: Language = Language { name: "b", names: &[], parse: none, settled: None, inline: None, expr: None, about: "B" };
        static UPPER: Language = Language { name: "c", names: &["Dee"], parse: none, settled: None, inline: None, expr: None, about: "C" };
        static UNMARKED: Language = Language { name: "e", names: &[], parse: none, settled: None, inline: Some("e_sql"), expr: None, about: "E" };
        for (two, said) in [([&A, &B], "b: a language's name"), ([&A, &UPPER], "Dee: a language's name"), ([&A, &UNMARKED], "e's table function e_sql has no look")] {
            let built = std::panic::catch_unwind(|| {
                static TWO: std::sync::Mutex<Vec<&'static Language>> = std::sync::Mutex::new(vec![]);
                *TWO.lock().unwrap() = two.to_vec();
                Registry::build(&[&BuiltIn { name: "x", requires: &[], register: |r| TWO.lock().unwrap().iter().for_each(|l| r.section_mut::<Languages>().add(*l)) }])
            });
            let e = built.err().and_then(|e| e.downcast_ref::<String>().cloned()).unwrap_or_default();
            assert!(e.contains(said), "{said}: {e}");
        }
    }

    #[test]
    fn the_builds_languages() {
        let l = get();
        assert_eq!(l.named("pondra").map(|l| l.name), Some("pondra"));
        assert_eq!(l.named(" Spark ").map(|l| l.name), Some("spark"));
        assert_eq!(l.named("DATABRICKS").map(|l| l.name), Some("spark"));
        assert!(l.named("mysql").is_none() && l.named("generic").is_none());
        assert_eq!(l.listed(), "pondra (Pondra's SQL) or spark (Spark SQL)");
    }

    #[test]
    fn a_languages_query_in_a_from_is_pondras() {
        assert_eq!(inline("SELECT * FROM spark_sql('SELECT a FROM t ORDER BY b')").unwrap(), "SELECT a FROM t ORDER BY b"); // (its sort holds)
        // (and with a WITH before it, the frames and views its text reads: theirs first, then its own; a name both define keeps
        // the query in its FROM)
        assert_eq!(inline("WITH d AS (SELECT 1 AS a) SELECT * FROM spark_sql('SELECT a FROM d ORDER BY a DESC')").unwrap(), "WITH d AS (SELECT 1 AS a) SELECT a FROM d ORDER BY a DESC");
        assert_eq!(inline("WITH d AS (SELECT 1 AS a) SELECT * FROM spark_sql('WITH e AS (SELECT a FROM d) SELECT a FROM e ORDER BY a')").unwrap(),
            "WITH d AS (SELECT 1 AS a), e AS (SELECT a FROM d) SELECT a FROM e ORDER BY a");
        assert_eq!(inline("WITH d AS (SELECT 1 AS a) SELECT * FROM spark_sql('WITH d AS (SELECT 2 AS a) SELECT a FROM d')").unwrap(),
            "WITH d AS (SELECT 1 AS a) SELECT * FROM (WITH d AS (SELECT 2 AS a) SELECT a FROM d) AS spark_sql");
        // (a WITH RECURSIVE on one side only is not merged: in one it would make a CTE that names its own table a self-reference)
        assert_eq!(inline("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM spark_sql('WITH x AS (SELECT 1 AS a) SELECT * FROM x')").unwrap(),
            "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM (WITH x AS (SELECT 1 AS a) SELECT * FROM x) AS spark_sql");
        assert_eq!(inline("WITH d AS (SELECT 1 AS a) SELECT * FROM spark_sql('WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r')").unwrap(),
            "WITH d AS (SELECT 1 AS a) SELECT * FROM (WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT spark_add(n, 1) AS \"n + 1\" FROM r WHERE n < 3) SELECT n FROM r) AS spark_sql");
        assert_eq!(inline("SELECT a FROM spark_sql('SELECT a FROM t') s WHERE a > 1").unwrap(), "SELECT a FROM (SELECT a FROM t) s WHERE a > 1");
        assert_eq!(inline("SELECT a FROM SPARK_SQL('SELECT \"x\" AS a')").unwrap(), "SELECT a FROM (SELECT 'x' AS a) AS spark_sql");
        assert_eq!(inline("SELECT 'spark_sql' AS a").unwrap(), "SELECT 'spark_sql' AS a");
        // (an expression in Spark SQL, where Pondra's statement has one: Spark's `/`, its double-quoted string, its alias dropped)
        assert_eq!(inline(r#"SELECT spark_expr('a / 2 AS h') AS h FROM t WHERE spark_expr('b = "x"')"#).unwrap(), "SELECT (spark_divide(a, 2)) AS h FROM t WHERE (b = 'x')");
        // (and in the session's time zone, its second string: `sparksql::statements_set`)
        assert_eq!(inline("SELECT spark_expr('year(ts)', 'PST') AS y FROM spark_sql('SELECT ts FROM t WHERE ts > TIMESTAMP ''2024-01-01''', 'PST') s").unwrap(),
                   "SELECT (spark_year(spark_wall(ts, 'PST'))) AS y FROM (SELECT ts FROM t WHERE spark_compared(ts, spark_timestamp('2024-01-01', 'PST'), 'PST') > spark_timestamp('2024-01-01', 'PST')) s");
        // (a column compared with a timestamp is read in the zone if it is text or a date: `spark_compared`, gone once planned)
        for (sql, said) in [
            ("SELECT * FROM spark_sql('INSERT INTO t SELECT 1')", "spark_sql takes a query (SELECT, WITH, VALUES)"),
            ("SELECT * FROM spark_sql('SELECT 1; SELECT 2')", "spark_sql takes one query, not 2"),
            ("SELECT * FROM spark_sql(1)", "spark_sql takes the query as a string: spark_sql('SELECT …')"),
            ("SELECT spark_expr(1)", "spark_expr takes the expression as a string"),
            ("SELECT spark_expr('a', 1)", "spark_expr takes the expression as a string"),
            ("SELECT spark_expr('a', 'UTC', 'EXCEPTION', 'c')", "Spark SQL takes its text, then the session's time zone and map key policy"),
            ("SELECT spark_expr('a', NULL, 'FIRST_WIN')", "the map key policy is EXCEPTION or LAST_WIN"),
            ("SELECT spark_expr('a FROM t')", "spark_expr takes one expression"),
            ("SELECT spark_expr('a, b')", "spark_expr takes one expression"),
        ] {
            assert!(inline(sql).is_err_and(|e| e.to_string().contains(said)), "{sql}");
        }
    }
}
