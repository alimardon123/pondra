//! The rules of an INSERT's rows, as SQL text, in the core: which columns a row gives (`implicit`, `row_columns`), what a
//! DEFAULT or a column a row leaves out takes (`rows_for`), and the 42601 a row of the wrong width gets (`width_refused`).
//! A node (`write.rs`, `change.rs`, `temp.rs`) and a page (`page.rs`) write their rows by these, so they answer alike.
//! Nothing here reads files, storage or the catalog.
#[cfg(feature = "lake")]
use crate::store::TableMeta;
use anyhow::Result;
use datafusion::sql::sqlparser::ast;

/// Is this text the word DEFAULT (any case, spaces aside)? A quoted `"default"` is a column's name.
pub fn is_word(text: &str) -> bool { text.trim().eq_ignore_ascii_case("default") }

/// A column's default as SQL, for an INSERT that leaves the column out (its rows are cast to
/// the table's types after). A time it writes for a TIMESTAMPTZ says it is in UTC, where a DEFAULT is worked out, since
/// the statement it goes into is read in its session's zone (`zones::default_in`).
#[cfg(feature = "lake")]
pub(crate) fn default_sql(meta: &TableMeta, column: &str) -> Option<String> {
    let c = meta.col(meta.stored(column)?)?;
    let text = c.default.as_ref()?;
    Some(format!("({})", crate::zones::default_in(text, &c.dtype, "+00:00").as_ref().unwrap_or(text)))
}

/// The SQL for a value written for `column`: the word DEFAULT is the column's default (NULL with none), as Postgres
/// reads it in an UPDATE's SET, a MERGE's INSERT and an upsert; anything else is the value as written.
#[cfg(feature = "lake")]
pub(crate) fn value(meta: &TableMeta, column: &str, text: &str) -> String {
    match is_word(text) {
        true => default_sql(meta, column).unwrap_or_else(|| "NULL".into()),
        false => text.to_string(),
    }
}

/// The rows of a parsed query that is only `VALUES`: nothing else stands beside them (`only_body`), as a LIMIT would.
/// `plain_values` asks this of a query's text, once parsed.
pub(crate) fn values_of(q: &ast::Query) -> Option<&ast::Values> {
    match q.body.as_ref() {
        ast::SetExpr::Values(v) if only_body(q) => Some(v),
        _ => None,
    }
}

/// Is a query its body alone: no WITH, ORDER BY, LIMIT, FETCH, pipe (`|>`) or the like?
fn only_body(q: &ast::Query) -> bool {
    let ast::Query { with, body: _, order_by, limit_clause, fetch, locks, for_clause, settings, format_clause, pipe_operators } = q;
    with.is_none() && order_by.is_none() && limit_clause.is_none() && fetch.is_none() && locks.is_empty() && for_clause.is_none() && settings.is_none() && format_clause.is_none() && pipe_operators.is_empty()
}

/// A query's text, parsed as every look at an INSERT's rows reads it: sqlparser's generic dialect, one query. The tree is
/// the one the statement keeps of the text (`write::rows_text`), else made here. A caller that holds it passes it on
/// instead (`change::Upsert::parsed`), so a statement's rows are parsed once.
pub(crate) fn query(text: &str) -> Result<Tree> {
    let kept = crate::parsed::already(text).filter(|p| one(p).is_some());
    Ok(match kept {
        Some(p) => Tree::Kept(p),
        None => Tree::Made(crate::parsed::query(text)?),
    })
}

/// A query's tree (`query`): the statement's own of its text, or one made for the look.
pub(crate) enum Tree {
    Kept(crate::context::Parsed),
    Made(Box<ast::Query>),
}

impl std::ops::Deref for Tree {
    type Target = ast::Query;
    fn deref(&self) -> &ast::Query {
        match self {
            Tree::Kept(p) => one(p).expect("`query` keeps a parse of one query"),
            Tree::Made(q) => q,
        }
    }
}

/// The query a text's parse is, when it is one query.
fn one(p: &crate::context::Parsed) -> Option<&ast::Query> {
    match p.as_ref() {
        Ok(stmts) => match stmts.as_slice() {
            [ast::Statement::Query(q)] => Some(q),
            _ => None,
        },
        Err(_) => None,
    }
}

/// Is a query's text only `VALUES` (`values_of`)?
pub(crate) fn plain_values(text: &str) -> bool { query(text).is_ok_and(|q| values_of(&q).is_some()) }

/// A query that is one row of `VALUES`: its rows can't hold a key twice (`change::merge` asks nothing more of them).
pub(crate) fn one_row(q: &ast::Query) -> bool { values_of(q).is_some_and(|v| v.rows.len() == 1) }

/// The name of a MERGE's source (`(VALUES …) AS v(id, n)`, `unnest($1::int[], $2::text[]) AS v(id, n)`, `(SELECT unnest(…) AS id) AS v`)
/// that reads nothing but itself: no table, and no function but those that make rows of what they are given (the statement's time is
/// SQL's: its SET may read it too). A program sends its rows so, and they can be worked out before their keys' locks, as an upsert's
/// (`constant_rows`). None for any other, and for more rows of `VALUES` than are looked up at once.
pub(crate) fn constant_source(source: &ast::TableFactor) -> Option<String> {
    use std::ops::ControlFlow::{self, Break, Continue};
    struct Reads;
    impl Reads {
        fn call(name: &ast::ObjectName) -> ControlFlow<()> {
            let name = name.to_string();
            let makes = ["unnest", "generate_series", "json_to_recordset", "jsonb_to_recordset"].iter().any(|f| name.eq_ignore_ascii_case(f));
            if makes { Continue(()) } else { Break(()) }
        }
    }
    impl ast::Visitor for Reads {
        type Break = ();
        fn pre_visit_query(&mut self, q: &ast::Query) -> ControlFlow<()> {
            if values_of(q).is_some_and(|v| v.rows.len() > crate::serve::BATCH) { Break(()) } else { Continue(()) }
        }
        fn pre_visit_table_factor(&mut self, f: &ast::TableFactor) -> ControlFlow<()> {
            match f {
                ast::TableFactor::Table { name, args: Some(_), .. } | ast::TableFactor::Function { name, .. } => Self::call(name),
                ast::TableFactor::Derived { .. } | ast::TableFactor::UNNEST { .. } => Continue(()),
                _ => Break(()),
            }
        }
        fn pre_visit_expr(&mut self, e: &ast::Expr) -> ControlFlow<()> {
            match e {
                ast::Expr::Function(f) => Self::call(&f.name),
                _ => Continue(()),
            }
        }
    }
    let (ast::TableFactor::Table { alias, .. } | ast::TableFactor::Function { alias, .. } | ast::TableFactor::Derived { alias, .. } | ast::TableFactor::UNNEST { alias, .. }) = source else { return None };
    let named = crate::text::ident(&alias.as_ref()?.name);
    crate::walk::visit(source, &mut Reads).is_continue().then_some(named)
}

/// The width of the rows of a query that is `VALUES` whose values read nothing but themselves, and how many they are: no subquery, and
/// no function but the statement's time (`now()`, `current_date`, …), where a function may be a routine that reads a table.
/// An upsert's rows are worked out once, before their keys' locks (`txn::upsert_point`), so a value that read a table
/// would read it before the lock, where the planned MERGE reads it after: such rows stay with the planned MERGE.
/// None for any other query, and for more rows than are looked up at once. `write::parse` asks it once, of the statement it parsed
/// (`change::Upsert::rows`).
pub(crate) fn constant_rows(q: &ast::Query) -> Option<(usize, usize)> {
    const TIME: [&str; 6] = ["now", "current_timestamp", "current_date", "current_time", "localtimestamp", "localtime"];
    let v = values_of(q).filter(|v| v.rows.len() <= crate::serve::BATCH)?;
    let width = v.rows.first()?.len();
    let reads = crate::walk::visit_expressions(v, |e| match e {
        ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. } => std::ops::ControlFlow::Break(()),
        ast::Expr::Function(f) if !TIME.iter().any(|t| f.name.to_string().eq_ignore_ascii_case(t)) => std::ops::ControlFlow::Break(()),
        _ => std::ops::ControlFlow::Continue(()),
    });
    (reads.is_continue() && v.rows.iter().all(|r| r.len() == width)).then_some((width, v.rows.len()))
}

/// The width of a parsed query's rows, when the query fixes it: a plain `VALUES` whose rows share one width, or a query
/// whose body is a SELECT (the leftmost of a set operation) with no `*`, `t.*` or `COLUMNS(…)` among its items. None for
/// any other query, which takes the table's columns as they come.
pub(crate) fn query_width(q: &ast::Query) -> Option<usize> {
    match q.body.as_ref() {
        ast::SetExpr::Values(_) if !only_body(q) => None, // (`VALUES … ORDER BY` isn't plain: `values_of` says so too)
        body => body_width(body),
    }
}

/// The width of a query's rows, from its text: the text is parsed, then `query_width` asks the parse (see there for the rule).
pub(crate) fn rows_width(query: &str) -> Option<usize> {
    let q = self::query(query).ok()?;
    query_width(&q)
}

fn body_width(body: &ast::SetExpr) -> Option<usize> {
    match body {
        ast::SetExpr::Values(v) => {
            let first = v.rows.first()?.len();
            v.rows.iter().all(|r| r.len() == first).then_some(first)
        }
        ast::SetExpr::Select(s) if s.flavor == ast::SelectFlavor::FromFirstNoSelect => None, // (DuckDB's `FROM t`, which is its `*`)
        ast::SetExpr::Select(s) => (!s.projection.iter().any(is_wildcard)).then_some(s.projection.len()),
        ast::SetExpr::Query(q) => body_width(&q.body),
        ast::SetExpr::SetOperation { set_quantifier: ast::SetQuantifier::ByName | ast::SetQuantifier::AllByName | ast::SetQuantifier::DistinctByName, .. } => None, // (every name of its sides)
        ast::SetExpr::SetOperation { left, .. } => body_width(left),
        _ => None,
    }
}

/// `*`, `t.*`, DuckDB's `COLUMNS(…)` and `unnest(…)` (a struct's fields, several columns): the items a query's width
/// isn't known from until it is planned.
pub(crate) fn is_wildcard(item: &ast::SelectItem) -> bool {
    let expr = match item {
        ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => return true,
        ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => e,
        _ => return false,
    };
    matches!(expr, ast::Expr::Function(f) if ["columns", "unnest"].iter().any(|n| f.name.to_string().eq_ignore_ascii_case(n)))
}

/// The columns an INSERT's whole rows are built for (`rows_for`): the table's, its delete marker only when the column list
/// names it (`by_position`).
pub(crate) fn row_columns(columns: impl IntoIterator<Item = String>, names: &[String]) -> Vec<String> {
    columns.into_iter().filter(|c| c != "_deleted" || names.contains(c)).collect()
}

/// Does every row of this `VALUES` say DEFAULT at position `i`?
pub(crate) fn defaulted(q: &ast::Query, i: usize) -> bool {
    matches!(q.body.as_ref(), ast::SetExpr::Values(v) if v.rows.iter().all(|r| r.get(i).is_some_and(is_default)))
}

/// Is this `VALUES` item the word DEFAULT (the column's default, or NULL)?
fn is_default(e: &ast::Expr) -> bool { matches!(e, ast::Expr::Identifier(i) if i.quote_style.is_none() && is_word(&i.value)) }

/// Does this `VALUES` item say DEFAULT within it, as a mark around it does (`spark_stored(DEFAULT, zone)`: a Spark session's
/// write marks each of a column's values, its DEFAULTs too, 12-06 audit M3)? The word stands for the column's default
/// wherever it is in the item (`rows_for`).
pub(crate) fn holds_default(e: &ast::Expr) -> bool { crate::walk::visit_expressions(e, |x| if is_default(x) { std::ops::ControlFlow::Break(()) } else { std::ops::ControlFlow::Continue(()) }).is_break() }

/// `item` with each DEFAULT within it the column's default, `default` (its SQL), as a tree.
pub(crate) fn with_default_tree(item: &ast::Expr, default: &str) -> Result<ast::Expr> {
    let default = crate::parsed::expression(default)?;
    let mut item = item.clone();
    let _ = crate::walk::visit_expressions_mut(&mut item, |x| {
        if is_default(x) {
            *x = default.clone();
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    Ok(item)
}

/// One value of an INSERT's whole row of `VALUES` (`whole_for`): the row's own item, a column's default (its SQL, or
/// NULL), or an item with each DEFAULT within it the default (`with_default_tree`).
pub(crate) enum Cell<'q> {
    Given(&'q ast::Expr),
    Default(String),
    Filled(ast::Expr),
}

/// An INSERT's rows of all its table's columns (`rows_for`): a `VALUES`, kept as its values (`Values`, the columns they fill), or
/// any other query's text (`Sql`).
pub(crate) enum Whole<'q> {
    Values(Vec<String>, Vec<Vec<Cell<'q>>>),
    Sql(String),
}

impl Whole<'_> {
    /// How many values the rows of a `VALUES` hold; none for a query's text.
    pub(crate) fn cells(&self) -> usize {
        match self {
            Whole::Values(columns, rows) => columns.len() * rows.len(),
            Whole::Sql(_) => 0,
        }
    }

    /// The rows' text, as `rows_for` gives it (`VALUES (…), (…)`, wrapped when the columns name the delete marker).
    pub(crate) fn sql(&self) -> String {
        match self {
            Whole::Values(columns, rows) => {
                let q = |c: &str| format!("\"{}\"", c.replace('"', "\"\""));
                // (each value printed as the front reads it back, `text::print`: sqlparser's own print keeps a `''` or a `\'` in
                // a string as it is, so `'a''''b'` would store `a'b`, and a value holding `\'` would end its string and go on as
                // SQL, a bound parameter's too: 12-15 audit H2)
                let cell = |c: &Cell| match c {
                    Cell::Given(e) => crate::text::print(*e),
                    Cell::Default(s) => s.clone(),
                    Cell::Filled(e) => crate::text::print(e),
                };
                let rows = rows.iter().map(|r| format!("({})", r.iter().map(cell).collect::<Vec<_>>().join(", ")));
                let values = format!("VALUES {}", rows.collect::<Vec<_>>().join(", "));
                // (a list that names the delete marker names every column: `fit_with` takes the marker by name, where a plain
                // VALUES would fill the table's columns by position, the marker among them)
                match columns.iter().any(|c| c == "_deleted") {
                    true => format!("SELECT * FROM ({values}) AS __pondra_v({})", columns.iter().map(|c| q(c)).collect::<Vec<_>>().join(", ")),
                    false => values,
                }
            }
            Whole::Sql(s) => s.clone(),
        }
    }

    /// `values` in place of the rows' own of a `VALUES`, each by its row and its place among `names`, the columns the statement
    /// gives (a call's number worked out: `seq::answered`).
    #[cfg(feature = "lake")]
    pub(crate) fn fill(&mut self, names: &[String], values: Vec<(usize, usize, ast::Expr)>) {
        let Whole::Values(columns, rows) = self else { return };
        for (row, i, value) in values {
            if let Some(at) = columns.iter().position(|c| *c == names[i]) {
                rows[row][at] = Cell::Filled(value);
            }
        }
    }

    /// The rows' values as trees, for the literal reader (`literals::literal_rows_of`): None for `Sql`, and for a `VALUES` that
    /// names the delete marker (its SELECT wrap is no plain VALUES). A DEFAULT's text is parsed once for each text; a text
    /// that doesn't parse is None.
    pub(crate) fn trees(&self) -> Option<Vec<Vec<ast::Expr>>> {
        let Whole::Values(columns, rows) = self else { return None };
        if columns.iter().any(|c| c == "_deleted") {
            return None;
        }
        let mut parsed: std::collections::HashMap<&str, Option<ast::Expr>> = std::collections::HashMap::new();
        rows.iter()
            .map(|r| {
                r.iter()
                    .map(|c| match c {
                        Cell::Given(e) => Some((*e).clone()),
                        Cell::Filled(e) => Some(e.clone()),
                        Cell::Default(s) => parsed.entry(s.as_str()).or_insert_with(|| default_tree(s)).clone(),
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .collect()
    }
}

/// A column's default text as an expression: NULL without a parse, else its SQL parsed (None when it doesn't parse).
fn default_tree(default: &str) -> Option<ast::Expr> {
    if default == "NULL" {
        return Some(ast::Expr::Value(ast::Value::Null.into()));
    }
    crate::parsed::expression(default).ok()
}

/// `INSERT INTO t VALUES (…, DEFAULT, …)`: the query says DEFAULT somewhere, an item or within one.
pub(crate) fn says_default(q: &ast::Query) -> bool { matches!(q.body.as_ref(), ast::SetExpr::Values(v) if v.rows.iter().any(|r| r.iter().any(holds_default))) }

/// `INSERT INTO table (names) query` as a query of all its `columns`, in order (`whole_rows`; a
/// temporary table's too, `temp.rs`).
pub fn rows_for(table: &str, columns: &[String], names: &[String], query: &str, default: &dyn Fn(&str) -> Option<String>, scope: &crate::rights::Scope) -> Result<String> {
    rows_for_parsed(table, columns, names, query, None, default, scope)
}

/// `rows_for` with `query`'s parse when the caller holds it (`parsed`: an upsert's rows, `change::Upsert::parsed`), so it is
/// not parsed again; None: parsed here, once its names are checked.
pub(crate) fn rows_for_parsed(table: &str, columns: &[String], names: &[String], query: &str, parsed: Option<&ast::Query>, default: &dyn Fn(&str) -> Option<String>, scope: &crate::rights::Scope) -> Result<String> {
    named(table, columns, names, scope)?;
    let own;
    let parsed = match parsed {
        Some(p) => p,
        None => {
            own = self::query(query)?; // (what's wrong with it, said)
            &*own
        }
    };
    Ok(whole_unchecked(table, columns, names, query, parsed, default)?.sql())
}

/// The names of an INSERT's column list, or a COPY's, as the table has them: 42703 for a column it hasn't, 42701 for one named twice.
pub(crate) fn named(table: &str, columns: &[String], names: &[String], scope: &crate::rights::Scope) -> Result<()> {
    if let Some(n) = names.iter().find(|n| !columns.contains(n)) {
        return Err(no_column("column", n, table, columns, scope));
    }
    if let Some((_, n)) = names.iter().enumerate().find(|(i, n)| names[..*i].contains(n)) {
        return Err(crate::codes::coded("42701", format!("column \"{n}\" specified more than once")));
    }
    Ok(())
}

/// The refusal of a write that gives `name`, a `what` (a column, or a STRUCT's field) that `table` hasn't: 42703.
pub(crate) fn no_column(what: &str, name: &str, table: &str, columns: &[String], scope: &crate::rights::Scope) -> anyhow::Error {
    // (its columns, unless the scope is a user's with grants: they may be ones it may not read, which no answer names)
    let listed = if scope.whole() { format!(" (its columns: {})", columns.join(", ")) } else { String::new() };
    crate::codes::coded("42703", format!("{what} \"{name}\" of relation \"{table}\" does not exist{listed}"))
}

/// `rows_for_parsed`'s rows as a `Whole`, from the query's parse (`parsed`), its names checked first (`named`).
pub(crate) fn whole_for<'q>(table: &str, columns: &[String], names: &[String], query: &str, parsed: &'q ast::Query, default: &dyn Fn(&str) -> Option<String>, scope: &crate::rights::Scope) -> Result<Whole<'q>> {
    named(table, columns, names, scope)?;
    whole_unchecked(table, columns, names, query, parsed, default)
}

/// `whole_for` once its names are checked: a `VALUES`' rows, each value by its column (`default` is asked for each column a
/// row leaves out or gives DEFAULT, in the rows' order), else the query's rows aliased to the columns.
fn whole_unchecked<'q>(table: &str, columns: &[String], names: &[String], query: &str, parsed: &'q ast::Query, default: &dyn Fn(&str) -> Option<String>) -> Result<Whole<'q>> {
    let at = |c: &String| names.iter().position(|n| n == c);
    if let Some(v) = values_of(parsed) {
        let mut rows = vec![];
        for r in &v.rows {
            if r.len() != names.len() {
                return Err(width_refused(table, names.len(), r.len()));
            }
            let cell = |c: &String| -> Result<Cell<'q>> {
                match at(c) {
                    Some(i) if is_default(&r[i]) => Ok(Cell::Default(default(c).unwrap_or_else(|| "NULL".into()))),
                    Some(i) if holds_default(&r[i]) => Ok(Cell::Filled(with_default_tree(&r[i], &default(c).unwrap_or_else(|| "NULL".into()))?)),
                    Some(i) => Ok(Cell::Given(&r[i])),
                    None => Ok(Cell::Default(default(c).unwrap_or_else(|| "NULL".into()))),
                }
            };
            rows.push(columns.iter().map(cell).collect::<Result<Vec<_>>>()?);
        }
        return Ok(Whole::Values(columns.to_vec(), rows));
    }
    // A query of another width is refused as Postgres words it, not as the alias list below says it (DataFusion's error).
    if let Some(w) = query_width(parsed).filter(|&w| w != names.len()) {
        return Err(width_refused(table, names.len(), w));
    }
    let q = |c: &str| format!("\"{}\"", c.replace('"', "\"\""));
    let list = columns.iter().map(|c| match at(c) {
        Some(i) => format!("{GIVEN}.c{i} AS {}", q(c)),
        None => format!("{} AS {}", default(c).unwrap_or_else(|| "NULL".into()), q(c)),
    });
    let aliases = (0..names.len()).map(|i| format!("c{i}")).collect::<Vec<_>>().join(", ");
    Ok(Whole::Sql(format!("SELECT {} FROM ({query}) AS {GIVEN}({aliases})", list.collect::<Vec<_>>().join(", "))))
}

/// What an INSERT's query is called where its rows are named for the columns they go to (`whole_unchecked`). Any other list of
/// names may be shorter than what it names; this one is as long (`short_lists::named`), or a value would be left out unsaid.
pub(crate) const GIVEN: &str = "__pondra_q";

/// The 42601 for rows `given` wide written into `names` columns, in Postgres's words.
pub(crate) fn width_refused(table: &str, names: usize, given: usize) -> anyhow::Error {
    crate::codes::coded("42601", format!("{} (INSERT INTO {table} names {names} columns, and the query gives {given})", width_words(names, given)))
}

/// The same where the query is planned, which says how wide a `*` is but not the table's name.
pub(crate) fn planned_width_refused(names: usize, given: usize) -> datafusion::error::DataFusionError {
    crate::codes::refused("42601", format!("{} (the INSERT names {names} columns, and its query gives {given})", width_words(names, given)))
}

fn width_words(names: usize, given: usize) -> &'static str {
    if given > names { "INSERT has more expressions than target columns" } else { "INSERT has more target columns than expressions" }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::fit::implicit;

    fn parsed(s: &str) -> Box<ast::Query> {
        use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
        Parser::new(&GenericDialect {}).try_with_sql(s).unwrap().parse_query().unwrap()
    }

    /// What the engine's helpers of a column cost on an entry read as format 6's list (`store::tests::column_helpers_time`
    /// measures the entry's own the same way): asked again ("warm") and first after the read ("first", the read's own cost
    /// taken off), on the wide table and the 2,000 small ones. A measure, not a check:
    /// `cargo test --release --lib engine_column_helpers_time -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn engine_column_helpers_time() {
        use crate::store::{json, small_entries, wide_entry, TableMeta};
        let best = |rounds: u32, f: &mut dyn FnMut()| {
            (0..5)
                .map(|_| {
                    let t = std::time::Instant::now();
                    (0..rounds).for_each(|_| f());
                    t.elapsed().as_nanos() as f64 / rounds as f64 / 1000.0
                })
                .fold(f64::MAX, f64::min)
        };
        let helpers: [(&str, fn(&TableMeta) -> usize); 3] = [
            ("types::shown(), each column", |m| m.list().columns.iter().filter_map(|c| m.col(c.stored_name())).map(|c| crate::types::shown(c).len()).sum()),
            ("default_sql(), each column", |m| m.live().filter_map(|(_, n, _)| default_sql(m, n)).count()),
            ("table_sql()", |m| crate::objects::table_sql("t", m).len()),
        ];
        let (wide, small) = (json(&wide_entry().as_list()), small_entries().iter().map(|m| json(&m.clone().as_list())).collect::<Vec<_>>());
        for (what, raws, rounds) in [("wide", vec![wide], 2000), ("small", small, 20)] {
            let read = || raws.iter().map(|r| serde_json::from_slice::<TableMeta>(r).unwrap()).collect::<Vec<_>>();
            let n = raws.len() as f64;
            let decode = best(rounds, &mut || { std::hint::black_box(read()); }) / n;
            for (helper, f) in helpers {
                let first = best(rounds, &mut || { std::hint::black_box(read().iter().map(f).sum::<usize>()); }) / n - decode;
                let entries = read();
                entries.iter().for_each(|m| _ = f(m));
                let warm = best(rounds, &mut || { std::hint::black_box(entries.iter().map(f).sum::<usize>()); }) / n;
                println!("{what}, {helper}: {warm:.2} µs warm, {first:.2} µs first, an entry, best of 5");
            }
        }
    }

    #[test]
    fn the_implicit_column_list_is_the_first_the_values_give() {
        assert_eq!(rows_width("VALUES (1, 2), (3, 4)"), Some(2));
        assert_eq!(rows_width("VALUES (1), (2, 3)"), None);
        assert_eq!(rows_width("SELECT 1, 2"), Some(2));
        assert_eq!(rows_width("SELECT * FROM t"), None);
        assert_eq!(rows_width("SELECT unnest(s) FROM t"), None);
        assert_eq!(rows_width("SELECT 1 UNION SELECT 2"), Some(1));
        assert_eq!(rows_width("VALUES (1) ORDER BY 1"), None);
        // (nor are the rows a LIMIT, an OFFSET, a pipe or a WITH takes some of, or makes: an INSERT that names its columns stored them all)
        for rest in ["VALUES (1), (2) LIMIT 1", "VALUES (1), (2) OFFSET 1", "VALUES (1), (2) FETCH FIRST 1 ROW ONLY", "VALUES (1), (2) |> LIMIT 1", "WITH x AS (SELECT 1) VALUES (1)"] {
            assert!(values_of(&parsed(rest)).is_none() && rows_width(rest).is_none() && !plain_values(rest), "{rest}");
        }
        assert!(one_row(&parsed("VALUES (1, 'a')")) && !one_row(&parsed("VALUES (1), (2)")) && !one_row(&parsed("SELECT 1")) && !one_row(&parsed("VALUES (1) ORDER BY 1")));
        assert!(defaulted(&parsed("VALUES (1, DEFAULT), (2, DEFAULT)"), 1) && !defaulted(&parsed("VALUES (1, DEFAULT), (2, 3)"), 1));
        assert_eq!(constant_rows(&parsed("VALUES (1, 'a', -2.5, CAST('3' AS INT), DATE '2026-10-25', now(), CURRENT_DATE, $1)")), Some((8, 1)));
        assert_eq!(constant_rows(&parsed("VALUES (1, (SELECT n FROM c WHERE id = 1) + 1)")), None);
        assert_eq!(constant_rows(&parsed("VALUES ((SELECT max(id) + 1 FROM t), 'x')")), None);
        assert_eq!(constant_rows(&parsed("VALUES (1, lookup(2))")), None);
        assert_eq!(constant_rows(&parsed("VALUES (1, EXISTS (SELECT 1))")), None);
        assert_eq!(constant_rows(&parsed("VALUES (1, 2), (2, 3), (4, 5)")), Some((2, 3)));
        assert_eq!(constant_rows(&parsed("VALUES (1, 2), (2)")), None);
        assert_eq!(constant_rows(&parsed("VALUES (1, 2), (2, (SELECT 1))")), None);
        let source = |sql: &str| match crate::parsed::once(&format!("SELECT * FROM {sql}")).unwrap().pop().unwrap() {
            ast::Statement::Query(q) => constant_source(&q.body.as_select().unwrap().from[0].relation),
            other => panic!("{other}"),
        };
        for own in ["(VALUES (1, 'a'), (2, 'b'::text)) AS v(id, s)", "unnest(ARRAY[1, 2], ARRAY['a', 'b']) AS v(id, s)", "(SELECT unnest(ARRAY[1, 2]) AS id, unnest(ARRAY['a', 'b']) AS s) AS v",
            "json_to_recordset('[]') AS v(id INT, s TEXT)", "(SELECT i, i + 1 AS n FROM generate_series(1, 9) AS g(i)) AS v"] {
            assert_eq!(source(own).as_deref(), Some("v"), "{own}");
        }
        for reads in ["s", "a.b AS v", "(SELECT * FROM s) AS v", "(VALUES (1, (SELECT max(id) FROM s))) AS v(id, n)", "f(1) AS v", "(VALUES (1, f(2))) AS v(id, n)", "read_parquet('x') AS v", "(VALUES (nextval('q'))) AS v(id)", "(VALUES (1, now())) AS v(id, at)", "unnest(ARRAY[1, 2])"] {
            assert_eq!(source(reads), None, "{reads}");
        }
        let names: Vec<String> = ["a", "b", "c"].iter().map(|n| n.to_string()).collect();
        assert_eq!(implicit(&names, Some(1)), ["a"]);
        assert_eq!(implicit(&names, Some(2)), ["a", "b"]);
        assert_eq!(implicit(&names, Some(3)), ["a", "b", "c"]);
        assert_eq!(implicit(&names, Some(5)), ["a", "b", "c"]);
        assert_eq!(implicit(&names, None), ["a", "b", "c"]);
    }

    #[test]
    #[cfg(feature = "lake")]
    fn the_word_default_is_the_column_default() {
        // (one test of the word: a SET, a VALUES item, an upsert and a MERGE all take it from `value`)
        let meta = TableMeta::made(crate::store::Made { columns: vec![("n".into(), "Int32".into()), ("t".into(), "Utf8".into())], defaults: [("n".to_string(), "3".to_string())].into(), ..Default::default() });
        for w in ["DEFAULT", "default", " DEFAULT "] {
            assert!(is_word(w), "{w}");
            assert_eq!(value(&meta, "n", w), "(3)", "{w}");
            assert_eq!(value(&meta, "t", w), "NULL", "{w}");
        }
        assert!(!is_word("\"default\""));
        assert_eq!(value(&meta, "n", "\"default\""), "\"default\"");
        assert_eq!(value(&meta, "n", "n + 1"), "n + 1");
    }

    /// A column the table hasn't, or one named twice, is refused as Postgres refuses it (42703, 42701), on every form.
    #[test]
    fn a_column_named_wrong_or_twice_is_refused_with_postgres_codes() {
        let columns: Vec<String> = ["a", "b"].iter().map(|n| n.to_string()).collect();
        let none = |_: &str| None;
        let unknown = rows_for("t", &columns, &["nope".to_string()], "VALUES (1)", &none, &crate::rights::Scope::everything()).unwrap_err();
        assert_eq!((crate::codes::of(&unknown), unknown.to_string().starts_with("column \"nope\" of relation \"t\" does not exist")), ("42703", true));
        let twice = rows_for("t", &columns, &["a".to_string(), "a".to_string()], "VALUES (1, 2)", &none, &crate::rights::Scope::everything()).unwrap_err();
        assert_eq!(crate::codes::of(&twice), "42701");
    }

    /// DEFAULT within a VALUES item, as a Spark session's mark holds it (`spark_stored(DEFAULT, zone)`, 12-06 audit M3), is
    /// the column's default there too, or NULL; the query says DEFAULT, so a write builds its rows (`says_default`).
    #[test]
    fn a_default_within_an_item_is_the_column_s_default() {
        let columns: Vec<String> = ["a", "b"].iter().map(|n| n.to_string()).collect();
        let default = |c: &str| (c == "a").then(|| "(7)".to_string());
        let rows = |q: &str| rows_for("t", &columns, &columns, q, &default, &crate::rights::Scope::everything()).unwrap();
        assert_eq!(rows("VALUES (f(1, 'z'), f('x', 'z')), (f(DEFAULT, 'z'), f(DEFAULT, 'z'))"), "VALUES (f(1, 'z'), f('x', 'z')), (f((7), 'z'), f(NULL, 'z'))");
        assert_eq!(rows("VALUES (DEFAULT, \"default\")"), "VALUES ((7), \"default\")", "(the word alone as before; a quoted name isn't the word)");
        assert!(says_default(&parsed("VALUES (f(DEFAULT, 'z'))")) && !says_default(&parsed("VALUES (f(\"default\", 'z'))")));
    }
}
