//! A table's layout as clauses (the SQL review's decision 1A, after BigQuery's, Snowflake's,
//! Databricks' and ClickHouse's words):
//!
//! ```sql
//! CREATE TABLE sessions (user_id BIGINT PRIMARY KEY, seen TIMESTAMP, page VARCHAR)
//! PARTITION BY day(seen) CLUSTER BY (page) SEQUENCE BY seen TTL seen + INTERVAL '1 hour'
//! WITH (publish = (delta, iceberg));
//! CREATE TABLE totals (region VARCHAR PRIMARY KEY, amount DOUBLE MERGE sum, n BIGINT MERGE count);
//! ALTER TABLE sessions TTL seen + INTERVAL '2 hours';
//! ```
//!
//! Where SQL comes in (`write::parse`), the clauses, in any order and beside a `WITH (…)`, become
//! that list's options (`partition_by`, `cluster_by`, `order_by`, `ttl`, `merge`), so everything
//! after the parser knows one form, and the options as strings keep working.

use crate::write::{cluster_names, partition_text};
use crate::text::ident;
use crate::words::{Words, W};
use anyhow::{bail, ensure, Result};
use crate::text::Solid;
use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser, tokenizer::Token};
use std::borrow::Cow;
use std::sync::LazyLock;

static CREATE: crate::text::Look = crate::text::Look::new(&["create"], || regex::Regex::new(r"(?is)^\s*CREATE\s+(OR\s+REPLACE\s+)?((GLOBAL|LOCAL)\s+)?((TEMP|TEMPORARY|UNLOGGED|TRANSIENT)\s+)?TABLE\b").expect("a regex"));
static WORDS: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?i)\b(PARTITION|PARTITIONED|CLUSTER|SEQUENCE|TTL|MERGE|USING)\b").expect("a regex"));
static ALTER: crate::text::Look = crate::text::Look::new(&["alter"], || {
    regex::Regex::new(r#"(?is)^\s*ALTER\s+TABLE\s+(IF\s+EXISTS\s+)?([\w."-]+)\s+(?:(MODIFY|SET)\s+)?(TTL|SEQUENCE\s+BY|USING)\s+(.+?)\s*;?\s*$"#).expect("a regex")
});

/// Whether `sql` is a CREATE TABLE that may have layout clauses, which the parser reads only once `clauses` has made them options.
pub(crate) fn worded(sql: &str) -> bool { CREATE.is_match(sql) && WORDS.is_match(sql) }

/// The statement with its layout clauses as `WITH (…)` options; as it was when it has none.
pub fn clauses(sql: &str) -> Result<Cow<'_, str>> {
    // (I12a: `ALTER TABLE … SET USING format` and `SET ACCESS METHOD format` run as `SET (table_format = 'format')`, `write::set_using`)
    match set_using(sql) {
        Err(e) => return Err(crate::codes::coded("42601", format!("{e:#}"))),
        Ok(Some(SetUsing { table, if_exists, format, location })) => {
            if !matches!(location, Location::Here) {
                return Err(crate::codes::coded("0A000", crate::kept::MOVING));
            }
            return Ok(Cow::Owned(format!("ALTER TABLE {}{table} SET (table_format = {})", if if_exists { "IF EXISTS " } else { "" }, quoted(&format))));
        }
        Ok(None) => {}
    }
    if let Some(c) = ALTER.captures(sql) {
        let (option, value) = match c[4].to_uppercase().as_str() {
            "TTL" => ("ttl", ttl(&expr(&c[5])?)?),
            "USING" => return Ok(Cow::Borrowed(sql)),
            _ => ("order_by", column(&expr(&c[5])?, "SEQUENCE BY")?),
        };
        return Ok(Cow::Owned(format!("ALTER TABLE {}{} SET ({option} = {})", c.get(1).map_or("", |m| m.as_str()), &c[2], quoted(&value))));
    }
    if !worded(sql) {
        return Ok(Cow::Borrowed(sql));
    }
    let Some(tokens) = crate::text::tokens(sql) else { return Ok(Cow::Borrowed(sql)) };
    let solid = tokens.solid();
    let text = Text { sql };
    let word = |k: usize| match solid.get(k).map(|t| &t.token) {
        Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_uppercase()),
        _ => None,
    };
    let is = |k: usize, w: &str| word(k).as_deref() == Some(w);
    // The table's name: after TABLE and IF NOT EXISTS, parts joined by dots.
    let Some(mut at) = (0..solid.len()).find(|&k| is(k, "TABLE")).map(|k| k + 1) else { return Ok(Cow::Borrowed(sql)) };
    if is(at, "IF") && is(at + 1, "NOT") && is(at + 2, "EXISTS") {
        at += 3;
    }
    while matches!(solid.get(at + 1).map(|t| &t.token), Some(Token::Period)) {
        at += 2;
    }
    // Its columns, if listed: `MERGE f` after a column's type is that column's merge function.
    let mut cut: Vec<(usize, usize)> = vec![]; // (byte ranges taken out)
    let mut merge: Vec<String> = vec![];
    let mut head = at; // (the last token before the clauses)
    if matches!(solid.get(at + 1).map(|t| &t.token), Some(Token::LParen)) {
        let close = closing(&solid, at + 1).ok_or_else(|| anyhow::anyhow!("CREATE TABLE: a column list without its )"))?;
        let (mut depth, mut start) = (0, at + 2);
        for k in at + 1..close {
            match solid[k].token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                Token::Comma if depth == 1 => start = k + 1,
                _ => {}
            }
            if depth == 1 && k > start && is(k, "MERGE") && matches!(solid.get(k + 1).map(|t| &t.token), Some(Token::Word(_))) {
                let Some(Token::Word(c)) = solid.get(start).map(|t| &t.token) else { continue };
                let Some(Token::Word(f)) = solid.get(k + 1).map(|t| &t.token) else { continue };
                let c = if c.quote_style.is_some() { c.value.clone() } else { c.value.to_ascii_lowercase() };
                merge.push(format!("{}:{}", crate::text::listed(&c), f.value.to_lowercase()));
                cut.push((solid[k - 1].end, solid[k + 1].end)); // (` MERGE sum`)
            }
        }
        head = close;
    }
    // After them, up to the query (`AS …`) or the end: each clause runs to the next one.
    const STARTS: [(&str, Option<&str>); 8] = [("PARTITION", Some("BY")), ("PARTITIONED", Some("BY")), ("CLUSTER", Some("BY")), ("SEQUENCE", Some("BY")), ("TTL", None), ("USING", None), ("FROM", None), ("WITH", None)];
    let starts = |k: usize| STARTS.iter().find(|(a, b)| is(k, a) && b.is_none_or(|b| is(k + 1, b)) && (*a != "WITH" || matches!(solid.get(k + 1).map(|t| &t.token), Some(Token::LParen)))).map(|(a, _)| *a);
    let (mut depth, mut found): (i32, Vec<(&str, usize)>) = (0, vec![]);
    let mut end = solid.len();
    for k in head + 1..solid.len() {
        match solid[k].token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::SemiColon if depth == 0 => {
                end = k;
                break;
            }
            _ => {}
        }
        if depth != 0 || matches!(solid[k].token, Token::LParen) {
            continue;
        }
        if is(k, "AS") {
            end = k;
            break;
        }
        if let Some(s) = starts(k) {
            found.push((s, k));
        }
    }
    let mut options: Vec<(String, String)> = vec![]; // (name, as written after `=`)
    let mut kept_with: Vec<String> = vec![];
    let mut add = |name: &str, value: String| -> Result<()> {
        ensure!(!options.iter().any(|(n, _)| n == name), "CREATE TABLE: {name} is given twice");
        options.push((name.into(), quoted(&value)));
        Ok(())
    };
    for (i, (clause, k)) in found.iter().enumerate() {
        let stop = found.get(i + 1).map_or(end, |(_, n)| *n);
        let body = |skip: usize| if k + skip < stop { text.between(solid[k + skip], solid[stop - 1]) } else { "" };
        match *clause {
            "PARTITION" | "PARTITIONED" => {
                // (fields: `day(ts)`, `(day(ts), bucket(16, id))`; each file holds one value of each)
                let fields = body(2).trim();
                let fields = fields.strip_prefix('(').and_then(|f| f.strip_suffix(')')).filter(|f| exprs(f).is_ok()).unwrap_or(fields);
                add("partition_by", exprs(fields)?.iter().map(partition_text).collect::<Vec<_>>().join(", "))?;
            }
            "CLUSTER" => add("cluster_by", crate::text::list_of(&exprs(body(2))?.iter().flat_map(cluster_names).collect::<Vec<_>>()))?,
            "SEQUENCE" => add("order_by", column(&expr(body(2))?, "SEQUENCE BY")?)?,
            "TTL" => add("ttl", ttl(&expr(body(1))?)?)?,
            "USING" => add("table_format", format_word(body(1), "CREATE TABLE … USING")?)?, // (the format the table is kept in, I9c: `USING iceberg`, Spark's words; kept.rs refused the formats not made here)
            // (C2: the metadata file another engine wrote in the lake that the table is made on, `USING iceberg FROM '…'`: one quoted path)
            "FROM" => match solid.get(k + 1).map(|t| &t.token) {
                Some(Token::SingleQuotedString(path)) if k + 2 == stop => add("metadata_file", path.clone())?,
                _ => anyhow::bail!("CREATE TABLE … USING iceberg FROM: the metadata file it is made on, quoted: FROM 'data/t/metadata/00001-….metadata.json'"),
            },
            _ => kept_with.extend(entries(&solid, *k + 1, &text)),
        }
        cut.push((solid[*k].start, if stop > *k { solid[stop - 1].end } else { solid[*k].start }));
    }
    if !merge.is_empty() {
        add("merge", merge.join(", "))?;
    }
    if options.is_empty() {
        return Ok(Cow::Borrowed(sql));
    }
    for w in &kept_with {
        let name = w.split('=').next().unwrap_or_default().trim().to_lowercase();
        ensure!(!options.iter().any(|(n, _)| *n == name), "CREATE TABLE: {name} is given twice, as a clause and in WITH (…)");
    }
    // Put together: the head with MERGE taken out, one WITH, then what's left (the query).
    let after = solid[head].end;
    let keep = |from: usize, to: usize| -> String {
        let mut s = String::new();
        let mut at = from;
        for &(a, b) in cut.iter().filter(|(a, _)| *a >= from && *a < to) {
            s.push_str(&sql[at..a]);
            at = b;
        }
        s.push_str(&sql[at.min(to)..to]);
        s
    };
    let with = kept_with.into_iter().chain(options.into_iter().map(|(n, v)| format!("{n} = {v}"))).collect::<Vec<_>>().join(", ");
    let rest = keep(after, sql.len());
    Ok(Cow::Owned(format!("{} WITH ({with}){}", keep(0, after), if rest.trim().is_empty() { String::new() } else { format!(" {}", rest.trim()) })))
}

/// `TTL seen + INTERVAL '1 hour'`: the `ttl` option, `seen:3600`.
fn ttl(e: &ast::Expr) -> Result<String> {
    let ast::Expr::BinaryOp { left, op: ast::BinaryOperator::Plus, right } = e else { bail!("TTL: a column plus how long its rows live, as TTL seen + INTERVAL '1 hour'") };
    let ast::Expr::Interval(i) = right.as_ref() else { bail!("TTL {e}: how long is an INTERVAL, as TTL seen + INTERVAL '1 hour'") };
    let amount = match i.value.as_ref() {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => s.clone(),
            other => other.to_string(),
        },
        other => other.to_string(),
    };
    let text = match &i.leading_field {
        Some(f) => format!("{amount} {f}"),
        None => amount,
    };
    Ok(format!("{}:{}", column(left, "TTL")?, seconds(&text)?))
}

/// '1 hour', '90 minutes', '1 day 12 hours', '2 weeks': in seconds. Months and years vary in
/// length, so they are refused.
pub(crate) fn seconds(text: &str) -> Result<u64> {
    let wrong = || crate::codes::coded("22007", format!("an interval such as '1 hour', '30 minutes' or '7 days', not {text:?}"));
    let words: Vec<String> = text.to_lowercase().split_whitespace().map(String::from).collect();
    ensure!(!words.is_empty() && words.len() % 2 == 0, wrong());
    let mut total = 0u64;
    for pair in words.chunks(2) {
        let n: u64 = pair[0].parse().map_err(|_| wrong())?;
        let unit = match pair[1].trim_end_matches('s') {
            "second" | "sec" => 1,
            "minute" | "min" => 60,
            "hour" => 3600,
            "day" => 86_400,
            "week" => 604_800,
            u => bail!(crate::codes::coded("22007", format!("an interval in seconds, minutes, hours, days or weeks, not {u:?} ({text:?})"))),
        };
        total = n.checked_mul(unit).and_then(|s| total.checked_add(s)).ok_or_else(|| crate::codes::coded("22015", format!("{text:?} is too long an interval")))?;
    }
    ensure!(total > 0, crate::codes::coded("22023", format!("an interval of at least a second, not {text:?}")));
    Ok(total)
}

/// A plain column, as SQL names it.
fn column(e: &ast::Expr, clause: &str) -> Result<String> {
    match e {
        ast::Expr::Identifier(i) => Ok(ident(i)),
        ast::Expr::Nested(e) => column(e, clause),
        _ => bail!("{clause} {e}: a column of the table"),
    }
}

fn expr(text: &str) -> Result<ast::Expr> {
    let mut all = exprs(text)?;
    ensure!(all.len() == 1, "{text:?}: one expression");
    Ok(all.remove(0))
}

/// Expressions separated by commas, and nothing after them.
pub(crate) fn exprs(text: &str) -> Result<Vec<ast::Expr>> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(text)?;
    let all = p.parse_comma_separated(Parser::parse_expr)?;
    let next = p.peek_token().token.clone();
    if next != Token::EOF {
        // (Snowflake's COMMENT and BigQuery's OPTIONS after a table's clauses: each is said where a table's comment goes)
        let hint = match &next {
            Token::Word(w) if w.value.eq_ignore_ascii_case("comment") => "; COMMENT ON TABLE t IS '…' sets a comment",
            _ => "",
        };
        return Err(crate::codes::coded("0A000", format!("{text:?}: {next} isn't taken here{hint}")));
    }
    Ok(all)
}

fn quoted(s: &str) -> String { format!("'{}'", s.replace('\'', "''")) }

/// A table's format as USING names it (`said`: I9c's CREATE TABLE … USING, I12a's ALTER TABLE … SET USING): one word, lower case.
fn format_word(f: &str, said: &str) -> Result<String> {
    let f = f.trim();
    let (first, rest) = f.split_once(char::is_whitespace).map_or((f, ""), |(a, b)| (a, b.trim()));
    ensure!(!first.is_empty() && first.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') && rest.is_empty(), "{said} {first}: {rest} isn't taken here (a table's format is one word; its files stay in the lake)");
    Ok(first.to_ascii_lowercase())
}

/// `ALTER TABLE [IF EXISTS] t SET USING format`, or `SET ACCESS METHOD format` (`set_using`): the table as SQL writes it (a quoted
/// or dotted name keeps its quoting), its format, and where its files go.
#[derive(Debug, PartialEq)]
pub(crate) struct SetUsing {
    pub table: String,
    pub if_exists: bool,
    pub format: String,
    pub location: Location,
}

/// Where `ALTER TABLE … SET USING` puts a table's files: where they are (`Here`, L1's I12), into the lake's own storage (`Default`),
/// or to a place under a connection (`At`: the text as written, `'@conn'` or `'@conn/path'`, the `@` included).
#[derive(Debug, PartialEq)]
pub(crate) enum Location {
    Here,
    Default,
    At(String),
}

/// Reads `ALTER TABLE [IF EXISTS] t SET USING format [LOCATION DEFAULT | LOCATION '@place']`, and Postgres's
/// `ALTER TABLE [IF EXISTS] t SET ACCESS METHOD method` (its `heap` is `pondra`). `Ok(None)` for a statement that is neither,
/// `Err` for one that is but can't be read (its words say what). The format is `format_word`'s; a LOCATION goes with USING only.
pub(crate) fn set_using(sql: &str) -> Result<Option<SetUsing>> {
    if !sql.trim_start().get(..5).is_some_and(|s| s.eq_ignore_ascii_case("alter")) {
        return Ok(None);
    }
    let Some(mut w) = Words::of(sql) else { return Ok(None) };
    let forms: [&[&str]; 4] = [
        &["ALTER", "TABLE", "*", "SET", "USING"],
        &["ALTER", "TABLE", "*", "SET", "ACCESS", "METHOD"],
        &["ALTER", "TABLE", "IF", "EXISTS", "*", "SET", "USING"],
        &["ALTER", "TABLE", "IF", "EXISTS", "*", "SET", "ACCESS", "METHOD"],
    ];
    if !forms.iter().any(|p| w.begins(p)) {
        return Ok(None);
    }
    w.expect_all(&["alter", "table"])?;
    let if_exists = w.is("if");
    if if_exists {
        w.expect("exists")?;
    }
    let table = table_name(&mut w)?;
    w.expect("set")?;
    let access = w.is("access");
    if access {
        w.expect("method")?;
    } else {
        w.expect("using")?;
    }
    let named = w.part()?;
    let format = if access { format_word(&named, "ALTER TABLE … SET ACCESS METHOD")? } else { format_word(&named, "ALTER TABLE … SET USING")? };
    let format = if access && format == "heap" { "pondra".to_string() } else { format };
    // (a LOCATION is USING's: `SET ACCESS METHOD` with one is a statement that can't be read)
    let location = if access || !w.is("location") {
        Location::Here
    } else if w.is("default") {
        Location::Default
    } else {
        match w.next() {
            Some(W::Str(s)) if s.len() > 1 && s.starts_with('@') => Location::At(s),
            _ => bail!("LOCATION DEFAULT, or LOCATION '@connection' (a connection's name after @, or a path under it: '@conn/sales')"),
        }
    };
    w.done()?;
    Ok(Some(SetUsing { table, if_exists, format, location }))
}

/// A table's name as SQL writes it: each part quoted as the statement quoted it, or bare as an unquoted name is, joined by dots.
fn table_name(w: &mut Words) -> Result<String> {
    let mut parts = vec![];
    loop {
        let Some(W::Word(part, quoted)) = w.next() else { bail!("expected a name {}", w.near()) };
        parts.push(if quoted { format!("\"{}\"", part.replace('"', "\"\"")) } else { crate::measure_query::ident(&part) });
        if !w.sym('.') {
            return Ok(parts.join("."));
        }
    }
}

/// A `WITH (a = 1, b = '…')` list's entries, as written.
fn entries(solid: &[Solid], open: usize, text: &Text) -> Vec<String> {
    let Some(close) = closing(solid, open) else { return vec![] };
    let (mut depth, mut first, mut out) = (0, open + 1, vec![]);
    for k in open + 1..=close {
        match solid[k].token {
            Token::LParen => depth += 1,
            Token::RParen if depth > 0 => depth -= 1,
            Token::Comma | Token::RParen if depth == 0 => {
                if k > first {
                    out.push(text.between(solid[first], solid[k - 1]).to_string());
                }
                first = k + 1;
            }
            _ => {}
        }
    }
    out
}

/// The `)` that closes the `(` at `open`.
fn closing(solid: &[Solid], open: usize) -> Option<usize> {
    let mut depth = 0;
    (open..solid.len()).find(|&k| {
        depth += match solid[k].token {
            Token::LParen => 1,
            Token::RParen => -1,
            _ => 0,
        };
        depth == 0
    })
}

/// The text tokens came from, for what was written between two of them.
struct Text<'a> {
    sql: &'a str,
}

impl<'a> Text<'a> {
    fn between(&self, a: Solid, b: Solid) -> &'a str { &self.sql[a.start..b.end.max(a.start)] }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(sql: &str) -> String { clauses(sql).expect("taken").into_owned() }

    #[test]
    fn clauses_become_options() {
        assert_eq!(
            with("CREATE TABLE s (id BIGINT PRIMARY KEY, seen TIMESTAMP, page VARCHAR) PARTITION BY day(seen) CLUSTER BY (page) SEQUENCE BY seen TTL seen + INTERVAL '1 hour' WITH (publish = (delta, iceberg))"),
            "CREATE TABLE s (id BIGINT PRIMARY KEY, seen TIMESTAMP, page VARCHAR) WITH (publish = (delta, iceberg), partition_by = 'day(seen)', cluster_by = 'page', order_by = 'seen', ttl = 'seen:3600')"
        );
        assert_eq!(
            with("CREATE TABLE t (region VARCHAR PRIMARY KEY, amount DOUBLE MERGE sum, n BIGINT MERGE count)"),
            "CREATE TABLE t (region VARCHAR PRIMARY KEY, amount DOUBLE, n BIGINT) WITH (merge = 'amount:sum, n:count')"
        );
        // (several fields, with Iceberg's bucket and truncate, as one spec)
        assert_eq!(with("CREATE TABLE t (id BIGINT, ts TIMESTAMP) PARTITION BY (days(ts), bucket(16, id))"), "CREATE TABLE t (id BIGINT, ts TIMESTAMP) WITH (partition_by = 'day(ts), bucket(16, id)')");
        assert_eq!(with("CREATE TABLE t (id BIGINT, s TEXT) PARTITIONED BY (truncate(4, s))"), "CREATE TABLE t (id BIGINT, s TEXT) WITH (partition_by = 'truncate(4, s)')");
        // (a call of `truncate` and of `DATE`, as the front hands them on)
        assert_eq!(with("CREATE TABLE t (id BIGINT, ts TIMESTAMP) PARTITION BY (trunc(10, id), ts::DATE)"), "CREATE TABLE t (id BIGINT, ts TIMESTAMP) WITH (partition_by = 'truncate(10, id), day(ts)')");
        assert_eq!(with("CREATE TABLE t CLUSTER BY a, b AS SELECT 1 AS a, 2 AS b"), "CREATE TABLE t WITH (cluster_by = 'a, b') AS SELECT 1 AS a, 2 AS b");
        assert_eq!(with("ALTER TABLE s TTL seen + INTERVAL 2 HOUR"), "ALTER TABLE s SET (ttl = 'seen:7200')");
        assert_eq!(with("ALTER TABLE s SEQUENCE BY seen;"), "ALTER TABLE s SET (order_by = 'seen')");
        // (a column named merge, and a window's PARTITION BY in the query, are not clauses)
        assert_eq!(with("CREATE TABLE t (merge INT, x INT)"), "CREATE TABLE t (merge INT, x INT)");
        assert_eq!(with("CREATE TABLE t AS SELECT row_number() OVER (PARTITION BY a) AS r FROM u"), "CREATE TABLE t AS SELECT row_number() OVER (PARTITION BY a) AS r FROM u");
    }

    #[test]
    fn refused_by_name() {
        assert!(clauses("CREATE TABLE t (a INT, ts TIMESTAMP) PARTITION BY a WITH (partition_by = 'a')").is_err());
        assert!(clauses("CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP) TTL ts").is_err());
        assert!(clauses("CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP) TTL ts + INTERVAL '1 month'").is_err());
    }

    #[test]
    fn using_is_the_table_format_option() {
        assert_eq!(with("CREATE TABLE t (a INT) USING iceberg"), "CREATE TABLE t (a INT) WITH (table_format = 'iceberg')");
        assert_eq!(with("CREATE TABLE t USING Iceberg PARTITION BY a AS SELECT 1 AS a"), "CREATE TABLE t WITH (table_format = 'iceberg', partition_by = 'a') AS SELECT 1 AS a");
        // (C2: FROM the metadata file the table is made on)
        assert_eq!(with("CREATE TABLE t USING iceberg FROM 'data/t/metadata/v1.metadata.json'"), "CREATE TABLE t WITH (table_format = 'iceberg', metadata_file = 'data/t/metadata/v1.metadata.json')");
        assert_eq!(with("CREATE TABLE IF NOT EXISTS s.t USING iceberg FROM 's3://b/l/data/t/metadata/it''s.metadata.json';"), "CREATE TABLE IF NOT EXISTS s.t WITH (table_format = 'iceberg', metadata_file = 's3://b/l/data/t/metadata/it''s.metadata.json') ;");
        assert!(clauses("CREATE TABLE t USING iceberg FROM data").is_err());
        assert!(clauses("CREATE TABLE t USING iceberg FROM 'a' 'b'").is_err());
        assert_eq!(with("CREATE TABLE t USING iceberg AS SELECT * FROM a"), "CREATE TABLE t WITH (table_format = 'iceberg') AS SELECT * FROM a");
        // (a join's USING is no table format: it comes after AS)
        assert_eq!(with("CREATE TABLE t AS SELECT * FROM a JOIN b USING (id)"), "CREATE TABLE t AS SELECT * FROM a JOIN b USING (id)");
        assert!(clauses("CREATE TABLE t (a INT) USING iceberg COMMENT 'x'").is_err());
        // (I12a: SET USING, and only with SET)
        assert_eq!(with("ALTER TABLE s.t SET USING Iceberg;"), "ALTER TABLE s.t SET (table_format = 'iceberg')");
        assert_eq!(with("ALTER TABLE IF EXISTS t SET USING delta"), "ALTER TABLE IF EXISTS t SET (table_format = 'delta')");
        assert_eq!(with("ALTER TABLE t USING iceberg"), "ALTER TABLE t USING iceberg");
        assert!(clauses("ALTER TABLE t SET USING iceberg now").is_err());
    }

    /// `ALTER TABLE [IF EXISTS] t SET USING format` and `SET ACCESS METHOD format` are read the one way (`set_using`): each form to
    /// its parts, `heap` as `pondra`, names with their quoting, and a statement that is neither not read at all.
    #[test]
    fn set_using_reads_each_form_once() {
        let plain = |table: &str, format: &str, location: Location| SetUsing { table: table.into(), if_exists: false, format: format.into(), location };
        let read = |sql: &str| set_using(sql).expect(sql);
        assert_eq!(read("ALTER TABLE t SET USING iceberg"), Some(plain("t", "iceberg", Location::Here)));
        assert_eq!(read("alter table s.t set using ICEBERG"), Some(plain("s.t", "iceberg", Location::Here)));
        assert_eq!(read("ALTER TABLE t SET USING pondra"), Some(plain("t", "pondra", Location::Here)));
        assert_eq!(read("ALTER TABLE t SET USING iceberg LOCATION DEFAULT"), Some(plain("t", "iceberg", Location::Default)));
        assert_eq!(read("ALTER TABLE t SET USING iceberg LOCATION '@lake2'"), Some(plain("t", "iceberg", Location::At("@lake2".into()))));
        assert_eq!(read("ALTER TABLE t SET USING iceberg LOCATION '@lake2/sales'"), Some(plain("t", "iceberg", Location::At("@lake2/sales".into()))));
        assert_eq!(read("ALTER TABLE IF EXISTS t SET USING iceberg"), Some(SetUsing { if_exists: true, ..plain("t", "iceberg", Location::Here) }));
        assert_eq!(read("ALTER TABLE t SET ACCESS METHOD heap"), Some(plain("t", "pondra", Location::Here)));
        assert_eq!(read("ALTER TABLE IF EXISTS t SET ACCESS METHOD iceberg"), Some(SetUsing { if_exists: true, ..plain("t", "iceberg", Location::Here) }));
        assert_eq!(read("ALTER TABLE t SET ACCESS METHOD lance"), Some(plain("t", "lance", Location::Here)));
        // (a quoted or dotted name keeps its quoting, as SQL reads it back)
        assert_eq!(read("ALTER TABLE \"My T\".\"x\" SET USING iceberg"), Some(plain("\"My T\".\"x\"", "iceberg", Location::Here)));
        assert_eq!(read("ALTER TABLE \"Sales\".t SET USING iceberg"), Some(plain("\"Sales\".t", "iceberg", Location::Here)));
        // (the statements that are not these forms are not this reader's: Ok(None), whatever their words)
        for sql in ["ALTER TABLE t SET TTL seen + INTERVAL '1 hour'", "ALTER TABLE t USING iceberg", "ALTER TABLE t ADD COLUMN c INT", "SELECT 1"] {
            assert_eq!(set_using(sql).unwrap(), None, "{sql}");
        }
        // (a form that can't be read says its words)
        let err = |sql: &str| format!("{:#}", set_using(sql).expect_err(sql));
        for sql in ["ALTER TABLE t SET USING iceberg LOCATION 'plain/path'", "ALTER TABLE t SET USING iceberg LOCATION", "ALTER TABLE t SET USING iceberg LOCATION ''"] {
            assert!(err(sql).starts_with("LOCATION DEFAULT, or LOCATION '@connection'"), "{sql}: {}", err(sql));
        }
        assert!(err("ALTER TABLE t SET ACCESS METHOD iceberg LOCATION DEFAULT").contains("unexpected words near location"));
        assert!(err("ALTER TABLE t SET USING pondra extra").contains("unexpected words near extra"));
        assert!(err("ALTER TABLE t SET USING").contains("expected a name"), "{}", err("ALTER TABLE t SET USING"));
    }

    /// The forms run as SET USING does: `SET ACCESS METHOD heap` is `pondra`, the table name and IF EXISTS keep their text, and a
    /// moving form is refused with its words (0A000, the backstop) and a form that can't be read with 42601.
    #[test]
    fn set_using_and_set_access_method_run_as_set_using_does() {
        assert_eq!(with("ALTER TABLE r SET ACCESS METHOD heap"), "ALTER TABLE r SET (table_format = 'pondra')");
        assert_eq!(with("ALTER TABLE r SET ACCESS METHOD Iceberg"), "ALTER TABLE r SET (table_format = 'iceberg')");
        assert_eq!(with("ALTER TABLE IF EXISTS s.r SET ACCESS METHOD heap"), "ALTER TABLE IF EXISTS s.r SET (table_format = 'pondra')");
        assert_eq!(with("ALTER TABLE \"My T\" SET USING Iceberg"), "ALTER TABLE \"My T\" SET (table_format = 'iceberg')");
        let moving = clauses("ALTER TABLE t SET USING iceberg LOCATION DEFAULT").expect_err("a moving form");
        assert_eq!(crate::codes::of(&moving), "0A000", "{moving:#}");
        assert!(format!("{moving:#}").starts_with("ALTER TABLE … SET USING … LOCATION …"), "{moving:#}");
        let unread = clauses("ALTER TABLE t SET USING iceberg LOCATION 'plain/path'").expect_err("a form that can't be read");
        assert_eq!(crate::codes::of(&unread), "42601", "{unread:#}");
    }
}
