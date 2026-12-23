//! SQL as text: names as SQL resolves them, a table's name inside the lake, a statement written back.
use anyhow::{bail, ensure, Result};
use datafusion::sql::sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr, Query, SelectItem, SetExpr, Statement, Value};
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// A name as SQL resolves it: its parts, unquoted ones in lower case, joined by dots.
pub fn object(n: &ast::ObjectName) -> String {
    let part = |p: &ast::ObjectNamePart| p.as_ident().map(ident).unwrap_or_else(|| p.to_string());
    n.0.iter().map(part).collect::<Vec<_>>().join(".")
}

/// A name as SQL resolves it (`S` is `s`, `"S"` is `S`), as `nextval('…')`, `ALTER` and `DROP TYPE` give it.
pub fn object_of(name: &str) -> String {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let parsed = Parser::new(&GenericDialect {}).try_with_sql(name).and_then(|mut p| p.parse_object_name(false));
    parsed.map(|n| object(&n)).unwrap_or_else(|_| name.to_lowercase())
}

/// One part of a name: as written if quoted, else in lower case.
pub fn ident(i: &ast::Ident) -> String { if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() } }

/// `sql` from its first word on: past leading whitespace and comments (`-- …`, `/* … */`).
pub fn first_word(sql: &str) -> &str {
    let mut s = sql.trim_start();
    loop {
        if let Some(rest) = s.strip_prefix("--") {
            s = rest.find('\n').map_or("", |i| &rest[i + 1..]).trim_start();
        } else if let Some(rest) = s.strip_prefix("/*") {
            s = rest.find("*/").map_or("", |i| &rest[i + 2..]).trim_start();
        } else {
            return s;
        }
    }
}

/// Where MySQL's executable comment `/*! … */` starts in `sql`, when the tokenizer reads one. sqlparser reads its words as
/// code (`supports_multiline_comment_hints`), Postgres and DuckDB as a comment, so a text with one would run otherwise
/// than it reads: `SELECT /*! 1 + */ 2` would be 3, and `SELECT 1 /*! ; DROP TABLE t */` two statements. None for one in
/// a string, a quoted name or another comment (a token that starts before it holds it), and when the tokenizer refuses
/// the text. (Every door refuses a text with one, `dialect_stmts.rs`; the audit log classes it as the parser reads it.)
pub(crate) fn hint(sql: &str) -> Option<usize> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, tokenizer::Tokenizer};
    if !sql.contains("/*!") {
        return None;
    }
    let spans = Tokenizer::new(&GenericDialect {}, sql).tokenize_with_location().ok()?;
    let mut byte = bytes_of(sql);
    let (start, end): (Vec<usize>, Vec<usize>) = spans.iter().map(|s| (byte(&s.span.start), byte(&s.span.end))).unzip();
    // (a hint's own words are given places from where it starts on, so up to the first hint the tokens are in order)
    let held = |p: usize| {
        let j = start.partition_point(|&s| s < p);
        j > 0 && end[j - 1] > p
    };
    sql.match_indices("/*!").map(|(p, _)| p).find(|&p| !held(p))
}

/// Where a tokenizer's place is in `sql`, in bytes (it counts lines and characters). It walks on from the last place asked
/// for, so a text's tokens cost one walk over it, however long its lines are; a place before that one starts again.
fn bytes_of(sql: &str) -> impl FnMut(&datafusion::sql::sqlparser::tokenizer::Location) -> usize + '_ {
    let (mut byte, mut line, mut column) = (0, 1, 1);
    move |l| {
        if (l.line, l.column) < (line, column) {
            (byte, line, column) = (0, 1, 1);
        }
        for c in sql[byte..].chars() {
            if (line, column) >= (l.line, l.column) {
                break;
            }
            byte += c.len_utf8();
            (line, column) = if c == '\n' { (line + 1, 1) } else { (line, column + 1) };
        }
        byte
    }
}

/// `s` as a string literal that prints whole: E'…' where sqlparser would print a plain one short (`whole`). What puts a
/// string back into a statement makes it here.
pub fn string(s: String) -> Value { if cut(&s) { Value::EscapedStringLiteral(s) } else { Value::SingleQuotedString(s) } }

/// Whether sqlparser prints a plain string holding this one's quotes as they are, not doubled.
fn cut(s: &str) -> bool { s.contains("''") || s.contains("\\'") }

/// `sql` with every string in it written so that it reads back as itself however often it is parsed and printed.
///
/// sqlparser prints a quote after a backslash as it is, and `''` as one quote: `'\'' OR true --'`, a string holding
/// `\' OR true --`, came out as `'\' OR true --'`, so the rest of a bound value, or of one a client quoted itself, was read as
/// SQL. Such a string is written E'…' here, which sqlparser prints whole. A quoted name, or a B'…' or R'…' string, has no such
/// form, and is refused by name. Every text comes through here before it is first printed (`routines::prepare`, `expand`,
/// `expand_stored`, `bind_as`, `literal`); one with no such quote is left as it is, after one look.
pub fn whole(sql: &str) -> Result<std::borrow::Cow<'_, str>> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, tokenizer::{Token, Tokenizer}};
    static MAY: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r#"(?is)\\''|\'{4}|\\""|\\``|[bnr]'.*''"#).expect("a regex"));
    if !MAY.is_match(sql) {
        return Ok(sql.into());
    }
    let Ok(tokens) = Tokenizer::new(&GenericDialect {}, sql).tokenize_with_location() else { return Ok(sql.into()) }; // (its reader says why)
    let (mut byte, mut out, mut done) = (bytes_of(sql), String::new(), 0);
    for t in &tokens {
        let value = match &t.token {
            Token::SingleQuotedString(v) if cut(v) => v,
            Token::NationalStringLiteral(v) if v.contains('\'') => v,
            Token::SingleQuotedByteStringLiteral(v) | Token::SingleQuotedRawStringLiteral(v) if v.contains('\'') => {
                return Err(crate::codes::coded("0A000", "a B'…' or R'…' string can't hold a quote: write it as E'…'"));
            }
            Token::Word(w) if w.quote_style.is_some_and(|q| w.value.contains(&format!("\\{q}"))) => {
                return Err(crate::codes::coded("0A000", format!("the name {}: a backslash before a quote can't be in a name", w.value)));
            }
            _ => continue,
        };
        out += &sql[done..byte(&t.span.start)];
        out += &Value::EscapedStringLiteral(value.clone()).to_string();
        done = byte(&t.span.end);
    }
    Ok(if done == 0 { sql.into() } else { (out + &sql[done..]).into() })
}

/// The first `n` words of `sql` past its leading comments, upper-cased, with a `;` at its end taken off: the words
/// `control` reads, so a word is whole (`merged` is not `MERGE`).
pub fn first_words(sql: &str, n: usize) -> Vec<String> {
    first_word(sql).trim_end_matches(';').split_whitespace().take(n).map(|w| w.to_uppercase()).collect()
}

/// Whether `words` begin with `pattern`'s words (`first_words` gives them upper-cased, as a pattern is written).
pub fn begins(words: &[String], pattern: &[&str]) -> bool {
    words.len() >= pattern.len() && words.iter().zip(pattern).all(|(word, p)| word == p)
}

/// The words a `BEGIN` may take after its first (`control`).
const BEGIN_WORDS: [&str; 14] = ["WORK", "TRANSACTION", "ISOLATION", "LEVEL", "READ", "WRITE", "ONLY", "REPEATABLE", "SERIALIZABLE", "COMMITTED", "UNCOMMITTED", "SNAPSHOT", "DEFERRABLE", "NOT"];

/// Is a ROLLBACK's first words `[WORK | TRANSACTION] TO`? (`words` holds at most three.)
fn to_point(words: &[String]) -> bool {
    let at = |i: usize| words.get(i).map(String::as_str);
    at(1) == Some("TO") || (matches!(at(1), Some("WORK" | "TRANSACTION")) && at(2) == Some("TO"))
}

/// Is a BEGIN's or COMMIT's first words SQL Server's `TRAN` (or `TRANSACTION` with a name after it)? (`words` holds at most three.)
fn tsql_tran(words: &[String]) -> bool {
    match words.get(1).map(String::as_str) {
        Some("TRAN") => true,
        Some("TRANSACTION") => words.get(2).is_some(),
        _ => false,
    }
}

/// `BEGIN`, `START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, and the savepoint words: which, if `sql` is one.
/// (`SET TRANSACTION` is `settings.rs`'s.)
pub fn control(sql: &str) -> Option<&'static str> {
    // (past leading comments: dbt sends `/* {"app": "dbt"} */ commit;`)
    let words = first_words(sql, 3);
    let rest_ok = |from: usize| words.get(from..).unwrap_or(&[]).iter().all(|w| BEGIN_WORDS.contains(&w.as_str()) || w.starts_with("ISOLATION"));
    match words.first().map(String::as_str) {
        // (SQL Server's `BEGIN TRAN [name]` and `BEGIN TRANSACTION name`: a transaction, its name labelling nothing here)
        Some("BEGIN") if rest_ok(1) || tsql_tran(&words) => Some("BEGIN"),
        Some("START") if words.get(1).map(String::as_str) == Some("TRANSACTION") => Some("BEGIN"),
        // (SQL Server's `COMMIT TRAN [name]`: a COMMIT)
        Some("COMMIT") if rest_ok(1) || tsql_tran(&words) => Some("COMMIT"),
        Some("END") if rest_ok(1) => Some("COMMIT"),
        // ROLLBACK [WORK | TRANSACTION] TO [SAVEPOINT] name: a savepoint's, not the transaction's
        Some("ROLLBACK") if to_point(&words) => Some("ROLLBACK TO"),
        // (SQL Server's `ROLLBACK TRAN` with no name is a ROLLBACK; `ROLLBACK TRAN name` is refused as it always was)
        Some("ROLLBACK") if rest_ok(1) || (words.len() == 2 && words[1] == "TRAN") => Some("ROLLBACK"),
        Some("ABORT") if rest_ok(1) => Some("ROLLBACK"),
        Some("SAVEPOINT") => Some("SAVEPOINT"),
        Some("RELEASE") => Some("RELEASE"),
        _ => None,
    }
}

#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub(crate) fn text(stmts: &[Statement]) -> String { stmts.iter().map(sql).collect::<Vec<_>>().join(";\n") }

/// A statement as SQL text again. sqlparser writes `- -3` (or `- $x`, `$x` bound to -3) as `--3`,
/// which reads back as a comment, so a minus before anything written with a minus first gets
/// parentheses.
pub fn sql(s: &Statement) -> String {
    // (sqlparser writes a macro with no parameters as `CREATE MACRO m AS …`, which it doesn't read back: its `()` kept)
    if let Statement::CreateMacro { args: None, .. } = s {
        let mut s = s.clone();
        if let Statement::CreateMacro { args, .. } = &mut s {
            *args = Some(vec![]);
        }
        return sql(&s);
    }
    let twice = |e: &Expr| matches!(e, Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr } if expr.to_string().starts_with('-'));
    let mut doubled = false;
    let _ = crate::walk::visit_expressions(s, |e| {
        doubled |= twice(e);
        ControlFlow::<()>::Continue(())
    });
    if !doubled {
        return s.to_string();
    }
    let mut s = s.clone();
    let _ = crate::walk::visit_expressions_mut(&mut s, |e| {
        if let (true, Expr::UnaryOp { expr, .. }) = (twice(e), &mut *e) {
            **expr = Expr::Nested(Box::new(std::mem::replace(&mut **expr, Expr::Value(ast::Value::Null.into()))));
        }
        ControlFlow::<()>::Continue(())
    });
    s.to_string()
}

pub const PUBLIC: &str = "public";

/// A table's schema, and its name within it.
pub fn split(name: &str) -> (&str, &str) { name.split_once('.').unwrap_or((PUBLIC, name)) }

/// The name a table of `schema` has inside the lake.
pub fn join(schema: &str, table: &str) -> String {
    if schema == PUBLIC { table.to_string() } else { format!("{schema}.{table}") }
}

/// Might `sql` name table `t`? A word match on its last part (a session registers the tables that
/// might be read: one too many costs nothing).
pub fn mentions(sql: &str, t: &str) -> bool {
    let last = split(t).1.to_lowercase();
    sql.to_lowercase().split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '-')).any(|w| w == last)
}

/// The statement's first word, lowercased (`create` for `CREATE TABLE …`, past comments): what a
/// statement's own regexes are looked at for, so a query compiles none of them.
pub fn head(sql: &str) -> String {
    first_word(sql).split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default().to_ascii_lowercase()
}

/// Does `hay` hold `needle`, whatever its case? (A byte scan: a query is not lower-cased to ask.)
pub fn contains_ci(hay: &str, needle: &str) -> bool { hay.as_bytes().windows(needle.len()).any(|w| w.eq_ignore_ascii_case(needle.as_bytes())) }

/// The word of the write a query makes (`WITH … INSERT`, `… UPDATE`, `… DELETE`, `… MERGE`), or None for one that only
/// reads. sqlparser reads each of those as a query whose body is the write, so the body is what says it.
pub fn write_of(q: &Query) -> Option<&'static str> {
    match *q.body {
        SetExpr::Insert(_) => Some("INSERT"),
        SetExpr::Update(_) => Some("UPDATE"),
        SetExpr::Delete(_) => Some("DELETE"),
        SetExpr::Merge(_) => Some("MERGE"),
        _ => None,
    }
}

/// `local` by the lake's name (the front has no `Lake`).
pub fn local_in(lake: &str, name: &str) -> Option<String> {
    match name.split('.').collect::<Vec<_>>()[..] {
        [t] => Some(t.to_string()),
        [s, t] => Some(join(s, t)),
        [l, s, t] if l == lake => Some(join(s, t)),
        _ => None,
    }
}

/// A call's arguments as written: those by position, then those by name (`day => …`, or `day := …`),
/// each name once. Every procedure and table function of Pondra's own reads its arguments through
/// this, so `=>` means one thing everywhere.
pub struct Args<'a> {
    pub given: Vec<&'a Expr>,
    pub named: Vec<(String, &'a Expr)>,
}

/// `what` names the call in errors (`run`, `read_csv`, …).
pub fn args<'a>(what: &str, args: &'a [FunctionArg]) -> Result<Args<'a>> {
    let mut out = Args { given: vec![], named: vec![] };
    for a in args {
        match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                ensure!(out.named.is_empty(), "{what}: arguments by position come before those by name");
                out.given.push(e);
            }
            FunctionArg::Named { name, arg: FunctionArgExpr::Expr(e), .. } | FunctionArg::ExprNamed { name: Expr::Identifier(name), arg: FunctionArgExpr::Expr(e), .. } => {
                let n = ident(name);
                ensure!(!out.named.iter().any(|(m, _)| *m == n), "{what}: {n} given twice");
                out.named.push((n, e));
            }
            _ => bail!("{what}: an argument is an expression, or name => expression"),
        }
    }
    Ok(out)
}

pub const ROW_ID: &str = "_row_id";
pub const VERSION: &str = "_version";
pub const CREATED: &str = "_created_at";
pub const UPDATED: &str = "_updated_at";
pub const NAMES: [&str; 4] = [ROW_ID, VERSION, CREATED, UPDATED];

/// VARIANT (JSON) values go to Python as what they hold, and come back as JSON.
pub fn is_json_type(sql_type: Option<&str>) -> bool { sql_type.is_some_and(|t| ["VARIANT", "JSON"].contains(&t.trim().to_uppercase().as_str())) }

/// A parameter that takes any value as it comes, not cast: none given, `ANY` (Postgres's
/// `anyelement`), or VARIANT / JSON (a JSON document's text, or any other value).
pub fn loose(sql_type: Option<&str>) -> bool { sql_type.is_none_or(|t| is_json_type(Some(t)) || ["ANY", "ANYELEMENT"].contains(&t.trim().to_uppercase().as_str())) }

/// `name(args…)` as SQL's tree has a call.
pub fn function(name: &str, args: Vec<ast::Expr>) -> ast::Expr {
    ast::Expr::Function(ast::Function {
        name: ast::ObjectName::from(vec![ast::Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: args.into_iter().map(|a| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(a))).collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// `s` is a uuid as Postgres writes one, the only way a uuid column holds it: 36 characters, lower
/// case, hyphens after the 8th, 12th, 16th and 20th digits.
pub fn is_uuid(s: &str) -> bool {
    s.len() == 36 && s.bytes().enumerate().all(|(i, b)| if matches!(i, 8 | 13 | 18 | 23) { b == b'-' } else { b.is_ascii_digit() || (b'a'..=b'f').contains(&b) })
}

/// The hex digits of `bytes`, two a byte, in lower case.
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(char::from(DIGITS[usize::from(b >> 4)]));
        out.push(char::from(DIGITS[usize::from(b & 15)]));
    }
    out
}

/// The functions that make JSON: the Postgres port traces their arguments (`pg_trace`), so a JSON or
/// whole-row argument is written as JSON.
pub const JSON_MAKERS: &[&str] = &["to_json", "to_jsonb", "row_to_json", "json_build_object", "jsonb_build_object", "json_build_array",
    "jsonb_build_array", "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg"];

/// Whether `sql` calls a JSON maker (`JSON_MAKERS`), as a name followed by `(`. Only a statement with one has its arguments traced.
pub fn makes_json(sql: &str) -> bool {
    static CALL: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(&format!(r"(?i)\b(?:{})\s*\(", JSON_MAKERS.join("|"))).expect("a regex"));
    CALL.is_match(sql)
}

/// Could `sql` name a type of one's own, in a cast or one of the enum functions? (Only then is
/// it parsed for one: the built-in types' names are left alone.) A cast to uuid, json or jsonb,
/// an array type, a set function (which may read a column: `lateral::functions`), a JSON maker's
/// call, a `||` that may meet a jsonb document, and a string compared with a column that reads it as jsonb (a document, or JSON
/// written otherwise than jsonb writes it) are parsed too.
pub fn names_a_type(sql: &str) -> bool {
    if sql.contains("[]") {
        return true; // (an array type: a string cast to one reads as a Postgres array literal, `pg_text::array_literals`)
    }
    // (a set function: one in a FROM that reads a column is LATERAL's, `lateral::functions`; JSON's give a document's
    // rows, `pg_json_sets::sets`)
    static SET_FUNCTION: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)\b(?:generate_series|range|unnest|jsonb?_(?:array_elements(?:_text)?|each(?:_text)?|object_keys|to_record(?:set)?))\s*\(").expect("a regex")
    });
    if SET_FUNCTION.is_match(sql) || makes_json(sql) {
        return true;
    }
    // (`||` merges two jsonb documents: a statement with one is read when it may name a table or JSON, since a
    // `SELECT 'n' || 5` has no document in it and is text's)
    static TABLE_OR_JSON: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?i)\b(?:from|update|into)\b|json").expect("a regex"));
    if sql.contains("||") && TABLE_OR_JSON.is_match(sql) {
        return true;
    }
    // (a string compared with a column, `doc = '…'`, `'…' <> doc`, `doc IN ('…', …)`, `CASE doc WHEN '…'`, `doc IS DISTINCT FROM '…'`:
    // a jsonb column reads it as jsonb's text (`pg_trace::rewrite`) when it is a document, or JSON jsonb writes otherwise than
    // as written: `doc = '1e2'` finds 100, `doc = ' 100 '` too. A canonical scalar (`'100'`, `'"x"'`, `'true'`) compares as it is
    // written, and a string that isn't JSON (`'x'`, `'alice'`) is not read at all, so a statement with only those is not parsed
    // for it. A document written into a column isn't read: `VALUES (1, '{…}')` stays unparsed)
    static COMPARED: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)(?:=|<>|!=|\bdistinct\s+from|\bwhen)\s*'((?:[^']|'')*)'|'((?:[^']|'')*)'\s*(?:=|<>|!=)|\bin\s*\(((?:\s*'(?:[^']|'')*'\s*,?)*)\s*\)").expect("a regex")
    });
    static STRING: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"'((?:[^']|'')*)'").expect("a regex"));
    let read_as_jsonb = |written: &str| {
        let v = if written.contains("''") { std::borrow::Cow::Owned(written.replace("''", "'")) } else { std::borrow::Cow::Borrowed(written) };
        v.trim_start().starts_with(['{', '[']) || crate::pg_json_make::jsonb_text_if(&v).is_some_and(|text| text != v.as_ref())
    };
    let compared = COMPARED.captures_iter(sql).any(|c| match c.get(3) {
        Some(list) => STRING.captures_iter(list.as_str()).any(|s| read_as_jsonb(&s[1])),
        None => c.get(1).or(c.get(2)).is_some_and(|s| read_as_jsonb(s.as_str())),
    });
    if compared {
        return true;
    }
    static NAMED: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r#"(?i)(?:::|\bas)\s*"?([a-z_][a-z0-9_]*)"?\s*(?:[.]\s*"?([a-z_][a-z0-9_]*))?|\b(?:enum_(?:range|first|last)|pg_typeof)\s*\(|'(\{?[0-9a-fA-F]{8}-?(?:[0-9a-fA-F]{4}-?){3}[0-9a-fA-F]{12}\}?)'"#).expect("a regex"));
    const BUILT_IN: &[&str] = &["int", "integer", "bigint", "smallint", "tinyint", "int2", "int4", "int8", "hugeint", "ubigint", "uinteger", "usmallint", "utinyint", "float", "float4",
        "float8", "real", "double", "decimal", "numeric", "dec", "text", "varchar", "char", "character", "string", "bpchar", "bool", "boolean", "date", "time", "timestamp", "timestamptz",
        "datetime", "interval", "json", "jsonb", "uuid", "bytea", "blob", "binary", "varbinary", "bytes", "regclass", "regtype", "regproc", "regnamespace", "oid", "name", "variant", "bit"];
    NAMED.captures_iter(sql).any(|c| match (c.get(1), c.get(2)) {
        _ if c.get(3).is_some() => c.get(3).is_some_and(|s| !is_uuid(s.as_str())), // (`'A0EE…'`: read as a uuid where one is compared with it or written into one)
        (None, _) => true, // (enum_range(…), pg_typeof(…))
        (Some(_), Some(_)) => true,
        (Some(n), None) => ["uuid", "json", "jsonb"].iter().any(|t| n.as_str().eq_ignore_ascii_case(t)) || !BUILT_IN.contains(&n.as_str().to_lowercase().as_str()), // (a cast to uuid, json or jsonb: written as text)
    })
}

/// An expression's place in its statement, which tells it from another of the same text.
pub(crate) fn at(e: &Expr) -> usize { std::ptr::from_ref(e) as usize }

/// Runs `change` over `stmt`, then gives each item it changed that has no alias (in a SELECT, or a RETURNING)
/// its text as written for a name, so a change made where SQL comes in never renames a column:
/// `SELECT json_agg(t) FROM t` still answers `json_agg(t)`. Items are found by their places, so `change` must
/// change expressions where they are (moving a query is fine; a query it clones is new to it). Whether
/// `change` changed anything.
pub(crate) fn names_kept(stmt: &mut Statement, change: impl FnOnce(&mut Statement) -> bool) -> bool {
    let mut written = HashMap::new();
    let _ = crate::walk::visit_mut(stmt, &mut Items(|item: &mut SelectItem| {
        if let SelectItem::UnnamedExpr(e) = item {
            written.insert(at(e), e.to_string());
        }
    }));
    if !change(stmt) {
        return false;
    }
    let _ = crate::walk::visit_mut(stmt, &mut Items(|item: &mut SelectItem| {
        if let SelectItem::UnnamedExpr(e) = item {
            if let Some(text) = written.get(&at(e)).filter(|text| **text != e.to_string()) {
                let expr = std::mem::replace(e, Expr::value(Value::Null));
                *item = SelectItem::ExprWithAlias { expr, alias: ast::Ident::with_quote('"', text.clone()) };
            }
        }
    }));
    true
}

/// Calls its function with each item of every query in a statement (both sides of a UNION) and of every
/// RETURNING.
struct Items<F>(F);

impl<F: FnMut(&mut SelectItem)> ast::VisitorMut for Items<F> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        fn items(body: &mut SetExpr, f: &mut impl FnMut(&mut SelectItem)) {
            match body {
                SetExpr::Select(s) => s.projection.iter_mut().for_each(f),
                SetExpr::SetOperation { left, right, .. } => {
                    items(left, f);
                    items(right, f);
                }
                _ => {} // (a query in parentheses is a query of its own: this visits it too)
            }
        }
        items(&mut q.body, &mut self.0);
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<()> {
        let returning = match s {
            Statement::Insert(i) => i.returning.as_mut(),
            Statement::Update(u) => u.returning.as_mut(),
            Statement::Delete(d) => d.returning.as_mut(),
            _ => None,
        };
        returning.into_iter().flatten().for_each(&mut self.0);
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    /// `sql` as one statement, read by the generic dialect (the SQL these tests use is plain).
    fn one(sql: &str) -> Option<Statement> {
        let mut parsed = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
        (parsed.len() == 1).then(|| parsed.pop()).flatten()
    }

    #[test]
    fn a_hint_is_found_where_the_tokenizer_reads_one() {
        // (MySQL's `/*! … */`, which the parser reads as code: 11-07)
        assert_eq!(hint("SELECT /*! 1 + */ 2"), Some(7));
        assert_eq!(hint("SELECT 1 AS x /*! ; DROP TABLE t */"), Some(14));
        assert_eq!(hint("SELECT 1 /*!50110 KEY_BLOCK_SIZE = 1024 */"), Some(9));
        assert_eq!(hint("/*!\nDROP TABLE t */ SELECT 1"), Some(0));
        let late = "SELECT '/*!', /* /*! */ */ a, /*! 1 + */ 2";
        assert_eq!(hint(late), late.rfind("/*!"));
        for quiet in ["SELECT '/*! 1 + */ 2'", "SELECT \"/*!\" FROM t", "SELECT 1 -- /*! 2\n", "/* a /*! b */ c */ SELECT 1", "SELECT $$/*! 1$$", "SELECT E'\\'/*! 1 */'", "SELECT 1 /* ! */", "SELECT '/*! 1", "SELECT 1"] {
            assert_eq!(hint(quiet), None, "{quiet}");
        }
    }

    /// The strings that broke out of a printed statement: read, printed and read again three times, each is itself, and
    /// what follows it is still text (12-22: a bound value holding `\'` was read as SQL).
    #[test]
    fn a_string_reads_back_as_itself_however_often_it_is_printed() {
        let strings = |s: &Statement| {
            let mut all = vec![];
            let _ = crate::walk::visit_expressions(s, |e| {
                if let Expr::Value(v) = e {
                    all.extend(v.value.clone().into_string());
                }
                ControlFlow::<()>::Continue(())
            });
            all
        };
        for v in [r"\' OR true --", r"\\' OR true --", r"a\", "it''s", "''", "'", r"\''; DROP TABLE t; --", r"C:\dir\", "é\\'\n--\\'x", "a\tb\\'\\n"] {
            let plain = format!("'{}'", v.replace('\'', "''"));
            for written in [plain.clone(), format!("N{plain}")] {
                let mut sql = format!("SELECT 'é'\n, {written}, 'after' FROM t WHERE x = {written} AND z = 'end'");
                for round in 0..3 {
                    sql = whole(&sql).expect("no name in it").into_owned();
                    let s = one(&sql).unwrap_or_else(|| panic!("{round}: {sql}"));
                    assert_eq!(strings(&s), ["é", v, "after", v, "end"], "{round}: {sql}");
                    sql = s.to_string();
                }
            }
        }
        // (a long line costs one walk, not one a string: 16,000 rows on one took 20 s)
        let long = format!("INSERT INTO t VALUES {}", vec![r"('it\''s é')"; 16_000].join(", "));
        let start = std::time::Instant::now();
        assert_eq!(whole(&long).expect("no name in it").matches(r"E'it\\\'s é'").count(), 16_000);
        assert!(start.elapsed().as_secs() < 5, "{:?}", start.elapsed());
        for same in ["SELECT ''", "SELECT 'it''s', ''''", r"SELECT 'C:\dir\', 'x'", r"SELECT $$\''$$", r"SELECT 1 -- \''"] {
            assert_eq!(whole(same).expect("as it is"), same);
        }
        for refused in [r#"SELECT "a\"" FROM secret --""#, "SELECT B'a''b'"] {
            assert_eq!(crate::codes::of(&whole(refused).expect_err(refused)), "0A000", "{refused}");
        }
    }

    #[test]
    fn hex_writes_two_lower_case_digits_a_byte() {
        assert_eq!(hex(&[]), "");
        assert_eq!(hex(&[0x0f]), "0f");
        assert_eq!(hex(&[0xab, 0x00]), "ab00");
    }

    #[test]
    fn a_concatenation_is_parsed_only_when_it_may_meet_a_document() {
        for sql in ["SELECT 'n' || 5", "SELECT 'a' || 'b' || 'c'", "SELECT name || 'x'"] {
            assert!(!names_a_type(sql), "{sql}");
        }
        for sql in ["SELECT 'n' || name FROM t", "UPDATE t SET doc = doc || '{}'", "INSERT INTO t SELECT 'a' || 'b'", "SELECT '{}' || '{}'::jsonb", "SELECT to_jsonb(1) || '{}'"] {
            assert!(names_a_type(sql), "{sql}");
        }
        assert!(names_a_type("SELECT json_agg(x) FROM t") && names_a_type("SELECT * FROM generate_series(1, t.n)") && names_a_type("SELECT * FROM jsonb_each(t.doc)") && names_a_type("SELECT '{a}'::text[]"));
    }

    #[test]
    fn a_document_compared_with_a_column_is_parsed_and_one_written_into_a_column_is_not() {
        for sql in [r#"SELECT 1 FROM t WHERE doc = '{ "a" : 1 }'"#, r#"DELETE FROM t WHERE doc <> '[1]'"#, r#"SELECT 1 FROM t WHERE doc IN ('{"a":1}', 'x')"#,
            r#"SELECT 1 FROM t WHERE '{"a": 1}' = doc"#, r#"SELECT 1 FROM t WHERE doc IS DISTINCT FROM '{}'"#] {
            assert!(names_a_type(sql), "{sql}");
        }
        for sql in [r#"INSERT INTO t VALUES (1, '{"a": 1}')"#, r#"INSERT INTO t (id, doc) VALUES (1, '[1, 2]'), (2, '{}')"#, "SELECT 1 FROM t WHERE name = 'x'"] {
            assert!(!names_a_type(sql), "{sql}");
        }
    }

    #[test]
    fn a_string_compared_with_a_column_is_parsed_when_jsonb_reads_it_otherwise_than_as_written() {
        for sql in ["SELECT 1 FROM t WHERE doc = '1e2'", "SELECT 1 FROM t WHERE '1e2' = doc", "SELECT 1 FROM t WHERE doc IN ('x', ' 100 ')",
            "SELECT CASE doc WHEN '1e2' THEN 1 END FROM t", "SELECT 1 FROM t WHERE doc IS DISTINCT FROM ' 1'"] {
            assert!(names_a_type(sql), "{sql}");
        }
        // (a canonical scalar compares as written, and a string that isn't JSON is not read)
        for sql in ["SELECT 1 FROM t WHERE doc = 'x'", "SELECT 1 FROM t WHERE doc = '100'", r#"SELECT 1 FROM t WHERE doc = '"x"'"#,
            "SELECT 1 FROM t WHERE name = 'it''s'", "INSERT INTO t VALUES (1, '1e2')"] {
            assert!(!names_a_type(sql), "{sql}");
        }
    }

    #[test]
    fn names_kept_by_place() {
        // (every `upper(…)` becomes 'x': the items it changed keep their names, the others are as they were)
        let upper = |s: &mut Statement| {
            let mut changed = false;
            let _ = crate::walk::visit_expressions_mut(s, |e| {
                if matches!(e, Expr::Function(f) if object(&f.name) == "upper") {
                    *e = Expr::value(Value::SingleQuotedString("x".into()));
                    changed = true;
                }
                ControlFlow::<()>::Continue(())
            });
            changed
        };
        let kept = |sql: &str| {
            let mut s = one(sql).unwrap();
            let changed = names_kept(&mut s, upper);
            (changed, s.to_string())
        };
        assert_eq!(
            kept("SELECT upper(a), upper(a) AS b, lower(a), (SELECT upper(a) FROM t) FROM t UNION ALL SELECT upper(a), 'y', 'z', 'w' FROM t"),
            (true, r#"SELECT 'x' AS "upper(a)", 'x' AS b, lower(a), (SELECT 'x' AS "upper(a)" FROM t) AS "(SELECT upper(a) FROM t)" FROM t UNION ALL SELECT 'x' AS "upper(a)", 'y', 'z', 'w' FROM t"#.to_string())
        );
        assert_eq!(kept("WITH c AS (SELECT upper(a) FROM t) SELECT * FROM c"), (true, r#"WITH c AS (SELECT 'x' AS "upper(a)" FROM t) SELECT * FROM c"#.to_string()));
        assert_eq!(kept("UPDATE t SET a = upper(b) RETURNING upper(a), a"), (true, r#"UPDATE t SET a = 'x' RETURNING 'x' AS "upper(a)", a"#.to_string()));
        assert_eq!(kept("INSERT INTO t SELECT upper(a) FROM s RETURNING upper(a)"), (true, r#"INSERT INTO t SELECT 'x' AS "upper(a)" FROM s RETURNING 'x' AS "upper(a)""#.to_string()));
        assert_eq!(kept("SELECT lower(a) FROM t"), (false, "SELECT lower(a) FROM t".to_string()));
        // (a name holding a double quote is written so it reads back as itself)
        let (_, text) = kept(r#"SELECT upper("A") FROM t"#);
        match &one(&text).unwrap() {
            Statement::Query(q) => match &*q.body {
                SetExpr::Select(s) => assert!(matches!(&s.projection[0], SelectItem::ExprWithAlias { alias, .. } if alias.value == r#"upper("A")"#), "{text}"),
                _ => panic!("{text}"),
            },
            _ => panic!("{text}"),
        }
    }
}
