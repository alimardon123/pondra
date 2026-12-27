//! SQL as text: names as SQL resolves them, a table's name inside the lake, a statement written back.
use crate::sorts::Sorts;
use anyhow::{bail, ensure, Result};
use datafusion::sql::sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr, Query, SelectItem, SetExpr, Statement, Value};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Location, Span, Token, TokenWithSpan, Tokenizer};
use std::collections::HashMap;
use std::fmt::Display;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{LazyLock, OnceLock};

/// A text as an SQL literal, as Postgres's quote_literal writes it: single quotes with `'` doubled. A backslash anywhere
/// makes it the E'...' form, with each backslash doubled too (Pondra's dialect reads both, and keeps a backslash in a
/// plain one as it is).
pub fn literal(s: &str) -> String {
    let doubled = s.replace('\'', "''");
    if s.contains('\\') {
        format!("E'{}'", doubled.replace('\\', "\\\\"))
    } else {
        format!("'{doubled}'")
    }
}

/// A name as SQL resolves it: its parts, unquoted ones in lower case, joined by dots.
pub fn object(n: &ast::ObjectName) -> String {
    let part = |p: &ast::ObjectNamePart| p.as_ident().map(ident).unwrap_or_else(|| p.to_string());
    n.0.iter().map(part).collect::<Vec<_>>().join(".")
}

/// A name as SQL resolves it (`S` is `s`, `"S"` is `S`), as `nextval('…')`, `ALTER` and `DROP TYPE` give it.
pub fn object_of(name: &str) -> String { parts(name).join(".") }

/// One name part as SQL: in double quotes, its own double quotes doubled (`b"c` is `"b""c"`).
pub fn quoted(part: &str) -> String { format!("\"{}\"", ast::escape_double_quote_string(part)) }

/// A name in SQL, each part quoted as it is: `"t"`, `"schema"."t"`, `"lake"."schema"."t"`.
pub fn sql_name(name: &str) -> String {
    name.split('.').map(quoted).collect::<Vec<_>>().join(".")
}

/// A name as a text names it (`nextval('sales."Order_id_seq"')`, read back by `object_of`): a part quoted only where SQL would read
/// it otherwise.
pub fn name_text(name: &str) -> String { name.split('.').map(|p| if plain(p) { p.to_string() } else { quoted(p) }).collect::<Vec<_>>().join(".") }

/// The table a staged name (`sys::staged`: a replace's `t$new-…`, a transaction's CREATE TABLE … AS) is for, if the name is one.
pub fn staged_for(name: &str) -> Option<&str> {
    let (table, h) = name.rsplit_once("$new-")?;
    (h.len() == 8 && h.bytes().all(|b| b.is_ascii_hexdigit())).then_some(table)
}

/// A name's parts as SQL reads them, written as text: a quoted part as written (`"My.s"` is one part, `"a""b"` is `a"b`),
/// an unquoted one in lower case, split at dots and spaces. The one splitter of a name in text. (An unquoted part is
/// anything but those: `my-db`, as Pondra's names after a statement's head take it, `path::NAME`.)
pub fn parts(name: &str) -> Vec<String> {
    static PART: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r#""(?:[^"]|"")*"|[^."\s]+"#).expect("a regex"));
    PART.find_iter(name).map(|m| match m.as_str().strip_prefix('"').and_then(|p| p.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => m.as_str().to_ascii_lowercase(),
    }).collect()
}

/// A database's name as written (`"Dev"`, `dev`): a database is named in lower case, quoted or not (its ASCII letters, as `ident`'s).
pub fn database(name: &str) -> String { name.trim_matches('"').to_ascii_lowercase() }

/// A list's items as written, `text` cut at its commas: not at one in a quoted name (`"Reg,ion"`) or in parentheses
/// (`bucket(16, id)`). Trimmed, the empty ones left out. A quote inside a name (`5" pipe`) opens none, nor does one that
/// nothing closes (`"5in, id`).
pub fn items(text: &str) -> Vec<&str> {
    let (mut out, mut from, mut depth, mut quoted, mut starts) = (vec![], 0, 0i32, false, true);
    for (i, c) in text.char_indices() {
        match c {
            '"' if quoted || (starts && text[i + 1..].contains('"')) => quoted = !quoted, // (a doubled one closes and opens again: `starts` is kept)
            _ if quoted || c.is_whitespace() => {}
            ',' if depth <= 0 => {
                out.push(&text[from..i]);
                (from, starts) = (i + 1, true);
            }
            _ => {
                depth += (c == '(') as i32 - (c == ')') as i32;
                starts = matches!(c, '(' | ',');
            }
        }
    }
    out.push(&text[from..]);
    out.into_iter().map(str::trim).filter(|s| !s.is_empty()).collect()
}

/// A name in an option's text (`cluster_by = 'day, "Reg,ion"'`): one in double quotes as SQL reads it (`"a""b"` is `a"b`),
/// any other as written.
pub fn unquoted(name: &str) -> String {
    let name = name.trim();
    match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(n) => n.replace("\"\"", "\""),
        None => name.to_string(),
    }
}

/// The names in a list of them, an option's text.
pub fn names(list: &str) -> Vec<String> { items(list).into_iter().map(unquoted).collect() }

/// A name as an option's list writes it, which `names` reads back: as it is, or in quotes where it holds what a list reads.
pub fn listed(name: &str) -> String {
    match name.contains(['"', ',', '(', ')']) || name.trim() != name {
        true => quoted(name),
        false => name.to_string(),
    }
}

/// `names` as a list's text, which `names` reads back.
pub fn list_of(names: &[String]) -> String { names.iter().map(|n| listed(n)).collect::<Vec<_>>().join(", ") }

/// One part of a name: as written if quoted, else in lower case: its ASCII letters, as DataFusion and Postgres (a UTF-8 database)
/// have it, so `Ödeme` is `Ödeme`.
pub fn ident(i: &ast::Ident) -> String { if i.quote_style.is_some() { i.value.clone() } else { i.value.to_ascii_lowercase() } }

/// The column that `e` is, by its last name: `region`, `c.region`, and `e.user`, which the parser reads as a call of `user` (a
/// function of no arguments) and SQL plans as the column.
pub fn column_of(e: &ast::Expr) -> Option<&ast::Ident> {
    match e {
        ast::Expr::Identifier(i) => Some(i),
        ast::Expr::CompoundIdentifier(parts) => parts.last(),
        ast::Expr::Function(f) if matches!(f.args, ast::FunctionArguments::None) && f.name.0.len() > 1 && f.over.is_none() => f.name.0.last()?.as_ident(),
        _ => None,
    }
}

/// `sql` from its first word on: past leading whitespace and comments (`-- …`, `/* … */`, which nest as the tokenizer
/// reads them: `/* a /* b */ c */` is one). Every look at where a statement's code starts reads it here (`status.rs`,
/// `audit.rs`; 11-06 audit M7: each skipped comments its own way).
pub fn first_word(sql: &str) -> &str {
    let mut s = sql.trim_start();
    loop {
        if let Some(rest) = s.strip_prefix("--") {
            s = rest.find('\n').map_or("", |i| &rest[i + 1..]).trim_start();
        } else if s.starts_with("/*") {
            s = s[comment_end(s)..].trim_start();
        } else {
            return s;
        }
    }
}

/// `sql` with nothing around its statement: spaces where the comments before its first word stood, and those between its first
/// words (`CREATE /* x */ TABLE t (…) TTL …`), so each place in it is the one it was, and nothing where those after its last did.
/// What reads a statement by its text reads this (the front, `write::parse`, `statement::plain_statement`, `routines::one`), so a
/// comment there, as dbt and other tools put it, changes no answer; the history and an object's kept text have it as it was sent.
/// (Only a text that ends as a comment may is walked to find where its code ends.)
pub fn uncommented(sql: &str) -> std::borrow::Cow<'_, str> {
    let (lead, mut s) = (sql.len() - first_word(sql).len(), sql.trim_end());
    let (leads, trails) = (!sql[..lead].trim_start().is_empty(), s.ends_with("*/") || s.rsplit('\n').next().is_some_and(|line| line.contains("--")));
    let among = among_first_words(sql, lead);
    if lead == sql.len() || (leads || trails || !among.is_empty()) && sql.contains("/*!") {
        return sql.into(); // (no statement in it, or MySQL's `/*! … */`, whose words are code: refused by name, `hint`)
    }
    if trails {
        let mut end = lead;
        stretches(s, |stretch, r| match stretch {
            Stretch::Quoted => end = r.end,
            Stretch::Code if !s[r.clone()].trim().is_empty() => end = r.start + s[r].trim_end().len(),
            Stretch::Code | Stretch::Comment => {}
        });
        s = &s[..end];
    }
    if !leads && among.is_empty() {
        return s.into();
    }
    let mut out = String::with_capacity(s.len());
    let mut at = 0;
    for blank in std::iter::once(0..lead).chain(among).filter(|b| b.end <= s.len()) {
        out.push_str(&s[at..blank.start]);
        out.extend(s[blank.clone()].chars().map(|c| if c == '\n' { c } else { ' ' }));
        at = blank.end;
    }
    out.push_str(&s[at..]);
    out.into()
}

/// Where the comments between a statement's first words stand, from `at` to the first thing in it that isn't a word or a quoted
/// name (a bracket, a string, an operator). Not a hint, `/*+ … */`, which says something.
fn among_first_words(sql: &str, mut at: usize) -> Vec<std::ops::Range<usize>> {
    let (b, mut found) = (sql.as_bytes(), vec![]);
    while let Some(&c) = b.get(at) {
        let rest = &b[at..];
        at = match c {
            _ if rest.starts_with(b"--") => {
                let end = rest.iter().position(|&c| c == b'\n').map_or(sql.len(), |n| at + n);
                found.push(at..end);
                end
            }
            _ if rest.starts_with(b"/*") && !rest.starts_with(b"/*+") => {
                let end = at + comment_end(&sql[at..]);
                found.push(at..end);
                end
            }
            // (one with a backslash may be another language's string, whose end isn't told here)
            b'"' | b'`' => match rest[1..].iter().position(|&x| x == c || x == b'\\') {
                Some(n) if rest[1 + n] == c => at + n + 2,
                _ => break,
            },
            _ if c.is_ascii_alphanumeric() || c.is_ascii_whitespace() || matches!(c, b'_' | b'.') || !c.is_ascii() => at + 1,
            _ => break,
        };
    }
    found
}

/// Where the comment `s` starts with ends: past the `*/` that closes its first `/*`, those between nesting (the text's
/// end, when none does).
fn comment_end(s: &str) -> usize {
    let (b, mut depth, mut i) = (s.as_bytes(), 0, 0);
    while i + 1 < b.len() {
        match (b[i], b[i + 1]) {
            (b'/', b'*') => (depth, i) = (depth + 1, i + 2),
            (b'*', b'/') => {
                (depth, i) = (depth - 1, i + 2);
                if depth == 0 {
                    return i;
                }
            }
            _ => i += 1,
        }
    }
    s.len()
}

/// Where the `)` that closes the `(` `s` starts with stands, past what's inside quotes and comments: `(a, ')') TO …`'s
/// is the one before ` TO`. None when it isn't closed.
pub fn closing(s: &str) -> Option<usize> {
    let b = s.as_bytes();
    let (mut i, mut depth) = (0, 0usize);
    while i < b.len() {
        match b[i] {
            b'(' => depth += 1,
            b')' if depth == 1 => return Some(i),
            b')' => depth = depth.checked_sub(1)?,
            q @ (b'\'' | b'"') => i += 1 + b[i + 1..].iter().position(|&c| c == q)?, // (a doubled quote is two strings in a row)
            b'-' if b.get(i + 1) == Some(&b'-') => i += b[i..].iter().position(|&c| c == b'\n')?,
            b'/' if b.get(i + 1) == Some(&b'*') => i += comment_end(&s[i..]) - 1,
            _ => {}
        }
        i += 1;
    }
    None
}

/// The first `n` words of `sql` past its leading comments, upper-cased, with a `;` at its end taken off: the words
/// `control` reads, so a word is whole (`merged` is not `MERGE`).
pub fn first_words(sql: &str, n: usize) -> Vec<String> {
    let upper = |w: &str| if w.is_ascii() { w.to_ascii_uppercase() } else { w.to_uppercase() }; // (each statement's are asked for a few times)
    let mut words = Vec::with_capacity(n.min(8));
    words.extend(first_word(sql).trim_end_matches(';').split_whitespace().take(n).map(upper));
    words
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

/// Does a COMMIT or a ROLLBACK say, past its first word, `AND CHAIN`, which begins the next transaction at once (true), or
/// `AND NO CHAIN`, which is as it says neither (false)? None where it says another thing.
fn chains(sql: &str) -> Option<bool> {
    let words = bare_words(sql, 6);
    let said: Vec<&str> = words.iter().skip(1).map(String::as_str).skip_while(|w| ["WORK", "TRANSACTION"].contains(w)).collect();
    match said[..] {
        ["AND", "CHAIN"] => Some(true),
        ["AND", "NO", "CHAIN"] => Some(false),
        _ => None,
    }
}

/// `first_words`, past the comments between them and after them too (`COMMIT -- done`).
fn bare_words(sql: &str, n: usize) -> Vec<String> {
    let mut rest = first_word(sql).trim_end_matches(';');
    let mut words = vec![];
    while words.len() < n && !rest.is_empty() {
        let (word, after) = rest.split_at(rest.find(char::is_whitespace).unwrap_or(rest.len()));
        words.push(word.to_uppercase());
        rest = first_word(after);
    }
    words
}

/// Is a BEGIN's or COMMIT's first words SQL Server's `TRAN` (or `TRANSACTION` with a name after it)? (`words` holds at most three.)
fn tsql_tran(words: &[String]) -> bool {
    match words.get(1).map(String::as_str) {
        Some("TRAN") => true,
        Some("TRANSACTION") => words.get(2).is_some(),
        _ => false,
    }
}

/// `BEGIN`, `START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, and the savepoint words: which, if `sql` is one, and
/// `COMMIT AND CHAIN` or `ROLLBACK AND CHAIN` for an end that begins the next transaction. (`SET TRANSACTION` is `set.rs`'s.)
pub fn control(sql: &str) -> Option<&'static str> {
    // (past leading comments: dbt sends `/* {"app": "dbt"} */ commit;`)
    let mut words = first_words(sql, 3);
    if words.iter().skip(1).any(|w| w.starts_with("--") || w.starts_with("/*")) {
        words = bare_words(sql, 3);
    }
    let rest_ok = |from: usize| words.get(from..).unwrap_or(&[]).iter().all(|w| BEGIN_WORDS.contains(&w.trim_end_matches(',')) || w.starts_with("ISOLATION")); // (its modes with commas or without)
    match words.first().map(String::as_str) {
        Some("COMMIT" | "END") if words.iter().any(|w| w == "AND") => chains(sql).map(|chain| if chain { "COMMIT AND CHAIN" } else { "COMMIT" }),
        Some("ROLLBACK" | "ABORT") if words.iter().any(|w| w == "AND") => chains(sql).map(|chain| if chain { "ROLLBACK AND CHAIN" } else { "ROLLBACK" }),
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
pub fn text(stmts: &[Statement]) -> String { stmts.iter().map(sql).collect::<Vec<_>>().join(";\n") }

/// `stmts` as SQL text (`text`), kept as that text's parse (`parsed::keep`): the next look and the engine take the tree
/// rather than parse the text again (step 8's one parse). The parser's print reads back as the same tree.
pub fn text_kept(stmts: Vec<Statement>) -> String {
    let out = text(&stmts);
    crate::parsed::keep(&out, stmts);
    out
}

/// `stmts` as SQL text (`text`), held to its parse (`parsed::held`) when it is handed down with its print rather than
/// kept (`sys::planned_front`): the nodes it is sent to then read the tree the text means.
pub fn text_held(stmts: &[Statement]) -> String {
    let out = text(stmts);
    crate::parsed::held(&out, stmts);
    out
}

/// A statement as SQL text: our copy of the parser (docs/adr-102) writes a tree so that it reads back as itself.
pub fn sql(s: &Statement) -> String {
    use ast::{AlterTableOperation as Op, MySQLColumnPosition::After};
    let Statement::AlterTable(t) = s else { return s.to_string() };
    let mut t = t.clone();
    for op in &mut t.operations {
        if let Op::AddColumn { column_position: Some(After(c)), .. } | Op::ModifyColumn { column_position: Some(After(c)), .. } | Op::ChangeColumn { column_position: Some(After(c)), .. } = op {
            *c = ast::Ident::new(c.to_string()); // (`AFTER "Total"`, which its own print writes without the quotes)
        }
    }
    t.to_string()
}

/// A node as SQL text, as `sql` writes a statement.
pub fn print(node: &impl Display) -> String { node.to_string() }

/// A string as a plain SQL literal: every reader reads it as a string, whatever its quotes. Pondra's reader keeps a backslash
/// in it as it is, so this is the form for a text read back as written, a table option's value too (`literal` writes E'…').
/// (Only our copy of the parser gives this function out, so a build without that copy, whose print would be wrong, stops here.)
pub fn plain_lit(s: &str) -> String { format!("'{}'", ast::escape_single_quote_string(s)) }

pub const PUBLIC: &str = "public";

/// The schema of a session's own tables and views, as Postgres names it: `pg_temp.t` (`temp.rs`).
pub const TEMP: &str = "pg_temp";

/// Where a name with no schema is looked for in a statement that names one of the session's own: there first, then in public.
pub const TEMP_FIRST: &str = "pg_temp, public";

/// A plain lower-case word (`a_1`, `_x`): a name SQL reads bare, as it is written, and the only name a function made outside
/// SQL may have (an extension's, a Flight server's), so that a call reads it as itself.
pub fn plain(n: &str) -> bool { n.starts_with(|c: char| c.is_ascii_lowercase() || c == '_') && n.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') }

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
    each_word(&sql.to_lowercase()).any(|w| w == last)
}

/// Each word of `sql` a name may be, and, where one has a `-` in it, each side of it too: `"my-view"` is one name, and `10-f(x)` calls
/// `f` (it was no function's name, in every release up to 0.90.2).
fn each_word(sql: &str) -> impl Iterator<Item = &str> {
    let whole = sql.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '-'));
    whole.flat_map(|w| std::iter::once(w).chain(w.split('-').filter(move |side| side.len() < w.len()))).filter(|w| !w.is_empty())
}

/// Might `sql` read the table or view `t`: is it named where a name can be read, not as an alias after AS (`(SELECT …) AS t`)
/// nor as the first part of a longer name (`t.amount`). (A view with measures is written out under its own name so.)
pub fn reads(sql: &str, t: &str) -> bool {
    let (sql, last) = (sql.to_lowercase(), split(t).1.to_lowercase());
    let word = |c: char| c.is_alphanumeric() || c == '_' || c == '-';
    !last.is_empty() && sql.match_indices(&last).any(|(at, _)| {
        let (before, after) = (&sql[..at], &sql[at + last.len()..]);
        let head = before.strip_suffix('"').unwrap_or(before);
        let alias = head.trim_end().strip_suffix("as").is_some_and(|h| !h.ends_with(word));
        let first = after.strip_prefix('"').unwrap_or(after).starts_with('.');
        !before.ends_with(word) && !after.starts_with(word) && !alias && !first
    })
}

/// The words of `sql`, lower-cased, as `mentions` reads them: for asking of many names at once.
pub fn words_of(sql: &str) -> std::collections::HashSet<String> {
    each_word(&sql.to_lowercase()).map(str::to_string).collect()
}

/// The statement's first word, lowercased (`create` for `CREATE TABLE …`, past comments): what a
/// statement's own regexes are looked at for, so a query compiles none of them.
pub fn head(sql: &str) -> Head {
    let word = first_word(sql);
    let n = word.bytes().take_while(u8::is_ascii_alphabetic).count();
    let mut h = Head::default();
    if n <= h.bytes.len() {
        for (to, b) in h.bytes.iter_mut().zip(word.bytes().take(n)) {
            *to = b.to_ascii_lowercase();
        }
        h.len = n as u8;
    }
    h
}

/// A statement's first word, lowercased (`head`): held inline, so asking it makes no String (the front asks it some 13
/// times a statement). A word longer than 31 letters is no statement's, and reads as "".
#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub struct Head {
    len: u8,
    bytes: [u8; 31],
}

impl Head {
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(self.as_bytes()).unwrap_or_default()
    }

    /// Its letters (`head` keeps ASCII letters alone): what its comparisons read, with no UTF-8 check each time.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] { &self.bytes[..usize::from(self.len)] }
}

impl std::ops::Deref for Head {
    type Target = str;
    fn deref(&self) -> &str { self.as_str() }
}

impl PartialEq<&str> for Head {
    #[inline]
    fn eq(&self, other: &&str) -> bool { self.as_bytes() == other.as_bytes() }
}

impl PartialEq<str> for Head {
    #[inline]
    fn eq(&self, other: &str) -> bool { self.as_bytes() == other.as_bytes() }
}

impl PartialEq<String> for Head {
    #[inline]
    fn eq(&self, other: &String) -> bool { self.as_bytes() == other.as_bytes() }
}

impl PartialEq<Head> for &str {
    #[inline]
    fn eq(&self, other: &Head) -> bool { self.as_bytes() == other.as_bytes() }
}

impl std::fmt::Debug for Head {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.as_str()) }
}

impl Display for Head {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.as_str()) }
}

/// The one of `names` a word that names none of them most likely meant, when one is near enough (pcli1202 C3): the one
/// it is without its `_`s (`startswith`: `starts_with`); else the shortest that begins with it (`len`: `length`); else,
/// for a word of five letters or more, the nearest by letters added, taken away, changed or two swapped, a fourth of its
/// length at most (`lenght`: `length`, `memry_gb`: `memory_gb`). A short word is never guessed at by letters (`len` was
/// DataFusion's `ln`, `nope` its `now`): None. Settings, the shell's commands, functions and columns all ask it.
pub fn nearest<'a>(word: &str, names: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    let word = word.to_lowercase();
    let bare = |s: &str| s.replace('_', "");
    let names: Vec<(&str, String)> = names.into_iter().map(|n| (n, n.to_lowercase())).filter(|(_, l)| *l != word).collect();
    let shortest = |of: &mut dyn Iterator<Item = &(&'a str, String)>| of.min_by_key(|(n, l)| (l.len(), *n)).map(|(n, _)| *n);
    if let Some(n) = shortest(&mut names.iter().filter(|(_, l)| bare(l) == bare(&word))) {
        return Some(n);
    }
    if word.chars().count() >= 3 {
        if let Some(n) = shortest(&mut names.iter().filter(|(_, l)| l.starts_with(&word))) {
            return Some(n);
        }
    }
    let most = word.chars().count() / 4;
    (most >= 1).then(|| names.iter().map(|(n, l)| (distance(&word, l), l.len(), *n)).filter(|(d, ..)| *d <= most).min().map(|(.., n)| n)).flatten()
}

/// The letters to add, take away or change, or two side by side to swap, to make one name the other (Damerau's distance,
/// in its restricted form).
pub fn distance(a: &str, b: &str) -> usize {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let mut d = vec![vec![0usize; b.len() + 1]; a.len() + 1];
    for (i, row) in d.iter_mut().enumerate() {
        row[0] = i;
    }
    for j in 0..=b.len() {
        d[0][j] = j;
    }
    for i in 1..=a.len() {
        for j in 1..=b.len() {
            let change = usize::from(a[i - 1] != b[j - 1]);
            d[i][j] = (d[i - 1][j] + 1).min(d[i][j - 1] + 1).min(d[i - 1][j - 1] + change);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                d[i][j] = d[i][j].min(d[i - 2][j - 2] + 1);
            }
        }
    }
    d[a.len()][b.len()]
}

/// Does `hay` hold `needle`, whatever its case (ASCII's)?
pub fn contains_ci(hay: &str, needle: &str) -> bool { contains_any_ci(hay, &[needle]) }

/// Does `hay` hold one of `needles`, whatever its case (ASCII's)? A short text is lowered once and each needle found in it as
/// `str::contains` finds one: read byte by byte, a needle at a time, a 75-byte SELECT cost some 20 instructions a byte a
/// needle, about 2.4x the time of a lowered copy's search for one needle and 4x for twelve. A long one (a bulk INSERT's
/// rows, past `SCANNED_BY_BYTES`) is read once for all of them by an automaton that skips to the bytes a needle may start
/// with: byte by byte, a 124 KB upsert's text cost about 4 instructions a byte a needle, and the front asks of it some 20
/// needles a statement.
pub fn contains_any_ci(hay: &str, needles: &[&str]) -> bool {
    let lowered = || {
        let hay = hay.to_ascii_lowercase();
        needles.iter().any(|n| match n.bytes().any(|b| b.is_ascii_uppercase()) {
            true => hay.contains(&*n.to_ascii_lowercase()),
            false => hay.contains(n),
        })
    };
    if hay.len() <= SCANNED_BY_BYTES {
        return lowered();
    }
    match aho_corasick::AhoCorasick::builder().ascii_case_insensitive(true).build(needles) {
        Ok(ac) => ac.is_match(hay), // (an empty needle matches anywhere, as `contains` finds it)
        Err(_) => lowered(), // (an automaton too big to build)
    }
}

/// Does `hay` spell one of `words` as a whole word, whatever its case (ASCII's)? A word stands where no letter, digit or `_`
/// is beside it (anything not ASCII stands between words), so this is a superset of the tokens' unquoted word: a string's
/// or a comment's counts too. Read once for all of them: a short text a word of its own at a time, each measured against
/// theirs by its length first; a long one as `contains_any_ci` reads it.
pub fn has_word_ci(hay: &str, words: &[&str]) -> bool {
    let b = hay.as_bytes();
    let of_word = |c: &u8| c.is_ascii_alphanumeric() || *c == b'_';
    let word = |i: usize| b.get(i).is_some_and(of_word);
    let whole = |start: usize, end: usize| !(start > 0 && word(start - 1)) && !word(end);
    if hay.len() <= SCANNED_BY_BYTES {
        return match words.iter().all(|w| w.bytes().all(|c| of_word(&c))) {
            true => b.split(|c| !of_word(c)).any(|own| !own.is_empty() && words.iter().any(|w| own.eq_ignore_ascii_case(w.as_bytes()))),
            false => spelled_whole(hay, words, whole),
        };
    }
    match aho_corasick::AhoCorasick::builder().ascii_case_insensitive(true).build(words) {
        Ok(ac) => ac.find_overlapping_iter(hay).any(|m| whole(m.start(), m.end())),
        Err(_) => spelled_whole(hay, words, whole),
    }
}

/// Whether one of `words` is spelled in `hay` (ASCII's case) where `whole` says a whole word stands. `hay` is lowered once:
/// ASCII lowering keeps every byte's position, so an index into the copy is one into `hay`. A word with no capital is searched
/// as it is; each occurrence is walked, overlapping ones too (`.."` in `"..."`), since a word with a non-word char at an edge
/// may be whole only at one of them.
fn spelled_whole(hay: &str, words: &[&str], whole: impl Fn(usize, usize) -> bool) -> bool {
    let lowered = hay.to_ascii_lowercase();
    words.iter().filter(|w| !w.is_empty()).any(|w| {
        let lw: std::borrow::Cow<str> = match w.bytes().any(|c| c.is_ascii_uppercase()) {
            true => std::borrow::Cow::Owned(w.to_ascii_lowercase()),
            false => std::borrow::Cow::Borrowed(w),
        };
        // (a miss steps past the word's first char, so `from` stays on a char boundary: a step of one byte would split `é`)
        let step = lw.chars().next().map_or(1, char::len_utf8);
        let mut from = 0;
        while let Some(at) = lowered[from..].find(&*lw) {
            let i = from + at;
            if whole(i, i + lw.len()) {
                return true;
            }
            from = i + step;
        }
        false
    })
}

/// The longest text `contains_any_ci` and `has_word_ci` read without an automaton: building one costs about what reading
/// this much byte by byte does.
const SCANNED_BY_BYTES: usize = 4 << 10;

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

/// A call's arguments as written: those by position, then those by name (`day => …`, `day := …`), each name once.
pub struct Args<'a> {
    pub given: Vec<&'a Expr>,
    pub named: Vec<(String, &'a Expr)>,
}

/// The arguments of a call of a user's function, macro or procedure, whose `f(a = 1)` compares, as in Postgres and DuckDB.
/// `what` names the call in errors.
pub fn args<'a>(what: &str, args: &'a [FunctionArg]) -> Result<Args<'a>> { args_by(what, args, false) }

/// Those of a procedure or a table function of Pondra's own (`run`, `read_csv`, …), which take DuckDB's `header = true` as a
/// name too: none of them takes a comparison.
pub fn own_args<'a>(what: &str, args: &'a [FunctionArg]) -> Result<Args<'a>> { args_by(what, args, true) }

fn args_by<'a>(what: &str, args: &'a [FunctionArg], equals: bool) -> Result<Args<'a>> {
    let mut out = Args { given: vec![], named: vec![] };
    for a in args {
        let (name, e) = match a {
            FunctionArg::Named { name, arg: FunctionArgExpr::Expr(e), .. } | FunctionArg::ExprNamed { name: Expr::Identifier(name), arg: FunctionArgExpr::Expr(e), .. } => (Some(name), e),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => match e {
                Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } if equals => match &**left {
                    Expr::Identifier(name) => (Some(name), &**right),
                    _ => (None, e),
                },
                _ => (None, e),
            },
            _ => bail!(crate::codes::coded("42601", format!("{what}: an argument is an expression, or name => expression"))),
        };
        let Some(name) = name else {
            ensure!(out.named.is_empty(), crate::codes::coded("42601", format!("{what}: arguments by position come before those by name")));
            out.given.push(e);
            continue;
        };
        let n = ident(name);
        ensure!(!out.named.iter().any(|(m, _)| *m == n), crate::codes::coded("42601", format!("{what}: {n} given twice")));
        out.named.push((n, e));
    }
    Ok(out)
}

pub const ROW_ID: &str = "_row_id";
pub const VERSION: &str = "_version";
pub const CREATED: &str = "_created_at";
pub const UPDATED: &str = "_updated_at";
/// The change feed's column for who made a change (W1 P4). Not a system column: `NAMES` leaves it out.
pub const CHANGED_BY: &str = "_changed_by";
pub const NAMES: [&str; 4] = [ROW_ID, VERSION, CREATED, UPDATED];
/// What a keyed table's read puts beside its rows (`query::sources`, `store::RESET`, `past.rs`): a column of its own so
/// named would be read as that.
const BESIDE: [&str; 4] = ["_ord", "_reset", "_dead_at", "_dead_in"];

/// Refused where a table (`keyed`: one with a key) can't have a column of this name.
pub fn column_free(column: &str, keyed: bool) -> Result<()> {
    ensure!(!NAMES.contains(&column) && column != "_old_version", crate::codes::coded("42701", format!("{} are system columns: every table has them (`SELECT _row_id, * FROM t`)", NAMES.join(", "))));
    ensure!(!keyed || !BESIDE.contains(&column), crate::codes::coded("42P16", format!("a table with a key can't have a column named {column}, which its reads use for themselves: name it something else")));
    Ok(())
}
/// Iceberg v3's row lineage: a row's `_row_id` (as Pondra's own is named) and the sequence number of the commit that last
/// changed it. An Iceberg v3 table's read has them where a query names one (`scan::with_lineage`); `*` leaves them out.
pub const LAST_UPDATED_SEQUENCE: &str = "_last_updated_sequence_number";
pub const LINEAGE: [&str; 2] = [ROW_ID, LAST_UPDATED_SEQUENCE];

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

/// A query of only a body: `SELECT …`, `VALUES …`.
pub fn query_of(body: SetExpr) -> Query {
    Query {
        with: None,
        body: Box::new(body),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: vec![],
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: vec![],
    }
}

/// `SELECT list FROM from WHERE selection`, and no other clause.
pub fn select_of(projection: Vec<SelectItem>, from: Vec<ast::TableWithJoins>, selection: Option<Expr>) -> SetExpr {
    SetExpr::Select(Box::new(ast::Select {
        select_token: ast::helpers::attached_token::AttachedToken::empty(),
        optimizer_hints: vec![],
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection,
        exclude: None,
        into: None,
        from,
        lateral_views: vec![],
        prewhere: None,
        selection,
        connect_by: vec![],
        group_by: ast::GroupByExpr::Expressions(vec![], vec![]),
        cluster_by: vec![],
        distribute_by: vec![],
        sort_by: vec![],
        having: None,
        named_window: vec![],
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: ast::SelectFlavor::Standard,
    }))
}

/// `(q) AS name (columns…)` as a FROM has it.
pub fn derived(q: Query, name: &str, columns: Vec<ast::Ident>) -> ast::TableWithJoins {
    let columns = columns.into_iter().map(|name| ast::TableAliasColumnDef { name, data_type: None }).collect();
    let alias = Some(ast::TableAlias { explicit: true, name: ast::Ident::new(name), columns, at: None });
    ast::TableWithJoins { relation: ast::TableFactor::Derived { lateral: false, subquery: Box::new(q), alias, sample: None }, joins: vec![] }
}

/// `CAST(value AS to)`.
pub fn cast(value: ast::Expr, to: ast::DataType) -> ast::Expr {
    ast::Expr::Cast { kind: ast::CastKind::Cast, expr: Box::new(value), data_type: to, array: false, format: None }
}

/// `s` is a uuid as Postgres writes one, the only way a uuid column holds it: 36 characters, lower
/// case, hyphens after the 8th, 12th, 16th and 20th digits. (Every byte is looked at, with no branch, so the compiler does
/// sixteen at once: each write looks at every uuid it keeps.)
pub fn is_uuid(s: &str) -> bool {
    const HYPHENS: [bool; 36] = {
        let mut at = [false; 36];
        (at[8], at[13], at[18], at[23]) = (true, true, true, true);
        at
    };
    let Ok(s) = <&[u8; 36]>::try_from(s.as_bytes()) else { return false };
    let mut right = true;
    for i in 0..36 {
        let b = s[i];
        let digit = (b.wrapping_sub(b'0') < 10) | (b.wrapping_sub(b'a') < 6);
        right &= (HYPHENS[i] & (b == b'-')) | (!HYPHENS[i] & digit);
    }
    right
}

/// FNV-1a: a hash that is the same in every build and on every machine, so fingerprints, plan ids and folder names
/// group a lake's rows and files across releases.
pub fn fnv(bytes: &[u8]) -> u64 { fnv_of(bytes.iter().copied()) }

/// `fnv` of bytes said one after another, never put together.
pub fn fnv_of(bytes: impl Iterator<Item = u8>) -> u64 { bytes.fold(0xcbf2_9ce4_8422_2325, |h, b| (h ^ b as u64).wrapping_mul(0x100_0000_01b3)) }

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

/// A SHA-256 any floor can take: a manifest's name is its body's (`manifest::named_by`), so the catalog hashes with this,
/// and it is the same digest a page's `crypto::sha256` gives. A credential's hashing stays crypto.rs's (`users::sha256`).
#[cfg(feature = "lake")]
pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes).into()
}

/// A `MEASURE(`, `AGG(` or `AGGREGATE(` call in a text, looked for before any view is read (`measures::wanted`) and in a
/// question's query (`questions`): the semantic layer's words, read here so the engine needs nothing of the extension.
pub fn calls_measure(sql: &str) -> bool {
    static CALL: crate::text::Look = crate::text::Look::new(&["measure", "agg"], || regex::Regex::new(r"(?i)\b(?:measure|agg|aggregate)\s*\(").expect("a regex"));
    CALL.is_match(sql)
}

/// An expression's place in its statement, which tells it from another of the same text.
pub fn at(e: &Expr) -> usize { std::ptr::from_ref(e) as usize }

/// The most characters a type's texts have: the `n` of a `VARCHAR(n)` under each of its names, and of a `CHAR(n)`, which is held
/// as a VARCHAR(n) with no blanks added. None for a type with none; 0 is refused, as Postgres refuses it.
pub fn length_of(t: &ast::DataType) -> Result<Option<u64>> {
    use ast::{CharacterLength::IntegerLength, DataType as D};
    let (D::Varchar(n) | D::CharacterVarying(n) | D::CharVarying(n) | D::Nvarchar(n) | D::Char(n) | D::Character(n)) = t else { return Ok(None) };
    match n {
        Some(IntegerLength { length, .. }) => {
            ensure!(*length > 0, crate::codes::coded("22023", format!("{t}: a length is at least 1")));
            Ok(Some(*length))
        }
        _ => Ok(None),
    }
}

/// The name a column goes by that is `e`, where a change writes `e` otherwise: a column's own under any casts (`id::varchar(3)`
/// is `id`, as in Postgres), else `e` as it is written.
fn named(e: &Expr) -> String {
    let mut at = e;
    while let Expr::Nested(inner) | Expr::Cast { expr: inner, .. } = at {
        at = inner;
    }
    match at {
        Expr::Identifier(i) => ident(i),
        Expr::CompoundIdentifier(parts) => parts.last().map(ident).unwrap_or_default(),
        _ => e.to_string(),
    }
}

/// Runs `change` over `stmt`, then gives each item it changed that has no alias (in a SELECT, or a RETURNING)
/// its name before (`named`), so a change made where SQL comes in never renames a column:
/// `SELECT json_agg(t) FROM t` still answers `json_agg(t)`. Items are found by their places, so `change` must
/// change expressions where they are (moving a query is fine; a query it clones is new to it). Whether
/// `change` changed anything.
pub fn names_kept(stmt: &mut Statement, change: impl FnOnce(&mut Statement) -> bool) -> bool {
    let mut written = HashMap::new();
    let _ = crate::walk::visit_mut(stmt, &mut Items(|item: &mut SelectItem| {
        if let SelectItem::UnnamedExpr(e) = item {
            written.insert(at(e), (e.to_string(), named(e)));
        }
    }));
    if !change(stmt) {
        return false;
    }
    let _ = crate::walk::visit_mut(stmt, &mut Items(|item: &mut SelectItem| {
        if let SelectItem::UnnamedExpr(e) = item {
            if let Some((_, name)) = written.get(&at(e)).filter(|(text, _)| *text != e.to_string()) {
                let expr = std::mem::replace(e, Expr::value(Value::Null));
                *item = SelectItem::ExprWithAlias { expr, alias: ast::Ident::with_quote('"', name.clone()) };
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

/// A text's tokens as sqlparser's generic dialect reads them, whitespace and comments among them, each with the bytes it
/// covers (`start[i]..end[i]`, one after the other, so a text edited between tokens keeps the rest as written). What the
/// front's passes and every other look at a statement's words read (`tokens`), so none tokenizes on its own.
pub struct Tokens {
    pub toks: Vec<Token>,
    pub start: Vec<usize>,
    pub end: Vec<usize>,
    /// Each token's place as the tokenizer said it: a parse of these tokens (`parsed`) places what it says as a parse of the
    /// text does.
    spans: Vec<Span>,
    /// Whether one is the word ONLY, so that a text without it is never looked at for the table after it (`dialect::only_tables`).
    pub(crate) only: bool,
}

/// A token that is neither whitespace nor a comment, with its bytes (`Tokens::solid`).
#[derive(Clone, Copy)]
pub struct Solid<'a> {
    pub token: &'a Token,
    pub start: usize,
    pub end: usize,
}

impl Tokens {
    /// The tokens with their places, for a parser to read (`parsed`: one tokenize of a text serves its parse and its looks).
    pub(crate) fn spanned(&self) -> Vec<TokenWithSpan> { self.toks.iter().zip(&self.spans).map(|(t, s)| TokenWithSpan::new(t.clone(), *s)).collect() }

    /// `spanned`, the tokens moved rather than copied: tokens no one else holds (a text past what is kept, `tokens`).
    pub(crate) fn into_spanned(self) -> Vec<TokenWithSpan> { self.toks.into_iter().zip(self.spans).map(|(t, s)| TokenWithSpan::new(t, s)).collect() }

    /// The tokens that are neither whitespace nor a comment, in order: a word's neighbours are the next ones.
    pub fn solid(&self) -> Vec<Solid<'_>> {
        (0..self.toks.len()).filter(|&i| !matches!(self.toks[i], Token::Whitespace(_))).map(|i| Solid { token: &self.toks[i], start: self.start[i], end: self.end[i] }).collect()
    }

    /// The tokens `solid` gives, without their places.
    pub fn solid_refs(&self) -> Vec<&Token> { self.toks.iter().filter(|t| !matches!(t, Token::Whitespace(_))).collect() }

    /// The tokens `solid` gives, copied, for a look that keeps them.
    pub fn solid_tokens(&self) -> Vec<Token> { self.toks.iter().filter(|t| !matches!(t, Token::Whitespace(_))).cloned().collect() }

    /// The next token after `i` that is neither whitespace nor a comment (or the count of them all).
    pub fn next(&self, i: usize) -> usize { (i + 1..self.toks.len()).find(|&j| !matches!(self.toks[j], Token::Whitespace(_))).unwrap_or(self.toks.len()) }

    /// Is token `i` the unquoted keyword `k`.
    pub fn word(&self, i: usize, k: Keyword) -> bool { matches!(self.toks.get(i), Some(Token::Word(w)) if w.keyword == k && w.quote_style.is_none()) }
}

/// `sql`'s tokens (None: the tokenizer refuses it, an unclosed string), tokenized once in the statement's context
/// (`context::tokens`): the front's passes over one statement, and the looks after them, share them.
pub fn tokens(sql: &str) -> Option<std::sync::Arc<Tokens>> {
    use crate::parsed::{LONGEST, MOST_TOKENS, SHORT};
    if sql.len() <= SHORT {
        return crate::context::tokens(sql, |sql| tokenized(sql).map(std::sync::Arc::new));
    }
    if let Some(kept) = crate::context::tokens_already(sql) {
        return kept;
    }
    // (a longer text's are kept up to LONGEST and MOST_TOKENS, which bound what it holds: a bulk INSERT's rows are tokenized
    // each time, as they are parsed, `parsed::keeps`)
    let made = tokenized(sql).map(std::sync::Arc::new);
    if sql.len() <= LONGEST && made.as_ref().is_some_and(|t| t.toks.len() <= MOST_TOKENS) {
        crate::context::keep_tokens(sql, made.clone());
    }
    made
}

/// Whether the running statement keeps `sql`'s tokens (`tokens`), asked of its context only: nothing is tokenized here.
pub(crate) fn kept_tokens(sql: &str) -> bool { crate::context::tokens_already(sql).is_some_and(|t| t.is_some()) }

/// A text's shape (l6/front-shape-plan.md): the text with each string literal's content taken out, `'…'` as `''`, its prefix
/// kept (`E''`, `N''`, `X''`, `B''`, `U&''`), and everything else as written: comments, quoted names, dollar-quoted bodies.
/// A bulk INSERT's text is mostly its strings' values, and the front's triggers and looks read every byte of them, where
/// a word (`update`, `date`, `json`) means nothing. What reads a shape is a trigger or a yes/no look that doesn't read inside
/// a literal (`passes::Pass::literals`): a shape has no places, so nothing that rewrites, places an error or hands a text
/// on reads it, only the text itself.
pub struct Shape<'a>(Shaped<'a>);

enum Shaped<'a> {
    Itself(&'a str),
    Made(std::sync::Arc<str>),
}

impl Shape<'_> {
    /// What a look reads.
    pub fn as_str(&self) -> &str {
        match &self.0 {
            Shaped::Itself(sql) => sql,
            Shaped::Made(shape) => shape,
        }
    }

    /// Whether the shape is the text itself: nothing was taken out of it.
    pub fn is_itself(&self) -> bool { matches!(self.0, Shaped::Itself(_)) }
}

/// Below this many bytes a text is its own shape, as it is one the front's looks read in no time: a short text is never
/// tokenized for a shape (12-15: nothing slower on a short SELECT), unless checked, when every text is shaped.
pub const SHAPED: usize = 4 << 10;

/// `sql`'s shape (`Shape`), made once in the statement's context from the tokens it keeps (`tokens`), which its parse reads
/// too. A text is its own: under `SHAPED` (unless checked), without a quote, past `parsed::LONGEST` or past what its kept
/// tokens bound (`parsed::MOST_TOKENS`: tokens not kept would be made again for its parse), where no statement runs
/// (unless checked: nothing would keep it), and where the tokenizer refuses it.
/// A shape the statement made already is found first, by one compare: a text's looks ask for it about five times, and
/// `few_tokens` walks every quote of it.
pub fn shape(sql: &str) -> Shape<'_> {
    let checked = crate::env::front_checked();
    if !checked && sql.len() >= SHAPED {
        // (kept only where `few_tokens` held for it: a text past its bound is never kept, and walks each time, as before)
        if let Some(made) = crate::context::shape_already(sql) {
            return Shape(made.map_or(Shaped::Itself(sql), Shaped::Made));
        }
    }
    shape_if(sql, checked || (sql.len() >= SHAPED && crate::context::current().is_some() && few_tokens(sql)))
}

/// `sql`'s shape at any size, in a statement's context or not: what the corpus's texts, short ones, are read in by the
/// passes' test (`passes::tests`), as a checked node reads them.
#[cfg(any(test, feature = "testing"))]
pub fn shape_always(sql: &str) -> Shape<'_> { shape_if(sql, true) }

fn shape_if(sql: &str, worth: bool) -> Shape<'_> {
    let itself = Shape(Shaped::Itself(sql));
    if !worth || !sql.contains('\'') || sql.len() > crate::parsed::LONGEST {
        return itself;
    }
    match crate::context::shape(sql, shaped) {
        Some(made) => Shape(Shaped::Made(made)),
        None => itself,
    }
}

/// Could `sql`'s tokens be kept (`tokens`: at most `parsed::MOST_TOKENS`)? Each token holds a byte outside the literals'
/// contents (a literal its quotes), so those bytes bound them; the literals are found by their quotes alone, `''` inside one
/// (a quote in a comment or a quoted name only makes the bound looser or tighter: a shape not made is the text itself).
fn few_tokens(sql: &str) -> bool {
    let (mut inside, mut at) = (0, 0);
    while let Some(open) = sql[at..].find('\'').map(|i| at + i) {
        let mut close = open + 1;
        loop {
            match sql[close..].find('\'') {
                Some(i) if sql.as_bytes().get(close + i + 1) == Some(&b'\'') => close += i + 2,
                Some(i) => {
                    close += i;
                    break;
                }
                None => return false, // (an unclosed string: the tokenizer refuses the text)
            }
        }
        inside += close - open - 1;
        at = close + 1;
    }
    sql.len() - inside <= crate::parsed::MOST_TOKENS
}

/// `sql` with each string literal's content taken out (`Shape`), read from its tokens: None when it has none to take out,
/// and when the tokenizer refuses it.
fn shaped(sql: &str) -> Option<std::sync::Arc<str>> {
    let t = tokens(sql)?;
    let mut out = String::new();
    let mut from = 0;
    for (i, token) in t.toks.iter().enumerate() {
        let (Token::SingleQuotedString(v) | Token::EscapedStringLiteral(v) | Token::NationalStringLiteral(v) | Token::HexStringLiteral(v) | Token::SingleQuotedByteStringLiteral(v) | Token::UnicodeStringLiteral(v)) = token else { continue };
        let (start, end) = (t.start[i], t.end[i]);
        let written = &sql[start..end];
        match written.find('\'') {
            Some(open) if !v.is_empty() && written.len() > open + 1 && written.ends_with('\'') => {
                if out.is_empty() {
                    out.reserve(sql.len() / 8);
                }
                out.push_str(&sql[from..=start + open]);
                out.push('\'');
                from = end;
            }
            _ => {}
        }
    }
    if from == 0 {
        return None;
    }
    out.push_str(&sql[from..]);
    Some(out.into())
}

/// Where MySQL's executable comment `/*! … */` starts in `sql`, when the tokenizer reads one. sqlparser reads its words as
/// code (`supports_multiline_comment_hints`), Postgres and DuckDB as a comment, so a text with one would run otherwise
/// than it reads: `SELECT /*! 1 + */ 2` would be 3, and `SELECT 1 /*! ; DROP TABLE t */` two statements. None for one in
/// a string, a quoted name or another comment (a token that starts before it holds it), and when the tokenizer refuses
/// the text. (Every door refuses a text with one, `dialect_stmts.rs`; the audit log classes it as the parser reads it.)
pub fn hint(sql: &str) -> Option<usize> {
    if !sql.contains("/*!") {
        return None;
    }
    let t = tokens(sql)?;
    // (a hint's own words are given places from where it starts on, so up to the first hint the tokens are in order)
    let held = |p: usize| {
        let j = t.start.partition_point(|&s| s < p);
        j > 0 && t.end[j - 1] > p
    };
    sql.match_indices("/*!").map(|(p, _)| p).find(|&p| !held(p))
}

fn tokenized(sql: &str) -> Option<Tokens> {
    let spans = Tokenizer::new(&GenericDialect {}, sql).tokenize_with_location().ok()?;
    let at = Offsets::of(sql);
    let n = spans.len();
    let mut t = Tokens { toks: Vec::with_capacity(n), start: Vec::with_capacity(n), end: Vec::with_capacity(n), spans: Vec::with_capacity(n), only: false };
    for s in spans {
        // (SYMMETRIC and ASYMMETRIC too: a BETWEEN they follow is read by the fallback dialect, as an ONLY is, `dialect::names_only`)
        t.only |= matches!(&s.token, Token::Word(w) if matches!(w.keyword, Keyword::ONLY | Keyword::SYMMETRIC | Keyword::ASYMMETRIC));
        t.start.push(at.byte(&s.span.start));
        t.end.push(at.byte(&s.span.end)); // (a span's end is just past its token)
        t.toks.push(s.token);
        t.spans.push(s.span);
    }
    Some(t)
}

/// What a stretch of SQL text is, as the tokenizer reads it (`stretches`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stretch {
    /// Words, numbers, operators and the whitespace between them.
    Code,
    /// A `-- …` or `/* … */` comment.
    Comment,
    /// A string of any kind, a quoted name or a dollar body.
    Quoted,
}

/// The stretch token `t` is part of (`quiet_token` reads it with its text).
fn stretch_of(t: &Token) -> Stretch {
    use datafusion::sql::sqlparser::tokenizer::Whitespace;
    match t {
        Token::Whitespace(Whitespace::Space | Whitespace::Newline | Whitespace::Tab) => Stretch::Code,
        Token::Whitespace(_) => Stretch::Comment,
        Token::Word(w) if w.quote_style.is_some() => Stretch::Quoted,
        Token::SingleQuotedString(_) | Token::DoubleQuotedString(_) | Token::TripleSingleQuotedString(_) | Token::TripleDoubleQuotedString(_) | Token::DollarQuotedString(_)
        | Token::SingleQuotedByteStringLiteral(_) | Token::DoubleQuotedByteStringLiteral(_) | Token::TripleSingleQuotedByteStringLiteral(_)
        | Token::TripleDoubleQuotedByteStringLiteral(_) | Token::SingleQuotedRawStringLiteral(_) | Token::DoubleQuotedRawStringLiteral(_)
        | Token::TripleSingleQuotedRawStringLiteral(_) | Token::TripleDoubleQuotedRawStringLiteral(_) | Token::NationalStringLiteral(_)
        | Token::QuoteDelimitedStringLiteral(_) | Token::NationalQuoteDelimitedStringLiteral(_) | Token::EscapedStringLiteral(_)
        | Token::UnicodeStringLiteral(_) | Token::HexStringLiteral(_) => Stretch::Quoted,
        _ => Stretch::Code,
    }
}

/// `text` in stretches, each with its bytes, one after the other, as the tokenizer reads it: `f` is given each in turn.
/// Read by hand at a byte loop's speed (a bulk INSERT's 7 MB in about 10 ms, where the tokenizer takes about 200), and
/// from where the two might read it otherwise (`differs`) on, by the tokenizer's tokens; if it refuses the text (an
/// unclosed string), by hand throughout. (One exception: MySQL's `/*! … */`, which sqlparser reads as code, is a comment
/// here both ways, as Postgres and DuckDB read it; every door refuses a text with one, `hint`.) Each look at a script's text by hand reads it here: its split at `;`s
/// (`routines::pieces`), its blocks (`script::tokens`), its `$name`s (`vars::names`). So none tells strings and comments
/// apart its own way (11-06 audit M7).
pub fn stretches(text: &str, mut f: impl FnMut(Stretch, std::ops::Range<usize>)) {
    let (b, mut from, mut at, mut raw) = (text.as_bytes(), 0, 0, false);
    while let Some(j) = b[at..].iter().position(|&c| MARKS[c as usize]) {
        let i = at + j;
        if !raw && differs(text, i) {
            match tokens(text) {
                Some(t) => return by_tokens(text, &t, from, f),
                None => raw = true,
            }
        }
        match quiet_at(text, i) {
            Some((end, s)) => {
                if i > from {
                    f(Stretch::Code, from..i);
                }
                f(s, i..end);
                (from, at) = (end, end);
            }
            None => at = i + 1,
        }
    }
    if from < text.len() {
        f(Stretch::Code, from..text.len());
    }
}

/// Token `j` of `text`'s tokens `t` as a stretch that isn't code, with its bytes: past a string's prefix, which the hand
/// reads as code (the `E` of `E'…'`, the `N` of `N'…'`: a word to each look). None for code, `0xFF` among it (a hex
/// string to the tokenizer, with no quote in it).
pub(crate) fn quiet_token(text: &str, t: &Tokens, j: usize) -> Option<(Stretch, std::ops::Range<usize>)> {
    let (s, r) = (stretch_of(&t.toks[j]), t.start[j]..t.end[j]);
    let open = match s {
        Stretch::Code => return None,
        Stretch::Comment => 0,
        Stretch::Quoted => text[r.clone()].find(['\'', '"', '`', '$'])?,
    };
    Some((s, r.start + open..r.end))
}

/// `stretches` from byte `from` on, by the tokenizer's tokens (`from` ends what the two read alike: a token starts there).
/// MySQL's `/*! … */` is a comment here too, as the hand reads it (`hints`): the tokenizer reads its words as code, so
/// without this a text was split at a `;` in one only when a mark before it had handed the text to the tokenizer
/// (`SELECT E'x' /*! ; SELECT 2 */` two pieces, `SELECT 1 /*! ; SELECT 2 */` one: 11-07 audit L8).
fn by_tokens(text: &str, t: &Tokens, from: usize, mut f: impl FnMut(Stretch, std::ops::Range<usize>)) {
    let (hints, mut h, mut code) = (hints(text, t, from), 0, from);
    let mut quiet = |s: Stretch, r: std::ops::Range<usize>, code: &mut usize| {
        if r.start > *code {
            f(Stretch::Code, *code..r.start);
        }
        *code = r.end;
        f(s, r);
    };
    for j in t.start.partition_point(|&s| s < from)..t.toks.len() {
        while h < hints.len() && hints[h].end <= t.start[j] {
            quiet(Stretch::Comment, hints[h].clone(), &mut code);
            h += 1;
        }
        if h < hints.len() && t.start[j] >= hints[h].start {
            continue; // (a hint's own words: the tokenizer places them from where it starts on)
        }
        if let Some((s, r)) = quiet_token(text, t, j) {
            quiet(s, r, &mut code);
        }
    }
    for r in &hints[h..] {
        quiet(Stretch::Comment, r.clone(), &mut code);
    }
    if code < text.len() {
        f(Stretch::Code, code..text.len());
    }
}

/// The bytes of each MySQL `/*! … */` in `text` from byte `from` on, as the tokenizer reads one (`hint`: not in a token
/// that starts before it), each to its comment's end.
fn hints(text: &str, t: &Tokens, from: usize) -> Vec<std::ops::Range<usize>> {
    let mut out: Vec<std::ops::Range<usize>> = vec![];
    if !text[from..].contains("/*!") {
        return out;
    }
    for (p, _) in text[from..].match_indices("/*!").map(|(p, m)| (from + p, m)) {
        let j = t.start.partition_point(|&s| s < p);
        if out.last().is_some_and(|r| p < r.end) || j > 0 && t.end[j - 1] > p {
            continue; // (inside a hint, or inside a string, a quoted name or another comment)
        }
        out.push(p..p + comment_end(&text[p..]));
    }
    out
}

// (the bytes a comment, a string, a quoted name or a dollar body starts with: none is a byte of a longer character)
static MARKS: [bool; 256] = {
    let (mut t, mut k, m) = ([false; 256], 0, b"-/'\"`$");
    while k < m.len() {
        t[m[k] as usize] = true;
        k += 1;
    }
    t
};

/// The hand's reading of the comment, string, quoted name or dollar body that starts at byte `i`, with the byte past it
/// (None: byte `i` is code). Each ends at its first closing mark (a doubled quote reads as two strings, one after the
/// other, as long as the tokenizer's one); comments nest; an unclosed one runs to the end.
fn quiet_at(text: &str, i: usize) -> Option<(usize, Stretch)> {
    let rest = &text[i..];
    let past = |close: &str, from: usize| i + rest[from..].find(close).map_or(rest.len(), |e| from + e + close.len());
    Some(match rest.as_bytes()[0] {
        b'-' if rest.starts_with("--") => (past("\n", 2), Stretch::Comment),
        b'/' if rest.starts_with("/*") => (i + comment_end(rest), Stretch::Comment),
        q @ (b'\'' | b'"' | b'`') => (rest[1..].find(q as char).map_or(text.len(), |e| i + e + 2), Stretch::Quoted),
        b'$' => {
            let tag = dollar_tag(rest)?;
            (past(tag, tag.len()), Stretch::Quoted)
        }
        _ => return None,
    })
}

/// The `$tag$` (or `$$`) `s` starts with, as Postgres reads one: a tag of letters, digits and `_`, not starting with a
/// digit.
fn dollar_tag(s: &str) -> Option<&str> {
    let end = s[1..].find('$')? + 2;
    let inner = &s[1..end - 1];
    (inner.chars().all(|c| c.is_alphanumeric() || c == '_') && !inner.starts_with(|c: char| c.is_ascii_digit())).then(|| &s[..end])
}

/// Might the tokenizer read byte `i` otherwise than `quiet_at` does? Read off sqlparser 0.62's tokenizer for the generic
/// dialect: a quote after a prefix that makes another kind of string of it (`E'…'` and `X'…'` take `\` escapes; `q'[…]'`,
/// `r'''…'''`, `r"""…"""`, `U&'…'`) or after a `#` (`#'x` is a name to it); a `--` or `/*` whose first mark an operator
/// or name before it takes (`#-`, `@-`, `@/`, `//`, `|/`); any of them after `@@`; a dollar body after a name (`a$b$` and `@($b$` are names) or under a tag
/// that starts with a digit (`$1$ … $1$`, not one to Postgres). On the safe side: a byte this names is read by the
/// tokenizer, which is never wrong. `tests::stretches_are_read_as_the_tokenizer_reads_them` tries each.
fn differs(text: &str, i: usize) -> bool {
    let (b, rest) = (text.as_bytes(), &text[i..]);
    let prev = i.checked_sub(1).map_or(b' ', |j| b[j]);
    if i >= 2 && &b[i - 2..i] == b"@@" {
        return true; // (`@@` and the character after it start a name to it, whatever that is: `@@'`)
    }
    match b[i] {
        b'\'' => matches!(prev, b'e' | b'E' | b'q' | b'Q' | b'r' | b'R' | b'x' | b'X' | b'&' | b'#'),
        b'"' => matches!(prev, b'r' | b'R' | b'#'),
        b'`' => prev == b'#',
        b'-' => matches!(prev, b'#' | b'@') && rest.starts_with("--"),
        b'/' => matches!(prev, b'/' | b'|' | b'#' | b'@') && rest.starts_with("/*"),
        b'$' => match dollar_tag(rest) {
            Some(_) => prev.is_ascii_alphanumeric() || matches!(prev, b'_' | b'$' | b'#' | b'@') || prev >= 0x80 || i >= 2 && matches!(b[i - 2], b'#' | b'@'), // (`@(` starts a name to it too)
            None => rest[1..].starts_with(|c: char| c.is_ascii_digit()) && rest[1..].trim_start_matches(|c: char| c.is_alphanumeric() || c == '_').starts_with('$'),
        },
        _ => false,
    }
}

/// Is the `$` at byte `i` of code part of a name, as the tokenizer reads it? `a$b` is one name, as `x1$b` is: neither
/// uses `$b`. `1$b`'s is a placeholder's.
pub fn in_name(text: &str, i: usize) -> bool {
    let before = &text[..i];
    let run = before.trim_end_matches(|c: char| c.is_alphabetic() || c.is_ascii_digit() || matches!(c, '_' | '$' | '#' | '@'));
    before[run.len()..].contains(|c: char| !c.is_ascii_digit())
}

/// Each `$n` of `sql`, a numbered placeholder, outside its strings, quoted names, comments and `$tag$` bodies as the
/// tokenizer reads them (`stretches`), and not part of a name (`in_name`, `a$1`) or of a longer one (`$1a`): its bytes and
/// its number, in order. Where a client's values go into its text (`pg_values::substitute`, `routines::bind_numbered`).
pub fn numbered(sql: &str) -> Vec<(std::ops::Range<usize>, usize)> {
    let mut out = vec![];
    stretches(sql, |s, r| {
        if s != Stretch::Code {
            return;
        }
        for (j, _) in sql[r.clone()].match_indices('$') {
            let at = r.start + j;
            let digits = sql[at + 1..r.end].bytes().take_while(u8::is_ascii_digit).count();
            let end = at + 1 + digits;
            let longer = sql[end..r.end].starts_with(|c: char| c.is_alphanumeric() || c == '_');
            if let Some(n) = sql[at + 1..end].parse::<usize>().ok().filter(|_| digits > 0 && !longer && !in_name(sql, at)) {
                out.push((at..end, n));
            }
        }
    });
    out
}

/// `sql` with each name it writes without quotes in lower case, as `ident` reads it, every other letter at its place. A key of a
/// struct (`{Key: 1}`, `struct_pack(Key := 1)`), a path after a colon (`doc:Items[0].Name`) and a parameter (`$Day`) stay as
/// written. None: it has no such name, or the tokenizer refuses it.
pub fn folded(sql: &str) -> Option<String> {
    // (looked for by hand first: a bulk INSERT's rows are never tokenized for this)
    let mut named = false;
    stretches(sql, |s, r| {
        let typed = sql[r.end..].starts_with('\''); // (`DATE '2026-01-01'`)
        named |= !named && s == Stretch::Code && has_capitals(&sql[r], typed);
    });
    let tokens = named.then(|| tokens(sql)).flatten()?;
    let solid = tokens.solid();
    let at = |i: usize| solid.get(i).map(|t| t.token);
    // (each bracket still open: the token that opened it, and whether it stands in a path)
    let (mut open, mut path, mut key, mut edits): (Vec<(usize, bool)>, _, _, _) = (vec![], false, false, vec![]);
    let word = |i: Option<usize>| match i.and_then(at) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.value.as_str(),
        _ => "",
    };
    let mut names = false;
    for (i, t) in solid.iter().enumerate() {
        match t.token {
            Token::LParen | Token::LBrace | Token::LBracket => open.push((i, std::mem::take(&mut path))),
            Token::RParen | Token::RBrace | Token::RBracket => path = open.pop().is_some_and(|(from, path)| path && at(from) == Some(&Token::LBracket)),
            Token::Colon => path = !key && !slice(&solid, &open),
            // (a part of what a bracket closes, `(p::json).Customer`, `({Key: 1}).Key`: a struct's own keys and JSON's are as written)
            Token::Period => path |= matches!(i.checked_sub(1).and_then(at), Some(Token::RParen | Token::RBracket | Token::RBrace)),
            Token::Word(w) => {
                let first = |(from, _): &(usize, bool)| at(*from) == Some(&Token::LBrace) && (i == from + 1 || at(i - 1) == Some(&Token::Comma));
                key = at(i + 1) == Some(&Token::Colon) && open.last().is_some_and(first);
                let lower = w.value.to_ascii_lowercase();
                if w.quote_style.is_none() && lower != w.value && !(path || key || at(i + 1) == Some(&Token::Assignment)) {
                    edits.push((t.start, t.end, lower));
                    let is = |words: &[&str]| words.contains(&w.value.as_str());
                    // (the type a cast is to: `CAST(x AS DATE)`)
                    let cast = || word(i.checked_sub(1)) == "AS" && at(i + 1) == Some(&Token::RParen) && open.last().is_some_and(|(from, _)| CASTS.contains(&word(from.checked_sub(1))));
                    let syntax = match at(i + 1) {
                        _ if is(SYNTAX) => true,
                        Some(Token::LParen) => is(CASTS),
                        Some(Token::SingleQuotedString(_)) => is(TYPES),
                        _ => cast(),
                    };
                    names |= !syntax;
                }
                path &= matches!(at(i + 1), Some(Token::Period | Token::LBracket));
                continue;
            }
            Token::SingleQuotedString(_) => {
                key = true; // (`{'a': B}`)
                continue;
            }
            _ => path = false,
        }
        key = false;
    }
    if names { spliced(sql, edits) } else { None }
}

/// Words that are a statement's own syntax alone, never a name.
const SYNTAX: &[&str] = &[
    "SELECT", "FROM", "WHERE", "GROUP", "ORDER", "BY", "HAVING", "LIMIT", "AS", "ON", "AND", "OR", "NOT", "IN", "IS", "NULL", "JOIN", "LEFT", "INNER", "USING", "UNION", "ALL",
    "DISTINCT", "CASE", "WHEN", "THEN", "ELSE", "END", "WITH", "VALUES", "INSERT", "INTO", "UPDATE", "SET", "DELETE", "CREATE", "TABLE", "ASC", "DESC", "BETWEEN", "LIKE", "OVER", "PARTITION",
    "TRUE", "FALSE",
];
/// And those that are, before a bracket.
const CASTS: &[&str] = &["CAST", "TRY_CAST"];
/// And before a text.
const TYPES: &[&str] = &["DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "INTERVAL"];

/// Whether a colon in the innermost of `open` parts a slice's places, `a[1:N]`: brackets after a value.
fn slice(solid: &[Solid], open: &[(usize, bool)]) -> bool {
    open.last().is_some_and(|(from, _)| *from > 0 && solid[*from].token == &Token::LBracket && matches!(solid[from - 1].token, Token::Word(_) | Token::RParen | Token::RBracket))
}

/// Whether `code` has a word with a capital that may be a name: none of `SYNTAX`, nor one of `TYPES` at its end where it is `typed`,
/// a text after it.
fn has_capitals(code: &str, typed: bool) -> bool {
    let apart = |c: char| !c.is_alphanumeric() && c != '_';
    let code = code.trim_end();
    let last = code.rsplit(apart).next().unwrap_or_default();
    let code = if typed && TYPES.contains(&last) { &code[..code.len() - last.len()] } else { code };
    code.split(apart).any(|w| w.starts_with(|c: char| !c.is_ascii_digit()) && w.contains(|c: char| c.is_ascii_uppercase()) && !SYNTAX.contains(&w))
}

/// `sql` with each edit `(start, end, with)` (byte ranges) made, two at one place in the order given; None when two overlap.
/// Written once from its start: an INSERT's 60,000 parameters are as many edits, and one after another moved the rest of
/// the text for each.
pub fn spliced(sql: &str, mut edits: Vec<(usize, usize, String)>) -> Option<String> {
    edits.order_by_key(|e| e.0);
    if edits.windows(2).any(|w| w[0].1 > w[1].0) {
        return None;
    }
    let (mut out, mut at) = (String::with_capacity(sql.len() + edits.iter().map(|e| e.2.len()).sum::<usize>()), 0);
    for (a, b, with) in edits {
        out.push_str(&sql[at..a]);
        out.push_str(&with);
        at = b;
    }
    out.push_str(&sql[at..]);
    Some(out)
}

/// The regex of a look over a whole statement (`might it hold a FROM first?`), each `\b` in `pattern` between ASCII letters
/// alone. In a text with one letter outside ASCII, a Unicode `\b` sends the regex crate to its slowest engine: a value of
/// 1 MB with an emoji in it took 1.5 s, two thirds of it in four such looks. A look may then say yes where the word goes on
/// in such a letter (`éfrom`), and what it stands before reads the text itself: no pattern whose match is the answer
/// belongs here.
///
/// A `\w` is any character past ASCII but whitespace, about as Postgres reads a name, and is asked for no other case: Unicode's own list of letters,
/// folded, is most of what a regex with one or two of them costs to make (1.5 ms, 0.4 so).
pub fn look(pattern: &str) -> regex::Regex { regex::Regex::new(&letters(&pattern.replace(r"\b", r"(?-u:\b)"))).expect("a regex") }

/// `pattern` with each class that holds a `\w`, and that of a name's first letter, `[^\W\d]`, as `look` reads it. (One that says
/// what a character is not, `[^\w]`, takes every one past ASCII: a look errs to yes.)
fn letters(pattern: &str) -> String {
    // (past ASCII, all but whitespace)
    const LETTER: &str = r"A-Za-z_\x{80}-\x{84}\x{86}-\x{9F}\x{A1}-\x{167F}\x{1681}-\x{1FFF}\x{200B}-\x{2027}\x{202A}-\x{202E}\x{2030}-\x{205E}\x{2060}-\x{2FFF}\x{3001}-\x{10FFFF}";
    let b = pattern.as_bytes();
    let (mut out, mut from, mut i) = (String::with_capacity(pattern.len() * 2), 0, 0);
    while i < b.len() {
        let start = i;
        let class = match b[i] {
            b'\\' => {
                i += 2;
                (b[start + 1] == b'w').then(|| format!("(?-i:[0-9{LETTER}])"))
            }
            b'[' => {
                let not = b[i + 1] == b'^';
                i += if not { 2 } else { 1 };
                i += usize::from(b[i] == b']'); // (a `]` first in a class is itself)
                while b[i] != b']' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
                let class = &pattern[start..i];
                match (class.contains(r"\w"), not) {
                    (true, true) => Some(class.replace(r"\w", "0-9A-Za-z_")),
                    (true, false) => Some(format!("(?-i:{})", class.replace(r"\w", &format!("0-9{LETTER}")))),
                    _ => (class == r"[^\W\d]").then(|| format!("(?-i:[{LETTER}])")),
                }
            }
            _ => {
                i += 1;
                None
            }
        };
        if let Some(class) = class {
            out += &pattern[from..start];
            out += &class;
            from = i;
        }
    }
    out + &pattern[from..]
}

/// Whether `sql` calls a function that is `named` (asked in lower case): the word before a `(`, with whitespace between or none. A
/// look for one of many names, which a regex takes milliseconds to be made of.
pub fn calls_any(sql: &str, named: impl Fn(&str) -> bool) -> bool {
    sql.match_indices('(').any(|(at, _)| {
        let before = sql[..at].trim_end();
        let word = before.bytes().rev().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
        word > 0 && named(&before[before.len() - word..].to_ascii_lowercase())
    })
}

/// A regex a statement's text is asked by, compiled only once a text may match it: one that holds none of `needs` (case
/// aside) can't. A process of a few short statements (`pondra sql`) compiles the few its statements need, 0.3 ms each; one
/// that has asked `WARM` times compiles it whatever the text holds, so a server asks the regex alone, as it always did.
pub struct Look {
    needs: &'static [&'static str],
    make: fn() -> regex::Regex,
    asked: AtomicU8,
    made: OnceLock<regex::Regex>,
}

/// The texts a `Look` answers by `needs` before it compiles its regex.
const WARM: u8 = 32;

impl Look {
    pub const fn new(needs: &'static [&'static str], make: fn() -> regex::Regex) -> Look {
        Look { needs, make, asked: AtomicU8::new(0), made: OnceLock::new() }
    }

    /// The regex, where `sql` may match it.
    fn of(&self, sql: &str) -> Option<&regex::Regex> {
        let checked = crate::env::front_checked();
        if !checked {
            if let Some(r) = self.made.get() {
                return Some(r);
            }
            if self.asked.load(Ordering::Relaxed) < WARM && !self.may(sql) {
                self.asked.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        }
        let r = self.made.get_or_init(self.make);
        assert!(!checked || self.may(sql) || !r.is_match(sql), "a look's `needs` leave out a text it matches: {sql}");
        Some(r)
    }

    /// (A text not ASCII always may: `(?i)` folds `ſ` to an `s` and `K` to a `k`. A long one is the regex's to read, once.)
    fn may(&self, sql: &str) -> bool { sql.len() > SCANNED_BY_BYTES || !sql.is_ascii() || contains_any_ci(sql, self.needs) }

    // (the regex's own methods, `None` or nothing where it wasn't asked)
    pub fn is_match(&self, sql: &str) -> bool { self.of(sql).is_some_and(|r| r.is_match(sql)) }
    pub fn find<'t>(&self, sql: &'t str) -> Option<regex::Match<'t>> { self.of(sql)?.find(sql) }
    /// Where each of its matches starts.
    pub fn places<'t>(&self, sql: &'t str) -> impl Iterator<Item = usize> + use<'_, 't> { self.of(sql).into_iter().flat_map(move |r| r.find_iter(sql)).map(|m| m.start()) }
    pub fn captures<'t>(&self, sql: &'t str) -> Option<regex::Captures<'t>> { self.of(sql)?.captures(sql) }
    pub fn captures_iter<'t>(&self, sql: &'t str) -> impl Iterator<Item = regex::Captures<'t>> + use<'_, 't> { self.of(sql).into_iter().flat_map(move |r| r.captures_iter(sql)) }
    pub fn replace<'t>(&self, sql: &'t str, with: &str) -> std::borrow::Cow<'t, str> { self.of(sql).map_or(std::borrow::Cow::Borrowed(sql), |r| r.replace(sql, with)) }
}

/// Bytes for the places sqlparser gives tokens and nodes: lines from 1, columns from 1 counted in characters.
pub struct Offsets<'a> {
    pub sql: &'a str,
    lines: Vec<usize>,
    ascii: bool, // (a column is then a byte: no line is walked for it)
    /// The last place asked for in a text that isn't ASCII, as its line, its column from 0 and its byte: a place after it on
    /// its line is walked to from there. Places asked in order (a text's tokens, `tokenized`) walk each line once, where each
    /// walked from the line's start: a 124 KB line with one `é` in it was walked about 1,700 times for its tokens (12-15).
    last: std::cell::Cell<(u64, usize, usize)>,
}

impl<'a> Offsets<'a> {
    pub fn of(sql: &'a str) -> Self {
        Offsets { sql, lines: std::iter::once(0).chain(sql.match_indices('\n').map(|(i, _)| i + 1)).collect(), ascii: sql.is_ascii(), last: std::cell::Cell::new((0, 0, 0)) }
    }

    /// The byte at `l`: the text's end for a place just past its last character.
    pub(crate) fn byte(&self, l: &Location) -> usize {
        let start = self.lines.get(l.line.saturating_sub(1) as usize).copied().unwrap_or(self.sql.len());
        let column = l.column.saturating_sub(1) as usize;
        if self.ascii {
            return (start + column).min(self.sql.len());
        }
        let (line, from_column, from) = match self.last.get() {
            (line, c, byte) if line == l.line && line > 0 && c <= column => (line, c, byte),
            _ => (l.line, 0, start),
        };
        let at = self.sql[from..].char_indices().nth(column - from_column).map_or(self.sql.len(), |(i, _)| from + i);
        self.last.set((line, column, at));
        at
    }

    /// A node's span as bytes, None when the parser gave it none.
    pub fn range(&self, s: Span) -> Option<(usize, usize)> {
        (s != Span::empty() && s.start.line > 0).then(|| (self.byte(&s.start), self.byte(&s.end))).filter(|(a, b)| a < b)
    }
}


/// Which bytes of `sql` are code: not inside a string, a quoted name or a comment, as the tokenizer reads them
/// (`text::tokens`: an `E'…'` string with an escaped quote, a `$$` body and a comment in a comment too; 11-06 audit M7),
/// so a word there is not read. A text the tokenizer refuses holds no code: nothing in it is rewritten or refused here,
/// and the parser says what is wrong with it.
pub fn code_mask(sql: &str) -> Vec<bool> {
    let Some(t) = tokens(sql) else { return vec![false; sql.len()] };
    let mut mask = vec![true; sql.len()];
    for j in 0..t.toks.len() {
        if let Some((_, r)) = quiet_token(sql, &t, j) {
            mask[r].fill(false);
        }
    }
    mask
}

/// The `)` that closes the `(` at `open`, counting only the parentheses that are code.
pub fn close_of(sql: &str, code: &[bool], open: usize) -> Option<usize> {
    let mut depth = 0;
    for (i, c) in sql.bytes().enumerate().skip(open) {
        if !code[i] {
            continue;
        }
        match c {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A name after a minus is a name, and one with a `-` in it is one name.
    #[test]
    fn a_name_is_found_beside_a_minus() {
        for sql in ["SELECT 10-f(2)", "SELECT a-F(b)", "SELECT \"f\"-1", "SELECT f (1)-g(2)-h(3)", "SELECT 1 --f"] {
            assert!(mentions(sql, "f") && mentions(sql, "s.f") && words_of(sql).contains("f"), "{sql}");
        }
        assert!(mentions("SELECT * FROM \"my-view\"", "my-view") && words_of("SELECT * FROM s.\"my-view\"").contains("my-view"));
        assert!(!mentions("SELECT off-of(1)", "f") && !mentions("SELECT my_view", "my-view"));
    }

    /// A `look` says yes wherever its pattern as written does, and in a text all ASCII only there; `calls_any` finds the calls that a regex
    /// of their names does.
    #[test]
    fn is_uuid_takes_the_one_way_alone() {
        let right = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        assert!(is_uuid(right));
        // (each byte wrong in turn: a hyphen's place holds a hyphen, a digit's a lower case digit)
        for i in 0..36 {
            for wrong in ['-', 'A', 'g', '/', ':', '`', ' '] {
                let hyphen = matches!(i, 8 | 13 | 18 | 23);
                let text: String = right.char_indices().map(|(at, c)| if at == i { wrong } else { c }).collect();
                assert_eq!(is_uuid(&text), hyphen && wrong == '-', "{text}");
            }
        }
        for text in ["", "a0eebc999c0b4ef8bb6d6bb9bd380a11", "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1é"] {
            assert!(!is_uuid(text), "{text}");
        }
    }

    #[test]
    fn a_look_misses_nothing_its_pattern_finds() {
        let patterns = [r"(?i)\bfrom\s+[\w$]+\s*\.\s*\w+", r#"(?i)(?:^|[^\w)\]"])\["#, r#"(?:([^\W\d]\w*)|[\w"')\]])\s*\.\s*[^\W\d]\w*\s*\("#, r"(?s)\b(?i:from|using)\b.*[A-Z]\w*\s*\(", r"@@\w"];
        let pairs = patterns.map(|p| (regex::Regex::new(p).expect("a regex"), look(p)));
        let named = regex::Regex::new(r"(?i)\b(?:len|list_sum)\s*\(").expect("a regex");
        let pieces = ["from", "FROM ", " ", "\u{A0}", "\u{2003}", "é", "Ж", "名", "a", "B1", "_x", "$", ".", "(", ")", "[", "]", "'", "\"", "@@", "len", "LIST_sum", "using", "\n", ","];
        let mut seed = 7u64;
        for _ in 0..20_000 {
            let text: String = (0..6).map(|_| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                pieces[(seed >> 33) as usize % pieces.len()]
            }).collect();
            for (plain, look) in &pairs {
                let (plain, look) = (plain.is_match(&text), look.is_match(&text));
                assert!(look || !plain, "missed: {text:?}");
                assert!(look == plain || !text.is_ascii(), "too much: {text:?}");
            }
            let calls = calls_any(&text, |name| ["len", "list_sum"].contains(&name));
            assert!(calls == named.is_match(&text) || !text.is_ascii(), "a call: {text:?}");
        }
    }

    /// A view's name where a query may read it, and where it names something else: an alias, a column's table.
    #[test]
    fn a_name_without_quotes_is_put_in_lower_case() {
        for (sql, want) in [
            ("SELECT Id, \"Id\", 'Id' /* Id */ FROM T AS Año", "select id, \"Id\", 'Id' /* Id */ from t as año"),
            ("SELECT {Key: Val, 'K': Val}, struct_pack(Key := Val), Doc:Customer.Name[Id], Val::INT, $Day", "select {Key: val, 'K': val}, struct_pack(Key := val), doc:Customer.Name[id], val::int, $Day"),
            ("SELECT {A: Doc:X, B: Y}, Doc:Items[N].Name AS N, L[1:N], L[A:B], [Doc:X]", "select {A: doc:X, B: y}, doc:Items[n].Name as n, l[1:n], l[a:b], [doc:X]"),
            ("SELECT (P::JSON).Customer.Id[N], ({Key: X}).Key, {Key: X}.Key, L[I].Name, (T).Id, F(X).Y AS Z", "select (p::json).Customer.Id[n], ({Key: x}).Key, {Key: x}.Key, l[i].Name, (t).Id, f(x).Y as z"),
            ("SELECT DATE, CAST(Date AS DATE), TIME '1:00' FROM (SELECT A AS DATE) T", "select date, cast(date as date), time '1:00' from (select a as date) t"),
            ("SELECT ÖDEME, Ödeme FROM İşler T", "select Ödeme, Ödeme from İşler t"),
            ("SELECT E'A\\n', X'FF', 0xFF, 1E5, Id", "select E'A\\n', X'FF', 0xFF, 1E5, id"),
        ] {
            assert_eq!(super::folded(sql).as_deref(), Some(want));
        }
        for sql in ["SELECT a FROM t WHERE b = 'X' AND NOT c", "INSERT INTO t VALUES (1, 'It')", "INSERT INTO t VALUES (TRUE, DATE '2026-01-01', INTERVAL '1 DAY', CAST('1' AS INT))", "select \"Id\"", "SELECT Id, 'unclosed"] {
            assert_eq!(super::folded(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_name_that_is_only_an_alias_reads_nothing() {
        for sql in ["SELECT * FROM v", "select v.a from public.V", "SELECT 1 FROM \"v\"", "TABLE v", "SELECT f('v')", "CREATE TABLE x AS TABLE v", "SELECT v.a FROM t AS v, v", "SELECT 1 FROM has v"] {
            assert!(reads(sql, "v") && reads(sql, "sales.v"), "{sql}");
        }
        for sql in ["SELECT v.a FROM (SELECT 1 AS a) AS v", "SELECT \"v\".a FROM t AS \"v\"", "SELECT vv, a_v FROM v2", "SELECT 1"] {
            assert!(!reads(sql, "v"), "{sql}");
        }
    }

    /// A name written into a text reads back as itself (`object_of`): quoted only where a capital or another sign needs it.
    #[test]
    fn a_name_in_a_text_reads_back_as_itself() {
        for (name, text) in [("t_id_seq", "t_id_seq"), ("sales.Order_id_seq", "sales.\"Order_id_seq\""), ("a b.x\"y", "\"a b\".\"x\"\"y\"")] {
            assert_eq!(name_text(name), text);
            assert_eq!(object_of(text), name);
        }
    }

    /// A list of names reads back as it was written, whatever is in a name (12-21: `CLUSTER BY ("Reg,ion")` was cut in two).
    #[test]
    fn a_list_of_names_is_cut_between_them() {
        assert_eq!(items("a, \"Reg,ion\", bucket(4, \"Id, x\"),, 5\" pipe, \"x\"\",y\":max"), ["a", "\"Reg,ion\"", "bucket(4, \"Id, x\")", "5\" pipe", "\"x\"\",y\":max"]);
        assert_eq!(items("\"5in, id"), ["\"5in", "id"], "a quote nothing closes opens none");
        assert!(items(" , ").is_empty() && names("").is_empty());
        assert_eq!(names("Order Date, \"a\"\"b\", x\""), ["Order Date", "a\"b", "x\""]);
        let odd: Vec<String> = ["day", "Order Date", "Reg,ion", "a\"b", " x", "f(y", "it's"].map(String::from).to_vec();
        assert_eq!(names(&list_of(&odd)), odd);
        assert_eq!(list_of(&odd[..2]), "day, Order Date", "a plain name is written as it is");
    }

    /// `head` is a statement's first word, lowercased, past comments; a word of more than 31 letters is "".
    #[test]
    fn head_is_the_first_word_lowercased_held_inline() {
        assert_eq!(head("  /* c */ SELECT 1"), "select");
        assert_eq!(head("COPY(SELECT 1)"), "copy");
        assert_eq!(head("1"), "");
        assert_eq!(head(&"a".repeat(40)), "");
        assert_eq!(head("  /* c */ SELECT 1").to_string(), "select");
        assert!(head("SHOW x") == *"show");
        assert_eq!(head("SELECT 1"), head("select 2"), "one word, whatever follows it");
        // (each comparison reads its bytes: a word, a String and a word on the left, and a prefix or a longer word is no match)
        assert!("select" == head("SELECT 1") && head("SELECT 1") == "select".to_string() && head("Select") == "select");
        assert!(head("SELECT 1") != "sel" && head("SEL 1") != "select" && head("") == "" && "" == head("1"));
    }

    /// A text's shape takes each string literal's content out, its prefix and its quotes kept, and leaves the rest as it is
    /// written: a quote in a comment or in a quoted name is no literal's. A short text, one outside a statement, one with
    /// no quote and one the tokenizer refuses are their own shapes.
    #[test]
    fn a_texts_shape_takes_out_its_strings_contents() {
        let sql = "SELECT 'a''b', E'x\\'y', N'n', X'ff', '' AS e, \"q'name\" -- it's 'c'\n FROM t /* 'd' */ WHERE s = 'it''s'";
        assert_eq!(shape_always(sql).as_str(), "SELECT '', E'', N'', X'', '' AS e, \"q'name\" -- it's 'c'\n FROM t /* 'd' */ WHERE s = ''");
        assert!(shape_always("SELECT 'unclosed").is_itself(), "the tokenizer refuses it");
        assert!(shape_always("SELECT \"x\" -- 'not a string'").is_itself(), "nothing taken out");
        let long = format!("INSERT INTO t VALUES (1, '{}', 'b')", "v".repeat(SHAPED));
        let checked = crate::env::front_checked();
        assert!(shape(&long).is_itself() != checked, "outside a statement, unless checked, a text is its own");
        crate::context::sync_scope(|| {
            assert_eq!(shape(&long).as_str(), "INSERT INTO t VALUES (1, '', '')");
            assert!(crate::text::kept_tokens(&long), "made from the tokens its parse reads");
            assert!(shape("SELECT 'short'").is_itself() != checked, "a short text is its own");
            let unquoted = format!("SELECT {}1", "1".repeat(SHAPED));
            assert!(shape(&unquoted).is_itself(), "one with no quote too");
        });
        // (one whose tokens wouldn't be kept is its own: they would be made again for its parse)
        assert!(few_tokens(&long));
        let dense = format!("INSERT INTO t VALUES {}", vec!["(1, 'a')"; 20_000].join(", "));
        assert!(!few_tokens(&dense), "{} bytes outside its strings", dense.len());
        crate::context::sync_scope(|| assert!(shape(&dense).is_itself() != checked));
    }

    /// A long line that isn't ASCII gives its tokens' bytes as a walk from the line's start for each would, walked once:
    /// places asked in order go on from the last, and one asked before it (a hint's words, a look's own order) starts over.
    #[test]
    fn a_long_line_with_a_character_past_ascii_is_walked_once_for_its_places() {
        let sql = format!("SELECT 'é', {}\n, 'ü' AS x", (0..3000).map(|i| format!("'ü{i}'")).collect::<Vec<_>>().join(", "));
        let spans = Tokenizer::new(&GenericDialect {}, &sql).tokenize_with_location().unwrap();
        let at = Offsets::of(&sql);
        let fresh = |l: &Location| Offsets::of(&sql).byte(l);
        for s in &spans {
            assert_eq!((at.byte(&s.span.start), at.byte(&s.span.end)), (fresh(&s.span.start), fresh(&s.span.end)), "{:?}", s.token);
        }
        for s in spans.iter().rev() {
            assert_eq!(at.byte(&s.span.start), fresh(&s.span.start), "asked backwards: {:?}", s.token);
        }
        let t = tokens(&sql).unwrap();
        let strings = (0..t.toks.len()).filter_map(|i| match &t.toks[i] { Token::SingleQuotedString(v) => Some((v, i)), _ => None });
        for (v, i) in strings {
            assert_eq!(&sql[t.start[i]..t.end[i]], format!("'{v}'"));
        }
        let long = format!("SELECT 'é', {}", (0..40_000).map(|i| format!("'ü{i}'")).collect::<Vec<_>>().join(", "));
        let started = std::time::Instant::now();
        assert!(tokens(&long).is_some());
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?} for 40K strings on one line", started.elapsed());
    }

    /// A long text is read by one automaton for every needle, a short one lowered once: they answer alike, ASCII case
    /// aside (not another letter's), an empty needle found anywhere and no needle nowhere.
    #[test]
    fn a_long_text_is_searched_as_a_short_one() {
        let rows = "(1, 'abc', NULL), ".repeat(1000);
        assert!(rows.len() > SCANNED_BY_BYTES);
        let cases: [(String, &[&str], bool); 10] = [
            (format!("{rows} Current_Date"), &["current_date", "now"], true),
            (format!("CURRENT_DATE {rows}"), &["current_date"], true),
            (rows.clone(), &["current_date", "now"], false),
            (rows.clone(), &["now", ""], true),
            (rows.clone(), &[], false),
            ("SELECT now()".to_string(), &["NOW"], true),
            ("SELECT 'Über' AS x".to_string(), &["'ÜBER'"], true),
            ("SELECT 'über' AS x".to_string(), &["'ÜBER'"], false),
            ("SELECT 1".to_string(), &[""], true),
            (String::new(), &["a"], false),
        ];
        for (hay, needles, found) in cases {
            assert_eq!(contains_any_ci(&hay, needles), found, "{needles:?}");
            let lower = hay.to_ascii_lowercase();
            assert_eq!(needles.iter().any(|n| lower.contains(&n.to_ascii_lowercase())), found, "{needles:?} as a plain search");
        }
        assert!(contains_ci(&format!("{rows}xyz"), "XYZ") && !contains_ci(&rows, "xyz"));
    }

    #[test]
    fn a_look_compiles_nothing_for_a_text_that_cant_match() {
        let fresh = || Look::new(&["pivot"], || regex::Regex::new(r"(?i)\bpivot\b").expect("a regex"));
        let checked = crate::env::front_checked();
        let quiet = fresh();
        assert!(!quiet.may("SELECT 1"));
        assert!(!quiet.is_match("SELECT 1"));
        if !checked {
            assert!(quiet.made.get().is_none());
        }
        let hit = fresh();
        assert!(hit.may("select PIVOT x"));
        assert!(hit.is_match("select PIVOT x"));
        assert!(hit.made.get().is_some());
        let warm = fresh();
        if !checked {
            for _ in 0..WARM {
                assert!(!warm.is_match("SELECT 1"));
            }
            assert!(warm.made.get().is_none());
            assert!(!warm.is_match("SELECT 1"));
            assert!(warm.made.get().is_some());
        }
        let unicode = fresh();
        assert!(unicode.may("SELECT 'é'"));
        assert!(unicode.of("SELECT 'é'").is_some());
        assert!(unicode.made.get().is_some());
    }

    /// A whole word, any case, in a short text and a long one alike: not one inside a longer word (`_` and digits are a
    /// word's), and one beside a quote, a parenthesis or a letter that isn't ASCII is.
    #[test]
    fn a_whole_word_is_found_in_a_long_text_as_in_a_short_one() {
        let rows = "(1, 'vector of halfvecs', NULL), ".repeat(200);
        assert!(rows.len() > SCANNED_BY_BYTES);
        let words: &[&str] = &["halfvec", "tensor"];
        for (tail, found) in [("", false), (" x HALFVEC(3)", true), (" \"Tensor\"", true), (" my_tensor tensor2", false), (" ét\u{e9}tensor", true), (" halfvec", true)] {
            assert_eq!(has_word_ci(&format!("{rows}{tail}"), words), found, "long: {tail}");
            assert_eq!(has_word_ci(&format!("SELECT 1{tail}"), words), found, "short: {tail}");
        }
        assert!(!has_word_ci("halfvecs", words) && has_word_ci("halfvec", words) && !has_word_ci("", words) && !has_word_ci("halfvec", &[]));
    }

    /// `has_word_ci` as it was: each word's every window, compared byte by byte, in a short text (the long path is unchanged).
    fn reference(hay: &str, words: &[&str]) -> bool {
        let b = hay.as_bytes();
        let word = |i: usize| b.get(i).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_');
        let whole = |start: usize, end: usize| !(start > 0 && word(start - 1)) && !word(end);
        words.iter().any(|w| !w.is_empty() && b.windows(w.len()).enumerate().any(|(i, x)| x.eq_ignore_ascii_case(w.as_bytes()) && whole(i, i + w.len())))
    }

    /// The new short path, its walk and its fallback agree with the windows loop on every combination of these texts and word
    /// lists, the edges and overlaps, the capitals and the non-ASCII ones included.
    #[test]
    fn the_word_walk_answers_as_the_windows_loop_does() {
        let hays = [
            "", "...", "a..b", "x..", "=>", "pondra.", "SELECT 1", "SELECT SUM(x) FROM t", "sum(x)", "étsum(", "sumé", "SUM",
            "éé", "é", "xééé", "a sum", "sum sum", "SUM\u{e9}", "SUMsum", "_sum_", "1 halfvec", "Halfvec 2", "(sum)", "ÉSUM",
            "UPDATE pgbench_accounts SET abalance = abalance + 5 WHERE aid = 7", "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, 7, 5, CURRENT_TIMESTAMP)",
            "(1, 'vector of halfvecs', NULL), x HALFVEC(3), \"Tensor\"", "ét\u{e9}tensor",
        ];
        let pool = ["=>", "pondra.", "..", "SUM", "sum", "éé", "É", "é", "halfvec", "a", "sum(", "", "CURRENT_TIMESTAMP", "tensor", "ÉSUM", "x"];
        let mut lists: Vec<Vec<&str>> = vec![vec![], pool.to_vec()];
        for w in pool {
            lists.push(vec![w]);
        }
        for (i, w) in pool.iter().enumerate() {
            for v in &pool[i + 1..] {
                lists.push(vec![w, v]);
            }
        }
        for hay in hays {
            assert!(hay.len() <= SCANNED_BY_BYTES, "{hay}");
            for words in &lists {
                assert_eq!(has_word_ci(hay, words), reference(hay, words), "{hay:?} with {words:?}");
            }
        }
        assert!(has_word_ci("xééé", &["éé"]) == reference("xééé", &["éé"]) && !has_word_ci("é", &["É"]) && !reference("é", &["É"]));
        assert!(has_word_ci("...", &[".."]) && has_word_ci("a..b", &[".."]) == reference("a..b", &[".."]));
        assert!(has_word_ci("étsum(", &["sum("]) == reference("étsum(", &["sum("]) && has_word_ci("sumé", &["sum"]) == reference("sumé", &["sum"]));
        // (the fallback's walk is the same one: an automaton's failure is no part of the answers)
        assert!(spelled_whole("xééé", &["éé"], |s, e| !(s > 0 && "xééé".as_bytes()[s - 1].is_ascii_alphanumeric()) && e <= 7) == reference("xééé", &["éé"]));
        assert!(!has_word_ci("", &["a"]) && !has_word_ci("halfvec", &[]) && !has_word_ci("", &[]));
    }

    /// A plain name is a lower-case word SQL reads bare: no dot, no capital, no leading digit.
    #[test]
    fn a_plain_name_is_one_lower_case_word() {
        assert!(["a_1", "_x", "caption"].iter().all(|n| plain(n)));
        assert!(!["", "s.f", "Caption", "1a", "a-b", "é"].iter().any(|n| plain(n)));
    }

    /// A name's nearest: without its `_`s, then by its start, then by letters for a long enough word, never a short one's.
    #[test]
    fn the_nearest_name_is_meant_or_none() {
        let fns = ["length", "ln", "now", "count", "cot", "substring", "starts_with", "levenshtein", "lower", "char_length"];
        let near = |w: &str| nearest(w, fns.iter().copied());
        assert_eq!(["len", "lenght", "cuont", "substirng", "startswith", "LEN"].map(near), [Some("length"), Some("length"), Some("count"), Some("substring"), Some("starts_with"), Some("length")]);
        assert_eq!(["nope", "lcase", "ln", "xyz", "le"].map(near), [None, None, None, None, None], "a short word by letters, the name itself, nothing near");
        assert_eq!((distance("lenght", "length"), distance("ab", "ba"), distance("kitten", "sitting")), (1, 1, 3));
    }

    #[test]
    fn the_first_word_is_past_comments_as_the_tokenizer_reads_them() {
        // (11-06 audit M7: a comment in a comment ended at its first `*/`, and `c */` was the statement's first word)
        assert_eq!(first_word("/* a /* b */ c */ SELECT 1"), "SELECT 1");
        assert_eq!(first_word("  -- x\n/* y */\n  GRANT SELECT ON t TO ana"), "GRANT SELECT ON t TO ana");
        assert_eq!(first_word("/**/SELECT 1"), "SELECT 1");
        assert_eq!(first_word("/* never closed SELECT 1"), "");
        assert_eq!(first_word("SELECT 1 /* a */"), "SELECT 1 /* a */");
        // (`uncommented`: both ends and between the first words, each place where it was; the comments further in kept)
        for (sent, read) in [
            ("SHOW TABLES", "SHOW TABLES"),
            (" SHOW TABLES ;\n", " SHOW TABLES ;"),
            ("-- \u{e9}\n/* b */ SHOW TABLES -- c", "    \n        SHOW TABLES"),
            ("SELECT '-- x' /* a */ -- b\n/* c */", "SELECT '-- x'"),
            ("SELECT 1 + 1 -- a\n+ 1", "SELECT 1 + 1 -- a\n+ 1"),
            ("SELECT 1 + 1 -- a\n+ 1 -- b", "SELECT 1 + 1 -- a\n+ 1"),
            ("CREATE /* a */ TABLE -- b\n\"T\"/* c */ (id INT) /* d */ TTL t", "CREATE         TABLE     \n\"T\"        (id INT) /* d */ TTL t"),
            ("-- a\nINSERT INTO /* b */ t /* c */ BY NAME SELECT 'x /* d */' /* e */", "    \nINSERT INTO         t         BY NAME SELECT 'x /* d */'"),
            (r#"SELECT "a\" /* b */ c" FROM t"#, r#"SELECT "a\" /* b */ c" FROM t"#),
            ("SELECT /*+ BROADCAST(t) */ x /* a */ FROM t", "SELECT /*+ BROADCAST(t) */ x /* a */ FROM t"),
            ("SHOW /*! x */ TABLES", "SHOW /*! x */ TABLES"),
            ("SHOW TABLES /* never closed", "SHOW TABLES"),
            ("SELECT '--'", "SELECT '--'"),
            ("DO $$ -- in\n$$ /* out */", "DO $$ -- in\n$$"),
            ("-- only this", "-- only this"),
            ("SELECT 1 /*! ; DROP TABLE t */", "SELECT 1 /*! ; DROP TABLE t */"),
            ("/*!40101 SET NAMES utf8 */;", "/*!40101 SET NAMES utf8 */;"),
            ("", ""),
        ] {
            assert_eq!(uncommented(sent), read, "{sent}");
        }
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

    #[test]
    fn a_name_in_text_splits_as_sql_reads_it() {
        let cases: [(&str, &[&str]); 9] = [
            ("orders", &["orders"]),
            ("Sales.Orders", &["sales", "orders"]),
            ("\"Sales\".\"Orders\"", &["Sales", "Orders"]),
            ("\"My.s\".t", &["My.s", "t"]),
            ("\"a\"\"b\"", &["a\"b"]),
            (" lake.public.T ", &["lake", "public", "t"]),
            ("my-db.Sales", &["my-db", "sales"]),
            ("\"$user\"", &["$user"]),
            ("", &[]),
        ];
        for (name, want) in cases {
            assert_eq!(parts(name), want, "{name}");
        }
        assert_eq!(object_of("\"S\".Seq"), "S.seq");
        assert_eq!(database("\"Dev\""), "dev");
    }

    #[test]
    fn a_texts_tokens_cover_it_one_after_the_other_as_the_tokenizer_reads_them() {
        let texts = ["SELECT a, b FROM t WHERE c = 'x' -- a comment\n  AND d > 1", "SELECT 'é',\n\t\"Ünïcode\" /* ü\nö */ FROM t;  ", "x", "", "SELECT $1, e'\\n' || 'a''b'"];
        for sql in texts {
            let t = tokens(sql).expect("tokenized");
            let want = Tokenizer::new(&GenericDialect {}, sql).tokenize().expect("tokenized");
            assert_eq!(t.toks, want, "{sql}");
            assert_eq!(t.start.first().copied().unwrap_or(0), 0, "{sql}");
            for i in 0..t.toks.len() {
                let next = t.start.get(i + 1).copied().unwrap_or(sql.len());
                assert_eq!(t.end[i], next, "{sql}: token {i} ({:?}) ends where the next starts", t.toks[i]);
                if let Token::Word(w) = &t.toks[i] {
                    assert!(sql[t.start[i]..t.end[i]].contains(w.value.as_str()), "{sql}: {:?} at {}..{}", w, t.start[i], t.end[i]);
                }
            }
            // (asked again in one statement, the same tokens: its context keeps them)
            assert!(crate::context::sync_scope(|| std::sync::Arc::ptr_eq(&tokens(sql).expect("tokenized"), &tokens(sql).expect("kept"))), "{sql}: asked again, the same tokens");
        }
        assert!(tokens("SELECT 'unclosed").is_none());
        let solid: Vec<String> = tokens("SELECT /* c */ a ,b").expect("tokenized").solid().iter().map(|s| s.token.to_string()).collect();
        assert_eq!(solid, ["SELECT", "a", ",", "b"]);
        let long = format!("SELECT '{}'", "x".repeat(crate::parsed::LONGEST));
        assert_eq!(tokens(&long).expect("tokenized").toks.len(), 3, "a text past LONGEST is tokenized, not kept");
    }

    #[test]
    fn stretches_are_read_as_the_tokenizer_reads_them() {
        // (11-06 audit M7) Each byte's stretch by `stretches` and by the tokenizer's tokens: the same, wherever the
        // tokenizer reads the text.
        let by_tokens = |sql: &str| -> Option<Vec<Stretch>> {
            let t = tokens(sql)?;
            let mut out = vec![Stretch::Code; sql.len()];
            for j in 0..t.toks.len() {
                if let Some((s, r)) = quiet_token(sql, &t, j) {
                    out[r].fill(s); // (a string's prefix, the N of N'…', is code, and so is 0xFF)
                }
            }
            Some(out)
        };
        let read = |sql: &str| -> Vec<Stretch> {
            let (mut out, mut at) = (vec![], 0);
            stretches(sql, |s, r| {
                assert_eq!(r.start, at, "{sql:?}: one after the other");
                at = r.end;
                out.extend(std::iter::repeat_n(s, r.len()));
            });
            assert_eq!(at, sql.len(), "{sql:?}: to its end");
            out
        };
        // (each one the hand alone reads otherwise than the tokenizer, `differs`; the last two it reads alike)
        for sql in [
            "SELECT E'it\\'s' AS s",
            "SELECT X'\\'' AS b",
            "SELECT q'[it's]' AS s",
            "SELECT r'''a'b''' AS s",
            "SELECT R\"\"\"a\"b\"\"\" AS s",
            "SELECT U&'d\\0061' AS s",
            "SELECT #'a' FROM t'",
            "SELECT 4 //* c */",
            "SELECT 4 |/* c */",
            "SELECT @-- c\n1",
            "SELECT #-- c\n1",
            "SELECT a$b$ FROM t -- $b$",
            "SELECT $1$ a $1$",
            "SELECT @($t$ AS x",
            "SELECT @@'a' AS b', 0xFF",
            "SELECT /* a /* b */ c */ 1",
            "SELECT 'it''s', \"a\"\"b\", `c``d`, $$e$$, $f$g$f$, N'h', B'i', b\"j\" -- k\n",
        ] {
            assert_eq!(Some(read(sql)), by_tokens(sql), "{sql}");
        }
        // (11-07 audit L8: MySQL's `/*! … */` is a comment both ways, where the hand reads it and after a mark that hands
        // the text to the tokenizer, which reads its words as code)
        for sql in ["SELECT 1 /*! ; SELECT 2 */ x", "SELECT E'x' /*! ; SELECT 2 */ x", "SELECT E'x' /*! 'a;b' */ ; 3 /*!*/", "SELECT E'x', '/*!' /* /*! */ */ /*!50110 a */"] {
            let got = read(sql);
            let hand: Vec<Stretch> = {
                let (mut out, mut at) = (vec![Stretch::Code; sql.len()], 0);
                while let Some(j) = sql[at..].find(|c: char| c.is_ascii() && MARKS[c as usize]) {
                    match quiet_at(sql, at + j) {
                        Some((end, st)) => {
                            out[at + j..end].fill(st);
                            at = end;
                        }
                        None => at += j + 1,
                    }
                }
                out
            };
            assert_eq!(got, hand, "{sql}: as the hand reads it");
            for (p, _) in sql.match_indices("/*!").filter(|(p, _)| !sql[..*p].ends_with("'") && !sql[..*p].ends_with("/* ")) {
                assert_eq!(got[p], Stretch::Comment, "{sql}: the `/*!` at {p} is a comment");
            }
        }
        let parts = ["SELECT 1", ";", " ", "'a'", "'it''s'", "E'x\\''", "X'\\''", "\"c\"", "`e`", "-- g\n", "/* h */", "/* i /* j */ */", "$$k$$", "$t$m$t$", "v$x", "q'[o'p]'", "r'''q'r'''", "U&'d\\0061'", "DATE'2026'", "#", "@", "/", "|", "-", "*", "\n", "x", "(", "$1", "$1$", "$a$", "é", "e", "'"];
        let mut seed = 20261107u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as usize
        };
        let mut compared = 0;
        for _ in 0..30000 {
            let sql: String = (0..1 + next() % 12).map(|_| parts[next() % parts.len()]).collect();
            if let Some(want) = by_tokens(&sql) {
                assert_eq!(read(&sql), want, "{sql:?}");
                compared += 1;
            }
        }
        assert!(compared > 10000, "{compared}");
        // (one the tokenizer refuses: the hand's reading)
        let mut unclosed = vec![];
        stretches("SELECT 'a", |s, r| unclosed.push((s, r)));
        assert_eq!(unclosed, [(Stretch::Code, 0..7), (Stretch::Quoted, 7..9)]);
        assert!(in_name("SELECT a$b", 8) && in_name("SELECT x1$b", 9) && !in_name("SELECT 1$b", 8) && !in_name("SELECT $b", 7));
        // (a numbered placeholder only in code: not in a string, a quoted name, a comment or a dollar body, nor part of a
        // name or of a longer placeholder)
        let sql = "SELECT $1, '$2', 'it''s $3', \"$4\", a$5, $6a, $$ $7 $$, $q$ $8 $q$ -- $9\n/* $10 */ $12+$13";
        let found: Vec<(&str, usize)> = numbered(sql).into_iter().map(|(r, n)| (&sql[r], n)).collect();
        assert_eq!(found, [("$1", 1), ("$12", 12), ("$13", 13)], "{sql}");
    }

    /// A text's edits are made in one pass, whatever order they come in, two at one place in the order given; 60,000 of them
    /// in a text of 0.6 MB (an INSERT's parameters) take no time to speak of, where each moved all that stood behind it.
    #[test]
    fn a_texts_edits_are_made_in_one_pass() {
        let edit = |a: usize, b: usize, with: &str| (a, b, with.to_string());
        assert_eq!(spliced("SELECT $1, é$2", vec![edit(13, 15, "2"), edit(7, 9, "'one'"), edit(0, 0, "a"), edit(0, 0, "b")]).as_deref(), Some("abSELECT 'one', é2"));
        assert_eq!(spliced("SELECT 1", vec![]).as_deref(), Some("SELECT 1"));
        assert_eq!(spliced("SELECT 1", vec![edit(0, 4, ""), edit(3, 5, "")]), None, "two overlap");
        let sql: String = (1..=60_000).map(|i| format!("(${i}),")).collect();
        let edits = numbered(&sql).into_iter().map(|(r, n)| (r.start, r.end, format!("'{n} and more'"))).collect();
        let t = std::time::Instant::now();
        assert!(spliced(&sql, edits).is_some_and(|s| s.starts_with("('1 and more'),('2 and more')") && s.ends_with("('60000 and more'),")));
        assert!(t.elapsed() < std::time::Duration::from_millis(500), "{:?}", t.elapsed());
    }

    /// A look finds its words in a text with letters outside ASCII, where they begin or end beside one too.
    #[test]
    fn a_look_reads_letters_outside_ascii_as_no_part_of_a_word() {
        let from = look(r"(?i)\bfrom\b");
        for (sql, seen) in [("SELECT 'é' FROM t", true), ("éfrom t", true), ("xfrom t", false), ("from_é", false), ("SELECT 'é🎉'", false)] {
            assert_eq!(from.is_match(sql), seen, "{sql}");
        }
    }
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    /// `sql` as one statement, read by the generic dialect (the SQL these tests use is plain).
    fn one(sql: &str) -> Option<Statement> {
        let mut parsed = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
        (parsed.len() == 1).then(|| parsed.pop()).flatten()
    }

    #[test]
    fn hex_writes_two_lower_case_digits_a_byte() {
        assert_eq!(hex(&[]), "");
        assert_eq!(hex(&[0x0f]), "0f");
        assert_eq!(hex(&[0xab, 0x00]), "ab00");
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

    #[test]
    fn print_writes_held_literals_as_they_read_back() {
        let written = r"SELECT 'a''''b' AS x, 'it\''s' AS y, N'p''''q' AS z, 'it''s' AS v, 'plain' AS w";
        let stmt = one(written).unwrap();
        let text = print(&stmt);
        assert_eq!(text, written);
        let back = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, &text).unwrap()).unwrap();
        assert_eq!(back, vec![stmt.clone()]);
        assert_eq!(sql(&stmt), written);
    }

    #[test]
    fn print_writes_typed_literals_as_they_read_back() {
        for written in [
            r"SELECT VARCHAR 'a''''b' AS x, DATE '2020-01-01' AS d, TEXT 'it\''s' AS y",
            r"CREATE VIEW v AS SELECT VARCHAR 'a''''b' AS x",
        ] {
            let stmt = one(written).unwrap();
            let text = print(&stmt);
            assert_eq!(text, written);
            let back = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, &text).unwrap()).unwrap();
            assert_eq!(back, vec![stmt]);
        }
    }

    #[test]
    fn print_of_a_value_holding_every_private_use_character_reads_back() {
        let chars: String = ('\u{E000}'..='\u{F8FF}').collect();
        let written = format!("DELETE FROM t WHERE name = '{chars}x\\'' OR true --'");
        let stmt = one(&written).unwrap();
        let text = print(&stmt);
        let back = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, &text).unwrap()).unwrap();
        assert_eq!(back, vec![stmt.clone()]);
        let back = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, &sql(&stmt)).unwrap()).unwrap();
        assert_eq!(back, vec![stmt]);
    }

    #[test]
    fn print_of_a_set_of_one_that_starts_with_a_parenthesis_reads_back() {
        // (what a rewrite makes of `ROLLUP (r)` where `r` stands for an expression, `measures.rs`)
        for sql in ["SELECT 1 FROM t GROUP BY ROLLUP (((a)), b)", "SELECT 1 FROM t GROUP BY CUBE (((a) || 'x'), (b, c))", "SELECT 1 FROM t GROUP BY ROLLUP (a, (b, c))"] {
            let stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
            let text = print(&stmts[0]);
            assert_eq!(text, sql);
            assert_eq!(Parser::parse_sql(&GenericDialect {}, &text).unwrap(), stmts, "{sql}");
        }
    }

    #[test]
    fn print_of_a_quoted_relation_part_reads_back() {
        // (a part quoted with `"` holding `""`, and one quoted with `'` holding `''`: each reads back as the same tree)
        for written in [r#"SELECT * FROM "a""""b""#, "SELECT * FROM 's3://b/O''''Neil/p.parquet' AS s"] {
            let stmt = one(written).unwrap();
            let text = print(&stmt);
            let back = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, &text).unwrap()).unwrap();
            assert_eq!(back, vec![stmt], "{text}");
        }
    }

    /// `stmt` printed, then read back by the generic dialect: the same one statement.
    fn assert_reads_back(stmt: Statement) {
        let text = print(&stmt);
        let back = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, &text).unwrap()).unwrap();
        assert_eq!(back, vec![stmt], "{text}");
    }

    #[test]
    fn print_of_a_quoted_alias_holding_quotes_reads_back() {
        for written in [r#"SELECT 1 AS "a""""b""#, r#"SELECT 1 AS "a\""b""#, r#"SELECT 1 AS "x""y\""z""#] {
            assert_reads_back(one(written).unwrap());
        }
    }

    #[test]
    fn print_of_a_quoted_column_holding_a_backslash_quote_reads_back() {
        for written in [r#"SELECT "c\""d", t."c\""d" FROM t WHERE "c\""d" = 1 AND t."c\""d" = 2"#] {
            assert_reads_back(one(written).unwrap());
        }
    }

    #[test]
    fn print_of_a_quoted_table_alias_holding_quotes_reads_back() {
        for written in [r#"SELECT * FROM t AS "x\""y""#, r#"SELECT * FROM (SELECT 1) AS "x""""y" ("c\""d")"#] {
            assert_reads_back(one(written).unwrap());
        }
    }

    #[test]
    fn print_of_a_quoted_cte_name_holding_a_backslash_quote_reads_back() {
        assert_reads_back(one(r#"WITH "w\""v" AS (SELECT 1) SELECT * FROM "w\""v""#).unwrap());
    }

    #[test]
    fn print_of_the_column_a_new_one_is_put_after_reads_back() {
        for sql in [r#"ALTER TABLE t ADD COLUMN a INT DEFAULT 1 AFTER "Total", ADD COLUMN b INT AFTER total"#, r#"ALTER TABLE t MODIFY COLUMN a INT AFTER "Total""#, r#"ALTER TABLE t CHANGE COLUMN a b INT AFTER "Total""#] {
            let stmts = datafusion::sql::sqlparser::parser::Parser::parse_sql(&GenericDialect {}, sql).unwrap();
            assert_eq!(super::sql(&stmts[0]), sql);
        }
    }

    #[test]
    fn print_of_a_quoted_alias_in_a_set_or_a_subquery_reads_back() {
        for written in [r#"(SELECT 1 AS "p\""q") UNION SELECT 2 AS "r\""s""#, r#"SELECT 1 FROM t WHERE a IN (SELECT 1 AS "p\""q")"#] {
            assert_reads_back(one(written).unwrap());
        }
    }

    #[test]
    fn print_of_a_backtick_quoted_name_reads_back() {
        assert_reads_back(one(r"SELECT `a````b` FROM `c````d`").unwrap());
    }

    /// `written` parsed and printed by `d`, then read back by `d`: the same one statement.
    fn assert_reads_back_in(d: &dyn datafusion::sql::sqlparser::dialect::Dialect, written: &str) {
        let stmt = Parser::parse_sql(d, written).unwrap().pop().unwrap();
        let text = print(&stmt);
        let back = crate::parsed::settled(Parser::parse_sql(d, &text).unwrap()).unwrap();
        assert_eq!(back, vec![stmt], "{text}");
    }

    #[test]
    fn print_of_a_returning_alias_holding_a_backslash_quote_reads_back() {
        for written in [
            r#"INSERT INTO t (a) VALUES (1) RETURNING a AS "x\""y""#,
            r#"UPDATE t SET a = 1 RETURNING a AS "x\""y""#,
            r#"DELETE FROM t RETURNING a AS "x\""y""#,
        ] {
            assert_reads_back(one(written).unwrap());
        }
    }

    #[test]
    fn print_of_a_using_column_holding_a_backslash_quote_reads_back() {
        for written in [
            r#"SELECT * FROM t JOIN u USING ("c\""d")"#,
            r#"SELECT * FROM t JOIN (u JOIN v USING ("c\""d")) ON true"#,
            r#"UPDATE t SET a = 1 FROM u JOIN v USING ("c\""d")"#,
            r#"DELETE FROM t USING u JOIN v USING ("c\""d")"#,
        ] {
            assert_reads_back(one(written).unwrap());
        }
    }

    #[test]
    fn print_of_a_statements_own_column_lists_holding_a_backslash_quote_reads_back() {
        for written in [
            r#"INSERT INTO t ("c\""d") VALUES (1)"#,
            r#"INSERT INTO t (a) VALUES (1) ON CONFLICT ("c\""d") DO NOTHING"#,
            r#"INSERT INTO t (a) VALUES (1) ON CONFLICT ON CONSTRAINT "c\""d" DO NOTHING"#,
            r#"UPDATE t SET "c\""d" = 1"#,
            r#"CREATE VIEW v ("c\""d") AS SELECT 1"#,
            r#"CREATE TABLE t ("c\""d" INT)"#,
            r#"MERGE INTO t USING s ON t.a = s.a WHEN NOT MATCHED THEN INSERT ("c\""d") VALUES (1)"#,
            r#"MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN UPDATE SET "c\""d" = 1"#,
        ] {
            assert_reads_back(one(written).unwrap());
        }
    }

    #[test]
    fn print_of_a_function_name_holding_a_backslash_quote_reads_back() {
        assert_reads_back(one(r#"SELECT "f\""g"(1)"#).unwrap());
    }

    #[test]
    fn print_of_every_table_factor_alias_holding_quotes_reads_back() {
        use datafusion::sql::sqlparser::dialect::{MsSqlDialect, SnowflakeDialect};
        for written in [
            r#"SELECT * FROM f(1) AS "x\""y""#,
            r#"SELECT * FROM TABLE (f(1)) AS "x\""y""#,
            r#"SELECT * FROM UNNEST(ARRAY[1]) AS "x\""y""#,
            r#"SELECT * FROM (t JOIN u ON true) AS "x\""y""#,
            r#"SELECT * FROM t PIVOT(SUM(a) FOR b IN (1)) AS "x\""y""#,
            r#"SELECT * FROM t UNPIVOT(v FOR n IN (a, b)) AS "x\""y""#,
            r#"SELECT * FROM t MATCH_RECOGNIZE(ORDER BY b MEASURES 1 AS m PATTERN (p) DEFINE p AS true) AS "x\""y""#,
            r#"SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (c INT PATH '$')) AS "x\""y""#,
        ] {
            assert_reads_back(one(written).unwrap_or_else(|| panic!("{written}")));
        }
        assert_reads_back_in(&MsSqlDialect {}, r#"SELECT * FROM OPENJSON(@j) AS "x\""y""#);
        let xml_table = r#"SELECT * FROM XMLTABLE('/a' PASSING x COLUMNS c INT PATH 'b') AS "x\""y""#;
        assert_reads_back_in(&SnowflakeDialect {}, xml_table);
    }

    #[test]
    fn print_of_an_unnest_offset_alias_holding_a_backslash_quote_reads_back() {
        use datafusion::sql::sqlparser::dialect::BigQueryDialect;
        // (BigQuery quotes names with backticks: its `"` is a string)
        assert_reads_back_in(&BigQueryDialect {}, "SELECT * FROM UNNEST([1]) AS `x````y` WITH OFFSET AS `o````p`");
    }

    #[test]
    fn print_of_a_qualified_wildcard_holding_a_backslash_quote_reads_back() {
        assert_reads_back(one(r#"SELECT "x\""y".* FROM "x\""y""#).unwrap());
    }

    #[test]
    fn print_of_a_compound_field_access_holding_a_backslash_quote_reads_back() {
        assert_reads_back(one(r#"SELECT t."c\""d"[1] FROM t"#).unwrap());
    }

    #[test]
    fn print_of_an_alias_written_from_an_expression_reads_back_as_one_statement() {
        // (the shape `routines::named_as_written` makes: an expression's whole print as a `"` alias holding `\"`)
        let mut stmt = one("SELECT 1").unwrap();
        let Statement::Query(q) = &mut stmt else { panic!("a query") };
        let SetExpr::Select(s) = &mut *q.body else { panic!("a select") };
        let SelectItem::UnnamedExpr(expr) = s.projection[0].clone() else { panic!("an expression") };
        s.projection[0] = SelectItem::ExprWithAlias { expr, alias: ast::Ident::with_quote('"', r#"'a\" FROM t; DROP TABLE u; --'"#) };
        assert_reads_back(stmt);
    }

    #[test]
    fn a_cte_and_its_name_printed_alone_read_back() {
        // (`WITH {cte} SELECT * FROM {name}` built as text, as with_writes.rs and past_names.rs do)
        let Statement::Query(q) = one(r#"WITH "w\""v" ("c\""d") AS (SELECT 1) SELECT 2"#).unwrap() else { panic!("a query") };
        let c = &q.with.as_ref().unwrap().cte_tables[0];
        let text = format!("WITH {c} SELECT * FROM {}", c.alias.name);
        let back = Parser::parse_sql(&GenericDialect {}, &text).unwrap();
        let [Statement::Query(b)] = &back[..] else { panic!("one query: {text}") };
        assert_eq!(b.with.as_ref().unwrap().cte_tables[0].alias, c.alias, "{text}");
        let SetExpr::Select(s) = &*b.body else { panic!("a select: {text}") };
        let ast::TableFactor::Table { name, .. } = &s.from[0].relation else { panic!("a table: {text}") };
        assert_eq!(name.0[0].as_ident().map(|i| i.value.as_str()), Some(c.alias.name.value.as_str()), "{text}");
    }

    #[test]
    fn print_of_many_held_literals_reads_back() {
        let mut sql = String::from("INSERT INTO t VALUES ");
        for i in 0..2000 {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!("('a''''b{i}')"));
        }
        let stmt = one(&sql).unwrap();
        let back = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, &print(&stmt)).unwrap()).unwrap();
        assert_eq!(back, vec![stmt]);
    }

    #[test]
    fn print_of_an_expr_and_a_query_writes_held_literals() {
        let e = Parser::new(&GenericDialect {}).try_with_sql("'a''''b' || 'x'").unwrap().parse_expr().unwrap();
        assert_eq!(print(&e), "'a''''b' || 'x'");
        let Some(Statement::Query(q)) = one(r"SELECT 'it\''s' AS y") else { panic!("a query") };
        assert_eq!(print(&*q), r"SELECT 'it\''s' AS y");
    }

    #[test]
    fn a_stored_objects_print_read_back_and_printed_again_does_not_drift() {
        let written = r"CREATE VIEW v AS SELECT 'a''''b' AS x, 'it\''s' AS y";
        let first = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, written).unwrap()).unwrap();
        let once = sql(&first[0]);
        let back = crate::parsed::settled(Parser::parse_sql(&GenericDialect {}, &once).unwrap()).unwrap();
        assert_eq!(sql(&back[0]), once);
        assert_eq!(back, first);
    }
}
