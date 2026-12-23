//! Other databases' statements for what Pondra writes another way, refused by name (0A000) with what to write, at
//! every door in the same words, before anything else reads them: a statement at the front (`front::expand`), a script
//! whole before any of it runs (`routines::script`, so a write tool's script, a task's or a file's is refused as
//! POST /sql refuses it), and the Postgres port's text before its variables (`pg.rs`).
//! Each would otherwise fail with the parser's words, or, for MySQL's `UPDATE … JOIN … SET`, with a column it can't see.
//!
//! A statement is matched by its words as tokens, so a string or a comment holding them is not:
//! - Snowflake's and Spark's `DESCRIBE TABLE t`; Spark's `EXPLAIN EXTENDED`, Snowflake's `EXPLAIN USING TEXT`, MySQL's
//!   `EXPLAIN FORMAT=JSON`; MySQL's, Snowflake's and Spark's `SHOW TABLES LIKE … / IN … / FROM …`; Databricks'
//!   `SHOW TABLES DROPPED` and `SHOW VOLUMES …`, and Snowflake's `SHOW TABLES HISTORY` (Pondra's `pondra.dropped`);
//! - SQL Server's `CREATE [NON]CLUSTERED INDEX`, `SET NOCOUNT ON` and its kind, `DECLARE @x`,
//!   `CROSS APPLY` and `OUTER APPLY`, and `[name]` quoting (also of a `PIVOT`'s values, `IN ([paid], …)`);
//! - MySQL's `SET @x = …`, `PREPARE p FROM '…'`, `DELETE t FROM t JOIN …`, `UPDATE t JOIN … SET …`, `REPLACE INTO`,
//!   `ALTER TABLE t CHANGE / MODIFY …` (Pondra's `ALTER COLUMN c TYPE …`, `ALTER COLUMN c AFTER b`), and `DATABASE()`,
//!   `USER()` and their kind; BigQuery's `DECLARE x TYPE DEFAULT v`;
//! - SQL Server's `OUTPUT inserted.…`, which would otherwise run with the clause left out, and `OPTION (…)`;
//! - Postgres's `FOR UPDATE … SKIP LOCKED` (a locked row is waited for, or refused at once with NOWAIT), at the front
//!   by a pass of its own (`skip_locked_pass`), and in a transaction by its locking read (`txn::lock_clause`);
//! - Snowflake's `CREATE STREAM … ON TABLE` and `FLATTEN(INPUT => …)`;
//! - DuckDB's and SQLite's `PRAGMA …`, CockroachDB's `UPSERT INTO`, and Postgres's `CREATE EXTENSION` (Pondra's
//!   INSTALL and LOAD);
//! - Postgres's `COMMIT PREPARED` and `ROLLBACK PREPARED`, whose `PREPARE TRANSACTION` isn't built here;
//! - MySQL's executable comment `/*! … */` anywhere outside a string or another comment (`text::hint`): the parser reads
//!   its words as code and Postgres and DuckDB as a comment, so `SELECT /*! 1 + */ 2` would be 3, and the `DROP` of
//!   `SELECT 1 /*! ; DROP TABLE t */` a statement of its own.
//!
//! The ones a statement's leading words name (PRAGMA, UPSERT, DESCRIBE TABLE, SHOW TABLES LIKE, SET @x, …) are entries of
//! the registry's refusals section (`REFUSED`, extension `dialect_stmts`), so the list of what is refused reads them and
//! an extension that takes their words replaces them. The clauses (APPLY, OUTPUT, OPTION, `[name]`, FLATTEN, DATABASE(),
//! the forms of a DELETE, UPDATE or ALTER TABLE) are read here, anywhere in a statement.
use crate::refusals::{Refused, Refusals, Says};
use crate::registry::BuiltIn;
use datafusion::sql::sqlparser::tokenizer::Token;
use regex::Regex;
use std::sync::LazyLock;

/// SQL Server's `SET name ON|OFF` options, which nothing here reads.
const SQL_SERVER_SETS: &[&str] = &["NOCOUNT", "ANSI_NULLS", "QUOTED_IDENTIFIER", "XACT_ABORT", "ANSI_PADDING", "ANSI_WARNINGS", "ARITHABORT", "CONCAT_NULL_YIELDS_NULL", "NUMERIC_ROUNDABORT", "IDENTITY_INSERT", "STATISTICS", "SHOWPLAN_ALL", "SHOWPLAN_XML", "IMPLICIT_TRANSACTIONS", "FMTONLY"];

/// The words for MySQL's `SET @v = …` (`set.rs` says them too, for a SET it reads).
pub(crate) fn user_variable(v: &str) -> String { format!("SET @{v} is MySQL's for a variable: here a variable is ${v} = …, and ${v} reads it") }

/// The statements refused by their leading words, each an entry of the registry's refusals section (`refusals.rs`), so
/// the list that says what is refused reads them. What each says is `headed`'s, which reads past the words (the name a
/// DESCRIBE TABLE gives, a SHOW's kind, a SET's option).
static REFUSED: &[Refused] = &[
    theirs(&["PRAGMA"], "PRAGMA table_info('orders')"),
    theirs(&["UPSERT"], "UPSERT INTO orders VALUES (1, 'new')"),
    theirs(&["COMMIT", "PREPARED"], "COMMIT PREPARED 'order-5'"),
    theirs(&["ROLLBACK", "PREPARED"], "ROLLBACK PREPARED 'order-5'"),
    theirs(&["CREATE", "EXTENSION"], "CREATE EXTENSION IF NOT EXISTS pg_trgm"),
    theirs(&["CREATE", "STREAM"], "CREATE STREAM orders_stream ON TABLE orders"),
    theirs(&["CREATE", "OR", "REPLACE", "STREAM"], "CREATE OR REPLACE STREAM orders_stream ON TABLE orders"),
    theirs(&["CREATE", "CLUSTERED"], "CREATE CLUSTERED INDEX ix ON orders (id)"),
    theirs(&["CREATE", "NONCLUSTERED"], "CREATE NONCLUSTERED INDEX ix ON orders (customer_id)"),
    theirs(&["CREATE", "UNIQUE", "CLUSTERED"], "CREATE UNIQUE CLUSTERED INDEX ix ON orders (id)"),
    theirs(&["CREATE", "UNIQUE", "NONCLUSTERED"], "CREATE UNIQUE NONCLUSTERED INDEX ix ON orders (code)"),
    theirs(&["DESC", "TABLE"], "DESC TABLE customers"),
    theirs(&["DESCRIBE", "TABLE"], "DESCRIBE TABLE customers"),
    theirs(&["EXPLAIN", "EXTENDED"], "EXPLAIN EXTENDED SELECT 1"),
    theirs(&["EXPLAIN", "FORMATTED"], "EXPLAIN FORMATTED SELECT 1"),
    theirs(&["EXPLAIN", "CODEGEN"], "EXPLAIN CODEGEN SELECT 1"),
    theirs(&["EXPLAIN", "COST"], "EXPLAIN COST SELECT 1"),
    theirs(&["EXPLAIN", "USING"], "EXPLAIN USING TEXT SELECT 1"),
    theirs(&["EXPLAIN", "FORMAT"], "EXPLAIN FORMAT=JSON SELECT 1"), // (MySQL's FORMAT=, not Pondra's FORMAT tree)
    theirs(&["SHOW", "TABLES", "LIKE"], "SHOW TABLES LIKE 'ord%'"),
    theirs(&["SHOW", "TABLES", "IN"], "SHOW TABLES IN sales"),
    theirs(&["SHOW", "TABLES", "FROM"], "SHOW TABLES FROM sales"),
    theirs(&["SHOW", "FULL", "TABLES"], "SHOW FULL TABLES LIKE 'ord%'"),
    theirs(&["SHOW", "TERSE"], "SHOW TERSE TABLES HISTORY"),
    theirs(&["SHOW", "VOLUMES"], "SHOW VOLUMES IN main.raw"),
    theirs(&["SHOW", "*", "DROPPED"], "SHOW TABLES DROPPED"),
    theirs(&["SHOW", "*", "HISTORY"], "SHOW TABLES HISTORY"),
    theirs(&["SET"], "SET @min_amount = 50"), // (MySQL's `SET @x`, SQL Server's `SET NOCOUNT ON`; any other SET is Pondra's)
    theirs(&["PREPARE", "*", "FROM"], "PREPARE by_status FROM 'SELECT id FROM orders WHERE status = ?'"),
    theirs(&["DECLARE"], "DECLARE @n INT = 5"), // (SQL Server's `DECLARE @x`, BigQuery's `DECLARE x … DEFAULT`)
    theirs(&["REPLACE", "INTO"], "REPLACE INTO orders (id, note) VALUES (1, 'refund')"),
];

/// The extension this module's refused entries are of.
const EXTENSION: &str = "dialect_stmts";

/// A refused entry of this module's, and a statement it refuses: `headed` says what.
const fn theirs(words: &'static [&'static str], example: &'static str) -> Refused {
    Refused { words, says: Says::Read(read, example), code: "0A000", extension: EXTENSION }
}

/// The extension of other databases' statements: its entries in the refusals section (`REFUSED`), in every build.
pub static DIALECT_STMTS: BuiltIn = BuiltIn {
    name: EXTENSION,
    requires: &[],
    register: |r| {
        for e in REFUSED {
            r.section_mut::<Refusals>().add(e);
        }
    },
};

/// What an entry of `REFUSED` says of `sql`, one statement: `headed`'s words.
fn read(sql: &str) -> Option<String> {
    let tokens = crate::text::tokens(sql)?.solid_tokens();
    tokens.split(|t| *t == Token::SemiColon).next().and_then(headed)
}

/// The first words of `REFUSED`'s entries, lower-cased, sorted and built once: the front's pass triggers on them (`pass`),
/// and `refusal` finds a script's statements that may be refused by them.
static HEADS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    let mut heads: Vec<&'static str> = REFUSED.iter().map(|e| e.words[0]).collect();
    (heads.sort_unstable(), heads.dedup());
    heads.into_iter().map(|h| -> &'static str { Box::leak(h.to_lowercase().into_boxed_str()) }).collect()
});

/// Whether a statement that begins `piece` may be one of `REFUSED`'s, by its first words: each entry's words against
/// them, `*` any one, and from a word that is no plain word on (a string, a quoted name, `FORMAT=JSON`) any word, so a
/// statement an entry refuses is never taken for one it doesn't. False: no entry's words begin it.
fn may_be_refused(piece: &str) -> bool {
    let words: Vec<&str> = crate::text::first_word(piece).split_whitespace().take(8).collect();
    let plain = |w: &&str| w.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    REFUSED.iter().any(|e| {
        e.words.iter().enumerate().all(|(i, want)| match words.iter().take(i + 1).all(plain) {
            true => words.get(i).is_some_and(|w| *want == "*" || w.eq_ignore_ascii_case(want)),
            false => true, // (a word up to this one isn't plain: anything from there)
        })
    })
}

/// The front's pass of this module (`passes.rs`): `refused`, triggered by MySQL's `/*!`, by a refused entry's first word,
/// and by a word or a bracket of a clause's look (`refusal`).
pub(crate) fn pass() -> crate::passes::Pass {
    let clauses = ["delete", "update", "alter", "apply", "output", "flatten", "database", "schema", "user", "current_user", "session_user", "system_user", "option", "pivot", "unpivot"];
    crate::passes::Pass {
        name: "dialect_stmts.refused",
        order: 20,
        words: HEADS.iter().copied().chain(clauses).collect(),
        marks: vec![&["/*!"], &["]", "."], &[".", "["], &["[dbo]"], &["from", "["], &["join", "["], &["into", "["], &["update", "["], &["table", "["]],
        literals: false,
        run: crate::passes::Run::Refuse(refused),
    }
}

/// Postgres's `FOR UPDATE … SKIP LOCKED`, refused by name at every door, in a transaction (`txn::lock_clause`) or not.
pub(crate) const SKIP_LOCKED: &str = "SKIP LOCKED isn't built here: a locked row is waited for, or write NOWAIT, which refuses it at once (55P03)";

/// The front's pass for SKIP LOCKED (`skip_locked`), triggered by `locked`: a statement without the word pays nothing.
pub(crate) fn skip_locked_pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "dialect_stmts.skip_locked", order: 25, words: vec!["locked"], marks: vec![], literals: false, run: crate::passes::Run::Refuse(skip_locked) }
}

/// Refused (0A000) when a statement of `sql` says SKIP LOCKED, as words (in a string or a comment, or quoted, they are not).
/// Nothing skips a locked row here, whatever the session.
fn skip_locked(sql: &str) -> anyhow::Result<()> {
    let Some(tokens) = crate::text::tokens(sql) else { return Ok(()) }; // (the parse reports it)
    match tokens.solid_refs().windows(2).any(|w| word(Some(w[0])).as_deref() == Some("SKIP") && word(Some(w[1])).as_deref() == Some("LOCKED")) {
        true => Err(crate::codes::coded("0A000", SKIP_LOCKED)),
        false => Ok(()),
    }
}

/// Refused (0A000) with what to write, when a statement of `sql` is one of these.
pub fn refused(sql: &str) -> anyhow::Result<()> {
    match refusal(sql) {
        Some(why) => Err(crate::codes::coded("0A000", why)),
        None => Ok(()),
    }
}

/// The words for MySQL's `/*! … */` (`text::hint`).
const HINT: &str = "/*! … */ is MySQL's comment that runs as code: here a comment is only a comment, as Postgres and DuckDB read it, so write its words outside the comment, or /* … */ to keep it one";

/// Refused (0A000) with `refused`'s words when `sql` holds MySQL's `/*! … */` (`text::hint`), for a look that parses a
/// text and prints it back before the front refuses it: `vars::bound` binding a `$name`, `routines::expand` writing in the
/// session's path after `USE`. The print keeps the comment's words as code and drops the comment, so the front would never
/// see it (11-07 audit M2: after `USE crm`, `SELECT /*! 1 + */ 2 AS x FROM t` answered 3 over HTTP).
pub fn hint_refused(sql: &str) -> anyhow::Result<()> {
    match crate::text::hint(sql) {
        Some(_) => Err(crate::codes::coded("0A000", HINT)),
        None => Ok(()),
    }
}

/// The words of the refusal, or None: of each statement of `sql`, a clause of another database's (`clauses`), or the
/// refusals section's entry its words begin, where it is this module's (`refusals::refusal`). A statement with none
/// of a clause's words is tokenized here not at all, and the section tokenizes only one that spells an entry's words;
/// a script none of whose statements an entry's words may begin (`may_be_refused`) isn't tokenized either (11-29 audit L7).
fn refusal(sql: &str) -> Option<String> {
    if crate::text::hint(sql).is_some() {
        return Some(HINT.to_string());
    }
    // (a clause's words, a `;` and a comment's marks looked for in the text's shape (`text::shape`): in a string they are a
    // value's, and the tokens below read none there. Checked, the text itself is read too, and must say the same)
    let shape = crate::text::shape(sql);
    let found = refusal_in(sql, shape.as_str());
    if crate::passes::checked() && !shape.is_itself() {
        assert_eq!(found, refusal_in(sql, sql), "dialect_stmts: a text's shape and the text refuse alike: {sql}");
    }
    found
}

/// `refusal`, its looks for a clause, a `;` and a comment read in `code` (the text's shape, or the text).
fn refusal_in(sql: &str, code: &str) -> Option<String> {
    static LOOK: crate::text::Look = crate::text::Look::new(&["delete", "update", "alter", "apply", "[", "]", "output", "flatten", "database", "schema", "user", "option", "pivot"], || {
        Regex::new(concat!(
            r"(?is)\bdelete\s+\w+\s+from\b|\bupdate\b[^;]*\bjoin\b[^;]*\bset\b|\balter\s+table\b[^;]*\b(?:change|modify|using)\b|\b(?:cross|outer)\s+apply\b",
            r"|\]\s*\.|\.\s*\[|\[dbo\]|\b(?:from|join|into|update|table)\s+\[",
            r"|\boutput\s+(?:inserted|deleted)\s*\.|\bflatten\s*\(\s*input\b|\b(?:database|schema|user|current_user|session_user|system_user)\s*\(\s*\)",
            r"|\boption\s*\(|\b(?:un)?pivot\b[^;]*\bin\s*\(\s*\["))
            .expect("a regex")
    });
    let clause = LOOK.is_match(code);
    if !clause && !code.contains(';') {
        return crate::refusals::refusal(sql, EXTENSION).map(|(_, why)| why); // (one statement, the front's: by its words)
    }
    // (with no comment in the text, each statement starts right after a `;` this split cuts at too, so its first words
    // lead a piece; a `;` in a string only adds pieces, and a string is no plain word, so it never differs from an entry's.
    // A `;` in a comment would cut a piece inside it: with one, the text is tokenized)
    if !clause && !code.contains("--") && !code.contains("/*") && !code.split(';').any(may_be_refused) {
        return None;
    }
    let tokens = crate::text::tokens(sql)?;
    let solid = tokens.solid();
    solid.split(|t| *t.token == Token::SemiColon).filter(|p| !p.is_empty()).find_map(|p| {
        let s: Vec<Token> = p.iter().map(|t| t.token.clone()).collect();
        let text = &sql[p[0].start..p[p.len() - 1].end];
        clause.then(|| clauses(&s)).flatten().or_else(|| crate::refusals::refusal(text, EXTENSION).map(|(_, why)| why))
    })
}

/// Where a statement starts: DuckDB's and SQLite's `PRAGMA …` (`PRAGMA table_info('t')` is `DESCRIBE t`; a setting is
/// SET and SHOW), CockroachDB's `UPSERT INTO t …` (Pondra's two upserts: a plain INSERT of a key that is there is
/// refused, so neither is read in its place) and Postgres's `CREATE EXTENSION [IF NOT EXISTS] name …` (Pondra's INSTALL
/// and LOAD, `extension.rs`, or the functions built in for the extensions most scripts ask for).
fn start(s: &[Token], first: &str) -> Option<String> {
    let w = |i: usize| word(s.get(i));
    match first {
        "PRAGMA" => {
            let name = match s.get(1) {
                Some(Token::Word(n)) => n.value.to_lowercase(),
                _ => String::new(),
            };
            // (the table between the parentheses, as written: `'orders'` or `sales.orders`)
            let table = match (s.get(2), s.iter().position(|t| *t == Token::RParen)) {
                (Some(Token::LParen), Some(close)) if close > 3 || (close == 3 && s.len() > 3) => match &s[3..close] {
                    [Token::SingleQuotedString(q)] => q.clone(),
                    inner => inner.iter().map(|t| t.to_string()).collect(),
                },
                _ => "t".to_string(),
            };
            let ours = match name.as_str() {
                "table_info" | "show" => format!("DESCRIBE {table}"),
                "show_tables" | "show_tables_expanded" => "SHOW TABLES".to_string(),
                "database_list" | "show_databases" => "SHOW DATABASES".to_string(),
                "version" => "SELECT version()".to_string(),
                _ => format!("SET {0} = … to change a setting, SHOW {0} to read it", if name.is_empty() { "name" } else { &name }),
            };
            Some(format!("PRAGMA {name} is DuckDB's and SQLite's: write {ours}"))
        }
        "UPSERT" => {
            let name = match (w(1).as_deref(), s.get(2)) {
                (Some("INTO"), Some(Token::Word(t))) => t.to_string(),
                _ => "t".to_string(),
            };
            Some(format!("UPSERT is CockroachDB's: write INSERT OR REPLACE INTO {name} …, or INSERT INTO {name} … ON CONFLICT (key) DO UPDATE SET …"))
        }
        "CREATE" if w(1).as_deref() == Some("EXTENSION") => {
            let at = if w(2).as_deref() == Some("IF") { 5 } else { 2 }; // (IF NOT EXISTS)
            let name = match s.get(at) {
                Some(Token::Word(n)) => n.value.clone(),
                _ => "name".to_string(),
            };
            let ours = match name.to_lowercase().as_str() {
                "uuid-ossp" => "gen_random_uuid() is built in".to_string(),
                "pgcrypto" => "gen_random_uuid(), digest(text, 'sha256'), sha256() and md5() are built in".to_string(),
                "plpgsql" => "a procedure's body is Pondra's own SQL script (CREATE PROCEDURE … AS BEGIN … END), with nothing to install".to_string(),
                _ => format!("a Pondra extension is installed from its file, INSTALL {name} FROM 'path or URL', then LOAD {name}"),
            };
            Some(format!("CREATE EXTENSION {name} is Postgres's: {ours}"))
        }
        _ => None,
    }
}

/// The word `t` is, upper-cased, when it is one and not quoted.
fn word(t: Option<&Token>) -> Option<String> {
    match t {
        Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_uppercase()),
        _ => None,
    }
}

/// A name as written from `i` (`a.b`), and the place after it.
fn name(s: &[Token], mut i: usize) -> (String, usize) {
    let mut parts = Vec::new();
    while let Some(Token::Word(w)) = s.get(i) {
        parts.push(w.to_string());
        i += 1;
        if s.get(i) != Some(&Token::Period) {
            break;
        }
        i += 1;
    }
    (if parts.is_empty() { "t".into() } else { parts.join(".") }, i)
}

/// A clause of another database's anywhere in the statement `s`, or a MySQL or SQL Server form of a DELETE, an UPDATE or
/// an ALTER TABLE, which are Pondra's statements with the clause.
fn clauses(s: &[Token]) -> Option<String> {
    let w = |i: usize| word(s.get(i));
    let is = |i: usize, x: &str| w(i).as_deref() == Some(x);
    let first = w(0).unwrap_or_default();
    let mut depth = 0i32; // (how deep in parentheses token `i` is)
    // (the depth just inside a `PIVOT (` or `UNPIVOT (`, with which, and just inside its `IN (`)
    let (mut pivot, mut listed): (Option<(i32, bool)>, Option<i32>) = (None, None);
    // (anywhere in it: SQL Server's APPLY, OUTPUT, OPTION and quoting of names; Snowflake's FLATTEN; MySQL's DATABASE()
    // and USER(). `t FOR SYSTEM_TIME AS OF …` is Pondra's: `past_names.rs`)
    for (i, t) in s.iter().enumerate() {
        match t {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                pivot = pivot.filter(|(d, _)| depth >= *d);
                listed = listed.filter(|d| depth >= *d);
            }
            _ => {}
        }
        if (is(i, "PIVOT") || is(i, "UNPIVOT")) && s.get(i + 1) == Some(&Token::LParen) {
            pivot = Some((depth + 1, is(i, "PIVOT")));
        }
        if pivot.is_some_and(|(d, _)| d == depth) && is(i, "IN") && s.get(i + 1) == Some(&Token::LParen) {
            listed = Some(depth + 1);
        }
        // (SQL Server's `PIVOT (… FOR status IN ([paid], [shipped]))` names the values, and `UNPIVOT (… IN ([a], [b]))` the
        // columns, in its quoting: here `[paid]` would be a list of a column)
        if let (Some(d), Some((_, values)), Token::LBracket, Some(Token::RBracket)) = (listed, pivot, t, s.get(i + 2)) {
            let bare = match s.get(i + 1) {
                Some(Token::Word(n)) if n.quote_style.is_none() => Some((n.value.clone(), format!("'{}'", n.value))),
                Some(Token::Number(n, _)) => Some((n.clone(), n.clone())),
                _ => None,
            };
            let starts = s.get(i.wrapping_sub(1)) == Some(&Token::LParen); // (the list's first: not `m[k]`, nor `([1, 2], [3])`)
            if let (true, true, Some((bare, value))) = (d == depth, starts, bare) {
                return Some(if values {
                    format!("PIVOT (… IN ([{bare}], …)) is SQL Server's: write the values themselves, IN ({value}, …)")
                } else {
                    format!("[{bare}] is SQL Server's quoting of a name: write \"{bare}\" (or the name alone)")
                });
            }
        }
        if (is(i, "CROSS") || is(i, "OUTER")) && is(i + 1, "APPLY") {
            return Some(format!("{} APPLY is SQL Server's: write CROSS JOIN LATERAL (SELECT …) AS x for CROSS APPLY, and LEFT JOIN LATERAL (SELECT …) AS x ON true for OUTER APPLY", w(i).unwrap_or_default()));
        }
        if is(i, "OUTPUT") && matches!(w(i + 1).as_deref(), Some("INSERTED" | "DELETED")) && s.get(i + 2) == Some(&Token::Period) {
            return Some(format!("OUTPUT {}.… is SQL Server's: write RETURNING and its columns at the end (RETURNING * for all of them)", w(i + 1).unwrap_or_default().to_lowercase()));
        }
        if is(i, "OPTION") && depth == 0 && s.get(i + 1) == Some(&Token::LParen) && ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE"].contains(&first.as_str()) {
            let hint = w(i + 2).unwrap_or_default();
            let more = if hint == "MAXRECURSION" { " (WITH RECURSIVE … stops when a pass adds no rows)" } else { "" };
            return Some(format!("OPTION ({hint} …) is SQL Server's hint to its planner: leave it out{more}"));
        }
        if is(i, "FLATTEN") && s.get(i + 1) == Some(&Token::LParen) && is(i + 2, "INPUT") && s.get(i + 3) == Some(&Token::RArrow) {
            return Some("FLATTEN(INPUT => …) is Snowflake's: unnest the array in the FROM (… CROSS JOIN unnest(string_to_array(tags, ',')) AS f(tag)), or unnest(json_extract(doc, '$.items')) for a JSON array".into());
        }
        // (a call, not a name being made: `CREATE FUNCTION user()`, `x.user()`)
        let called = s.get(i + 1) == Some(&Token::LParen) && s.get(i + 2) == Some(&Token::RParen) && (i == 0 || s[i - 1] != Token::Period && !matches!(word(s.get(i - 1)).as_deref(), Some("FUNCTION" | "MACRO" | "PROCEDURE")));
        if called {
            let ours = match w(i).as_deref() {
                Some("DATABASE") => Some("current_database()"),
                Some("SCHEMA") => Some("current_schema()"),
                Some("USER" | "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER") => Some("current_user (no parentheses)"),
                _ => None,
            };
            if let Some(ours) = ours {
                return Some(format!("{}() is MySQL's: write {ours}", w(i).unwrap_or_default()));
            }
        }
        // (`items[i].sku` is a subscript: after a name, `)` or `]`, a `[` is one; after a word that starts what follows
        // it, a name SQL Server quotes)
        const BEFORE_A_NAME: &[&str] = &["SELECT", "FROM", "JOIN", "WHERE", "ON", "AND", "OR", "NOT", "BY", "AS", "WHEN", "THEN", "ELSE", "CASE", "IN", "INTO",
            "UPDATE", "TABLE", "SET", "HAVING", "DISTINCT", "ALL", "RETURNING", "VALUES", "LIKE", "ILIKE", "IS", "BETWEEN", "USING", "WITH", "RETURN", "EXISTS",
            "UNION", "EXCEPT", "INTERSECT", "LIMIT", "OFFSET", "TOP", "DELETE", "INSERT", "MERGE", "VIEW", "INDEX", "APPLY", "OUTPUT", "EXEC", "EXECUTE"];
        let subscript = i > 0 && match &s[i - 1] {
            Token::RParen | Token::RBracket => true,
            Token::Word(w) => w.quote_style.is_some() || !BEFORE_A_NAME.contains(&w.value.to_uppercase().as_str()),
            _ => false,
        };
        if let (Token::LBracket, Some(Token::Word(n)), Some(Token::RBracket), false) = (t, s.get(i + 1), s.get(i + 2), subscript) {
            let dotted = s.get(i + 3) == Some(&Token::Period) || (i > 0 && s[i - 1] == Token::Period);
            let named = i > 0 && matches!(word(s.get(i - 1)).as_deref(), Some("FROM" | "JOIN" | "INTO" | "UPDATE" | "TABLE"));
            if n.quote_style.is_none() && (dotted || named || n.value.eq_ignore_ascii_case("dbo")) {
                return Some(format!("[{}] is SQL Server's quoting of a name: write \"{}\" (or the name alone)", n.value, n.value));
            }
        }
    }
    match first.as_str() {
        "DELETE" if !is(1, "FROM") && is(2, "FROM") => Some(format!("DELETE {} FROM … JOIN is MySQL's and SQL Server's: write DELETE FROM t USING other WHERE … (the join's condition in the WHERE)", name(s, 1).0)),
        "UPDATE" => {
            let set = (1..s.len()).find(|&i| is(i, "SET"))?;
            (1..set).any(|i| is(i, "JOIN")).then(|| format!("UPDATE … JOIN … SET is MySQL's: write UPDATE {} SET … FROM other WHERE … (the join's condition in the WHERE)", name(s, 1).0))
        }
        "ALTER" if is(1, "TABLE") => {
            let at = if is(2, "IF") && is(3, "EXISTS") { 4 } else { 2 };
            let (t, after) = name(s, at);
            match w(after).as_deref() {
                Some("CHANGE") => Some(format!("ALTER TABLE … CHANGE is MySQL's: write ALTER TABLE {t} RENAME COLUMN a TO b, then ALTER TABLE {t} ALTER COLUMN b TYPE type")),
                Some("MODIFY") => Some(format!("ALTER TABLE … MODIFY is MySQL's: write ALTER TABLE {t} ALTER COLUMN c TYPE type (SET NOT NULL, SET DEFAULT v; AFTER b or FIRST moves it)")),
                // (Postgres's USING on a change of type: read where it says what TYPE does by itself, `friendly::own_cast`)
                Some("ALTER") => (after..s.len()).find(|&i| is(i, "USING") && (after..i).any(|k| is(k, "TYPE")) && crate::friendly::own_cast(s, i).is_none()).map(|_| {
                    format!("ALTER COLUMN … TYPE … USING takes the column's own cast, as TYPE makes it (USING c::type): for another value write ALTER TABLE {t} ADD COLUMN new type, then UPDATE {t} SET new = …")
                }),
                _ => None,
            }
        }
        _ => None,
    }
}

/// What a statement `s` of another database's says, by its leading words (`REFUSED`'s): `start`'s, or the name, kind or
/// option past its words.
fn headed(s: &[Token]) -> Option<String> {
    let w = |i: usize| word(s.get(i));
    let is = |i: usize, x: &str| w(i).as_deref() == Some(x);
    let first = w(0)?;
    if let Some(why) = start(s, &first) {
        return Some(why);
    }
    match first.as_str() {
        "DESC" | "DESCRIBE" if is(1, "TABLE") => Some(format!("DESCRIBE TABLE is Snowflake's and Spark's: write DESCRIBE {}", name(s, 2).0)),
        "EXPLAIN" => {
            let how = w(1)?;
            match how.as_str() {
                "EXTENDED" | "FORMATTED" | "CODEGEN" | "COST" => Some(format!("EXPLAIN {how} is Spark's: write EXPLAIN VERBOSE query, or EXPLAIN ANALYZE query to run it and see its numbers")),
                "USING" => Some(format!("EXPLAIN USING {} is Snowflake's: write EXPLAIN query, or EXPLAIN FORMAT pgjson query for JSON", w(2).unwrap_or_default())),
                "FORMAT" if s.get(2) == Some(&Token::Eq) => Some(format!("EXPLAIN FORMAT={} is MySQL's: write EXPLAIN FORMAT pgjson query for JSON, or EXPLAIN FORMAT tree query", w(3).unwrap_or_default())),
                _ => None,
            }
        }
        "SHOW" => {
            let at = if is(1, "FULL") || is(1, "TERSE") { 2 } else { 1 };
            // (Databricks' `SHOW TABLES DROPPED` and volumes, Snowflake's `SHOW TABLES HISTORY`: what a DROP keeps is listed
            // in pondra.dropped, and UNDROP brings it back)
            let kinds = w(at).unwrap_or_default();
            let whose = if is(at + 1, "DROPPED") || kinds == "VOLUMES" { "Databricks'" } else { "Snowflake's" };
            if kinds == "VOLUMES" {
                let what = if is(at + 1, "DROPPED") { "SHOW VOLUMES DROPPED" } else { "SHOW VOLUMES" };
                return Some(format!("{what} is {whose}: here a volume's files are the lake's own (files/), SELECT * FROM files() lists them, and SELECT * FROM pondra.dropped WHERE kind = 'file' those deleted, with the UNDROP FILE that brings each back"));
            }
            if is(at + 1, "DROPPED") || is(at + 1, "HISTORY") {
                let how = w(at + 1).unwrap_or_default();
                return Some(format!("SHOW {kinds} {how} is {whose}: SELECT * FROM pondra.dropped lists what a DROP keeps, with the UNDROP that brings each back"));
            }
            let by = w(at + 1).filter(|_| is(at, "TABLES")).filter(|b| ["LIKE", "IN", "FROM"].contains(&b.as_str()))?;
            Some(format!("SHOW TABLES {by} … is MySQL's, Snowflake's and Spark's: SHOW TABLES lists the current schema's tables, SHOW ALL TABLES every schema's, and SELECT name FROM pondra.tables WHERE schema = 'public' AND name LIKE 'ord%' picks"))
        }
        "CREATE" => {
            let at = if is(1, "OR") && is(2, "REPLACE") { 3 } else { 1 };
            if is(at, "STREAM") && matches!(w(name(s, at + 1).1).as_deref(), Some("ON")) {
                let (t, _) = name(s, name(s, at + 1).1 + 2);
                return Some(format!("CREATE STREAM … ON TABLE is Snowflake's: here GET /watch/{t}?changes=true follows a table's changes as they commit (db.watch('{t}', changes=True) in Python)"));
            }
            let at = if is(1, "UNIQUE") { 2 } else { 1 };
            let kind = w(at).filter(|k| k == "CLUSTERED" || k == "NONCLUSTERED")?;
            Some(format!("{kind} INDEX is SQL Server's: write CREATE INDEX name ON t (columns); CLUSTER BY orders a table's rows"))
        }
        "REPLACE" if is(1, "INTO") => {
            let t = name(s, 2).0;
            Some(format!("REPLACE INTO is MySQL's: write INSERT OR REPLACE INTO {t} …, or INSERT INTO {t} … ON CONFLICT (key) DO UPDATE SET …"))
        }
        "SET" => match s.get(1) {
            Some(Token::Word(v)) if v.value.starts_with('@') && !v.value.starts_with("@@") => Some(user_variable(v.value.trim_start_matches('@'))),
            _ => {
                let option = w(1).filter(|o| SQL_SERVER_SETS.contains(&o.as_str()))?;
                (is(2, "ON") || is(2, "OFF") || option == "IDENTITY_INSERT" || option == "STATISTICS")
                    .then(|| format!("SET {option} is SQL Server's, and nothing here reads it: a setting is SET name = value, and SHOW ALL lists them"))
            }
        },
        "COMMIT" | "ROLLBACK" if is(1, "PREPARED") => Some(format!("{first} PREPARED ends a transaction that PREPARE TRANSACTION kept, which isn't built here: write {first} in the session that began it")),
        "PREPARE" if is(2, "FROM") => Some(format!("PREPARE … FROM is MySQL's: write PREPARE {} AS statement, with $1, $2 … for its ? marks", w(1).map_or("name".into(), |n| n.to_lowercase()))),
        "DECLARE" => match s.get(1) {
            Some(Token::Word(v)) if v.value.starts_with('@') => {
                let x = v.value.trim_start_matches('@');
                Some(format!("DECLARE {} is SQL Server's: write DECLARE ${x} = value, then ${x}", v.value))
            }
            Some(Token::Word(v)) if v.quote_style.is_none() && !v.value.eq_ignore_ascii_case("PARAMETER") && !(2..s.len()).any(|i| matches!(w(i).as_deref(), Some("CURSOR" | "BINARY" | "INSENSITIVE" | "ASENSITIVE" | "SCROLL"))) && (2..s.len()).any(|i| is(i, "DEFAULT")) => {
                let x = v.value.to_lowercase();
                Some(format!("DECLARE {} … DEFAULT is BigQuery's: write DECLARE ${x} = value, then ${x}", v.value))
            }
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skip_locked_is_refused_by_name_only_where_it_is_words() {
        let code = |sql: &str| skip_locked(sql).err().map(|e| crate::codes::of(&e).to_string());
        assert_eq!(code("SELECT n FROM t WHERE id = 1 FOR UPDATE SKIP LOCKED").as_deref(), Some("0A000"));
        assert_eq!(code("select n from t for share of t skip  /* c */ locked limit 1").as_deref(), Some("0A000"), "a comment between");
        for sql in ["SELECT 'skip locked'", "SELECT 1 -- skip locked", "SELECT \"skip\" locked FROM t", "SELECT skip, locked FROM t", "SELECT n FROM t FOR UPDATE NOWAIT"] {
            assert_eq!(code(sql), None, "{sql}");
        }
        assert!(crate::passes::get().refuse("SELECT n FROM t FOR UPDATE SKIP LOCKED").is_err(), "the front refuses it");
    }

    #[test]
    fn other_databases_statements_are_refused_with_what_to_write() {
        let said = |sql: &str| refusal(sql).unwrap_or_else(|| panic!("{sql}: not refused"));
        assert_eq!(said("DESC TABLE customers"), "DESCRIBE TABLE is Snowflake's and Spark's: write DESCRIBE customers");
        assert!(said("EXPLAIN EXTENDED SELECT 1").starts_with("EXPLAIN EXTENDED is Spark's: write EXPLAIN VERBOSE query"));
        assert!(said("EXPLAIN USING TEXT SELECT 1").starts_with("EXPLAIN USING TEXT is Snowflake's"));
        assert!(said("explain format=json select 1").starts_with("EXPLAIN FORMAT=JSON is MySQL's: write EXPLAIN FORMAT pgjson query"));
        assert!(said("SHOW TABLES LIKE 'ORD%' IN SCHEMA PUBLIC").contains("pondra.tables WHERE schema = 'public' AND name LIKE 'ord%'"));
        assert!(said("SHOW TABLES IN default LIKE 'orders*'").starts_with("SHOW TABLES IN …"));
        assert_eq!(said("SHOW TABLES DROPPED IN sales"), "SHOW TABLES DROPPED is Databricks': SELECT * FROM pondra.dropped lists what a DROP keeps, with the UNDROP that brings each back");
        assert!(said("show terse tables history in schema sales").starts_with("SHOW TABLES HISTORY is Snowflake's: SELECT * FROM pondra.dropped"));
        assert!(said("SHOW SCHEMAS HISTORY").starts_with("SHOW SCHEMAS HISTORY is Snowflake's"));
        assert!(said("SHOW VOLUMES DROPPED IN main.raw").starts_with("SHOW VOLUMES DROPPED is Databricks': here a volume's files are the lake's own (files/)"));
        assert!(said("SHOW VOLUMES IN main.raw").contains("SELECT * FROM pondra.dropped WHERE kind = 'file'"));
        assert!(said("CREATE NONCLUSTERED INDEX ix ON t (a) INCLUDE (b)").starts_with("NONCLUSTERED INDEX is SQL Server's"));
        assert!(said("SET NOCOUNT ON").starts_with("SET NOCOUNT is SQL Server's"));
        assert_eq!(said("SET @min_amount := 50"), "SET @min_amount is MySQL's for a variable: here a variable is $min_amount = …, and $min_amount reads it");
        assert!(said("PREPARE by_status FROM 'SELECT id FROM orders WHERE status = ?'").starts_with("PREPARE … FROM is MySQL's: write PREPARE by_status AS statement"));
        assert!(said("DECLARE @n INT = 5").starts_with("DECLARE @n is SQL Server's: write DECLARE $n = value"));
        assert!(said("DECLARE min_amt NUMERIC DEFAULT 50").starts_with("DECLARE min_amt … DEFAULT is BigQuery's: write DECLARE $min_amt = value"));
        assert!(said("DELETE t FROM t_case_402 t JOIN customers c ON c.id = t.customer_id WHERE c.country IS NULL").starts_with("DELETE t FROM … JOIN is MySQL's"));
        assert!(said("UPDATE orders o JOIN customers c ON c.id = o.customer_id SET o.tags = 'uk'").starts_with("UPDATE … JOIN … SET is MySQL's: write UPDATE orders SET … FROM other"));
        assert!(said("ALTER TABLE t_case_401 CHANGE COLUMN flag is_flagged TINYINT(1)").contains("RENAME COLUMN a TO b, then ALTER TABLE t_case_401 ALTER COLUMN b TYPE type"));
        assert!(said("ALTER TABLE s.t MODIFY note TEXT").contains("ALTER TABLE s.t ALTER COLUMN c TYPE type"));
        assert!(said("ALTER TABLE s.t ALTER COLUMN c TYPE BIGINT USING length(c)").contains("ALTER TABLE s.t ADD COLUMN new type"));
        assert!(said("ALTER TABLE t ALTER c TYPE INT USING (c::TEXT)::INT").starts_with("ALTER COLUMN … TYPE … USING takes the column's own cast"));
        assert!(said("SELECT c.name, x.id FROM customers AS c CROSS APPLY (SELECT TOP 1 o.id FROM orders AS o) AS x").starts_with("CROSS APPLY is SQL Server's: write CROSS JOIN LATERAL"));
        assert!(said("SELECT [o].[id] FROM [dbo].[orders] AS [o]").starts_with("[o] is SQL Server's quoting of a name: write \"o\""));
        let pivot = "SELECT * FROM (SELECT customer_id, status, amount FROM orders) AS src PIVOT (SUM(amount) FOR status IN ([paid], [shipped])) AS p";
        assert_eq!(said(pivot), "PIVOT (… IN ([paid], …)) is SQL Server's: write the values themselves, IN ('paid', …)");
        assert_eq!(said("SELECT * FROM s PIVOT (sum(n) FOR y IN ([2024], [2025])) p"), "PIVOT (… IN ([2024], …)) is SQL Server's: write the values themselves, IN (2024, …)");
        assert!(said("SELECT * FROM s UNPIVOT (v FOR c IN ([amount], [qty])) u").starts_with("[amount] is SQL Server's quoting of a name: write \"amount\""));
        assert!(said("SELECT 1; SET NOCOUNT ON").starts_with("SET NOCOUNT"), "any statement of a script");
        assert_eq!(said("REPLACE INTO t_case_401 (id, note) VALUES (1, 'refund')"), "REPLACE INTO is MySQL's: write INSERT OR REPLACE INTO t_case_401 …, or INSERT INTO t_case_401 … ON CONFLICT (key) DO UPDATE SET …");
        assert!(said("INSERT INTO t (a, b) OUTPUT inserted.id, inserted.b VALUES (3, N'x')").starts_with("OUTPUT inserted.… is SQL Server's: write RETURNING and its columns at the end"));
        assert!(said("DELETE FROM t OUTPUT deleted.* WHERE a = 1").starts_with("OUTPUT deleted.…"));
        assert!(said("WITH n AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM n WHERE n < 5) SELECT n FROM n OPTION (MAXRECURSION 10)").ends_with("leave it out (WITH RECURSIVE … stops when a pass adds no rows)"));
        assert_eq!(said("SELECT 1 AS x OPTION (RECOMPILE)"), "OPTION (RECOMPILE …) is SQL Server's hint to its planner: leave it out");
        assert!(said("SELECT o.id, f.value FROM orders o, LATERAL FLATTEN(INPUT => SPLIT(o.tags, ',')) f").starts_with("FLATTEN(INPUT => …) is Snowflake's: unnest the array"));
        assert_eq!(said("SELECT VERSION(), DATABASE(), CURRENT_USER()"), "DATABASE() is MySQL's: write current_database()");
        assert_eq!(said("select user()"), "USER() is MySQL's: write current_user (no parentheses)");
        assert!(said("CREATE OR REPLACE STREAM orders_stream ON TABLE orders").contains("GET /watch/orders?changes=true"));
        assert_eq!(said("commit prepared 'order-5'"), "COMMIT PREPARED ends a transaction that PREPARE TRANSACTION kept, which isn't built here: write COMMIT in the session that began it");
        assert!(said("ROLLBACK /* now */ PREPARED 'order-5'").starts_with("ROLLBACK PREPARED ends a transaction"));
        assert!(refusal("COMMIT").is_none() && refusal("ROLLBACK AND CHAIN").is_none());
    }

    #[test]
    fn pragma_upsert_and_create_extension_are_refused_with_pondras_statements() {
        let said = |sql: &str| refusal(sql).unwrap_or_else(|| panic!("{sql}: not refused"));
        let e = refused("PRAGMA table_info('orders')").unwrap_err();
        assert!(crate::codes::of(&e) == "0A000" && e.to_string() == "PRAGMA table_info is DuckDB's and SQLite's: write DESCRIBE orders", "{e:#}");
        assert!(said("-- columns\npragma show(sales.orders)").contains("write DESCRIBE sales.orders"));
        assert!(said("SELECT 1; PRAGMA show_tables").contains("write SHOW TABLES"));
        assert!(said("PRAGMA threads = 4").contains("write SET threads = … to change a setting, SHOW threads to read it"));
        assert_eq!(said("UPSERT INTO orders VALUES (5, 'new')"), "UPSERT is CockroachDB's: write INSERT OR REPLACE INTO orders …, or INSERT INTO orders … ON CONFLICT (key) DO UPDATE SET …");
        assert!(said("SELECT 1; upsert into t values (1)").starts_with("UPSERT is CockroachDB's"));
        assert!(said("CREATE EXTENSION IF NOT EXISTS pg_trgm").contains("CREATE EXTENSION pg_trgm is Postgres's: a Pondra extension is installed from its file, INSTALL pg_trgm FROM 'path or URL', then LOAD pg_trgm"));
        assert!(said(r#"create extension "uuid-ossp""#).contains("CREATE EXTENSION uuid-ossp is Postgres's: gen_random_uuid() is built in"));
        assert!(said("SELECT 1; CREATE EXTENSION pgcrypto WITH SCHEMA public").contains("digest(text, 'sha256')"));
        // (a column, a string or a comment called so is no statement)
        for sql in ["SELECT pragma FROM t -- pragma", "SELECT 'PRAGMA x'", "SELECT upsert FROM t", "SELECT 'create extension x'"] {
            assert_eq!(refusal(sql), None, "{sql}");
        }
    }

    #[test]
    fn mysqls_executable_comment_is_refused_where_the_parser_reads_it_as_code() {
        // (11-07: `SELECT /*! 1 + */ 2` was 3, and the DROP in a `/*! … */` ran as a statement of its own)
        for sql in ["SELECT /*! 1 + */ 2", "SELECT 1 AS x /*! ; DROP TABLE t */", "/*!40101 SET NAMES utf8 */", "SELECT 1 /*!*/"] {
            let e = refused(sql).unwrap_err();
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
            assert_eq!(e.to_string(), HINT, "{sql}");
        }
        for sql in ["SELECT '/*! 1 + */' AS s", "SELECT 1 -- /*! 2", "/* a /*! b */ c */ SELECT 1", "SELECT 1 /* ! */", "SELECT \"/*!\" FROM t"] {
            assert_eq!(refusal(sql), None, "{sql}");
            assert!(hint_refused(sql).is_ok(), "{sql}");
        }
        // (the looks that print a text back refuse it first, in the same words: 11-07 audit M2)
        let e = hint_refused("SELECT /*! 1 + */ 2 AS x FROM t").unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("0A000", HINT));
        let e = crate::vars::bound("SELECT /*! 1 + */ 2 AS x, $k AS k").unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("0A000", HINT));
    }

    #[test]
    fn pondras_own_statements_are_left_as_they_are() {
        for sql in [
            "DESCRIBE customers", "DESC customers", "EXPLAIN VERBOSE SELECT 1", "EXPLAIN FORMAT tree SELECT 1", "SHOW TABLES", "SHOW search_path", "SELECT 'show tables dropped' AS s", "CREATE OR REPLACE VIEW v AS SELECT 1", "CREATE OR ALTER TABLE t (a INT)",
            "CREATE UNIQUE INDEX i ON t (a)", "SET search_path = s", "SET TIME ZONE 'UTC'", "PREPARE p AS SELECT $1", "DECLARE $x = 5", "DECLARE $n BIGINT DEFAULT 3", "DECLARE PARAMETER $top BIGINT DEFAULT 3", "DECLARE c CURSOR FOR SELECT 1",
            "DECLARE c NO SCROLL CURSOR WITH HOLD FOR SELECT x DEFAULT FROM t", "DELETE FROM t USING o WHERE t.id = o.id", "UPDATE t SET a = 1 FROM o WHERE t.id = o.id",
            "UPDATE t SET a = (SELECT b FROM o JOIN p ON o.k = p.k LIMIT 1)", "ALTER TABLE t ALTER COLUMN change TYPE INT", "ALTER TABLE t ALTER COLUMN c TYPE BIGINT USING (c::BIGINT)", "ALTER TABLE t RENAME COLUMN type TO \"using\"", "ALTER TABLE t RENAME COLUMN modify TO m",
            "SELECT l[1] FROM t", "SELECT [1, 2] AS a, x.apply FROM t x", "SELECT 'CROSS APPLY' AS s", "SELECT 1 -- SET NOCOUNT ON", "SELECT a FROM t JOIN u ON t.k = u.k",
            "INSERT OR REPLACE INTO t VALUES (1)", "CREATE OR REPLACE MACRO m(x) AS x + 1", "CREATE TEMP TABLE t (a INT)", "CREATE TEMP VIEW v AS SELECT 1", "CREATE TEMP MACRO m(x) AS x + 1", "CREATE OR REPLACE TEMPORARY FUNCTION f(x INT) RETURN x", "ALTER TABLE t ADD COLUMN after INT",
            "ALTER TABLE t ADD COLUMN first INT", "ALTER TABLE t ADD COLUMN channel VARCHAR(20) AFTER note", "ALTER TABLE t ADD c INT FIRST", "ALTER TABLE t ALTER COLUMN c AFTER b", "ALTER VIEW v ALTER COLUMN c FIRST", "ALTER MATERIALIZED VIEW m ALTER c AFTER b",
            "ALTER TABLE t ALTER c FIRST", "SELECT current_user, current_database(), current_schema()", "CREATE FUNCTION user() AS 1", "SELECT flatten([[1], [2]])",
            "SELECT items[i].sku FROM t", "SELECT (l)[k].x, m[j].y FROM t", "ALTER TABLE t ADD a INT, ADD COLUMN after TEXT",
            "SELECT * FROM orders AT (TIMESTAMP => now())", "SELECT count(*) FROM past FOR SYSTEM_TIME AS OF (now())", "SELECT * FROM t FOR UPDATE", "CREATE TABLE t (a INT) WITH (option = 'x')", "INSERT INTO t (output) VALUES (1) RETURNING output",
            "SELECT * FROM s PIVOT (sum(n) FOR status IN ('paid', 'shipped')) p", "SELECT * FROM s PIVOT (sum(n) FOR l IN ([1, 2], [3])) p", "SELECT * FROM s UNPIVOT (v FOR c IN (a, b)) u",
            "SELECT * FROM s PIVOT (sum(n) FOR k IN (m[k])) p", "SELECT [x] IN ([x]) FROM t",
        ] {
            assert_eq!(refusal(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_refused_statement_after_a_semicolon_is_refused_with_or_without_a_comment() {
        let said = |sql: &str| refusal(sql).unwrap_or_else(|| panic!("{sql} not refused"));
        assert!(said("SELECT 1; DESCRIBE TABLE customers").contains("write DESCRIBE customers"));
        assert!(said("SELECT 1; /* a; b */ DESCRIBE TABLE customers").contains("write DESCRIBE customers"));
        assert!(said("SELECT 1; -- a; b\nDESCRIBE TABLE customers").contains("write DESCRIBE customers"));
        // (plain statements, whose first words are heads of refused entries: CREATE, SET and SHOW, but none of them refused)
        assert_eq!(refusal("CREATE TABLE t (a INT); SET x = 1; SHOW TABLES; SELECT 'a;b'"), None);
        // (none an entry's words may begin: the text is not tokenized)
        assert_eq!(refusal("CREATE TABLE t (a INT); INSERT INTO t VALUES (1); SHOW TABLES; SELECT 'a;b'"), None);
        for (piece, may) in [
            ("CREATE TABLE t (a INT)", false), ("INSERT INTO t VALUES (1)", false), (" SHOW TABLES", false), ("SELECT 'a", false),
            ("SHOW TABLES LIKE 'x'", true), ("\n describe table c", true), ("SET x = 1", true), ("SHOW 'a", true), ("EXPLAIN FORMAT=JSON SELECT 1", true),
            ("SHOW TABLES HISTORY", true), ("CREATE OR REPLACE STREAM s", true), ("CREATE OR REPLACE VIEW v", false),
        ] {
            assert_eq!(may_be_refused(piece), may, "{piece}");
        }
    }

    #[test]
    fn a_strings_clause_words_semicolon_and_comment_marks_refuse_nothing_in_the_shape_or_the_text() {
        // (the looks read the text's shape, its strings' content taken out: what they find there, the text says too)
        let both = |sql: &str| {
            let found = refusal_in(sql, crate::text::shape_always(sql).as_str());
            assert_eq!(found, refusal_in(sql, sql), "{sql}");
            found
        };
        for sql in [
            "INSERT INTO t VALUES ('a; DESCRIBE TABLE customers')", "INSERT INTO t VALUES ('delete a from b -- c /* d')",
            "SELECT '[dbo].x' AS s, 'update t join u set' AS u", "SELECT 'it''s; -- no' AS s FROM t", "SELECT E'a\\'; DESC TABLE c' AS s",
        ] {
            assert_eq!(both(sql), None, "{sql}");
        }
        for sql in [
            "SELECT 'x;y' AS s; DESCRIBE TABLE customers", "SELECT * FROM [dbo].[t] WHERE a = 'x;y'",
            "UPDATE t JOIN u ON t.id = u.id SET t.a = 'b;c'", "SELECT 'a -- b' AS s; -- c\nDESC TABLE customers",
        ] {
            assert!(both(sql).is_some(), "{sql}: not refused");
        }
    }
}
