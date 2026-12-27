//! Postgres's extensions that are built in here, and the statements that name them, give an owner, or say how Postgres
//! stores a table: a migration's `CREATE EXTENSION IF NOT EXISTS pgcrypto`, Rails' `enable_extension "plpgsql"`, a dump's
//! `ALTER TABLE t OWNER TO ann`, `ALTER TABLE t SET TABLESPACE fast` and `DROP TRIGGER IF EXISTS stamp ON t`. What those
//! extensions give is built in, and Pondra keeps no owners, no tablespaces and no triggers, so each statement is answered
//! with a notice and changes nothing, as DuckDB's `INSTALL json` is answered in `extension.rs`. A statement of another
//! extension is not this module's: it is refused as it was (`dialect_stmts.rs`) or left to `objects.rs`, and one that makes
//! what Pondra hasn't is refused by its words (`core_statements.rs`). `set.rs` asks `is` and answers with `said`.

use crate::codes::coded;
use crate::extension::Said;
use anyhow::Result;
use datafusion::sql::sqlparser::tokenizer::Token;

/// One of Postgres's extensions that is built in here: its name, its version (Postgres 16's, and Pondra's for `vector`), its
/// comment (`pg_available_extensions.comment`), and what is here of it, which the notice says and says honestly.
pub struct Theirs {
    pub name: &'static str,
    pub version: &'static str,
    pub comment: &'static str,
    pub gives: &'static str,
}

/// The extensions built in here. `vector` is pg_catalog.rs's too (its type and its catalog rows); it is named here as well so
/// that its words are in one place.
pub const EXTENSIONS: &[Theirs] = &[
    Theirs { name: "plpgsql", version: "1.0", comment: "PL/pgSQL procedural language", gives: "a procedure's body is Pondra's SQL script (CREATE PROCEDURE … AS BEGIN … END), and a DO block is LANGUAGE sql or python; PL/pgSQL's own code (DECLARE, IF, LOOP) does not run" },
    Theirs { name: "pgcrypto", version: "1.3", comment: "cryptographic functions", gives: "gen_random_uuid(), digest(), hmac() and gen_random_bytes(); crypt(), gen_salt() and the pgp_ functions are not here" },
    Theirs { name: "uuid-ossp", version: "1.1", comment: "generate universally unique identifiers (UUIDs)", gives: "uuid_generate_v4(); its v1, v3 and v5 are not here (uuidv7() is)" },
    Theirs { name: "vector", version: env!("CARGO_PKG_VERSION"), comment: "vector data type and ivfflat and hnsw access methods", gives: "the vector(n) type and exact nearest-neighbour search; no index" },
];

/// The kinds of object whose owner `ALTER <kind> … OWNER TO role` names, each with the tag Postgres gives its statement.
const OWNED: &[&str] = &[
    "ALTER TABLE", "ALTER FOREIGN TABLE", "ALTER VIEW", "ALTER MATERIALIZED VIEW", "ALTER SEQUENCE", "ALTER INDEX", "ALTER FUNCTION", "ALTER PROCEDURE", "ALTER ROUTINE", "ALTER AGGREGATE", "ALTER TYPE",
    "ALTER DOMAIN", "ALTER SCHEMA", "ALTER DATABASE",
];

/// The built-in extension `name` is, if it is one.
pub fn get(name: &str) -> Option<&'static Theirs> { EXTENSIONS.iter().find(|e| e.name == name) }

/// Is `name` one of the extensions built in here?
pub fn listed(name: &str) -> bool { get(name).is_some() }

/// A name as Postgres reads it: a bare word lower-cased, a quoted one as it is written. None for any other token.
pub fn name_of(t: &Token) -> Option<String> {
    match t {
        Token::Word(w) if w.quote_style.is_none() => Some(w.value.to_lowercase()),
        Token::Word(w) => Some(w.value.clone()),
        _ => None,
    }
}

/// Is `sql` one of these statements? `set.rs` asks it, and answers the statement with `said`.
pub fn is(sql: &str) -> bool { said(sql).is_some() }

/// What a statement of these comes to, or None for every other: `CREATE EXTENSION` and `COMMENT ON EXTENSION` of a built-in
/// name, `DROP EXTENSION` and `ALTER EXTENSION … UPDATE` (a name that isn't built in is refused, 42704, as Postgres words it),
/// and `ALTER <kind> … OWNER TO role` of any kind that has an owner. The words are read from the tokens, so a string or a
/// quoted name that holds them is no statement. Only a statement that begins with these words costs more than a look.
pub fn said(sql: &str) -> Option<Result<Said>> {
    let head = crate::text::head(sql);
    match head.as_str() {
        "alter" => alter(sql),
        "create" | "drop" | "comment" => {
            let words = crate::text::first_words(sql, 3);
            let word = |i: usize| words.get(i).map(String::as_str).unwrap_or_default();
            match (head.as_str(), word(1), word(2)) {
                ("create", "EXTENSION", _) => create(sql),
                ("drop", "EXTENSION", _) => drop(sql),
                ("drop", ..) => absent(sql),
                ("comment", "ON", "EXTENSION") => comment(sql),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The statement as a row naming what happened, for a host that runs SQL through the front (`pondra sql`), as `extension::row`
/// does for DuckDB's: `SELECT 'pgcrypto is built into Pondra: …' AS notice`.
pub fn row(sql: &str) -> Option<Result<String>> { said(sql).map(|r| r.map(|s| format!("SELECT '{}' AS notice", s.notice.replace('\'', "''")))) }

/// A statement's tokens, each with its place in `sql`, without whitespace, comments and the `;` at its end.
type Piece = (Token, usize, usize);

fn pieces(sql: &str) -> Option<Vec<Piece>> {
    let tokens = crate::text::tokens(sql)?;
    Some(tokens.solid().into_iter().filter(|t| !matches!(t.token, Token::EOF | Token::SemiColon)).map(|t| (t.token.clone(), t.start, t.end)).collect())
}

/// Is the piece `p` the unquoted keyword `w`?
fn word_is(p: Option<&Piece>, w: &str) -> bool { matches!(p, Some((Token::Word(x), _, _)) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w)) }

fn name_at(p: Option<&Piece>) -> Option<String> { name_of(&p?.0) }

/// The text of a piece as the statement wrote it.
fn written<'a>(sql: &'a str, p: &Piece) -> &'a str { &sql[p.1..p.2] }

/// The error for a statement that names an extension which isn't built in: 42704, as Postgres words it, and the way to have
/// one that is installed from its file.
fn missing(name: &str) -> anyhow::Error { coded("42704", format!("extension \"{name}\" does not exist {}", FROM_ITS_FILE.replace("{}", name))) }

/// What a DROP EXTENSION that finds none says of Pondra's own: `INSTALL h3 FROM '…'` made one.
const FROM_ITS_FILE: &str = "(one installed from its file goes with UNINSTALL {})";

/// A syntax error at the piece `at`, as Postgres words it (42601).
fn syntax(sql: &str, at: Option<&Piece>) -> anyhow::Error {
    match at {
        Some(p) => coded("42601", format!("syntax error at or near \"{}\"", written(sql, p))),
        None => coded("42601", "syntax error at end of input"),
    }
}

/// `CREATE EXTENSION [IF NOT EXISTS] name [WITH] [SCHEMA s] [VERSION v] [CASCADE]`, of a built-in name.
fn create(sql: &str) -> Option<Result<Said>> {
    let p = pieces(sql)?;
    let at = if word_is(p.get(2), "IF") && word_is(p.get(3), "NOT") && word_is(p.get(4), "EXISTS") { 5 } else { 2 };
    let name = name_at(p.get(at))?;
    let theirs = get(&name)?;
    // (what follows the name is read as Postgres reads it: a typo is a syntax error, not a notice)
    let mut i = at + 1 + usize::from(word_is(p.get(at + 1), "WITH"));
    while i < p.len() {
        if (word_is(p.get(i), "SCHEMA") || word_is(p.get(i), "VERSION")) && i + 1 < p.len() {
            i += 2;
        } else if word_is(p.get(i), "CASCADE") {
            i += 1;
        } else {
            return Some(Err(syntax(sql, p.get(i))));
        }
    }
    Some(Ok(Said { tag: "CREATE EXTENSION", notice: format!("{name} is built into Pondra: nothing to create ({})", theirs.gives) }))
}

/// `DROP EXTENSION [IF EXISTS] name [, …] [CASCADE | RESTRICT]`: a built-in name is a notice; another is 42704, or a notice
/// that it is skipped under IF EXISTS.
fn drop(sql: &str) -> Option<Result<Said>> {
    let p = pieces(sql)?;
    let (if_exists, mut i) = if word_is(p.get(2), "IF") && word_is(p.get(3), "EXISTS") { (true, 4) } else { (false, 2) };
    let mut names = vec![];
    loop {
        names.push(name_at(p.get(i))?);
        i += 1;
        if matches!(p.get(i), Some((Token::Comma, _, _))) {
            i += 1;
        } else {
            break;
        }
    }
    if word_is(p.get(i), "CASCADE") || word_is(p.get(i), "RESTRICT") {
        i += 1;
    }
    if i != p.len() {
        return None; // (not one of these: the parser's words for it)
    }
    let mut notes = vec![];
    for name in names {
        if listed(&name) {
            notes.push(format!("{name} is built into Pondra: its functions stay"));
        } else if if_exists {
            notes.push(format!("extension \"{name}\" does not exist, skipping {}", FROM_ITS_FILE.replace("{}", &name)));
        } else {
            return Some(Err(missing(&name)));
        }
    }
    Some(Ok(Said { tag: "DROP EXTENSION", notice: notes.join("\n") }))
}

/// `COMMENT ON EXTENSION name IS …` of a built-in name: its comment is Postgres's own, and stays as it is.
fn comment(sql: &str) -> Option<Result<Said>> {
    let p = pieces(sql)?;
    let name = name_at(p.get(3))?;
    if !listed(&name) || !word_is(p.get(4), "IS") {
        return None;
    }
    Some(Ok(Said { tag: "COMMENT", notice: format!("{name}'s comment is Postgres's own, and stays as it is: COMMENT ON EXTENSION changes nothing here") }))
}

/// `ALTER <kind> … OWNER TO role`, or `ALTER EXTENSION name UPDATE [TO v]`: the words are the last three, and the others are
/// read by what they are.
fn alter(sql: &str) -> Option<Result<Said>> {
    let p = pieces(sql)?;
    let n = p.len();
    if n >= 4 && word_is(p.get(n - 3), "OWNER") && word_is(p.get(n - 2), "TO") && matches!(p[n - 1].0, Token::Word(_)) {
        return owner(sql, &p);
    }
    match () {
        _ if word_is(p.get(1), "EXTENSION") => update(&p),
        _ if word_is(p.get(1), "VIEW") => read_by(sql, &p),
        _ => stored(sql, &p),
    }
}

/// How Postgres keeps a table, an index or a materialized view on its disk, which `ALTER … SET LOGGED`, `SET TABLESPACE x`,
/// `CLUSTER ON i`, `SET WITHOUT CLUSTER | OIDS` and `REPLICA IDENTITY …` change: no answer depends on it, and a lake's files are
/// kept its own way.
fn stored(sql: &str, p: &[Piece]) -> Option<Result<Said>> {
    let (tag, words) = [("ALTER TABLE", 2), ("ALTER INDEX", 2), ("ALTER MATERIALIZED VIEW", 3)].into_iter().find(|(tag, _)| all_are(p, 0, tag))?;
    let at = (words + 1..p.len()).rev().find(|&i| object_ok(&p[words..i]))?;
    let is = |said: &str| all_are(p, at, said);
    let whole = |n: usize| p.len() == at + n;
    let said = (is("SET LOGGED") || is("SET UNLOGGED")) && whole(2)
        || is("SET TABLESPACE") && whole(3)
        || (is("SET WITHOUT CLUSTER") || is("SET WITHOUT OIDS") || is("CLUSTER ON")) && whole(3)
        || is("REPLICA IDENTITY") && (whole(3) || is("REPLICA IDENTITY USING INDEX") && whole(5));
    said.then(|| Ok(Said { tag, notice: format!("{} is how Postgres stores it, and changes nothing here: a lake's rows are kept in files on its own storage", &sql[p[at].1..p[p.len() - 1].2]) }))
}

/// `ALTER VIEW v SET (security_invoker = true)` and `security_barrier`, and their RESET: whose rights Postgres reads a view with,
/// which are its reader's here whatever is said. One that asks for another's is refused, as CREATE VIEW refuses it.
fn read_by(sql: &str, p: &[Piece]) -> Option<Result<Said>> {
    let at = (3..p.len()).rev().find(|&i| object_ok(&p[2..i]))?;
    let reset = word_is(p.get(at), "RESET");
    if !reset && !word_is(p.get(at), "SET") || p.get(at + 1)?.0 != Token::LParen || p[p.len() - 1].0 != Token::RParen {
        return None;
    }
    let is = |o: &[Piece]| match o {
        [name] => crate::rules::said::view_is(&name_of(&name.0)?, reset.then_some("false")),
        [name, (Token::Eq, ..), value] if !reset => crate::rules::said::view_is(&name_of(&name.0)?, Some(written(sql, value))),
        _ => None,
    };
    let every = p[at + 2..p.len() - 1].split(|t| t.0 == Token::Comma).map(is).collect::<Option<Vec<bool>>>()?;
    let options = &sql[p[at].1..p[p.len() - 1].2];
    Some(match every.contains(&false) {
        true => Err(coded("0A000", format!("ALTER VIEW … {options}: a view reads with its reader's rights: use GRANT SELECT on the tables it reads, or CREATE MATERIALIZED VIEW for one who may not read them"))),
        false => Ok(Said { tag: "ALTER VIEW", notice: format!("{options} says what a view is here anyway, and changes nothing: it reads with its reader's rights") }),
    })
}

/// Are the pieces from `at` on these keywords?
fn all_are(p: &[Piece], at: usize, words: &str) -> bool { words.split(' ').enumerate().all(|(k, w)| word_is(p.get(at + k), w)) }

/// The kinds of object that Postgres has and Pondra hasn't, as DROP names them. None is ever there, so a `DROP … IF EXISTS` of
/// one finds none, as a dump taken with `--clean --if-exists` and a migration that makes its trigger again ask.
const ABSENT: &[&str] = &[
    "DROP TRIGGER", "DROP RULE", "DROP DOMAIN", "DROP AGGREGATE", "DROP OPERATOR", "DROP OPERATOR CLASS", "DROP OPERATOR FAMILY", "DROP CAST", "DROP COLLATION", "DROP CONVERSION", "DROP TABLESPACE",
    "DROP PUBLICATION", "DROP SUBSCRIPTION", "DROP EVENT TRIGGER", "DROP FOREIGN TABLE", "DROP FOREIGN DATA WRAPPER", "DROP SERVER", "DROP USER MAPPING", "DROP LANGUAGE", "DROP STATISTICS",
    "DROP TRANSFORM", "DROP ACCESS METHOD", "DROP TEXT SEARCH CONFIGURATION", "DROP TEXT SEARCH DICTIONARY", "DROP TEXT SEARCH PARSER", "DROP TEXT SEARCH TEMPLATE",
];

/// `DROP kind IF EXISTS name …` of a kind Pondra has none of (`ABSENT`).
fn absent(sql: &str) -> Option<Result<Said>> {
    let p = pieces(sql)?;
    let tag = *ABSENT.iter().filter(|tag| all_are(&p, 0, tag)).max_by_key(|tag| tag.len())?;
    let at = tag.split(' ').count();
    if !all_are(&p, at, "IF EXISTS") || p.len() < at + 3 {
        return None;
    }
    let kind = tag["DROP ".len()..].to_lowercase();
    let what = &sql[p[at + 2].1..p[p.len() - 1].2];
    Some(Ok(Said { tag, notice: format!("{kind} {what} does not exist, skipping (Pondra has none of its kind)") }))
}

/// `ALTER <kind> object OWNER TO role`: a notice that Pondra keeps no owners, and that the statement changes nothing. The object
/// is not looked for, as it changes nothing either way.
fn owner(sql: &str, p: &[Piece]) -> Option<Result<Said>> {
    let n = p.len();
    let tag: &'static str = *OWNED.iter().filter(|tag| tag.split(' ').enumerate().all(|(k, w)| word_is(p.get(k), w))).max_by_key(|tag| tag.split(' ').count())?;
    let words = tag.split(' ').count();
    if n < words + 3 {
        return None;
    }
    let object = &p[words..n - 3];
    if !object_ok(object) {
        return None; // (an action beside it, as `ADD c int, OWNER TO ann` is: not one of these)
    }
    let (start, end) = (object.first()?.1, object.last()?.2);
    Some(Ok(Said {
        tag,
        notice: format!("Pondra keeps no owners: {tag} {} OWNER TO {} changes nothing (what a role may do is what GRANT gave it)", &sql[start..end], written(sql, &p[n - 1])),
    }))
}

/// An object as an ALTER names it, before its owner: `[IF EXISTS] [ONLY] name [. name …] [(arguments)]`, and nothing after.
/// So `ADD c int,` or `RENAME owner` in front of `OWNER TO` is an action, and not an object.
fn object_ok(o: &[Piece]) -> bool {
    let mut i = if word_is(o.first(), "IF") && word_is(o.get(1), "EXISTS") { 2 } else { 0 };
    if word_is(o.get(i), "ONLY") && o.len() > i + 1 {
        i += 1;
    }
    if !matches!(o.get(i), Some((Token::Word(_), _, _))) {
        return false;
    }
    i += 1;
    while matches!(o.get(i), Some((Token::Period, _, _))) && matches!(o.get(i + 1), Some((Token::Word(_), _, _))) {
        i += 2;
    }
    if matches!(o.get(i), Some((Token::LParen, _, _))) {
        match o.iter().rposition(|x| matches!(x.0, Token::RParen)) {
            Some(close) if close > i => i = close + 1,
            _ => return false,
        }
    }
    i == o.len()
}

/// `ALTER EXTENSION name UPDATE [TO v]`: a built-in name is a notice, and another is 42704.
fn update(p: &[Piece]) -> Option<Result<Said>> {
    let name = name_at(p.get(2))?;
    if !word_is(p.get(3), "UPDATE") {
        return None;
    }
    let version_ok = match &p[4..] {
        [] => true,
        [to, v] => word_is(Some(to), "TO") && matches!(v.0, Token::Word(_) | Token::SingleQuotedString(_) | Token::Number(..)),
        _ => false,
    };
    if !version_ok {
        return None;
    }
    Some(match get(&name) {
        Some(theirs) => Ok(Said { tag: "ALTER EXTENSION", notice: format!("{name} is built into Pondra: nothing to update (its version is {})", theirs.version) }),
        None => Err(missing(&name)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_form_is_answered_with_postgres_tag_and_a_notice() {
        for (sql, tag, part) in [
            ("CREATE EXTENSION pgcrypto", "CREATE EXTENSION", "pgcrypto is built into Pondra: nothing to create (gen_random_uuid(), digest()"),
            ("create extension if not exists \"uuid-ossp\" with schema public version '1.1' cascade", "CREATE EXTENSION", "uuid-ossp is built into Pondra: nothing to create (uuid_generate_v4()"),
            ("CREATE EXTENSION IF NOT EXISTS plpgsql;", "CREATE EXTENSION", "plpgsql is built into Pondra: nothing to create (a procedure's body is Pondra's SQL script"),
            ("CREATE EXTENSION vector", "CREATE EXTENSION", "vector is built into Pondra: nothing to create (the vector(n) type"),
            ("DROP EXTENSION pgcrypto CASCADE", "DROP EXTENSION", "pgcrypto is built into Pondra: its functions stay"),
            ("DROP EXTENSION IF EXISTS nope", "DROP EXTENSION", "extension \"nope\" does not exist, skipping"),
            ("DROP EXTENSION IF EXISTS \"uuid-ossp\", nope", "DROP EXTENSION", "uuid-ossp is built into Pondra: its functions stay\nextension \"nope\" does not exist, skipping"),
            ("ALTER EXTENSION pgcrypto UPDATE TO '1.3'", "ALTER EXTENSION", "pgcrypto is built into Pondra: nothing to update (its version is 1.3)"),
            ("COMMENT ON EXTENSION plpgsql IS 'x'", "COMMENT", "plpgsql's comment is Postgres's own"),
            ("ALTER TABLE shop.orders OWNER TO ann", "ALTER TABLE", "Pondra keeps no owners: ALTER TABLE shop.orders OWNER TO ann changes nothing (what a role may do is what GRANT gave it)"),
            ("ALTER TABLE IF EXISTS nope OWNER TO ann", "ALTER TABLE", "Pondra keeps no owners: ALTER TABLE IF EXISTS nope OWNER TO ann changes nothing"),
            ("ALTER TABLE ONLY public.t OWNER TO ann", "ALTER TABLE", "ALTER TABLE ONLY public.t OWNER TO ann changes nothing"),
            ("ALTER FOREIGN TABLE f OWNER TO \"Ann\"", "ALTER FOREIGN TABLE", "ALTER FOREIGN TABLE f OWNER TO \"Ann\" changes nothing"),
            ("ALTER MATERIALIZED VIEW m OWNER TO CURRENT_USER", "ALTER MATERIALIZED VIEW", "OWNER TO CURRENT_USER changes nothing"),
            ("ALTER VIEW v OWNER TO session_user", "ALTER VIEW", "ALTER VIEW v OWNER TO session_user changes nothing"),
            ("ALTER SEQUENCE s OWNER TO ann", "ALTER SEQUENCE", "ALTER SEQUENCE s OWNER TO ann changes nothing"),
            ("ALTER INDEX i OWNER TO ann", "ALTER INDEX", "ALTER INDEX i OWNER TO ann changes nothing"),
            ("ALTER FUNCTION f(integer, text) OWNER TO ann", "ALTER FUNCTION", "ALTER FUNCTION f(integer, text) OWNER TO ann changes nothing"),
            ("ALTER PROCEDURE p OWNER TO ann", "ALTER PROCEDURE", "ALTER PROCEDURE p OWNER TO ann changes nothing"),
            ("ALTER TYPE t OWNER TO ann", "ALTER TYPE", "ALTER TYPE t OWNER TO ann changes nothing"),
            ("ALTER SCHEMA s OWNER TO ann", "ALTER SCHEMA", "ALTER SCHEMA s OWNER TO ann changes nothing"),
            ("ALTER DATABASE d OWNER TO ann", "ALTER DATABASE", "ALTER DATABASE d OWNER TO ann changes nothing"),
            ("ALTER TABLE t SET LOGGED", "ALTER TABLE", "SET LOGGED is how Postgres stores it, and changes nothing here"),
            ("ALTER TABLE IF EXISTS ONLY public.t SET TABLESPACE fast", "ALTER TABLE", "SET TABLESPACE fast is how"),
            ("ALTER TABLE t CLUSTER ON t_pkey", "ALTER TABLE", "CLUSTER ON t_pkey is how"),
            ("ALTER TABLE t SET WITHOUT CLUSTER;", "ALTER TABLE", "SET WITHOUT CLUSTER is how"),
            ("ALTER TABLE ONLY s.t REPLICA IDENTITY USING INDEX i", "ALTER TABLE", "REPLICA IDENTITY USING INDEX i is how"),
            ("ALTER INDEX i SET TABLESPACE fast", "ALTER INDEX", "SET TABLESPACE fast is how"),
            ("ALTER VIEW IF EXISTS public.v SET (security_invoker = 'on');", "ALTER VIEW", "SET (security_invoker = 'on') says what a view is here anyway"),
            ("alter view v set (Security_Invoker, security_barrier = false)", "ALTER VIEW", "it reads with its reader's rights"),
            ("ALTER VIEW v RESET (security_barrier)", "ALTER VIEW", "changes nothing"),
            ("DROP TRIGGER IF EXISTS stamp ON public.t", "DROP TRIGGER", "trigger stamp ON public.t does not exist, skipping (Pondra has none of its kind)"),
            ("drop domain if exists a, b cascade", "DROP DOMAIN", "domain a, b cascade does not exist, skipping"),
            ("DROP OPERATOR CLASS IF EXISTS o USING btree", "DROP OPERATOR CLASS", "operator class o USING btree does not exist"),
        ] {
            let Some(Ok(said)) = said(sql) else { panic!("{sql}: not answered") };
            assert_eq!(said.tag, tag, "{sql}");
            assert!(said.notice.contains(part), "{sql}: {}", said.notice);
        }
    }

    #[test]
    fn a_name_not_built_in_is_refused_by_name_or_skipped_under_if_exists() {
        for sql in ["DROP EXTENSION h3", "ALTER EXTENSION h3 UPDATE"] {
            let Some(Err(e)) = said(sql) else { panic!("{sql}: not refused") };
            assert_eq!(crate::codes::of(&e), "42704", "{sql}");
            assert!(e.to_string().ends_with("(one installed from its file goes with UNINSTALL h3)"), "{sql}: {e}");
        }
        assert!(matches!(said("DROP EXTENSION IF EXISTS h3"), Some(Ok(s)) if s.notice == "extension \"h3\" does not exist, skipping (one installed from its file goes with UNINSTALL h3)"));
    }

    #[test]
    fn a_view_read_with_anothers_rights_is_refused() {
        for sql in ["ALTER VIEW v SET (security_invoker = false)", "ALTER VIEW v RESET (security_invoker)", "ALTER VIEW v SET (security_barrier)"] {
            let Some(Err(e)) = said(sql) else { panic!("{sql}: not refused") };
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
            assert!(e.to_string().contains("a view reads with its reader's rights: use GRANT SELECT"), "{sql}: {e}");
        }
    }

    #[test]
    fn other_statements_are_none_and_left_to_the_rest() {
        for sql in [
            "DROP TRIGGER stamp ON t",
            "DROP TABLE IF EXISTS domain", "DROP TRIGGER IF EXISTS", "ALTER TABLE t SET (a = 1)", "ALTER TABLE t CLUSTER BY (a)", "ALTER TABLE t SET LOGGED, SET TABLESPACE x", "ALTER TABLE t ALTER c SET DEFAULT 1",
            "CREATE EXTENSION pg_trgm", "ALTER TABLE t ADD c int, OWNER TO ann", "ALTER TABLE t RENAME TO owner", "ALTER TABLE t ALTER c SET DEFAULT 'x OWNER TO y'",
            "COMMENT ON EXTENSION h3 IS 'x'", "CREATE TABLE extension (a int)", "ALTER TABLE t RENAME owner TO ann", "ALTER TABLE t OWNER TO ann, b",
            "ALTER TABLE t OWNER TO ann CASCADE", "ALTER EXTENSION h3 SET SCHEMA s", "ALTER VIEW v SET (label = 'x')", "ALTER VIEW v SET (security_invoker, label = 'x')", "ALTER VIEW v SET SCHEMA s", "SELECT 'CREATE EXTENSION pgcrypto'", "SELECT 1 -- ALTER TABLE t OWNER TO ann",
            "ALTER TABLE t ALTER c TYPE text USING 'a OWNER TO b'", "ALTER TABLE t ADD COLUMN owner TEXT", "ALTER TABLE OWNER TO ann", "DROP TABLE extension",
        ] {
            assert!(said(sql).is_none(), "{sql}");
            assert!(!is(sql), "{sql}");
        }
    }

    #[test]
    fn a_syntax_error_in_a_built_in_create_is_a_syntax_error() {
        let Some(Err(e)) = said("CREATE EXTENSION pgcrypto FROB") else { panic!("not refused") };
        assert_eq!(crate::codes::of(&e), "42601");
        assert_eq!(e.to_string(), "syntax error at or near \"FROB\"");
    }

    #[test]
    fn a_row_names_what_happened() {
        assert_eq!(row("ALTER TABLE t OWNER TO ann").unwrap().unwrap(), "SELECT 'Pondra keeps no owners: ALTER TABLE t OWNER TO ann changes nothing (what a role may do is what GRANT gave it)' AS notice");
        assert!(row("CREATE TABLE t (a INT)").is_none());
    }
}
