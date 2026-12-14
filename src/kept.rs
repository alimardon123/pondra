//! The statements 1.1 brings, refused by name in 0.80 at every door and form (ADR-072): pipelines, dashboards, the grants on
//! them, and `GRANT EXECUTE` (connections are the `connections` extension's now: `connect.rs`). They are entries of the
//! registry's refusals section (`refusals.rs`, extension `kept`), read at the front (`front::expand`, which every node
//! door and the page pass through), so a statement added here is refused at every door in the same words, and the
//! extension that takes its words in 1.1 replaces its refusal. A pipeline's STEP, PARALLEL and WAIT FOR are refused
//! where a statement starts: here, and in a script before any of it runs (`script.rs`, with its line). A statement that
//! starts with no entry's first word is not read further, and a query pays nothing.
//! The names kept free for later (`HALFVEC(n)` and the other AI types) are refused here too, by name, and only a
//! statement that spells one of them is tokenised. `CREATE TABLE … USING x` is refused by name too, except for `USING iceberg`
//! and `USING pondra` (taken: layout.rs), and `USING delta` is refused naming 1.1. The list also holds what Postgres has and Pondra doesn't yet: advisory
//! locks, and LISTEN, UNLISTEN and NOTIFY. Migration tools send those first, so the answer says what to write instead. A
//! function is looked for anywhere in a statement, but only one that spells `advisory`, `pg_notify` or a name of `FUNCTIONS`
//! is tokenised. `FUNCTIONS` are names kept free for 1.1 (`ai_agent`): refused where one is called or made, and as the name
//! of a function a Flight server runs (`POST /functions/<name>`).

use crate::refusals::{Named, Refused, RefusedName, Refusals, Says};
use crate::registry::BuiltIn;
use crate::text::contains_ci;
use crate::words::{Words, W};
use anyhow::{bail, Context};
use datafusion::sql::sqlparser::tokenizer::Token;

/// What a table's `USING x` says, where a table is made or given in a format not taken here (`using_refused`), `said` the
/// statement's words before it: when tables kept in it come, as planned (11-09): Delta in 1.1, any other format with extensions (1.2).
fn using_said(said: &str, format: &str) -> String {
    let when = match format.to_lowercase().as_str() {
        "delta" => "tables kept as Delta come in 1.1",
        _ => "tables kept in another format come with extensions (1.2)",
    };
    format!("{said} {format}: {when}; Pondra keeps its tables in its own lake, published as Delta or Iceberg with WITH (publish = …)")
}
/// The types kept free for after 1.0 (ADR-051), each a word written before `(`, and what it says: a vector is VECTOR(n)
/// (`friendly::vector`: FLOAT[n]) and a tensor FLOAT[] until then. 1.1 gives them their meaning without changing what
/// anything meant (designs/ai-data-plan.md).
static TYPES: &[RefusedName] = &[
    kept_name(Named::Type, "halfvec", "HALFVEC(n): half-precision vectors come with vector indexes (ADR-051, after 1.0); a vector is VECTOR(n) until then"),
    kept_name(Named::Type, "sparsevec", "SPARSEVEC(n): sparse vectors come with vector indexes (ADR-051, after 1.0); a vector is VECTOR(n) until then"),
    kept_name(Named::Type, "tensor", "TENSOR(…): tensors come after 1.0 (ADR-051); a tensor is a FLOAT[] list until then"),
];
/// The function names kept free for 1.1, and what each says. 1.1 gives each its meaning without changing what anything
/// meant, so none can be called, made (`CREATE FUNCTION`, `CREATE PROCEDURE`) or registered before then. `ai_agent`: a
/// model that calls the lake's tools in a loop, called from a task (designs/ai-data-plan.md §9). A build without Spark SQL
/// (Cargo.toml's `spark`, a lean one) refuses its language's functions the same way, by name (`spark_absent`).
static FUNCTIONS: &[RefusedName] = &[
    kept_name(
        Named::Function,
        "ai_agent",
        "ai_agent(…): comes with models in 1.1; until then, a task calls ai_complete(…) on a SCHEDULE, and an agent outside works through the MCP server",
    ),
    #[cfg(not(feature = "spark"))]
    spark_absent("spark_sql", "spark_sql(…) runs Spark SQL, which this lean build leaves out (built without the spark feature): the standard pondra program has it, and opens the same lake and settings as they are"),
    #[cfg(not(feature = "spark"))]
    spark_absent("spark_expr", "spark_expr(…) reads a Spark SQL expression, and this lean build leaves out Spark SQL (built without the spark feature): the standard pondra program has it, and opens the same lake and settings as they are"),
    #[cfg(not(feature = "spark"))]
    spark_absent("spark_sql_text", "spark_sql_text(…) reads Spark SQL, which this lean build leaves out (built without the spark feature): the standard pondra program has it, and opens the same lake and settings as they are"),
];

/// A function of Spark SQL's, refused by name where the build leaves Spark SQL out (`FUNCTIONS`).
#[cfg(not(feature = "spark"))]
const fn spark_absent(name: &'static str, says: &'static str) -> RefusedName {
    RefusedName { kind: Named::Function, name, says, code: "0A000", extension: "spark" }
}

/// A name of this module's kept free, saying `says` (0A000).
const fn kept_name(kind: Named, name: &'static str, says: &'static str) -> RefusedName {
    RefusedName { kind, name, says, code: "0A000", extension: EXTENSION }
}

/// What a pipeline's statements say; `{}` is the statement's words.
const PIPELINE: &str = "{}: pipelines come in 1.1; until then, tasks that follow others run statements in order (CREATE TASK … AFTER …)";
/// What a dashboard's statements say; `{}` is the statement's words.
const DASHBOARD: &str = "{}: dashboards come in 1.1; until then, a SQL file's Chart tab in the console draws an answer";
/// A pipeline's STEP, where a script's statement starts.
const STEP: &str = "STEP: pipelines come in 1.1";
/// A pipeline's PARALLEL, where a script's statement starts.
const PARALLEL: &str = "PARALLEL … END PARALLEL is a pipeline's, coming in 1.1; in a script, ASYNC … AWAIT ALL runs statements side by side, and FOR … PARALLEL n a loop's passes";
/// A pipeline's WAIT FOR, where a script's statement starts.
const WAIT_FOR: &str = "WAIT FOR is a pipeline's, coming in 1.1";
const GRANT_EXECUTE: &str = "GRANT EXECUTE comes in 1.1, with pipelines";
/// What a Postgres advisory-lock function says; `{}` is its name. Migration tools take one first (Rails, Prisma Migrate,
/// Flyway, golang-migrate), so the answer says what locks a row instead.
const ADVISORY: &str = "{}: advisory locks aren't built yet (planned for 1.1); until then, a transaction locks a row: SELECT … FROM a lock table WHERE … FOR UPDATE, held until its COMMIT";
/// What LISTEN, UNLISTEN, NOTIFY and `pg_notify` say; `{}` is the statement's words or the function's name. Migration tools
/// send these first, so the answer says what streams rows instead.
const LISTEN: &str = "{}: LISTEN and NOTIFY aren't built yet (planned for 1.1); until then, GET /watch/{table} streams a table's rows as they commit";

/// A step's `ON FAILURE [OF step]` or `ALWAYS` in a task's head (`runs::task`), or the older `AFTER … FAILED`: a pipeline
/// step's, not a task's.
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub(crate) const ON_FAILURE: &str = "ON FAILURE [OF step] and ALWAYS are a pipeline step's, coming in 1.1: a task after others runs when they all succeeded";
/// A task's `ON FILES` or `ON CHANGE OF`, where a task's SCHEDULE or AFTER goes (`runs::task`).
#[cfg_attr(not(feature = "lake"), allow(dead_code))]
pub(crate) const ON_FILES: &str = "ON FILES and ON CHANGE OF start a pipeline, coming in 1.1: a task runs on SCHEDULE '…' or AFTER task";

/// The statements refused by their words, each an entry of the registry's refusals section (`refusals.rs`), so the list
/// that says what is refused reads them: `{}` is the entry's words. A GRANT, a REVOKE and an EXECUTE PIPELINE name their
/// object further on, so a reader decides (`grant_on`, `execute_pipeline`).
static REFUSED: &[Refused] = &[
    kept(&["CREATE", "PIPELINE"], PIPELINE),
    kept(&["CREATE", "OR", "REPLACE", "PIPELINE"], PIPELINE),
    kept(&["ALTER", "PIPELINE"], PIPELINE),
    kept(&["DROP", "PIPELINE"], PIPELINE),
    kept(&["SHOW", "CREATE", "PIPELINE"], PIPELINE),
    kept(&["SHOW", "PIPELINES"], PIPELINE),
    kept(&["EXPLAIN", "PIPELINE"], PIPELINE),
    kept(&["COMMENT", "ON", "PIPELINE"], PIPELINE),
    kept(&["CREATE", "DASHBOARD"], DASHBOARD),
    kept(&["CREATE", "OR", "REPLACE", "DASHBOARD"], DASHBOARD),
    kept(&["ALTER", "DASHBOARD"], DASHBOARD),
    kept(&["DROP", "DASHBOARD"], DASHBOARD),
    kept(&["SHOW", "CREATE", "DASHBOARD"], DASHBOARD),
    kept(&["SHOW", "DASHBOARDS"], DASHBOARD),
    kept(&["COMMENT", "ON", "DASHBOARD"], DASHBOARD),
    kept(&["GRANT", "EXECUTE", "ON"], GRANT_EXECUTE), // (a bare `GRANT execute TO u` grants a role, as it did)
    kept(&["REVOKE", "EXECUTE", "ON"], GRANT_EXECUTE),
    Refused { words: &["GRANT"], says: Says::Read(grant_on, "GRANT SELECT ON PIPELINE nightly TO analyst"), code: "0A000", extension: EXTENSION },
    Refused { words: &["REVOKE"], says: Says::Read(grant_on, "REVOKE SELECT ON DASHBOARD sales FROM analyst"), code: "0A000", extension: EXTENSION },
    Refused { words: &["EXECUTE", "PIPELINE"], says: Says::Read(execute_pipeline, "EXECUTE PIPELINE nightly"), code: "0A000", extension: EXTENSION },
    kept(&["LISTEN"], LISTEN),
    kept(&["UNLISTEN"], LISTEN),
    kept(&["NOTIFY"], LISTEN),
];

/// `ALTER TABLE … SET USING` and `SET ACCESS METHOD` (`set_using_said`): one reader for the four forms, read of the statement's
/// text. A lake build only: the table formats it checks are the lake's (`set.rs`).
#[cfg(feature = "lake")]
static SET_USING: &[Refused] = &[
    Refused { words: &["ALTER", "TABLE", "*", "SET", "USING"], says: Says::Read(set_using_said, "ALTER TABLE t SET USING iceberg LOCATION DEFAULT"), code: "0A000", extension: EXTENSION },
    Refused { words: &["ALTER", "TABLE", "IF", "EXISTS", "*", "SET", "USING"], says: Says::Read(set_using_said, "ALTER TABLE IF EXISTS t SET USING iceberg LOCATION '@lake2'"), code: "0A000", extension: EXTENSION },
    Refused { words: &["ALTER", "TABLE", "*", "SET", "ACCESS", "METHOD"], says: Says::Read(set_using_said, "ALTER TABLE t SET ACCESS METHOD lance"), code: "0A000", extension: EXTENSION },
    Refused { words: &["ALTER", "TABLE", "IF", "EXISTS", "*", "SET", "ACCESS", "METHOD"], says: Says::Read(set_using_said, "ALTER TABLE IF EXISTS t SET ACCESS METHOD lance"), code: "0A000", extension: EXTENSION },
];

/// The extension this module's refused entries are of.
const EXTENSION: &str = "kept";

/// A refused entry of this module's, saying `says`.
const fn kept(words: &'static [&'static str], says: &'static str) -> Refused {
    Refused { words, says: Says::Fixed(says), code: "0A000", extension: EXTENSION }
}

/// The extension of 1.1's refused statements: its entries in the refusals section (`REFUSED`), in every build.
pub static KEPT: BuiltIn = BuiltIn {
    name: EXTENSION,
    requires: &[],
    register: |r| {
        for e in REFUSED {
            r.section_mut::<Refusals>().add(e);
        }
        #[cfg(feature = "lake")]
        for e in SET_USING {
            r.section_mut::<Refusals>().add(e);
        }
        for n in TYPES.iter().chain(FUNCTIONS) {
            r.section_mut::<Refusals>().add_name(n);
        }
    },
};

/// What is refused in `sql`, if it is one of 1.1's statements, or a name kept free: the words that say what to write
/// instead. None for any other.
pub fn refusal(sql: &str) -> Option<String> {
    let first = crate::text::head(sql);
    if matches!(first.as_str(), "step" | "parallel" | "wait") {
        let next = crate::text::first_words(sql, 2).into_iter().nth(1);
        return pipeline_part(&first, next.as_deref()).map(str::to_string); // (a page has no scripts: it reads these here)
    }
    if let Some(why) = type_kept(sql, &first) {
        return Some(why);
    }
    if let Some(why) = function_kept(sql) {
        return Some(why);
    }
    crate::refusals::refusal(sql, EXTENSION).map(|(_, why)| why)
}

/// The names kept free for later, refused where a statement spells one: a type of `TYPES` anywhere (a column's or a cast's),
/// and `CREATE TABLE … USING x` (`head` is the statement's first word). Read from the tokens, so a string or a join's
/// `USING (id)` is not one. A statement that spells none, the common case, is not tokenised.
fn type_kept(sql: &str, head: &str) -> Option<String> {
    let typed = contains_ci(sql, "vec") || contains_ci(sql, "tensor"); // (halfvec, sparsevec, tensor)
    let using = head == "create" && contains_ci(sql, "using");
    if !typed && !using {
        return None;
    }
    let tokens = crate::text::tokens(sql)?.solid_tokens();
    if let Some(why) = table_using(&tokens).and_then(|f| using_refused("CREATE TABLE … USING", &f)) {
        return Some(why);
    }
    let typed = |i: usize| matches!(tokens.get(i + 1), Some(Token::LParen)) && !names_a_relation(&tokens, i);
    (0..tokens.len()).filter(|&i| typed(i)).find_map(|i| TYPES.iter().find(|t| is_word(&tokens[i], t.name))).map(|t| t.said())
}

/// What a function named in `sql` says, when it is one Postgres has and Pondra doesn't yet: `pg_notify`, or an advisory
/// lock (`pg_advisory_lock`, `pg_try_advisory_xact_lock`, `pg_advisory_unlock_all`…); or one kept free (`FUNCTIONS`),
/// called or made. Read anywhere in a statement, since a call can sit in a SELECT's list, a WHERE or a CALL. Only a
/// statement that spells one of them is tokenised, so the rest pay nothing; a string or a column named so is no call,
/// and the tokens show it.
fn function_kept(sql: &str) -> Option<String> {
    if !contains_ci(sql, "advisory") && !contains_ci(sql, "pg_notify") && !FUNCTIONS.iter().any(|f| contains_ci(sql, f.name)) {
        return None;
    }
    let tokens = crate::text::tokens(sql)?.solid_tokens();
    // (a call, or a function made: a word before `(` that names no table, and no alias after AS)
    let called = |i: usize| matches!(tokens.get(i + 1), Some(Token::LParen)) && !names_a_relation(&tokens, i) && !before(&tokens, i).is_some_and(|t| is_word(t, "as"));
    (0..tokens.len()).filter(|&i| called(i)).find_map(|i| match &tokens[i] {
        // (a quoted name is the same name only as it is stored, lower case: `"ai_agent"(…)` is the function, `"AI_AGENT"` another)
        Token::Word(word) if word.quote_style.is_some() => FUNCTIONS.iter().find(|f| word.value == f.name).map(|f| f.said()),
        Token::Word(word) => {
            let name = word.value.to_lowercase();
            if let Some(says) = function_named(&name) {
                Some(says.to_string())
            } else if name == "pg_notify" {
                Some(LISTEN.replace("{}", &name))
            } else if name.starts_with("pg_") && name.contains("advisory") {
                Some(ADVISORY.replace("{}", &name))
            } else {
                None
            }
        }
        _ => None,
    })
}

/// The token before the name that ends at `at`, past its `schema.` and `catalog.` (None at the start).
fn before(tokens: &[Token], at: usize) -> Option<&Token> {
    let mut i = at;
    while i >= 2 && matches!(tokens[i - 1], Token::Period) && matches!(tokens[i - 2], Token::Word(_)) {
        i -= 2;
    }
    i.checked_sub(1).map(|i| &tokens[i])
}

/// Does the word at `at`, before a `(`, name a table, a view or a WITH query, where a kept name is free to use: after TABLE,
/// EXISTS, INTO, COPY, REFERENCES, ON or VIEW (`CREATE TABLE ai_agent (…)`, `INSERT INTO vector (a)`), or a WITH query's
/// `name (columns) AS (…)`. Anywhere else it calls a function or names a type.
fn names_a_relation(tokens: &[Token], at: usize) -> bool {
    if before(tokens, at).is_some_and(|t| ["table", "exists", "into", "copy", "references", "on", "view"].iter().any(|w| is_word(t, w))) {
        return true;
    }
    let mut depth = 0;
    for (i, t) in tokens.iter().enumerate().skip(at + 1) {
        match t {
            Token::LParen => depth += 1,
            Token::RParen if depth == 1 => {
                let then = tokens.get(i + 2);
                return tokens.get(i + 1).is_some_and(|t| is_word(t, "as")) && then.is_some_and(|t| matches!(t, Token::LParen) || is_word(t, "materialized") || is_word(t, "not"));
            }
            Token::RParen => depth -= 1,
            _ => {}
        }
    }
    false
}

/// The format a `CREATE TABLE … USING x` names (`x`): a USING in the table's header, which ends at an AS, a SELECT or a VALUES
/// outside the columns' parentheses. A join's `USING (id)` after that is another statement's, and None.
fn table_using(tokens: &[Token]) -> Option<String> {
    let (mut depth, mut table) = (0, false);
    for (i, t) in tokens.iter().enumerate() {
        match t {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ if depth > 0 => {}
            _ if is_word(t, "table") => table = true,
            _ if is_word(t, "as") || is_word(t, "select") || is_word(t, "values") => return None,
            _ if is_word(t, "using") && table => {
                if let Some(Token::Word(format)) = tokens.get(i + 1) {
                    return Some(format.value.clone());
                }
            }
            _ => {}
        }
    }
    None
}

/// What a table's `USING x` is refused with, `said` the statement's words before it (`CREATE TABLE … USING` here, `ALTER TABLE … SET
/// USING` in `write::set_using`); None for a format a table is kept in here (`layout.rs` takes it).
pub(crate) fn using_refused(said: &str, format: &str) -> Option<String> {
    match format.to_ascii_lowercase().as_str() {
        "pondra" | "iceberg" => None,
        _ => Some(using_said(said, format)),
    }
}

/// What moving a table's files says (`LOCATION DEFAULT` or `LOCATION '@place'`): it comes in 1.1, as `MOVE FILES`.
#[cfg(feature = "lake")]
const MOVING: &str = "ALTER TABLE … SET USING … LOCATION …: moving a table's files to another place comes in 1.1 (MOVE FILES, a background job). Without LOCATION the files stay where they are";

/// Where `ALTER TABLE … SET USING` puts a table's files: where they are (`Here`, L1's I12), into the lake's own storage
/// (`Default`), or to a place under a connection (`At`: the text as written, `'@conn'` or `'@conn/path'`, the `@` included).
#[cfg(feature = "lake")]
#[derive(Debug, PartialEq)]
pub(crate) enum Location {
    Here,
    Default,
    At(String),
}

/// `ALTER TABLE [IF EXISTS] t SET USING format [LOCATION DEFAULT | LOCATION '@place']`, and Postgres's
/// `ALTER TABLE [IF EXISTS] t SET ACCESS METHOD format` (its `heap` is `pondra`).
#[cfg(feature = "lake")]
#[derive(Debug, PartialEq)]
pub(crate) struct SetUsing {
    pub table: String,
    pub if_exists: bool,
    pub format: String,
    pub location: Location,
}

/// Reads `ALTER TABLE [IF EXISTS] t SET USING format [LOCATION DEFAULT | LOCATION '@place']` and `SET ACCESS METHOD format`:
/// the format through `table_format_named` (a name a table format doesn't take is refused with its words), `heap` as
/// `pondra`, and any other access method's answer as `USING` gives it (`using_refused`). A LOCATION goes with USING only.
#[cfg(feature = "lake")]
pub(crate) fn set_using(sql: &str) -> anyhow::Result<SetUsing> {
    let mut w = Words::of(sql).context("ALTER TABLE … SET USING format")?;
    w.expect_all(&["alter", "table"])?;
    let if_exists = w.is("if");
    if if_exists {
        w.expect("exists")?;
    }
    let table = w.name()?;
    w.expect("set")?;
    let access = w.is("access");
    if access {
        w.expect("method")?;
    } else {
        w.expect("using")?;
    }
    let named = w.part()?;
    let format = if access && named == "heap" {
        "pondra".to_string()
    } else {
        if access {
            if let Some(said) = using_refused("ALTER TABLE … SET ACCESS METHOD", &named) {
                bail!("{said}");
            }
        }
        crate::set::table_format_named(&named).map_err(|e| anyhow::anyhow!("ALTER TABLE … SET USING {named}: {}", e.root_cause()))?
    };
    let location = if !access && w.is("location") {
        if w.is("default") {
            Location::Default
        } else {
            match w.next() {
                Some(W::Str(s)) if s.len() > 1 && s.starts_with('@') => Location::At(s),
                _ => bail!("LOCATION DEFAULT, or LOCATION '@connection' (a connection's name after @, or a path under it: '@conn/sales')"),
            }
        }
    } else {
        Location::Here
    };
    w.done()?;
    Ok(SetUsing { table, if_exists, format, location })
}

/// What `ALTER TABLE … SET USING` and `SET ACCESS METHOD` say (`SET_USING`): moving the files is 1.1's, and the plain form is
/// not refused here (None, L1's I12 runs it, until then main's answer). A statement `set_using` can't read is refused with its
/// words, which are all the reader gives (its code is 0A000 like the rest of this list, not 42601).
#[cfg(feature = "lake")]
fn set_using_said(sql: &str) -> Option<String> {
    match set_using(sql) {
        Ok(SetUsing { location: Location::Here, .. }) => None,
        Ok(_) => Some(MOVING.to_string()),
        Err(e) => Some(format!("{e:#}")),
    }
}

/// Is `t` the unquoted word `name`, in any case.
fn is_word(t: &Token, name: &str) -> bool { matches!(t, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(name)) }

/// A name: a word that starts with a letter, `_` or `"`, and is not `TO` or `FROM` (what a grant says after its object).
fn is_name(word: &str) -> bool {
    !matches!(word, "TO" | "FROM") && word.starts_with(|c: char| c.is_alphabetic() || c == '_' || c == '"')
}

/// `GRANT` or `REVOKE` … ON PIPELINE name or … ON DASHBOARD name, where the name follows the first
/// ON. `GRANT SELECT ON pipeline TO r` is a table's grant, as it was.
fn grant_on(sql: &str) -> Option<String> {
    let words = crate::text::first_words(sql, usize::MAX);
    let verb = words.first()?;
    if verb != "GRANT" && verb != "REVOKE" {
        return None;
    }
    let at = words.iter().position(|w| w == "ON")?;
    let named = words.get(at + 2).is_some_and(|n| is_name(n));
    match words.get(at + 1)?.as_str() {
        "PIPELINE" if named => Some(PIPELINE.replace("{}", &format!("{verb} ON PIPELINE"))),
        "DASHBOARD" if named => Some(DASHBOARD.replace("{}", &format!("{verb} ON DASHBOARD"))),
        _ => None,
    }
}

/// `EXECUTE PIPELINE name`, with a name after the word. `EXECUTE pipeline` and `EXECUTE pipeline (1)` are a prepared statement
/// called pipeline, as Postgres's EXECUTE is, and stay so.
fn execute_pipeline(sql: &str) -> Option<String> {
    match crate::text::first_words(sql, 3).as_slice() {
        [execute, pipeline, name, ..] if execute == "EXECUTE" && pipeline == "PIPELINE" && is_name(name) => Some(PIPELINE.replace("{}", "EXECUTE PIPELINE")),
        _ => None,
    }
}

/// A pipeline's word where a script's statement starts (`script.rs`, lower-cased): STEP, PARALLEL, and WAIT only before FOR
/// (any other WAIT is a statement like the rest, and None). `next` is the word after it.
pub fn pipeline_part(word: &str, next: Option<&str>) -> Option<&'static str> {
    match word {
        "step" => Some(STEP),
        "parallel" => Some(PARALLEL),
        "wait" if next.is_some_and(|n| n.eq_ignore_ascii_case("for")) => Some(WAIT_FOR),
        _ => None,
    }
}

/// What a function named `name` says, when the name is kept free (`FUNCTIONS`), in any case: for a call's name, and for
/// the name a Flight server's function is registered under (`POST /functions/<name>`).
pub fn function_named(name: &str) -> Option<&'static str> { FUNCTIONS.iter().find(|f| name.eq_ignore_ascii_case(f.name)).map(|f| f.says) } // (no `{}` in its words)

/// The functions the spark set adds to a plain DataFusion session under Spark's plain names (`pmod`, `format_string`,
/// `parse_url`, `hour`, `sha2`, …) and under Pondra's `spark_` names (`spark_zoned`, `spark_typeof`, a view made in Spark SQL keeps them in its text),
/// lower-case and sorted. A build without the set refuses each by name (`spark_function`), so a call that reaches it reads as
/// Spark's, not as an unknown function. The test `sparksql::functions::tests::spark_names_are_listed` checks this list is what
/// `add` registers.
#[cfg_attr(feature = "spark", allow(dead_code))]
pub(crate) static SPARK_NAMES: &[&str] = &[
    "add_months", "array", "base64", "bin", "bit_get", "bitmap_bit_position",
    "bitmap_bucket_number", "bitmap_count", "bitwise_not", "char", "collect_list", "collect_set",
    "crc32", "csc", "date_add", "date_diff", "date_sub", "dateadd",
    "datediff", "elt", "expm1", "format_string", "from_utc_timestamp", "getbit",
    "hex", "hour", "hypot", "if", "ilike", "is_valid_utf8",
    "json_tuple", "last_day", "like", "luhn_check", "make_dt_interval", "make_interval",
    "make_valid_utf8", "map_from_arrays", "map_from_entries", "minute", "mod", "negative",
    "next_day", "parse_url", "pmod", "printf", "quote", "rint",
    "sec", "second", "sha", "sha1", "sha2", "shiftleft",
    "shiftright", "shiftrightunsigned", "shuffle", "size", "slice", "soundex",
    "space", "spark_abs", "spark_add", "spark_aes_decrypt", "spark_aes_encrypt", "spark_array_contains",
    "spark_array_insert", "spark_array_intersect", "spark_array_repeat", "spark_ascii", "spark_assert_true", "spark_atan2",
    "spark_bit_count", "spark_bitmap_construct_agg", "spark_bitmap_or_agg", "spark_bround", "spark_cast", "spark_cast_text",
    "spark_ceil", "spark_compared", "spark_concat", "spark_concat_ws", "spark_contains", "spark_conv",
    "spark_date_part", "spark_date_trunc", "spark_day", "spark_dayname", "spark_dayofmonth", "spark_dayofweek",
    "spark_dayofyear", "spark_decode", "spark_divide", "spark_element_at", "spark_element_index", "spark_encode",
    "spark_endswith", "spark_factorial", "spark_floor", "spark_format_number", "spark_from_csv", "spark_from_json",
    "spark_from_json_last_win", "spark_from_xml", "spark_generate", "spark_hash", "spark_initcap", "spark_instant",
    "spark_interval_div", "spark_json_text", "spark_kurtosis", "spark_length", "spark_lower", "spark_lpad",
    "spark_make_timestamp", "spark_make_timestamp_ltz", "spark_make_timestamp_ntz", "spark_map_from_arrays_last_win", "spark_map_from_entries_last_win", "spark_mask",
    "spark_median", "spark_month", "spark_monthname", "spark_months_between", "spark_multiply", "spark_percentile_cont",
    "spark_pow", "spark_product", "spark_quarter", "spark_raise_error", "spark_regexp_extract_all", "spark_reverse",
    "spark_round", "spark_rpad", "spark_schema_of_csv", "spark_schema_of_json", "spark_schema_of_xml", "spark_sentences",
    "spark_sequence", "spark_session_window", "spark_sessions", "spark_sign", "spark_skewness", "spark_sql_text",
    "spark_startswith", "spark_stored", "spark_str_to_map_last_win", "spark_subscript", "spark_subscript_index", "spark_substring",
    "spark_subtract", "spark_sum", "spark_timestamp", "spark_to_binary", "spark_to_char", "spark_to_csv",
    "spark_to_json", "spark_to_number", "spark_to_xml", "spark_trunc", "spark_try_add", "spark_try_aes_decrypt",
    "spark_try_avg", "spark_try_divide", "spark_try_element_at", "spark_try_make_timestamp", "spark_try_make_timestamp_ltz", "spark_try_make_timestamp_ntz",
    "spark_try_multiply", "spark_try_subtract", "spark_try_timestamp", "spark_try_to_binary", "spark_try_to_number", "spark_try_validate_utf8",
    "spark_typeof", "spark_upper", "spark_url_decode", "spark_url_encode", "spark_validate_utf8", "spark_wall",
    "spark_weekday", "spark_weekofyear", "spark_window_time", "spark_windows", "spark_xpath", "spark_xpath_boolean",
    "spark_xpath_double", "spark_xpath_float", "spark_xpath_int", "spark_xpath_long", "spark_xpath_number", "spark_xpath_short",
    "spark_xpath_string", "spark_year", "spark_zoned", "str_to_map", "time_trunc", "to_utc_timestamp",
    "try_parse_url", "try_sum", "try_url_decode", "unbase64", "unhex", "unix_date",
    "unix_micros", "unix_millis", "unix_seconds", "width_bucket", "xxhash64",
];

/// The names of Spark's functions that are Pondra's SQL around their arguments (`sparksql::rules::RULES`: `spark_lcase`,
/// `spark_count_if`, …), which a view made in Spark SQL keeps in its text; sorted. A build without the set refuses each by
/// name too (`spark_function`). The test `sparksql::rules::tests::rule_names_are_listed` checks this list is the rules'.
#[cfg_attr(feature = "spark", allow(dead_code))]
pub(crate) static SPARK_RULE_NAMES: &[&str] = &[
    "spark_approx_count_distinct", "spark_array_append", "spark_array_position", "spark_array_prepend", "spark_array_remove", "spark_array_sort",
    "spark_btrim", "spark_count_if", "spark_date_from_unix_date", "spark_dense_rank", "spark_e", "spark_equal_null",
    "spark_every", "spark_first", "spark_from_unixtime", "spark_get", "spark_get_json_object", "spark_isnotnull",
    "spark_isnull", "spark_json_array_length", "spark_json_object_keys", "spark_last", "spark_lcase", "spark_left",
    "spark_levenshtein", "spark_listagg", "spark_locate", "spark_log1p", "spark_make_ym_interval", "spark_map_contains_key",
    "spark_max_by", "spark_min_by", "spark_nullifzero", "spark_overlay", "spark_percent_rank", "spark_percentile",
    "spark_positive", "spark_rank", "spark_regexp_replace", "spark_regexp_substr", "spark_right", "spark_rint",
    "spark_rlike", "spark_some", "spark_sort_array", "spark_split", "spark_std", "spark_timestamp_micros",
    "spark_timestamp_millis", "spark_timestamp_seconds", "spark_try_make_interval", "spark_try_mod", "spark_ucase",
];

/// What a call of a function the spark set adds says, in a build without it (`spark_built` false): the name is Spark SQL's and
/// the build leaves it out, with the words that say where it is. None where the name is none of the set's, or the set is built.
pub(crate) fn spark_function(name: &str, spark_built: bool) -> Option<String> {
    let lower = name.to_lowercase();
    let listed = SPARK_NAMES.contains(&lower.as_str()) || SPARK_RULE_NAMES.contains(&lower.as_str());
    (!spark_built && listed).then(|| format!("function {name} is Spark SQL's, which this lean build leaves out (built without the spark feature): {}", crate::codes::IN_THE_STANDARD_BUILD))
}

/// The front's pass of this module (`passes.rs`): `refused`, triggered by a refused entry's first word, a pipeline's
/// part, a kept type's name, or a kept function's (a lock's `advisory`, `pg_notify`).
pub(crate) fn pass() -> crate::passes::Pass {
    let mut heads: Vec<&'static str> = REFUSED.iter().map(|e| e.words[0]).collect();
    (heads.sort_unstable(), heads.dedup());
    let heads = heads.into_iter().map(|h| -> &'static str { Box::leak(h.to_lowercase().into_boxed_str()) });
    let words = heads.chain(["step", "parallel", "wait"]).chain(TYPES.iter().map(|t| t.name)).collect();
    let marks = ["advisory", "pg_notify"].into_iter().chain(FUNCTIONS.iter().map(|f| f.name)).map(|m| -> &'static [&'static str] { Box::leak(Box::new([m])) }).collect();
    crate::passes::Pass { name: "kept.refused", order: 10, words, marks, run: crate::passes::Run::Refuse(refused) }
}

/// The refusal for `sql` (0A000) if it is one of 1.1's statements: `refusal`, as an error every door answers.
pub fn refused(sql: &str) -> anyhow::Result<()> {
    match refusal(sql) {
        Some(why) => Err(crate::codes::coded("0A000", why)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_what_1_1_takes() {
        assert!(refusal("CREATE PIPELINE p AS BEGIN STEP a AS SELECT 1; END").unwrap().starts_with("CREATE PIPELINE: pipelines come in 1.1"));
        assert!(refusal("create or replace pipeline p as begin end").unwrap().starts_with("CREATE OR REPLACE PIPELINE: pipelines come in 1.1"));
        assert!(refusal("SHOW PIPELINES").unwrap().starts_with("SHOW PIPELINES: pipelines come in 1.1"));
        assert!(refusal("-- notes\ncomment on pipeline p is 'nightly'").unwrap().starts_with("COMMENT ON PIPELINE: pipelines come in 1.1"), "longer than the core's COMMENT ON");
        assert!(refusal("DROP DASHBOARD sales").unwrap().starts_with("DROP DASHBOARD: dashboards come in 1.1"));
        assert!(refusal("GRANT SELECT ON PIPELINE p TO r").unwrap().starts_with("GRANT ON PIPELINE: pipelines come in 1.1"));
        assert!(refusal("GRANT SELECT, INSERT ON DASHBOARD d TO r").unwrap().starts_with("GRANT ON DASHBOARD: dashboards come in 1.1"));
        assert!(refusal("REVOKE SELECT ON DASHBOARD d FROM r").unwrap().starts_with("REVOKE ON DASHBOARD: dashboards come in 1.1"));
        assert!(refusal("GRANT EXECUTE ON PIPELINE p TO r").unwrap().starts_with("GRANT EXECUTE comes in 1.1"));
        assert!(refusal("REVOKE EXECUTE ON FUNCTION f FROM r").unwrap().starts_with("GRANT EXECUTE comes in 1.1"));
        assert!(refusal("EXECUTE PIPELINE sales.orders (day => 1)").unwrap().starts_with("EXECUTE PIPELINE: pipelines come in 1.1"));
        assert!(refusal("EXECUTE PIPELINE nightly").unwrap().starts_with("EXECUTE PIPELINE: pipelines come in 1.1"));
        assert_eq!(refusal("CREATE CONNECTION crm TYPE s3"), None); // (the `connections` extension's: `connect.rs`)
        assert_eq!(refusal("GRANT READ ON CONNECTION crm TO r"), None);
        assert_eq!(refusal("STEP a AS SELECT 1").as_deref(), Some(STEP));
        assert_eq!(refusal("parallel SELECT 1").as_deref(), Some(PARALLEL));
        assert_eq!(refusal("WAIT FOR p").as_deref(), Some(WAIT_FOR));
    }

    #[test]
    fn script_words_name_their_part() {
        assert_eq!(pipeline_part("step", Some("a")), Some(STEP));
        assert_eq!(pipeline_part("parallel", None), Some(PARALLEL));
        assert_eq!(pipeline_part("wait", Some("for")), Some(WAIT_FOR));
        assert_eq!(pipeline_part("wait", Some("x")), None);
        assert_eq!(pipeline_part("wait", None), None);
        assert_eq!(pipeline_part("select", Some("1")), None);
    }

    #[test]
    fn leaves_the_rest_alone() {
        for sql in [
            "CREATE TABLE pipeline (a INT)",
            "CREATE TABLE dashboard (a INT)",
            "SELECT * FROM pipeline",
            "COMMENT ON TABLE pipeline IS 'x'",
            "GRANT SELECT ON pipeline TO r",
            "REVOKE SELECT ON pipeline FROM r",
            "GRANT SELECT ON TABLE pipeline TO r",
            "GRANT execute TO u",
            "REVOKE execute FROM u",
            "EXECUTE pipeline",
            "EXECUTE pipeline(1)",
            "EXECUTE pipeline (1)",
            "EXECUTE TASK nightly",
            "SELECT step, parallel FROM t",
            "SELECT 1 AS parallel",
            "WAIT 5",
        ] {
            assert!(refusal(sql).is_none(), "{sql}");
        }
    }

    /// `CREATE TABLE … USING x` names the format a table is kept in, and `HALFVEC(n)` a column's or a cast's type: both
    /// refused by name, with the words that say when they come. `VECTOR(n)` is a type now (FLOAT[n]), not refused here.
    #[test]
    fn names_the_types_kept_free() {
        // (when each format comes: Delta in 1.1, any other with extensions in 1.2; Iceberg and Pondra are taken, layout.rs)
        assert!(refusal("CREATE TABLE t (id INT, name VARCHAR) USING delta").unwrap().starts_with("CREATE TABLE … USING delta: tables kept as Delta come in 1.1;"));
        assert!(refusal("CREATE TABLE t (id INT) USING lance").unwrap().starts_with("CREATE TABLE … USING lance: tables kept in another format come with extensions (1.2);"));
        assert!(refusal("CREATE TABLE t (id INT) USING ICEBERG").is_none());
        assert!(refusal("create or replace table if not exists t (a int) using Lance").unwrap().starts_with("CREATE TABLE … USING Lance: tables kept"));
        assert!(refusal("CREATE TABLE t USING parquet AS SELECT 1 AS a").unwrap().starts_with("CREATE TABLE … USING parquet: tables kept"));
        assert!(refusal("CREATE TABLE t (a INT) USING lance").unwrap().ends_with("published as Delta or Iceberg with WITH (publish = …)"));
        assert!(refusal("CREATE TABLE t (a INT) USING delta").unwrap().starts_with("CREATE TABLE … USING delta: tables kept as Delta come in 1.1"));
        for sql in ["CREATE TABLE t (a INT) USING iceberg", "create table t (a int) using Pondra", "CREATE TABLE t USING iceberg AS SELECT 1 AS a"] {
            assert!(refusal(sql).is_none(), "{sql}: a format a table is made in here");
        }
        for sql in ["CREATE TABLE t (id INT, v VECTOR(3))", "ALTER TABLE t ADD COLUMN v VECTOR(3)", "SELECT CAST(x AS VECTOR(3)) FROM t"] {
            assert!(refusal(sql).is_none(), "{sql}: VECTOR(n) is a type (FLOAT[n])");
        }
        // (the AI types kept free too, designs/ai-data-plan.md)
        assert!(refusal("CREATE TABLE t (v HALFVEC(768))").unwrap().starts_with("HALFVEC(n): half-precision vectors come with vector indexes"));
        assert!(refusal("ALTER TABLE t ADD COLUMN v sparsevec(30000)").unwrap().starts_with("SPARSEVEC(n): sparse vectors"));
        assert!(refusal("CREATE TABLE t (x TENSOR(FLOAT, 3, 224, 224))").unwrap().starts_with("TENSOR(…): tensors come after 1.0"));
        for sql in [
            "CREATE TABLE t AS SELECT * FROM a JOIN b USING (id)",
            "CREATE TABLE t (a INT) WITH (publish = 'delta')",
            "SELECT * FROM a JOIN b USING (id)",
            "SELECT 'VECTOR(3)' AS s",
            "SELECT vector FROM t",
            "SELECT tensor, halfvec FROM t",
            "SELECT * FROM vectors(3)",
            "CREATE INDEX i ON t USING hnsw (v)",
        ] {
            let refused = refusal(sql);
            assert!(refused.as_deref().is_none_or(|w| !w.contains("1.2") && !w.contains("ADR-051")), "{sql}: {refused:?}");
        }
    }

    /// `ai_agent`, kept free for 1.1: refused where it is called (a query, a CALL, a task's body) or made, in any case, and
    /// as a Flight function's name. A table, a view, a WITH query or a column named so is not one, and neither is a string.
    /// A table named `vector` is a table, not the type.
    #[test]
    fn keeps_ai_agent_free() {
        let says = function_named("ai_agent").unwrap();
        assert!(says.starts_with("ai_agent(…): comes with models in 1.1"), "{says}");
        for sql in [
            "SELECT ai_agent('Find why refunds jumped')",
            "CALL ai_agent('Find why refunds jumped', model => 'fast')",
            "CREATE TASK watch_refunds SCHEDULE '5 minutes' WHEN (SELECT count(*) > 50 FROM refunds_today) AS CALL ai_agent('Find why refunds jumped', model => 'fast')",
            "select AI_AGENT(x) from t",
            "SELECT \"ai_agent\"(1)",
            "SELECT pondra.ai_agent('x')",
            "SELECT * FROM t WHERE ai_agent(body) IS NOT NULL",
            "CREATE FUNCTION ai_agent(goal VARCHAR) RETURNS VARCHAR AS $$ SELECT goal $$",
            "CREATE OR REPLACE PROCEDURE crm.ai_agent() AS $$ SELECT 1 $$",
        ] {
            assert_eq!(refusal(sql).as_deref(), Some(says), "{sql}");
        }
        assert_eq!(function_named("AI_Agent"), Some(says));
        for sql in [
            "SELECT 'ai_agent(1)'",
            "SELECT ai_agent FROM t",
            "SELECT \"AI_AGENT\"(1)",
            "SELECT ai_agents(1)",
            "CREATE TABLE ai_agent (id INT, note VARCHAR)",
            "CREATE TABLE IF NOT EXISTS ops.ai_agent (id INT)",
            "INSERT INTO ai_agent (id) VALUES (1)",
            "COPY ai_agent (id) FROM STDIN",
            "CREATE VIEW ai_agent (a) AS SELECT 1",
            "CREATE TABLE runs (agent INT REFERENCES ai_agent (id))",
            "CREATE INDEX i ON ai_agent (id)",
            "WITH ai_agent (n) AS (SELECT 1) SELECT n FROM ai_agent",
            "WITH a AS (SELECT 1), ai_agent (n) AS MATERIALIZED (SELECT 2) SELECT * FROM ai_agent",
            "SELECT * FROM t AS ai_agent (a, b)",
        ] {
            assert_eq!(refusal(sql), None, "{sql}");
        }
        for sql in ["CREATE TABLE vector (a INT)", "INSERT INTO vector (a) VALUES (1)", "CREATE TABLE pg_notify (a INT)"] {
            assert_eq!(refusal(sql), None, "{sql}");
        }
    }

    /// The names kept free are no function a session has today, in any set (DataFusion's, ours or an extension's): 1.1 gives
    /// each its meaning, so none may already mean something.
    #[test]
    fn kept_names_are_no_function_yet() {
        let list = crate::lists::all().iter().find(|l| l.name == "functions").expect("the engine lists its functions");
        let rows = crate::lists::rows(list);
        assert!(rows.iter().any(|r| r["name"] == "ai_complete"), "the list has the ai functions");
        for f in FUNCTIONS {
            let named: Vec<_> = rows.iter().filter(|r| r["name"].as_str().is_some_and(|n| n.eq_ignore_ascii_case(f.name))).collect();
            assert!(named.iter().all(|r| !r["refused"].is_null()), "{} is a function already", f.name);
            assert!(named.iter().any(|r| r["refused"] == f.said() && r["source"] == "kept"), "{} is listed as refused", f.name);
        }
    }

    /// Advisory locks and LISTEN/NOTIFY, which Postgres has and Pondra doesn't yet: refused by name, with the words that say
    /// what to write instead, since a migration tool sends them first. A string, a column or a table named so is not one.
    #[test]
    fn names_what_postgres_has_and_pondra_lacks() {
        let advisory = |name: &str| ADVISORY.replace("{}", name);
        assert_eq!(refusal("SELECT pg_advisory_lock(1)"), Some(advisory("pg_advisory_lock")));
        assert_eq!(refusal("select pg_try_advisory_xact_lock(42)"), Some(advisory("pg_try_advisory_xact_lock")));
        assert_eq!(refusal("SELECT pg_advisory_unlock_all()"), Some(advisory("pg_advisory_unlock_all")));
        assert_eq!(refusal("LISTEN jobs"), Some(LISTEN.replace("{}", "LISTEN")));
        assert_eq!(refusal("notify jobs, 'x'"), Some(LISTEN.replace("{}", "NOTIFY")));
        assert_eq!(refusal("UNLISTEN *"), Some(LISTEN.replace("{}", "UNLISTEN")));
        assert_eq!(refusal("SELECT pg_notify('c', 'p')"), Some(LISTEN.replace("{}", "pg_notify")));
        assert!(refusal("LISTEN jobs").unwrap().starts_with("LISTEN: LISTEN and NOTIFY aren't built yet (planned for 1.1)"));
        assert!(refusal("SELECT pg_advisory_lock(1)").unwrap().contains("a transaction locks a row"));
        for sql in ["SELECT 'pg_advisory_lock(1)'", "SELECT advisory FROM t", "SELECT * FROM listen_log", "SELECT \"pg_advisory_lock\" FROM t"] {
            assert_eq!(refusal(sql), None, "{sql}");
        }
    }

    /// A function of the spark set, refused by name in a build without it (`spark_function`), and not in one with it.
    #[test]
    fn names_the_spark_functions_a_lean_build_leaves_out() {
        let said = spark_function("pmod", false).expect("pmod is the spark set's");
        assert!(said.contains("this lean build leaves out") && said.contains("Spark SQL") && said.contains(crate::codes::IN_THE_STANDARD_BUILD), "{said}");
        assert!(spark_function("PMOD", false).is_some(), "a name in any case");
        assert!(spark_function("spark_lcase", false).is_some(), "a rule's name a Spark SQL view keeps");
        assert_eq!(spark_function("pmod", true), None);
        assert_eq!(spark_function("length", false), None);
    }

    /// `ALTER TABLE [IF EXISTS] t SET USING format [LOCATION …]` and `SET ACCESS METHOD format` read as their grammar says:
    /// each form to its parts, `heap` as `pondra`, and a bad one refused with the words the reader gives.
    #[cfg(feature = "lake")]
    #[test]
    fn set_using_reads_each_form() {
        let plain = |table: &str, format: &str, location: Location| SetUsing { table: table.into(), if_exists: false, format: format.into(), location };
        assert_eq!(set_using("ALTER TABLE t SET USING iceberg").unwrap(), plain("t", "iceberg", Location::Here));
        assert_eq!(set_using("alter table s.t set using ICEBERG").unwrap(), plain("s.t", "iceberg", Location::Here));
        assert_eq!(set_using("ALTER TABLE t SET USING pondra").unwrap(), plain("t", "pondra", Location::Here));
        assert_eq!(set_using("ALTER TABLE t SET USING iceberg LOCATION DEFAULT").unwrap(), plain("t", "iceberg", Location::Default));
        assert_eq!(set_using("ALTER TABLE t SET USING iceberg LOCATION '@lake2'").unwrap(), plain("t", "iceberg", Location::At("@lake2".into())));
        assert_eq!(set_using("ALTER TABLE t SET USING iceberg LOCATION '@lake2/sales'").unwrap(), plain("t", "iceberg", Location::At("@lake2/sales".into())));
        assert_eq!(set_using("ALTER TABLE IF EXISTS t SET USING iceberg").unwrap(), SetUsing { if_exists: true, ..plain("t", "iceberg", Location::Here) });
        assert_eq!(set_using("ALTER TABLE t SET ACCESS METHOD heap").unwrap(), plain("t", "pondra", Location::Here));
        assert_eq!(set_using("ALTER TABLE IF EXISTS t SET ACCESS METHOD iceberg").unwrap(), SetUsing { if_exists: true, ..plain("t", "iceberg", Location::Here) });
        let err = |sql: &str| format!("{:#}", set_using(sql).expect_err(sql));
        for sql in ["ALTER TABLE t SET USING iceberg LOCATION 'plain/path'", "ALTER TABLE t SET USING iceberg LOCATION", "ALTER TABLE t SET USING iceberg LOCATION ''"] {
            assert!(err(sql).starts_with("LOCATION DEFAULT, or LOCATION '@connection'"), "{sql}: {}", err(sql));
        }
        assert!(err("ALTER TABLE t SET USING lance").starts_with("ALTER TABLE … SET USING lance: "), "{}", err("ALTER TABLE t SET USING lance"));
        assert!(err("ALTER TABLE t SET ACCESS METHOD lance").starts_with("ALTER TABLE … SET ACCESS METHOD lance: tables kept in another format"));
        assert!(err("ALTER TABLE t SET ACCESS METHOD iceberg LOCATION DEFAULT").contains("unexpected words near location"));
        assert!(err("ALTER TABLE t SET USING pondra extra").contains("unexpected words near extra"));
    }

    /// The moving forms are refused by name, with what comes in 1.1; the plain form is not refused here (L1's I12 runs it, and
    /// until it lands main answers as it does), nor is `SET ACCESS METHOD heap`.
    #[cfg(feature = "lake")]
    #[test]
    fn refuses_the_moving_forms_by_name() {
        for sql in ["ALTER TABLE t SET USING iceberg LOCATION DEFAULT", "ALTER TABLE IF EXISTS t SET USING iceberg LOCATION '@lake2/sales'", "alter table t set using pondra location '@lake2'"] {
            assert_eq!(refusal(sql).as_deref(), Some(MOVING), "{sql}");
        }
        for sql in ["ALTER TABLE t SET USING iceberg", "ALTER TABLE IF EXISTS t SET USING pondra", "ALTER TABLE t SET ACCESS METHOD heap"] {
            assert!(refusal(sql).is_none(), "{sql}: the plain form is not this entry's");
        }
        assert!(refusal("ALTER TABLE t SET USING iceberg LOCATION 'plain/path'").unwrap().starts_with("LOCATION DEFAULT, or LOCATION '@connection'"));
        assert!(refusal("ALTER TABLE t SET ACCESS METHOD lance").unwrap().starts_with("ALTER TABLE … SET ACCESS METHOD lance: tables kept"));
    }
}
