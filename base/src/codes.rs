//! Postgres's error codes (SQLSTATE) for Pondra's errors, whichever door they leave by (ADR-036
//! §4): the Postgres port sends them as Postgres does, HTTP as `code` beside `error` (and the
//! `x-pondra-sqlstate` header), Flight SQL as the nearest gRPC status, the Python client as
//! `PondraError.sqlstate`. So a client can tell a constraint from a syntax error, and retry what a
//! conflict refused (40001), without reading words. A typed error says its code; DataFusion's and
//! the rest are known by their words; anything else is XX000 (internal_error), as in Postgres.
//! An error may also say where in its statement's text it stood (`At`, E1), which each door says once beside the code.

/// The error of type `E` that `e` is or carries.
pub fn find<E: std::error::Error + 'static>(e: &anyhow::Error) -> Option<&E> { links(e).into_iter().find_map(|c| c.downcast_ref()) }

/// The SQLSTATE of an error.
pub fn of(e: &anyhow::Error) -> &'static str {
    if let Some(v) = find::<Violation>(e) {
        return v.1; // check_violation (a table's CHECK, a view's expectation), or an enum's invalid_text_representation
    }
    if let Some(c) = find::<Coded>(e) {
        return c.0;
    }
    if let Some(code) = machine(e) {
        return code;
    }
    // (without the lines a Python routine's error quotes, for every caller: they are its code, not what went wrong, so they never pick the code)
    match by_words(&unquoted(&words(e))) {
        "XX000" if planned_wrong(e) => "42000", // syntax_error_or_access_rule_violation
        code => code,
    }
}

/// Whether the planner refused the statement (DataFusion's `Plan`, whatever stands around it) and not one of its own parts (`Internal`): nothing ran, and
/// only another statement can do better, so its words are never an internal error, which a client may send again. A `Plan` error of the steps a
/// statement became is the engine's own fault, whichever kind it says: a rule's over them (`SanityCheckPlan`), or one that names a step (`HashJoinExec`).
fn planned_wrong(e: &anyhow::Error) -> bool {
    use datafusion::error::DataFusionError as D;
    let Some(mut d) = links(e).into_iter().find_map(|c| c.downcast_ref::<D>()) else { return false };
    while let D::Context(by, inner) = d {
        if by.starts_with(|c: char| c.is_ascii_uppercase()) && by.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return false; // (a rule over the steps: the rules over a statement are named in small letters)
        }
        d = inner;
    }
    let step = |w: &str| w.len() > 4 && w.ends_with("Exec");
    matches!(d.find_root(), D::Plan(said) if !said.starts_with("Plan: ") && !said.split(|c: char| !c.is_ascii_alphanumeric()).any(step))
}

/// The code of `e`, which no typed error coded, when it is the machine's or the bucket's own (the OS's, object_store's):
/// io_error (58030), or disk_full (53100), which a client retries. Its words are never read for one: the OS's
/// "Permission denied" or "Read-only file system" would read as a refusal (42501, 25006), which a client doesn't send
/// again, where the write passes once the disk or the bucket is back (11-08 audit L10; only Kafka told them apart, 11-06
/// audit L5). None for a file or an object that isn't there, known by its words still: asked for again, it isn't there;
/// and for an `io::Error` a library made with words of its own and no OS error (DataFusion's spill past its limit, 53100).
/// A store's error is read by its kind (`store`), and a `Generic` one by what it carries first: Pondra carries a store's
/// own error inside DataFusion's (`bridge::err`), and a web server's "lists nothing" is no fault of the machine's.
/// A place outside the lake (`OUTSIDE`) is no part of the machine: its own store asked it again already, and another node
/// would be told the same, so it has a code of its own, which no client sends again (`outside`).
fn machine(e: &anyhow::Error) -> Option<&'static str> {
    match its(e) {
        #[cfg(feature = "lake")]
        Some("58030") if links(e).into_iter().any(|c| matches!(c.downcast_ref(), Some(object_store_df::Error::Generic { store: OUTSIDE, .. }))) => Some(outside(e)),
        code => code,
    }
}

/// The store DataFusion's errors name for a place outside the lake: a bucket or a web server that a statement reads or writes.
pub const OUTSIDE: &str = "outside the lake";

/// The code of a place outside the lake that failed: refused (insufficient_privilege, as Postgres has it of a file its server
/// may not read), a bucket that isn't there (undefined_file), and else one that wasn't reached or couldn't answer
/// (fdw_unable_to_establish_connection).
#[cfg(feature = "lake")]
fn outside(e: &anyhow::Error) -> &'static str {
    use object_store::Error as E;
    let store = links(e).into_iter().find_map(|c| c.downcast_ref::<E>());
    let said = store.map(E::to_string).unwrap_or_default();
    match (store, crate::store_says::status(&said)) {
        (Some(E::PermissionDenied { .. } | E::Unauthenticated { .. }), _) | (_, Some(401 | 403)) => "42501",
        (_, Some(404)) => "58P01",
        _ => "HV00N",
    }
}

/// `machine`, wherever the store is.
fn its(e: &anyhow::Error) -> Option<&'static str> {
    use std::io::ErrorKind as K;
    #[cfg_attr(not(feature = "lake"), allow(unused_mut))]
    let mut bucket = None; // (a store's Generic error: the bucket's own, unless what it carries says otherwise)
    for c in links(e) {
        if let Some(io) = c.downcast_ref::<std::io::Error>() {
            #[cfg(feature = "lake")]
            if io.get_ref().is_some_and(|e| e.is::<object_store::Error>() || e.is::<object_store_df::Error>()) {
                continue; // (a store's, the next link)
            }
            return match io.kind() {
                K::NotFound => None,
                K::StorageFull => Some("53100"),
                K::PermissionDenied | K::ReadOnlyFilesystem => Some("58030"),
                _ if io.raw_os_error().is_some() => Some("58030"),
                _ => None,
            };
        }
        #[cfg(feature = "lake")] // (the bucket's: SlateDB's and Pondra's own object_store, and DataFusion's, a UNIQUE check on the leader's, 11-07 audit L7)
        {
            match c.downcast_ref::<object_store::Error>().map(store).or_else(|| c.downcast_ref::<object_store_df::Error>().map(store_df)) {
                Some(Some(code)) => return code,
                Some(None) => bucket = Some("58030"),
                None => {}
            }
        }
    }
    bucket
}

/// A store's error by its kind: Some(code), or Some(None) when its words say (an object that isn't there, a path or a
/// setting a caller wrote, a write a condition refused); None, a `Generic` one: what it carries, else the bucket's.
#[cfg(feature = "lake")]
fn store(e: &object_store::Error) -> Option<Option<&'static str>> {
    use object_store::Error as E;
    match e {
        E::Generic { .. } => None,
        E::NotSupported { .. } | E::NotImplemented { .. } => Some(Some("0A000")), // feature_not_supported (the store can't: a web server lists nothing)
        E::NotFound { .. } | E::InvalidPath { .. } | E::AlreadyExists { .. } | E::Precondition { .. } | E::NotModified { .. } | E::UnknownConfigurationKey { .. } => Some(None),
        _ => Some(Some("58030")), // (refused by the bucket, its credentials, a task lost: the machine's)
    }
}

/// `store`, for DataFusion's object_store (0.13).
#[cfg(feature = "lake")]
fn store_df(e: &object_store_df::Error) -> Option<Option<&'static str>> {
    use object_store_df::Error as E;
    match e {
        E::Generic { .. } => None,
        E::NotSupported { .. } | E::NotImplemented { .. } => Some(Some("0A000")),
        E::NotFound { .. } | E::InvalidPath { .. } | E::AlreadyExists { .. } | E::Precondition { .. } | E::NotModified { .. } | E::UnknownConfigurationKey { .. } => Some(None),
        _ => Some(Some("58030")),
    }
}

/// An error in words: its causes after it, each said once, DataFusion's and Arrow's labels taken off, and the files it
/// names as SQL named them (`ext_spec::readable`, the same at every door). A node leaves out more: `ext::said`.
pub fn words(e: &anyhow::Error) -> String {
    let mut out = String::new();
    for c in e.chain().map(|c| c.to_string()) {
        // Unwrap DataFusion's and Arrow's wrappers, repeatedly, so the inner message — the part a
        // user can act on — leads, not an engine-internal label.
        let mut c = uncontexted(&c).to_string();
        let mut file = String::new(); // (the one of a folder's files that is wrong)
        if let Some((name, cause)) = c.strip_prefix("Error when processing CSV file ").and_then(|c| c.split_once("\ncaused by\n")) {
            (file, c) = (format!("{name}: "), uncontexted(cause).to_string());
        }
        while let Some(inner) = ["External error: ", "Error during planning: ", "Arrow error: ", "Execution error: "]
            .iter()
            .find_map(|p| c.strip_prefix(p))
        {
            c = inner.to_string();
        }
        if let Some(once) = c.strip_prefix("Parquet error: ").filter(|r| r.starts_with("Parquet error: ")) {
            c = once.to_string(); // (DataFusion's label and Parquet's own, one word)
        }
        let c = parser_said(&c).unwrap_or(c);
        if !out.contains(c.trim()) {
            out += if out.is_empty() { "" } else { ": " };
            out += &file;
            out += &c;
        }
    }
    let out = SPILL_SAYS.iter().chain(POSTGRES_SAYS).fold(out, |out, (from, to)| out.replace(from, to));
    let coded = links(e).into_iter().find_map(|c| c.downcast_ref::<Coded>().map(|c| c.0).or_else(|| c.is::<Violation>().then_some("")));
    let out = match coded { // (types that don't go together)
        Some("P0001") => out, // (the user's own words: a RAISE, error())
        Some(_) => crate::unlike::given(dimensions(out)), // (said in our words already)
        None => crate::unlike::told(dimensions(out)),
    };
    let out = crate::store_says::told(&out); // (a bucket's or a web server's request that failed)
    crate::ext_spec::readable(&out) // (DataFusion's words for spilling, in the setting Pondra asks for, and in Postgres's words; files as SQL named them)
}

/// An error's text without the labels DataFusion puts before its cause (a rule's name for an analyzer rule's error,
/// `Optimizer rule '…' failed` for an optimizer rule's, the analyzer's check of what it is given), each a line before "caused by": what Pondra's own rules refuse
/// (`pondra_rules_before_coercion`, `pondra_lateral`) leads with its own words, not the rules' names.
fn uncontexted(c: &str) -> &str {
    let label = |l: &str| {
        let named = !l.is_empty() && l.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        named || (l.starts_with("Optimizer rule '") && l.ends_with("' failed")) || l == "Invalid input plan passed to Analyzer"
    };
    let mut c = c;
    while let Some((l, cause)) = c.split_once("\ncaused by\n") {
        if !label(l) {
            break;
        }
        c = cause;
    }
    c
}

/// The SQL parser's error, which DataFusion says twice (`SQL error: ParserError("…")`, then its source's `sql parser
/// error: …`), said once in Postgres's words: `syntax error: …` (42601, a tokenizer's error too). None: not the parser's.
fn parser_said(c: &str) -> Option<String> {
    if c.contains(crate::balanced::REFUSED) {
        return Some(c[c.find(crate::balanced::REFUSED)?..].trim_end_matches("\")").to_string()); // (its syntax is right: 54001)
    }
    if c.starts_with("SQL error: RecursionLimitExceeded") || c == "sql parser error: recursion limit exceeded" {
        return Some(format!("{}: a statement's parentheses, CASEs or subqueries nest deeper than its parser reads; name the inner ones in a WITH", crate::balanced::REFUSED)); // (the same)
    }
    if let Some(rest) = c.strip_prefix("sql parser error: ") {
        return Some(inside_quotes(format!("syntax error: {rest}")));
    }
    let quoted = ["SQL error: ParserError(\"", "SQL error: TokenizerError(\""].iter().find_map(|p| c.strip_prefix(p))?.strip_suffix("\")")?;
    // (its words as Rust's Debug quotes them: `\"`, `\\`, `\n` and the like back to what they stand for)
    let (mut said, mut chars) = (String::new(), quoted.chars());
    while let Some(ch) = chars.next() {
        said.push(match (ch, ch == '\\') {
            (_, true) => match chars.next()? {
                'n' => '\n',
                't' => '\t',
                'r' => '\r',
                other => other,
            },
            (ch, false) => ch,
        });
    }
    Some(inside_quotes(format!("syntax error: {said}")))
}

/// A statement sent inside quotes (`"SELECT …"`, as an agent may give one) reads as one string or name, not as SQL: its
/// syntax error says what to send instead.
fn inside_quotes(said: String) -> String {
    match ["an SQL statement, found: \"", "an SQL statement, found: '"].iter().any(|p| said.contains(p)) {
        true => format!("{said} (the statement is inside quotes, so it reads as one string or name: send the SQL itself, without them)"),
        false => said,
    }
}

/// An error in words for a client not shown code (`told`): a Python routine's quoted lines cut. A door that knows its
/// caller and may answer a routine's error words it for that caller instead (`told(e, scope.shows_code())`).
pub fn said(e: &anyhow::Error) -> String { told(e, false) }

/// An error in words for whoever sent the statement (`words`), a Python routine's quoted lines cut when the caller
/// may not see its code (S27: `unquoted`).
pub fn told(e: &anyhow::Error, shows_code: bool) -> String {
    match shows_code {
        true => words(e),
        false => unquoted(&words(e)),
    }
}

/// An error as every door answers it: the HTTP status its SQLSTATE takes, the SQLSTATE, and its words (`told`).
pub fn answer(e: &anyhow::Error, shows_code: bool) -> (u16, &'static str, String) {
    let code = of(e);
    (http(code), code, told(e, shows_code))
}

/// DataFusion's words for a spill that ran past its cap, and for spilling turned off, said with the
/// setting a user can change: `PONDRA_SPILL_GB`, not DataFusion's `datafusion.runtime.*` (which Pondra
/// refuses, invariant 188). The first words stay, so `codes::of` still reads them. A page has no disk to spill to, so its
/// words name its query pool (`memory_gb`) instead.
const SPILL_SAYS: &[(&str, &str)] = &[
    ("Please try increasing the config: `datafusion.runtime.max_temp_directory_size`.", "Raise PONDRA_SPILL_GB to let it spill more."),
    ("(DiskManager is disabled)", DISABLED),
];

/// DataFusion's words for what Postgres says otherwise, said in Postgres's words: a client (or an agent) that knows them
/// reads one error at every door. A scalar subquery that gives more than one row is 21000 either way (`by_words`).
/// Arrow's words for a list of the wrong length written to a fixed-size one (`VECTOR(3)`, `REAL[3]`: `friendly::vector`), in
/// pgvector's (22000): `expected 3 dimensions, not 2`.
fn dimensions(out: String) -> String {
    if !out.contains("Cannot cast to FixedSizeList(") {
        return out;
    }
    static WRONG: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?:Cast error: )?Cannot cast to FixedSizeList\((\d+)\): value at index \d+ has length (\d+)").expect("a regex")
    });
    WRONG.replace_all(&out, "expected $1 dimensions, not $2").into_owned()
}

const POSTGRES_SAYS: &[(&str, &str)] = &[
    ("Scalar subquery returned more than one row", "more than one row returned by a subquery used as an expression"),
    ("Arithmetic overflow: Overflow happened on: ", "value out of range: "),
    ("table \"pondra_view\" has ", "the query has "), // (`CREATE VIEW v (a, b) AS SELECT 1`, whose text gives its names so)
    ("table \"__in\" has ", "the subquery has "), // (`(a, b) IN (SELECT 1)`)
    ("pg_temp, public.", "public."), // (`text::TEMP_FIRST`: a table that isn't there, beside one of the session's own)
];

/// What a spill that is off says, in the setting a user can change: a page's query pool, `memory_gb`, or a node's `PONDRA_SPILL_GB`.
#[cfg(target_arch = "wasm32")]
const DISABLED: &str = "(nothing spills to disk on a page outside a Worker: run it in a Worker (new Worker(…, { type: 'module' })) to spill to the browser's storage, or raise memory_gb, up to memory_max_gb)";
#[cfg(not(target_arch = "wasm32"))]
const DISABLED: &str = "(nothing spills to disk: PONDRA_SPILL_GB is 0)";

/// A worker's error without the code it quotes, for a caller not shown it (S27): `failure` in worker.py ends it
/// with `  line 3: <the line>` for each place in the body, which become `  line 3`. Here for a procedure (and its
/// run's log), for a door's caller not shown code (`told`), in `ext::said`, which names no caller, and in `codes::of`,
/// so no quoted line picks an error's code.
pub fn unquoted(error: &str) -> String {
    let line = |l: &str| match l.strip_prefix("  line ").and_then(|r| r.split_once(": ")) {
        Some((n, _)) if n.chars().all(|c| c.is_ascii_digit()) => format!("  line {n}"),
        _ => l.to_string(),
    };
    error.lines().map(line).collect::<Vec<_>>().join("\n")
}

/// An error that says its own SQLSTATE.
#[derive(Debug)]
pub struct Coded(pub &'static str, pub String);

/// An error for DataFusion that keeps its SQLSTATE: a coded one anywhere in its chain goes as `DataFusionError::External`,
/// where `of` finds it again as the error's source (a function's own error is 38000 at every door, not an internal one);
/// the rest go in words. A Python function's and an extension's both (`pyfn.rs`, `extension.rs`).
pub fn for_datafusion(e: anyhow::Error) -> datafusion::error::DataFusionError {
    match links(&e).into_iter().find_map(|c| c.downcast_ref::<Coded>()) {
        Some(c) => datafusion::error::DataFusionError::External(Box::new(Coded(c.0, format!("{e:#}")))),
        None => datafusion::error::DataFusionError::Execution(format!("{e:#}")),
    }
}

impl std::fmt::Display for Coded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.1) }
}

impl std::error::Error for Coded {}

/// How a lean build (the main crate's Cargo.toml: `--no-default-features --features server`) ends its refusal (0A000) of a
/// part it leaves out, Spark SQL or the extension host: where the part is, and that getting it moves nothing. The lean
/// refusals that are fixed text (`kept.rs`) end with the same words, and smoke.py --lean reads them in each.
pub const IN_THE_STANDARD_BUILD: &str = "use the standard pondra program, which has it and opens the same lake and settings as they are";

/// `code`: an error with that SQLSTATE.
pub fn coded(code: &'static str, message: impl Into<String>) -> anyhow::Error { anyhow::Error::new(Coded(code, message.into())) }

/// `e`, with `code` where neither a typed error nor its words say one: what a reader of statements refuses is how one was
/// written (42601), so its caller says that once, where the reading ends, and none of it is an internal error (XX000,
/// which HTTP answers 500).
pub fn or(code: &'static str, e: anyhow::Error) -> anyhow::Error {
    match of(&e) {
        "XX000" => coded(code, format!("{e:#}")),
        _ => e,
    }
}

/// A request's JSON body as a `T`: one that can't be read is its caller's mistake (22P02), told with the `shape` it should
/// have.
pub fn body<'a, T: serde::Deserialize<'a>>(json: &'a [u8], shape: &str) -> anyhow::Result<T> {
    serde_json::from_slice(json).map_err(|e| coded("22P02", format!("the request's body can't be read: {e}; send {shape}")))
}

/// `coded`, as a function of the engine's says it.
pub fn refused(code: &'static str, message: impl Into<String>) -> datafusion::error::DataFusionError { for_datafusion(coded(code, message)) }

/// A row an expectation or a table's CHECK refuses (Postgres's `check_violation`, 23514), or a value
/// its column's enum doesn't list (22P02): its words, and its SQLSTATE.
#[derive(Debug)]
pub struct Violation(pub String, pub &'static str);

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for Violation {}

/// What an error is about: a table, as its lake names it, and the column or the constraint of it that was broken. The Postgres
/// port says each in a field of its own (`s t c n`), where a driver gives them to an application (psycopg's
/// `e.diag.constraint_name`); the words every door says name them too. A refusal crosses nodes with it (`ABOUT`).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct About {
    pub table: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub constraint: Option<String>,
    /// Another database's table: that database, as it is attached here (`there`). None: this one's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    /// The table whose row this one's rows still name (`links`): what is told of it goes by what its writer may read of that one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
}

/// The header one node tells another what its refusal is about in, beside `x-pondra-sqlstate`: an `About` as JSON.
pub const ABOUT: &str = "x-pondra-about";

impl About {
    pub fn column(table: &str, name: &str) -> About { About { table: table.into(), column: Some(name.into()), constraint: None, database: None, parent: None } }
    pub fn constraint(table: &str, name: &str) -> About { About { table: table.into(), column: None, constraint: Some(name.into()), database: None, parent: None } }

    /// `error`, about this: found again by `about`, its words and its code as they were.
    pub fn on(self, error: anyhow::Error) -> anyhow::Error { anyhow::Error::new(Named { about: self, error }) }
}

/// What `e` is about, where who refused said it.
pub fn about(e: &anyhow::Error) -> Option<&About> {
    e.chain().find_map(|c| match (c.downcast_ref::<Named>(), c.downcast_ref::<At>()) {
        (Some(n), _) => Some(&n.about),
        (_, Some(a)) => about(&a.error),
        _ => None,
    })
}

/// `e`, a write's into a table of the database attached here as `database`: about that database's table, which a user's grants
/// name by it (`Scope::told`), never this one's of the same name.
pub fn there(e: anyhow::Error, database: &str) -> anyhow::Error {
    match about(&e).cloned() {
        Some(a) => About { database: Some(database.into()), ..a }.on(e),
        None => e,
    }
}

/// `e`, another node's refusal read back, about what that node said in `ABOUT` (None, or a node from before it: `e` as it is).
pub fn about_said(e: anyhow::Error, said: Option<&[u8]>) -> anyhow::Error {
    match said.and_then(|s| serde_json::from_slice::<About>(s).ok()) {
        Some(about) => about.on(e),
        None => e,
    }
}

/// An error with what it is about. It stands in the error's chain in place of the error it carries, as `At` does.
#[derive(Debug)]
pub struct Named {
    about: About,
    error: anyhow::Error,
}

impl std::fmt::Display for Named {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.error) } // (its first words only, as `At`)
}

impl std::error::Error for Named {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { self.error.chain().nth(1) }
}

/// Did a rule refuse a row's value (`Violation`)?
pub fn violates(e: &anyhow::Error) -> bool { links(e).into_iter().any(|c| c.is::<Violation>()) }

/// Where in its statement's own text an error stood (E1, l6/e1-plan.md): its position in characters from the text's
/// start, the first at 1, as Postgres's `P` field counts. A door says it only where the spot is known in the text its
/// caller sent (`parsed::located`, `statement::spanned`; a script's statement's, `placed`), and says it once, beside
/// the SQLSTATE (`x-pondra-position`), in no new words. It stands in the error's chain in place of the error it
/// carries, which says the same words and whose causes follow it, so `{e}`, `{e:#}` and `words` read as they did; `of`
/// and the rest that look for a typed error look through it (`links`).
pub struct At {
    position: usize,
    error: anyhow::Error,
    /// Not yet the caller's: `position` counts in a text of the node's own running (a script's statement, a procedure's
    /// body), which this names (`id`). No door says it; whoever ran that text as part of a longer one counts it there
    /// (`lifted`), and the door, in the text its caller sent (`placed`).
    within: Option<u64>,
}

impl At {
    /// `error`, standing at `position` in its statement's text.
    pub fn on(error: anyhow::Error, position: usize) -> anyhow::Error { anyhow::Error::new(At { position, error, within: None }) }

    /// `error`, standing at `position` in `text`, which may not be its caller's (`At::within`).
    pub fn within(error: anyhow::Error, text: &str, position: usize) -> anyhow::Error { anyhow::Error::new(At { position, error, within: Some(id(text)) }) }
}

/// A text as an `At` names it: no copy kept, and only compared on an error's way out.
fn id(text: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut h);
    h.finish()
}

impl std::fmt::Display for At {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.error) } // (its first words only: the rest are its causes)
}

impl std::fmt::Debug for At {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.debug_struct("At").field("position", &self.position).field("within", &self.within).field("error", &self.error).finish() }
}

impl std::error::Error for At {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { self.error.chain().nth(1) }
}

/// Where `e` stood in its statement's text (`At`): its position from 1, in characters; None where it isn't known, or
/// known only in a text of the node's own (`At::within`).
pub fn at(e: &anyhow::Error) -> Option<usize> { ats(e).into_iter().find(|a| a.within.is_none()).map(|a| a.position) }

/// Whether `e` says where it stood in any text, its caller's or one of the node's own.
pub fn spotted(e: &anyhow::Error) -> bool { !ats(e).is_empty() }

/// `e`, a spot in `inner` that stands at byte `start` of `outer`, standing in `outer` too, which may not be its caller's
/// either: a script's statement's, in the script's text. Else `e` as it is.
pub fn lifted(e: anyhow::Error, inner: &str, outer: &str, start: usize) -> anyhow::Error {
    let position = in_text(&e, inner);
    lift(e, inner, outer, start, position)
}

/// `lifted` for a statement whose tree is `inner`'s parse, changed since only as a tree (`Places::Tree`): the planner's
/// own place in `inner`, where `inner` spells there the name its words quote (`checked`).
pub fn lifted_checked(e: anyhow::Error, inner: &str, outer: &str, start: usize) -> anyhow::Error {
    let position = checked(&e, inner);
    lift(e, inner, outer, start, position)
}

fn lift(e: anyhow::Error, inner: &str, outer: &str, start: usize, position: Option<usize>) -> anyhow::Error {
    match (outer.get(..start), outer.get(start..).is_some_and(|rest| rest.starts_with(inner)), position) {
        (Some(before), true, Some(position)) => {
            let position = before.chars().count() + position;
            At::within(e, outer, position)
        }
        _ => e,
    }
}

/// `e`, a spot in `sent`, the text its caller sent, said there (`at`): no door says a spot until it is placed so. Else
/// `e` as it is, and one placed already stays as it is.
pub fn placed(e: anyhow::Error, sent: &str) -> anyhow::Error {
    match (at(&e), in_text(&e, sent)) {
        (None, Some(position)) => At::on(e, position),
        _ => e,
    }
}

/// Where the places a statement's plan says stand in the text its caller sent (E1), from what the door and the front did
/// to that text (`path::door_placed`, `front::Expanded::sent`). Ordered `Lost` < `Tree` < `Sent`: two steps, one after
/// the other, leave the lesser (`and`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Places {
    /// Nowhere: a text pass, a host's statement, a variable's value or a language changed the text before it was read.
    Lost,
    /// The caller's text's parse, changed since only as a tree (a name the path placed, a view or a macro put in, a form
    /// written another way): the caller's nodes keep their places in the caller's text, a node from another text (a
    /// view's) keeps its own text's, so a place is said only where the caller's text spells there the name the error
    /// quotes (`checked`).
    Tree,
    /// The caller's text as it came: every place is one in it.
    Sent,
}

impl Places {
    /// The places after `self`'s step and then `then`'s.
    pub fn and(self, then: Places) -> Places { self.min(then) }

    /// `Sent` when `text` is `input` as it came, else `Lost`.
    pub fn of(text: &str, input: &str) -> Places { if text == input { Places::Sent } else { Places::Lost } }
}

/// Where the planner said `e` stood in the text it planned (`collect_spans`), under any spot a door said (`At`): its
/// `Diagnostic`'s place (line and column, from 1, as `position` takes them) and the name its words quote first, as
/// DataFusion says each (`column 'x' not found`, `table 's.t' not found`, `Invalid function 'f'`). None where it says
/// no place, or names nothing.
fn planned(e: &anyhow::Error) -> Option<((u64, u64), &str)> {
    let said = links(e).into_iter().find_map(|c| c.downcast_ref::<datafusion::error::DataFusionError>())?.diagnostic()?;
    let place = said.span.map(|s| (s.start.line, s.start.column)).filter(|&(line, column)| line > 0 && column > 0)?;
    Some((place, said.message.split('\'').nth(1).filter(|n| !n.is_empty())?))
}

/// Where `e` stood in `sql`, the text whose parse its plan's tree is (`Places::Tree`): the planner's place (`planned`),
/// where the name standing there in `sql` is the one its words quote (`spells`). A node another text brought (a view's
/// query) carries its own text's place, which seldom lands on that name in `sql`.
pub fn checked(e: &anyhow::Error, sql: &str) -> Option<usize> {
    let (place, name) = planned(e)?;
    let position = position(sql, Some(place))?;
    spells(sql, position, name).then_some(position)
}

/// Whether a name starts at `position` in `sql` (in characters, from 1) and ends as `name` does: its last part the same
/// word, in any case (`t.x` and `x` for `x`, `t` for `s.t`).
pub fn spells(sql: &str, position: usize, name: &str) -> bool {
    let Some((at, _)) = position.checked_sub(1).and_then(|p| sql.char_indices().nth(p)) else { return false };
    let word = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
    if sql[..at].chars().next_back().is_some_and(|c| word(c) || c == '"') {
        return false; // (inside a word, not at a name's start)
    }
    match (name_parts(&sql[at..]).pop(), name_parts(name).pop()) {
        (Some(here), Some(said)) => here.to_lowercase() == said.to_lowercase(),
        _ => false,
    }
}

/// The parts of the dotted name `s` starts with (`a."B c".d`), each as it reads (a quoted one without its quotes).
fn name_parts(s: &str) -> Vec<String> {
    let (mut out, mut rest) = (vec![], s);
    loop {
        let part = if let Some(quoted) = rest.strip_prefix('"') {
            let Some(end) = quoted.find('"') else { break }; // ("" inside a quoted name is no name of this test's)
            rest = &quoted[end + 1..];
            &quoted[..end]
        } else {
            let end = rest.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$')).unwrap_or(rest.len());
            let part = &rest[..end];
            rest = &rest[end..];
            part
        };
        if part.is_empty() {
            break;
        }
        out.push(part.to_string());
        match rest.strip_prefix('.') {
            Some(r) => rest = r,
            None => break,
        }
    }
    out
}

/// Where `e` stood in `text`, when one of its spots counts there (`At::within`).
fn in_text(e: &anyhow::Error, text: &str) -> Option<usize> {
    let id = id(text);
    ats(e).into_iter().find(|a| a.within == Some(id)).map(|a| a.position)
}

/// `e`'s spots, the outermost first: each `At` stands in the chain in place of the error it carries (`source`), so the
/// ones under it are found in that error.
fn ats(e: &anyhow::Error) -> Vec<&At> {
    let mut out = vec![];
    for c in e.chain() {
        out.extend(c.downcast_ref::<At>());
        if let Some(e) = carried(c) {
            out.extend(ats(e));
            break;
        }
    }
    out
}

/// The error an `At` or a `Named` stands in place of.
fn carried<'a>(c: &'a (dyn std::error::Error + 'static)) -> Option<&'a anyhow::Error> {
    c.downcast_ref::<At>().map(|a| &a.error).or_else(|| c.downcast_ref::<Named>().map(|n| &n.error))
}

/// `e`'s chain with an `At` or a `Named` read as the error it carries, so a typed error under one is still found, and with what an
/// `io::Error` was made of, which its own chain leaves out (a store's error, from a writer of bytes: a COPY's).
fn links(e: &anyhow::Error) -> Vec<&(dyn std::error::Error + 'static)> {
    let mut out = vec![];
    for c in e.chain() {
        match carried(c) {
            Some(e) => {
                out.extend(links(e));
                break;
            }
            None => {
                out.push(c);
                out.extend(c.downcast_ref::<std::io::Error>().and_then(std::io::Error::get_ref).map(|made_of| made_of as &(dyn std::error::Error + 'static)));
            }
        }
    }
    out
}

/// Where sqlparser's words say it stopped: `Some((line, column))` for `… at Line: l, Column: c`, `Some(None)` for the
/// text's end (`found: EOF`), None when they say nowhere. The last place said is the one.
pub fn stopped(said: &str) -> Option<Option<(u64, u64)>> {
    if said.contains("found: EOF") {
        return Some(None);
    }
    let at = |key: &str| said.rsplit_once(key).and_then(|(_, rest)| rest.split(|c: char| !c.is_ascii_digit()).next()?.parse().ok());
    Some(Some((at("at Line: ")?, at(", Column: ")?)))
}

/// The position in `sql` (from 1, in characters) of sqlparser's `line` and `column` (both from 1, a column in
/// characters, as its tokenizer counts them), or of the text's end (None: one past its last character that isn't a
/// space, as Postgres says "at end of input"). None: no such place in `sql`.
pub fn position(sql: &str, place: Option<(u64, u64)>) -> Option<usize> {
    let Some((line, column)) = place else { return Some(sql.trim_end().chars().count() + 1) };
    let (line, column) = (usize::try_from(line).ok()?.checked_sub(1)?, usize::try_from(column).ok()?);
    let mut lines = sql.split('\n');
    let before: usize = lines.by_ref().take(line).map(|l| l.chars().count() + 1).sum();
    let this = lines.next()?.chars().count();
    (column >= 1 && column <= this + 1).then_some(before + column)
}

/// The spot at `position` in `sql`, drawn as psql draws it: `LINE {n}: ` and the line that holds it, then a `^` under its
/// character (or one past the line's last, for the end of input). None where `position` is 0 or past the text's end + 1.
pub fn caret(sql: &str, position: usize) -> Option<String> {
    if position == 0 || position > sql.chars().count() + 1 {
        return None;
    }
    let mut start = 0;
    for (i, line) in sql.split('\n').enumerate() {
        let len = line.chars().count();
        if position <= start + len + 1 {
            let column = position - start;
            let prefix = format!("LINE {}: ", i + 1);
            let shown = line.strip_suffix('\r').unwrap_or(line);
            return Some(format!("{prefix}{shown}\n{}^", " ".repeat(prefix.chars().count() + column - 1)));
        }
        start += len + 1;
    }
    None
}

/// A code another node answered with (`x-pondra-sqlstate`), as one of this node's: five digits or
/// capital letters, each kept once (a code is `&'static`). XX000 says nothing, so it is none.
pub fn received(code: &str) -> Option<&'static str> {
    static SEEN: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<&'static str>>> = std::sync::LazyLock::new(Default::default);
    if code.len() != 5 || code == "XX000" || !code.bytes().all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()) {
        return None;
    }
    let mut seen = SEEN.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(c) = seen.get(code) {
        return Some(c);
    }
    let c: &'static str = Box::leak(code.to_string().into_boxed_str());
    seen.insert(c);
    Some(c)
}

/// The words of a write the site's browser storage can't keep, because its quota is full (`web/` says so when the browser
/// refuses a write). A node's full disk is 53100 too, so this is the same answer at every door: `page::FULL` re-exports it.
#[cfg(feature = "lake")] // (a page's words: the page is the core's lake, built with it)
pub const FULL: &str = "this site's browser storage is full";

/// The code an error's words point to (the first that matches, most particular first).
fn by_words(text: &str) -> &'static str {
    let t = text.to_lowercase();
    let has = |w: &str| t.contains(w);
    let first_said = |w: &str| t.split_once(' ').is_some_and(|(_, rest)| rest.starts_with(w)); // (`v is a view…`: what a name is, said first)
    match () {
        _ if has("could not serialize") => "40001",                                             // serialization_failure
        _ if has("dimensions, not ") && has("expected ") => "22000",                            // data_exception (pgvector's: a vector of the wrong length, `dimensions`)
        _ if has("cannot insert a non-default value") || has("can only be updated to default") => "428C9", // generated_always
        _ if has("more than one row returned by a subquery") || has("scalar subquery returned more than one row") => "21000", // cardinality_violation (`one_row::MANY`; DataFusion's and spmd's words for one that reads no outer row)
        _ if has("nextval: reached") => "2200H",                                                // sequence_generator_limit_exceeded
        _ if has("is not yet defined in this session") => "55000",                              // object_not_in_prerequisite_state
        _ if has("there is no variable ") => "42704",                                            // undefined_object (`SELECT @x`)
        _ if has("is not a variable which can be viewed with 'show'") || has("unrecognized configuration parameter") => "42704", // undefined_object (DataFusion's words, and Postgres's, which `SHOW my.setting` raises in SQL)
        _ if has("is a session's:") => "55000",                                                 // (a SET, BEGIN or TEMP table sent with no session: send x-pondra-session)
        _ if has("violates check constraint") => "23514",                                       // check_violation
        _ if has("violates foreign key constraint") => "23503",                                 // foreign_key_violation (a link's FAIL, carried in words: an INSERT … SELECT's)
        _ if has("is not null, and a row gives it no value") || has("violates not-null") || has("has null but schema specifies non-nullable") || has("declared as non-nullable but contains null") => "23502", // not_null_violation (a page's INSERT and UPDATE: DataFusion's and Arrow's words)
        _ if has("duplicate key") => "23505",                                                   // unique_violation
        _ if has("permission denied") || has("may not ") && (has("this user") || has("this token")) => "42501", // insufficient_privilege
        _ if has("wrong token") || has("password authentication failed") => "28P01",            // invalid_password
        _ if has("sql error: parsererror") || has("syntax error") || has("expected: ") && has("found: ") => "42601", // syntax_error
        _ if has("inconsistent data length across values list") => "42601", // (a VALUES whose rows differ in width: Postgres says syntax_error too)
        _ if has("must appear in the group by clause") => "42803", // grouping_error (a column beside a GROUP BY: `dialect_fns::hinted`)
        _ if has("aggregate functions are not allowed in ") => "42803", // grouping_error (an aggregate in a WHERE or a GROUP BY: Postgres's own code)
        _ if has("aggregate function calls cannot be nested") => "42803", // grouping_error (`sum(sum(x))`: Postgres's own code)
        _ if has("for select distinct, order by expressions") => "42P10", // invalid_column_reference (a key the list doesn't have, in Postgres's words too)
        _ if has("distinct on expressions must match initial order by") => "42P10", // invalid_column_reference (Postgres's own words and code)
        _ if has("order by column out of bounds") => "42P10", // invalid_column_reference (`ORDER BY 5` past the select list's columns, as Postgres has it)
        _ if has("the window ") && has(" is not defined") => "42704", // undefined_object (`OVER w` with no WINDOW clause)
        _ if has("ambiguous reference to unqualified field") => "42702",                        // ambiguous_column (DataFusion's words: `age` that both sides of a join have)
        _ if has("no field named") || has("not found in struct") || has("column") && has("not found") || has("no column ") || has("column \"") && has("\" of relation \"") && has("does not exist") => "42703", // undefined_column
        _ if has("constraint \"") && has("\" of relation \"") && has("does not exist") => "42704", // undefined_object (Postgres's code for a constraint that isn't there)
        _ if has("window functions are not allowed") || has("invalid window frame") => "42P20", // windowing_error
        _ if has("set-returning functions are not allowed") => "0A000",                         // feature_not_supported (`WHERE unnest(l)`: Postgres's own code)
        _ if has("only count takes a *") => "42883",                                            // undefined_function (`max(*)`)
        _ if has(" lists to have the same length") => "22023",                                  // invalid_parameter_value (`map([1], [1, 2])`)
        _ if has("subquery must return only one column") => "42601",                            // syntax_error (`SELECT (SELECT 1, 2)`, `1 IN (SELECT 1, 2)`: Postgres's own code)
        _ if has("invalid unicode scalar value") => "22023", // invalid_parameter_value (`chr(-1)`)
        _ if has("table name ") && has(" is given more than once") => "42712",                 // duplicate_alias (`FROM a, a`)
        _ if has("column ") && has(" is given more than once") => "42701",                     // duplicate_column (`CREATE TABLE t (a INT, a INT)`)
        _ if has("cannot cast type ") || has("cannot cast a list to type ") => "42846",                                               // cannot_coerce (`[1]::INT`)
        _ if has("which is not a composite type") => "42809",                                   // wrong_object_type (`(1).a`)
        _ if has("operator does not exist") || has("unary operator '") => "42883", // undefined_function (`1 = [1]`, `unlike`; `-'a'`)
        _ if has("types ") && has("cannot be matched") || has("must be type boolean, not type") || has("cannot subscript type") => "42804", // datatype_mismatch (a CASE, UNION or ARRAY of two such types, `unlike`)
        _ if has("invalid function") || has("function") && (has("not found") || has("does not exist")) || has("no function ") => "42883", // undefined_function
        _ if has("table '") && has("not found") || has("no table ") || has("no table or view") || has("no view ") || has("relation") && has("does not exist") || has("invalid qualifier") => "42P01", // undefined_table
        _ if has("no schema ") || has("schema") && has("does not exist") => "3F000",            // invalid_schema_name
        _ if has("type \"") && has("does not exist") => "42704",                                // undefined_object (`types.rs`)
        _ if has("because column") && (has("uses it") || has("use it")) => "2BP01",              // dependent_objects_still_exist (DROP TYPE)
        _ if has(" is read by ") => "2BP01",                                                     // dependent_objects_still_exist (DROP TABLE that a view or a task reads)
        _ if has("can't change while these follow it") => "2BP01",                               // dependent_objects_still_exist (UPDATE or DELETE under a view that can't take it)
        _ if first_said("is a view") || first_said("is a table") => "42809",                    // wrong_object_type (a view's name where a table's goes, or the other way)
        _ if has("already has a column") => "42701",                                           // duplicate_column (ALTER TABLE … ADD or RENAME COLUMN)
        _ if t.starts_with("schema ") && has("already exists") => "42P06",                      // duplicate_schema
        _ if has("already exists") || has("exists already") => "42P07",                        // duplicate_table
        _ if has("multiple primary keys") => "42P16",                                          // invalid_table_definition
        _ if has("ntile requires a positive integer") || has("argument of ntile must be greater") => "22014",
        _ if has("divide by zero") || has("division by zero") => "22012",                       // division_by_zero
        _ if has("field position must not be zero") => "22023",                                // invalid_parameter_value (split_part's field 0, Postgres's code)
        _ if has("unsupported date_trunc granularity") => "22023", // invalid_parameter_value (a unit date_trunc doesn't know; before the words a unit's own quoted text may carry)
        _ if has("date part '") && has("' not supported") => "22023", // invalid_parameter_value (EXTRACT of a part there isn't: DataFusion's words)
        _ if has("limit must be >=") => "2201W", // invalid_row_count_in_limit_clause (`LIMIT -1`: DataFusion's words, as the next two)
        _ if has("offset must be >=") => "2201X", // invalid_row_count_in_result_offset_clause
        _ if has("negative count not allowed") => "22011", // substring_error
        _ if has("invalid preceding or following size") => "22013", // invalid_preceding_or_following_size (a window's bound below nothing)
        _ if has("invalid escape character in similar to") => "22025", // invalid_escape_sequence (`SIMILAR TO … ESCAPE` with more than one character)
        _ if has("op any/all (array) requires array on right side") => "42809", // wrong_object_type (Postgres's own words and code)
        _ if has(" lambda must return boolean, got ") => "42804", // datatype_mismatch (`list_filter(l, x -> x + 1)`)
        _ if has("invalid regex") || has("invalid regular expression") || has("did not compile") => "2201B", // invalid_regular_expression (a pattern the regex engine can't read: `~`, SIMILAR TO, regexp_*)
        _ if has("overflow") || has("out of range") || has("is out of bounds for sequence") => "22003", // numeric_value_out_of_range
        _ if has("can't cast value") || has("too large to store in a decimal") || has("too small to store in a decimal") || int_overflow_text(&t) => "22003", // (Arrow's words for a number that doesn't fit: a value cast to a narrower integer, a decimal's precision, digits that overflow an integer)
        _ if has("csv error") || has("json error") => "22P04", // bad_copy_file_format (a file read as CSV or JSON is malformed: Arrow's words, e.g. a line with more fields than the schema has)
        _ if nan_into_decimal(&t) => "0A000", // feature_not_supported (NaN into a decimal: the planner's own cast, as `casts::into` refuses it)
        _ if has("error parsing timestamp from") => "22007", // invalid_datetime_format (to_date, to_timestamp and their other names: text their format doesn't read)
        _ if has("cast error") || has("cannot cast") || has("can't cast") || has("invalid input syntax") || has("could not parse") || has("invalid input value for enum") => "22P02", // invalid_text_representation
        _ if has("can't reach the bucket") || has("catching up with its leader") || has("no longer leads") => "57P03", // cannot_connect_now (a leader cut off, a node just started, a follower's leader gone: ask again)
        _ if has("a blob: url is read only by the tab that made it") => "58P01",               // undefined_file (a tab's file revoked, or another tab's: `web/`'s words, before "read only" could match)
        _ if has("error sending request") => "58030",                                           // io_error (the bucket or another node didn't answer: try again)
        _ if has("deadlock detected") => "40P01",                                               // deadlock_detected (`locks.rs`)
        _ if has("lock timeout") || has("could not obtain lock") => "55P03",                    // lock_not_available (a lock wait, or NOWAIT)
        _ if has("this node is stopping") => "57P01",                                           // admin_shutdown (a drain ends a wait)
        _ if has("statement timeout") || has("canceling statement") || has("timed out") => "57014", // query_canceled
        _ if has("used disk space during the spilling") => "53100", // disk_full (a query spilled past PONDRA_SPILL_GB: DataFusion's words, before "out of memory" could match)
        #[cfg(feature = "lake")] // (a page's words: the page is the core's lake, built with it)
        _ if has(FULL) => "53100",                                                              // disk_full (a page's browser storage is over its quota: `FULL`, `web/`'s words)
        _ if has("or move the lake to a folder (alter database") => "53100", // a lake in memory past its spill cap or the disk's room (memory::full)
        _ if has("resources exhausted") || has("out of memory") || has("memory limit") => "53200", // out_of_memory
        _ if has("nests more than") && has(" deep") || has(crate::balanced::REFUSED) => "54001", // statement_too_complex (a statement, an XPath, an XML document or a schema nested past its limit: `sparksql::xpath::DEEPEST`)
        _ if has("too many") && has("at once") => "53300",                                      // too_many_connections (a user's queries at once)
        _ if has("come in 1.0") || has("come in 1.1") || has("comes in 1.1") || has("coming in 1.1") => "0A000", // feature_not_supported (a statement 1.1 brings, or a table kept as Iceberg or Delta, refused by name where it is read as text: `kept.rs`)
        _ if has("come with extensions") || has("with vector indexes") => "0A000", // feature_not_supported (a table's format or a vector's type, kept free for 1.2 and after 1.0: `kept.rs`)
        _ if has("not supported") || has("isn't supported") || has("not implemented") || has("not yet supported") => "0A000", // feature_not_supported
        _ if has(" column: it stays") || has("one table at a time") || has("'s last column (drop table") => "0A000", // (a node's ALTER TABLE: a key, partition, TTL or order column dropped)
        _ if has("read-only") || has("read only") => "25006",                                   // read_only_sql_transaction
        _ if has("names given") => "42P10", // invalid_column_reference (a derived table's names that don't match its columns, `AS d(x, y, z)`; last, as a name of a column or table is the user's own text)
        // (DataFusion's planner, on a statement Postgres refuses with these)
        _ if has("schema contains duplicate unqualified") => "42701",                           // duplicate_column (`CREATE TABLE t (a INT, a INT)`)
        _ if has("schema contains duplicate") || has("with query name") => "42712",             // duplicate_alias (`FROM a, a`, two CTEs of one name)
        _ if has("queries have different number of columns") || has("requires a table name") => "42601", // syntax_error (a UNION's sides, `SHOW COLUMNS` of nothing)
        _ if has("cannot infer common argument type") => "42883",                               // undefined_function (`ts > 5`: Postgres has no such operator)
        _ if has("cannot find column with position") => "42P10",                                // invalid_column_reference (`GROUP BY 9`)
        _ if has("was not provided a value") || has("no value found for placeholder") => "42P02", // undefined_parameter (`$1` sent with no value)
        _ if has("non-boolean predicate") || (has("argument #") || has(" argument must be a")) && has("must be a") => "42804", // datatype_mismatch (`WHERE 1`, `generate_series('a', 'b')`)
        _ if has("arguments to grouping must be") => "42803",                                   // grouping_error (`GROUPING(x)` of what the GROUP BY hasn't: Postgres's words)
        _ if BAD_VALUES.iter().any(|w| has(w)) => "22023",                                      // invalid_parameter_value (a function's own words for a value it can't use)
        _ if given_wrong(&t) || takes(text) => "42883",                                       // undefined_function (a function's own words for arguments it doesn't take)
        _ if has("unsupported function argument type") => "42883",                              // undefined_function (a table function this build doesn't have, given arguments by name)
        _ => "XX000",                                                                          // internal_error
    }
}

/// What functions say, in lower case, of an argument of the right type whose value they can't use (`mask('abc', 'XY')`, a pattern, a time zone).
const BAD_VALUES: &[&str] = &[
    " is one character, not ", " isn't a time zone", "invalid xpath", "invalid xml document", " isn't taken: ", "the text isn't json", " is not valid hex", "failed to decode value using ",
    ": the charsets are ", "invalid conversion type", "invalid escape string", ", so the group index ", " must have equal lengths", "step can't be 0 for function ", " expects desc or asc",
    ": unknown format '", ": invalid xml", " isn't read here: ", " are read here", " isn't one spark takes",
];

/// Whether lowercase `t` is what a function says of arguments it doesn't take, in the many ways DataFusion's and ours do: too many or too few, or of
/// another type. The engine's own faults speak of a plan, a file or a task.
fn given_wrong(t: &str) -> bool {
    let has = |w: &str| t.contains(w);
    let of = |said: &[&str]| said.iter().any(|w| has(w));
    has("function") && of(&[" requires ", "unsupported data type", " expects ", " only accepts ", "unexpected scalar type"])
        || of(&["user-defined coercion failed", " is a number, not ", " expects list as first argument", "found unsupported return type ", "got an unexpected scalar type", "unexpected argument type", "unexpected first argument type", "unsupported data type ", "unsupported type for ", " is needed, not ", " only support unions", " expects array arguments", "expected a signed integer literal", "expected an integer value", "expected array<", " expects at least one argument", " expects the first argument to be ", " expects list/",
            " requires the input expression plus ", " requires 0-th ", "'s struct has the fields ", "can't compare arrays of different types", " must be a union", "unnest() can only be applied to "])
        || has(" requires at least ") && has(" argument")
        || has(" requires ") && of(&[" arguments, got ", " argument, got ", " second argument to be ", " to be a non-empty constant string"])
}

/// Whether `said` says what a function `takes` (`round_even takes a number, not boolean`), and not what a table, a sequence, a step of the engine's or a
/// statement does (`CREATE OR ALTER TABLE takes the table's columns`: a function's name is in small letters).
pub(crate) fn takes(said: &str) -> bool {
    let before = said.split_once(" takes ").map(|(before, _)| before.strip_suffix(')').and_then(|call| call.split_once('(')).map_or(before, |(name, _)| name)); // (`to_csv(struct) takes`)
    let by = before.and_then(|b| b.rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next());
    by.is_some_and(|by| !["", "it", "It", "sequence", "pondra"].contains(&by) && !by.bytes().any(|b| b.is_ascii_uppercase()))
}

/// Whether lowercase `t` holds Arrow's words for digits (an optional sign) that overflow an integer type:
/// `cannot cast string '99999999999' to value of int32 type`. Other text (`'abc'`) is not an overflow.
fn int_overflow_text(t: &str) -> bool {
    let Some((_, rest)) = t.split_once("cannot cast string '") else { return false };
    let Some((digits, after)) = rest.split_once('\'') else { return false };
    let digits = digits.strip_prefix(['+', '-']).unwrap_or(digits);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) && after.starts_with(" to value of int")
}

/// Whether lowercase `t` holds Arrow's words for NaN cast to a decimal (`cannot cast string 'nan' to value of decimal128(5, 2)
/// type`): a decimal here holds numbers only, so it is refused as `casts::into` refuses it (0A000), wherever the cast is made.
fn nan_into_decimal(t: &str) -> bool { t.contains("cannot cast string 'nan' to value of decimal") }

/// The SQLSTATE of one of Postgres's condition names (a script's `EXCEPTION WHEN unique_violation`).
pub fn named(name: &str) -> Option<&'static str> {
    const NAMES: &[(&str, &str)] = &[
        ("serialization_failure", "40001"), ("check_violation", "23514"), ("foreign_key_violation", "23503"), ("not_null_violation", "23502"), ("unique_violation", "23505"),
        ("insufficient_privilege", "42501"), ("invalid_password", "28P01"), ("syntax_error", "42601"), ("undefined_column", "42703"),
        ("undefined_function", "42883"), ("undefined_table", "42P01"), ("invalid_schema_name", "3F000"), ("invalid_catalog_name", "3D000"), ("duplicate_schema", "42P06"), ("duplicate_table", "42P07"),
        ("division_by_zero", "22012"), ("numeric_value_out_of_range", "22003"), ("invalid_text_representation", "22P02"),
        ("query_canceled", "57014"), ("out_of_memory", "53200"), ("too_many_connections", "53300"), ("feature_not_supported", "0A000"),
        ("read_only_sql_transaction", "25006"), ("invalid_foreign_key", "42830"), ("raise_exception", "P0001"), ("assert_failure", "P0004"), ("internal_error", "XX000"),
    ];
    NAMES.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, c)| *c)
}

/// What kind of error a SQLSTATE is, for a door whose protocol has no SQLSTATE: each code's kind is said once, in
/// `KINDS`, and each door maps a kind to its protocol once (HTTP's status here, gRPC's code in `flight`, Iceberg REST's
/// exception in `iceberg_rest`). The exact code still rides along wherever the protocol has room for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The request is wrong: syntax, a value, a name used wrongly, a procedure's RAISE, a Python routine's own error.
    Invalid,
    /// A row breaks a constraint, or the transaction isn't in a state to do it.
    Refused,
    /// Sign in, or sign in again.
    SignIn,
    /// Not allowed.
    Denied,
    /// No such table, column, function, type, schema, database, cursor or prepared statement.
    Missing,
    /// It is there already: a table, a column, a key.
    Exists,
    /// Try again: a serialization failure, a deadlock.
    Retry,
    /// Not now: a wrong state, a lock not available, something still depends on it.
    State,
    /// Past a limit on what can be sent.
    TooBig,
    /// Too many of a user's queries at once (a quota).
    Busy,
    /// Out of memory or disk.
    Exhausted,
    /// The statement ran past its time, or was cancelled.
    Timeout,
    /// Try again soon: catching up, cut off, stopping, the bucket or another node silent.
    Unavailable,
    /// Not supported.
    Unsupported,
    /// A real fault.
    Internal,
}

/// Each code's kind: exact codes first, then a class (the first two characters); a code in neither is `Internal`.
const KINDS: &[(&str, Kind)] = &[
    ("28", Kind::SignIn),
    ("42501", Kind::Denied),
    ("42P01", Kind::Missing),
    ("42703", Kind::Missing),
    ("42883", Kind::Missing),
    ("42704", Kind::Missing),
    ("3F000", Kind::Missing),
    ("3D000", Kind::Missing),
    ("34000", Kind::Missing), // invalid_cursor_name: no such cursor
    ("26000", Kind::Missing), // invalid_sql_statement_name: no such prepared statement
    ("42P07", Kind::Exists),
    ("42P06", Kind::Exists), // duplicate_schema
    ("42P04", Kind::Exists), // duplicate_database (a lake is in that place: `ddl::TAKEN`)
    ("42701", Kind::Exists),
    ("42710", Kind::Exists), // duplicate_object (a connection's name taken: `connect.rs`)
    ("23505", Kind::Exists),
    ("53300", Kind::Busy),
    ("0A000", Kind::Unsupported),
    ("54001", Kind::Invalid), // statement_too_complex (functions, views or procedures calling each other 16 deep)
    ("54000", Kind::TooBig), // program_limit_exceeded (a page's rows past PONDRA_WEB_SEND_MB: too big to send)
    ("57014", Kind::Timeout),
    ("58P01", Kind::Missing), // undefined_file (a file, or a folder's lake, that a statement names)
    ("58030", Kind::Unavailable), // io_error: the bucket or another node didn't answer
    ("HV00N", Kind::Unavailable), // fdw_unable_to_establish_connection: a bucket or a web server outside the lake didn't (`outside`)
    ("40003", Kind::Internal), // statement_completion_unknown: a write's answer lost, which may have landed; not to send blindly again (`log::Refusal::told`): 500, Flight's Internal, Iceberg's CommitStateUnknownException
    ("40", Kind::Retry),
    ("55", Kind::State),
    ("2B", Kind::State),
    ("53", Kind::Exhausted),
    ("08", Kind::Unavailable),
    ("57", Kind::Unavailable),
    ("21", Kind::Invalid),
    ("22", Kind::Invalid),
    ("23", Kind::Refused),
    ("25", Kind::Refused),
    ("3B", Kind::Invalid), // a savepoint that isn't there
    ("42", Kind::Invalid),
    ("P0", Kind::Invalid),
    ("38", Kind::Invalid),
    ("0Z", Kind::Invalid), // stacked_diagnostics_accessed_without_active_handler (a bare RAISE outside a handler)
    ("0L", Kind::Invalid), // invalid_grantor, invalid_grant_operation (a privilege its kind doesn't have)
];

/// A SQLSTATE's kind (`KINDS`).
pub fn kind(code: &str) -> Kind {
    let exact = KINDS.iter().find(|(c, _)| *c == code);
    let class = || KINDS.iter().find(|(c, _)| c.len() == 2 && code.starts_with(c));
    exact.or_else(class).map_or(Kind::Internal, |(_, k)| *k)
}

/// The HTTP status of a SQLSTATE (ADR-036 §4), by its kind. A client's own mistake — bad SQL, a value that breaks a
/// constraint, a name that isn't there — is a 4xx, so a proxy, a monitor or a tool reads it as the user's error, not a
/// server fault; a transient condition (catching up, a timeout, the bucket not answering) is 503, to try again; only a
/// real fault (XX, 58 but a file that isn't there, an unknown code) is 500. The body still carries the message and `x-pondra-sqlstate` the exact
/// code, for a client that wants more than the class.
pub fn http(code: &str) -> u16 {
    match kind(code) {
        Kind::Invalid | Kind::Refused => 400,
        Kind::SignIn => 401,
        Kind::Denied => 403,
        Kind::Missing => 404,
        Kind::Exists | Kind::Retry | Kind::State => 409,
        Kind::TooBig => 413,
        Kind::Busy => 429,
        Kind::Unsupported => 501,
        Kind::Exhausted | Kind::Timeout | Kind::Unavailable => 503,
        Kind::Internal => 500,
    }
}

#[cfg(test)]
mod tests {
    /// A place counts where a name starts there whose last part is the one the error names, in any case: `t.nope` and
    /// `"Nope"` for `nope`, `t` for `crm.t`; never inside a word, nor on another name.
    #[test]
    fn a_body_that_cant_be_read_is_its_callers_mistake() {
        for json in ["", "{", "{}", "[]", "5", "{\"to\": 5}", "{\"to\": \"x\"} more"] {
            let e = super::body::<std::collections::BTreeMap<String, String>>(json.as_bytes(), "{\"to\": \"x\"}");
            match json {
                "{}" => assert!(e.is_ok()),
                _ => assert_eq!(super::of(&e.expect_err(json)), "22P02", "{json}"),
            }
        }
    }

    #[test]
    fn a_place_is_checked_by_the_name_standing_there() {
        let sql = "SELECT t.nope, \"Nope\", nope2 FROM t";
        for (position, name, spells) in [
            (8, "nope", true),    // (`t.nope`, from its first part)
            (10, "nope", true),   // (`nope` after `t.`)
            (16, "nope", true),   // (`"Nope"`)
            (24, "nope", false),  // (`nope2`, another name)
            (9, "nope", false),   // (on the dot)
            (11, "nope", false),  // (inside `nope`)
            (35, "crm.t", true),  // (`t`, the name the path placed `crm.` before)
            (35, "\"Crm\".u", false),
            (99, "nope", false),  // (past the text)
            (0, "nope", false),
        ] {
            assert_eq!(super::spells(sql, position, name), spells, "{position} {name}");
        }
        assert_eq!(super::Places::Tree.and(super::Places::Sent), super::Places::Tree);
        assert_eq!(super::Places::Sent.and(super::Places::Lost), super::Places::Lost);
        assert_eq!(super::Places::of("a", "a"), super::Places::Sent);
    }

    #[test]
    fn each_code_has_one_kind_and_each_door_reads_the_kind() {
        use super::{http, kind, Kind::*};
        // (every code Pondra sends, 11-03; the HTTP statuses are the ones before kinds, except a missing cursor, prepared
        // statement or savepoint, which were 500, a fault, and are now the user's 404 and 400, as statements too deep are)
        let cases = [
            ("08001", Unavailable, 503), ("08P01", Unavailable, 503), ("0A000", Unsupported, 501), ("20000", Internal, 500),
            ("21000", Invalid, 400), ("22003", Invalid, 400), ("22P02", Invalid, 400), ("2202E", Invalid, 400),
            ("23502", Refused, 400), ("23514", Refused, 400), ("23503", Refused, 400), ("23505", Exists, 409), ("25006", Refused, 400), ("25P02", Refused, 400),
            ("26000", Missing, 404), ("28000", SignIn, 401), ("28P01", SignIn, 401), ("2BP01", State, 409), ("34000", Missing, 404),
            ("38000", Invalid, 400), ("3B001", Invalid, 400), ("3D000", Missing, 404), ("3F000", Missing, 404),
            ("40001", Retry, 409), ("40P01", Retry, 409), ("42501", Denied, 403), ("42601", Invalid, 400), ("42701", Exists, 409), ("42710", Exists, 409), ("0LP01", Invalid, 400), ("0Z002", Invalid, 400),
            ("42703", Missing, 404), ("42704", Missing, 404), ("42723", Invalid, 400), ("42804", Invalid, 400), ("42809", Invalid, 400), ("42830", Invalid, 400), ("42883", Missing, 404), ("42P01", Missing, 404),
            ("42P04", Exists, 409), ("42P06", Exists, 409), ("42P07", Exists, 409), ("53000", Exhausted, 503), ("53100", Exhausted, 503), ("53200", Exhausted, 503), ("53300", Busy, 429),
            ("54000", TooBig, 413), ("54001", Invalid, 400), ("55000", State, 409), ("55P03", State, 409), ("57014", Timeout, 503),
            ("57P01", Unavailable, 503), ("57P03", Unavailable, 503), ("58000", Internal, 500), ("58030", Unavailable, 503), ("HV00N", Unavailable, 503),
            ("58P01", Missing, 404), ("P0001", Invalid, 400), ("XX000", Internal, 500), ("XX001", Internal, 500), ("ZZ999", Internal, 500),
        ];
        for (code, k, status) in cases {
            assert_eq!((kind(code), http(code)), (k, status), "{code}");
        }
    }

    #[test]
    fn received_from_another_node() {
        assert_eq!([super::received("42P16"), super::received("42P16"), super::received("XX000"), super::received("4"), super::received("42p16")], [Some("42P16"), Some("42P16"), None, None, None]);
    }

    #[test]
    fn a_parse_error_is_said_once() {
        use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
        let parsed = Parser::parse_sql(&GenericDialect {}, "SELEC 1").unwrap_err();
        let e = anyhow::Error::from(datafusion::error::DataFusionError::SQL(Box::new(parsed), None));
        assert_eq!(super::words(&e), "syntax error: Expected: an SQL statement, found: SELEC at Line: 1, Column: 1");
        assert_eq!(super::of(&e), "42601");
        let quoted = Parser::parse_sql(&GenericDialect {}, "SELECT \"a\" FROM").unwrap_err();
        let e = anyhow::Error::from(datafusion::error::DataFusionError::SQL(Box::new(quoted), None));
        assert!(!super::words(&e).contains("\\") && super::words(&e).matches("syntax error").count() == 1, "{}", super::words(&e));
        // (a statement sent inside quotes, either kind: its error says to send the SQL itself)
        for sent in ["\"SELECT 1\"", "'SELECT 1'"] {
            let e = anyhow::Error::from(datafusion::error::DataFusionError::SQL(Box::new(Parser::parse_sql(&GenericDialect {}, sent).unwrap_err()), None));
            assert!(super::words(&e).ends_with("send the SQL itself, without them)") && super::of(&e) == "42601", "{sent}: {}", super::words(&e));
        }
        let e = anyhow::Error::from(datafusion::error::DataFusionError::SQL(Box::new(Parser::parse_sql(&GenericDialect {}, "SELEC 1").unwrap_err()), None));
        assert!(!super::words(&e).contains("inside quotes"), "{}", super::words(&e));
        // (one nested deeper than the parser reads: its syntax is right)
        let deep = format!("SELECT {}1{}", "(".repeat(400), ")".repeat(400));
        let e = anyhow::Error::from(datafusion::error::DataFusionError::from(Parser::parse_sql(&GenericDialect {}, &deep).unwrap_err()));
        assert!(super::words(&e).starts_with(crate::balanced::REFUSED) && super::of(&e) == "54001", "{}", super::words(&e));
    }

    /// A refusal from inside a rule leads with its own words: the analyzer's and optimizer's labels before it (the rules'
    /// names) are left out, its code kept; a message of its own over several lines is kept whole.
    #[test]
    fn a_rules_refusal_is_said_without_the_rules_names() {
        use datafusion::error::DataFusionError;
        let refused = DataFusionError::External(Box::new(super::Coded("0A000", "a function's rows over a column of an outer query aren't taken yet".into())));
        let e = anyhow::Error::from(refused.context("pondra_lateral").context("pondra_rules_before_coercion"));
        assert_eq!((super::words(&e), super::of(&e)), ("a function's rows over a column of an outer query aren't taken yet".to_string(), "0A000"));
        let e = anyhow::Error::from(DataFusionError::Plan("no field k.x".into()).context("Optimizer rule 'scalar_subquery_to_join' failed"));
        assert_eq!(super::words(&e), "no field k.x");
        let e = anyhow::anyhow!("a view's rows: checked\ncaused by\nthe file is gone");
        assert_eq!(super::words(&e), "a view's rows: checked\ncaused by\nthe file is gone");
    }

    /// An error that says where it stood reads as it did, keeps its code, and is found under a context added after it.
    #[test]
    fn an_error_says_where_it_stood_in_the_words_it_had() {
        let e = || super::coded("23514", "a CHECK refused it").context("writing t");
        let at = super::At::on(e(), 7);
        assert_eq!((format!("{at}"), format!("{at:#}"), super::words(&at)), (format!("{}", e()), format!("{:#}", e()), super::words(&e())));
        assert_eq!((super::of(&at), super::at(&at), super::at(&e())), ("23514", Some(7), None));
        let later = at.context("statement 2");
        assert_eq!((super::of(&later), super::at(&later)), ("23514", Some(7)));
        assert!(matches!(super::for_datafusion(later), datafusion::error::DataFusionError::External(_)), "still coded for DataFusion");
        assert_eq!(super::stopped("Expected: an SQL statement, found: SELEC at Line: 1, Column: 1"), Some(Some((1, 1))));
        assert_eq!((super::stopped("Expected: ), found: EOF"), super::stopped("no table t")), (Some(None), None));
        let position = super::position;
        assert_eq!(position("SELEC 1", Some((1, 1))), Some(1));
        assert_eq!(position("SELECT 1,\n  2 3", Some((2, 5))), Some(15), "the lines before, each with its newline");
        assert_eq!(position("SELECT 'é' x y", Some((1, 14))), Some(14), "characters, not bytes");
        assert_eq!(position("SELECT (1  \n", None), Some(10), "the end: one past the last character that isn't a space");
        assert_eq!((position("SELECT 1", Some((2, 1))), position("SELECT 1", Some((1, 10))), position("SELECT 1", Some((1, 9)))), (None, None, Some(9)));
    }

    /// A spot in a text of the node's own is said by no door until whoever ran that text as part of the caller's counts
    /// it there: a script's statement's, at the statement's place in the script, in characters. A spot in another text
    /// (a procedure's body, under the statement that called it) is never counted in this one.
    #[test]
    fn a_spot_in_a_statement_of_a_script_is_counted_in_the_script() {
        use super::{at, lifted, placed, spotted, At};
        let (statement, script) = ("SELECT nope FROM t", "SELECT 'é';\nSELECT nope FROM t");
        let start = script.find(statement).unwrap();
        let e = || At::within(super::coded("42703", "no column nope").context("planning"), statement, 8);
        assert_eq!((at(&e()), spotted(&e())), (None, true), "no door says a spot within the node's own text");
        assert_eq!(at(&placed(e(), statement)), Some(8), "a statement sent alone is its caller's text");
        let in_script = lifted(e(), statement, script, start);
        assert_eq!((at(&in_script), super::of(&in_script)), (None, "42703"), "still within: the script may not be its caller's");
        assert_eq!(at(&placed(in_script.context("statement 2"), script)), Some(12 + 8), "after `SELECT 'é';` and its newline, 12 characters");
        assert_eq!(at(&placed(lifted(e(), statement, script, 0), script)), None, "the statement doesn't stand there");
        assert_eq!(at(&placed(lifted(e(), "CALL p()", "SELECT 1; CALL p()", 10), "SELECT 1; CALL p()")), None, "a spot in another text (a body CALL ran) stays there");
        assert_eq!(at(&placed(At::on(e(), 3), statement)), Some(3), "one placed already stays");
        assert!(!spotted(&super::coded("42703", "no column nope")));
    }

    #[test]
    fn a_caret_is_drawn_under_the_spot_as_psql_draws_it() {
        let caret = super::caret;
        assert_eq!(caret("SELEC 1", 1).as_deref(), Some("LINE 1: SELEC 1\n        ^"));
        assert_eq!(caret("SELECT 1;\nSELECT 2 3", 20).as_deref(), Some("LINE 2: SELECT 2 3\n                 ^"), "LINE 2, under the 3");
        assert_eq!(caret("SELECT 'é' x y", 14).as_deref(), Some("LINE 1: SELECT 'é' x y\n                     ^"), "under the y, counting characters");
        assert_eq!(caret("SELECT (1", 10).as_deref(), Some("LINE 1: SELECT (1\n                 ^"), "one past the end");
        assert_eq!((caret("SELEC 1", 0), caret("SELEC 1", 99), caret("SELECT 1;\nSELECT 2 3", 99)), (None, None, None));
    }

    #[test]
    fn the_machines_own_errors_are_retried_whatever_their_words_say() {
        // (11-08 audit L10: the OS's words read as a refusal, 42501 or 25006, at Postgres, HTTP and Flight)
        let os = |kind, words: &str| anyhow::Error::from(std::io::Error::new(kind, words.to_string())).context("writing t's file");
        assert_eq!(super::of(&os(std::io::ErrorKind::PermissionDenied, "Permission denied (os error 13)")), "58030");
        assert_eq!(super::of(&os(std::io::ErrorKind::ReadOnlyFilesystem, "Read-only file system (os error 30)")), "58030");
        assert_eq!(super::of(&os(std::io::ErrorKind::StorageFull, "No space left on device (os error 28)")), "53100");
        assert_eq!(super::of(&os(std::io::ErrorKind::NotFound, "no table nope")), "42P01", "a file that isn't there: by its words");
        assert_eq!(super::of(&anyhow::Error::from(std::io::Error::from_raw_os_error(5))), "58030", "any other OS error");
        let spilled = std::io::Error::other("The used disk space during the spilling process has exceeded the allowable limit of 0.0 B");
        assert_eq!(super::of(&anyhow::Error::from(spilled)), "53100", "a library's own words in an io::Error, with no OS error: read");
        let bucket = || object_store_df::Error::PermissionDenied { path: "t/1".into(), source: "Permission denied".into() };
        assert_eq!(super::of(&anyhow::Error::from(datafusion::error::DataFusionError::ObjectStore(Box::new(bucket()))).context("a UNIQUE check")), "58030");
        let coded = object_store::Error::Generic { store: "memory", source: Box::new(super::Coded("53100", "this process's spills may take 1 MB".into())) };
        assert_eq!(super::of(&anyhow::Error::from(coded)), "53100", "a bucket's error that Pondra coded keeps its code");
        // (a store's own error inside one DataFusion's carries, `bridge::err`: what it is, not what carries it. A web
        // server lists nothing, which a page's read of a folder asks: 0A000, as its words say, not the machine's)
        let inside = |e: object_store::Error| anyhow::Error::from(datafusion::error::DataFusionError::ObjectStore(Box::new(object_store_df::Error::Generic { store: "bucket", source: Box::new(e) })));
        assert_eq!(super::of(&inside(object_store::Error::NotSupported { source: "a web server lists nothing".into() })), "0A000");
        assert_eq!(super::of(&inside(object_store::Error::NotImplemented { operation: "copy".into(), implementer: "web".into() })), "0A000");
        assert_eq!(super::of(&inside(object_store::Error::PermissionDenied { path: "x".into(), source: "Permission denied".into() })), "58030");
        assert_eq!(super::of(&inside(object_store::Error::Generic { store: "S3", source: "connection reset".into() })), "58030", "the bucket's own");
        assert_eq!(super::of(&anyhow::anyhow!("permission denied for table t")), "42501", "Pondra's own words still read");
        // (a place outside the lake: its own answer, never one that a client sends again for a minute)
        let outside = |e: object_store::Error| anyhow::Error::from(datafusion::error::DataFusionError::ObjectStore(Box::new(object_store_df::Error::Generic { store: super::OUTSIDE, source: Box::new(e) })));
        let listing = |answer: &str| object_store::Error::Generic { store: "S3", source: format!("Error performing list request: Error performing GET http://h/b?list-type=2 in 1ms - {answer}").into() };
        for (e, code, said) in [
            (object_store::Error::PermissionDenied { path: "x".into(), source: "Error performing HEAD http://h/b/x in 1ms - Server returned non-2xx status code: 403 Forbidden: ".into() }, "42501", "http://h/b/x answered 403 Forbidden (its keys come from CREATE SECRET, or from the environment Pondra runs in)"),
            (listing("Server returned non-2xx status code: 403 Forbidden: <Error><Code>AccessDenied</Code></Error>"), "42501", "http://h/b answered 403 Forbidden (AccessDenied) (its keys come from CREATE SECRET, or from the environment Pondra runs in)"),
            (listing("Server returned non-2xx status code: 404 Not Found: <Error><Code>NoSuchBucket</Code></Error>"), "58P01", "http://h/b answered 404 Not Found (NoSuchBucket)"),
            (listing("Server returned non-2xx status code: 503 Service Unavailable: "), "HV00N", "http://h/b answered 503 Service Unavailable"),
            (listing("HTTP error: error sending request: client error (Connect): dns error: no such host"), "HV00N", "http://h/b wasn't reached: dns error: no such host"),
            (object_store::Error::NotSupported { source: "a web server lists nothing".into() }, "0A000", "Object Store error: Generic outside the lake error: Operation not supported: a web server lists nothing"),
        ] {
            let e = outside(e);
            assert_eq!((super::of(&e), super::words(&e).as_str()), (code, said));
        }
        // (and from a writer of bytes, whose error is the OS's with the store's inside)
        let refused = || object_store::Error::PermissionDenied { path: "x".into(), source: "Error performing PUT http://h/b/x in 1ms - Server returned non-2xx status code: 403 Forbidden: ".into() };
        for (of, code) in [(super::OUTSIDE, "42501"), ("bucket", "58030")] {
            let e = std::io::Error::from(object_store_df::Error::Generic { store: of, source: Box::new(refused()) });
            let e = anyhow::Error::from(datafusion::error::DataFusionError::IoError(e));
            assert_eq!((super::of(&e), super::words(&e).starts_with("http://h/b/x answered 403 Forbidden (its keys")), (code, true), "{of}: {}", super::words(&e));
        }
    }

    #[test]
    fn known_by_words() {
        let of = |s: &str| super::of(&anyhow::anyhow!("{s}"));
        assert_eq!(of("Error during planning: table 'datafusion.public.nope' not found"), "42P01");
        assert_eq!(of("Schema error: No field named nope. Valid fields are t.a."), "42703");
        assert_eq!(of("Error during planning: Field nope not found in struct"), "42703"); // (`s.nope`)
        assert_eq!(of("Schema error: Ambiguous reference to unqualified field age"), "42702");
        assert_eq!(of("column \"t.name\" must appear in the GROUP BY clause or be used in an aggregate function"), "42803");
        assert_eq!(of("Error during planning: The window w is not defined!"), "42704");
        assert_eq!(of("SQL error: ParserError(\"Expected: an SQL statement, found: SELEC at Line: 1, Column: 1\")"), "42601");
        assert_eq!(of("SQL error: TokenizerError(\"Unterminated string literal at Line: 1, Column: 8\")"), "42601");
        assert_eq!(of("Inconsistent data length across values list: got 1 values in row 2 but expected 2"), "42601");
        assert_eq!(of("Arrow error: Divide by zero error"), "22012");
        assert_eq!(of("Execution error: field position must not be zero"), "22023");
        assert_eq!(of("Execution error: Error parsing timestamp from 'not a date' using format '%Y-%m-%d': input contains invalid characters"), "22007"); // (to_date, PARSE_DATE, STR_TO_DATE)
        assert_eq!(of("orders.id is NOT NULL, and a row gives it no value"), "23502");
        assert_eq!(of("Invalid batch column at '0' has null but schema specifies non-nullable"), "23502"); // (a page's INSERT of a NULL: DataFusion's words)
        assert_eq!(of("Column 'id' is declared as non-nullable but contains null values"), "23502"); // (a page's UPDATE of one: Arrow's words)
        assert_eq!(of("permission denied: INSERT on t (GRANT INSERT ON t TO ann)"), "42501");
        assert_eq!(of("Invalid function 'nope'.\nDid you mean 'now'?"), "42883");
        assert_eq!(of("table t already exists"), "42P07");
        assert_eq!(of("multiple primary keys for table \"t\" are not allowed"), "42P16");
        assert_eq!(of("Error during planning: 'nope' is not a variable which can be viewed with 'SHOW'"), "42704");
        assert_eq!(of("Execution error: unrecognized configuration parameter \"my.tenant\""), "42704");
        assert_eq!(of("a transaction is a session's: a Postgres connection's, or the Python or JavaScript client's (over HTTP, send x-pondra-session: <id>)"), "55000");
        assert_eq!(of("External error: invalid input value for enum mood: \"angry\" (its labels: 'sad', 'ok')"), "22P02"); // (a bulk INSERT's stream)
        assert_eq!(of("type \"mood\" does not exist"), "42704");
        assert_eq!(of("cannot drop type mood because column t.m uses it"), "2BP01");
        assert_eq!(of("cannot drop type mood because columns use it: a.m, b.n; drop or change them first"), "2BP01");
        assert_eq!(of("t is read by view v: DROP TABLE t CASCADE drops them too, or drop them first"), "2BP01");
        assert_eq!(of("orders's rows can't change while these follow it: view hourly (emits windows, sessions or matches once). Drop them first, or change a copy of the table"), "2BP01");
        assert_eq!(of("no view nov"), "42P01");
        assert_eq!(of("column \"d2\" of relation \"at2\" does not exist"), "42703");
        assert_eq!(of("constraint \"c\" of relation \"t\" does not exist"), "42704");
        assert_eq!(of("t already has a column w"), "42701");
        assert_eq!(of("key is t's key column: it stays"), "0A000");
        assert_eq!(of("CREATE TABLE … USING lance: tables kept in another format come with extensions (1.2); Pondra keeps its tables in its own lake, published as Delta or Iceberg with WITH (publish = …)"), "0A000");
        assert_eq!(of("CREATE TABLE … USING iceberg: tables kept as Iceberg come in 1.0; Pondra keeps its tables in its own lake, published as Delta or Iceberg with WITH (publish = …)"), "0A000");
        assert_eq!(of("CREATE TABLE … USING delta: tables kept as Delta come in 1.1; Pondra keeps its tables in its own lake, published as Delta or Iceberg with WITH (publish = …)"), "0A000");
        assert_eq!(of("HALFVEC(n): half-precision vectors come with vector indexes (ADR-051, after 1.0); a vector is VECTOR(n) until then"), "0A000");
        assert_eq!(of("a is t's last column (DROP TABLE t)"), "0A000");
        assert_eq!(of("v is a view: write to the tables it reads"), "42809");
        assert_eq!(of("t is a table"), "42809");
        assert_ne!(of("no topic t on this Pondra node: a topic is a table (CREATE TABLE t …)"), "42809"); // (said of a topic, not a name)
        assert_eq!(of("error sending request for url (http://10.0.0.2:8080/cluster/commit)"), "58030");
        assert_eq!(of("the tab's file at blob:http://localhost/0b4d can't be read: a blob: URL is read only by the tab that made it, until it is revoked"), "58P01");
        assert_eq!(of("cannot insert a non-DEFAULT value into column \"id\" of t: it is an identity column defined as GENERATED ALWAYS"), "428C9");
        assert_eq!(of("nextval: reached maximum value of sequence \"s\" (3)"), "2200H");
        assert_eq!(of("currval of sequence \"s\" is not yet defined in this session"), "55000");
        assert_eq!(of("relation \"s\" does not exist"), "42P01");
        assert_eq!(of("something else"), "XX000");
        assert_eq!(of("Aggregate functions are not allowed in the WHERE clause. Consider using HAVING instead"), "42803");
        assert_eq!(of("Error during planning: aggregate functions are not allowed in GROUP BY"), "42803");
        assert_eq!(of("Order by column out of bounds, specified: 5, max: 2"), "42P10");
        assert_eq!(of("SELECT DISTINCT ON expressions must match initial ORDER BY expressions"), "42P10");
        assert_eq!(of("Source table contains 2 columns but only 3 names given as column alias"), "42P10");
        assert_eq!(of("Source table contains 2 columns but only 1 names given as column alias"), "42P10");
        assert_eq!(of("table 'names given' not found"), "42P01"); // (a name of the user's own is no word for a code)
        for (words, code) in [
            ("Invalid argument error: -2147483648.00 is too small to store in a Decimal128 of precision 8. Min is -999999.99", "22003"),
            ("schema s already exists", "42P06"),
            ("table s.schema already exists", "42P07"),
            ("LIMIT must be >= 0, '-1' was provided", "2201W"),
            ("OFFSET must be >=0, '-1' was provided", "2201X"),
            ("negative count not allowed: -1", "22011"),
            ("Error during planning: invalid preceding or following size in window function", "22013"),
            ("Date part 'nope' not supported", "22023"),
            ("Too many columns! The subquery should only return one column: Int64(1), Int64(2)", "42601"),
            ("Aggregate function calls cannot be nested: 'sum(t.id)' is nested inside 'sum(sum(t.id))'", "42803"),
            ("Unary operator 'NOT' requires a boolean expression, got Int32", "42804"),
            ("Unary operator '-' only supports signed numeric, interval and timestamp types", "42883"),
            ("Cannot coerce arithmetic expression Int32 + Utf8View to valid types", "42883"),
            ("Cannot infer common argument type for comparison operation Interval(MonthDayNano) > Int64", "42883"),
            ("There isn't a common type to coerce Int32 and Utf8 in LIKE expression", "42883"),
            ("unnest() can only be applied to array, struct and null", "42883"),
        ] {
            assert_eq!(of(words), code, "{words}");
        }
        assert_eq!(of("Invalid regex: unclosed group"), "2201B");
        assert_eq!(of("invalid regular expression: unclosed character class"), "2201B");
        assert_eq!(of("Unsupported date_trunc granularity: 'foo'. Supported values are: microsecond, millisecond, second, minute, hour, day, week, month, quarter, year"), "22023");
        assert_eq!(of("Unsupported date_trunc granularity: 'not supported'. Supported values are: day"), "22023"); // (the user's text is no word for a code)
        assert_eq!(of("Invalid escape character in SIMILAR TO expression. Expected a single character wrapped with single quotes, got '##'"), "22025");
        assert_eq!(of("Invalid escape character in SIMILAR TO expression. Expected a single character wrapped with single quotes, got 'not supported'"), "22025");
        // Arrow's words for a number that doesn't fit are 22003; a text that isn't a number is still 22P02
        assert_eq!(of("Cast error: Can't cast value 99999999999 to type Int32"), "22003");
        let short = anyhow::anyhow!("Arrow error: Cast error: Cannot cast to FixedSizeList(3): value at index 0 has length 2");
        assert_eq!((super::words(&short).as_str(), super::of(&short)), ("expected 3 dimensions, not 2", "22000"), "a vector of the wrong length, in pgvector's words");
        assert_eq!(of("Invalid argument error: 12345.0 is too large to store in a Decimal128 of precision 3. Max is 99.9"), "22003");
        assert_eq!(of("Cast error: Cannot cast string '99999999999' to value of Int32 type"), "22003");
        assert_eq!(of("Cast error: Cannot cast string '-99999999999999999999' to value of Int64 type"), "22003");
        assert_eq!(of("Cast error: Cannot cast string 'abc' to value of Int32 type"), "22P02");
        assert_eq!(of("Cast error: Cannot cast string '1.5' to value of Int32 type"), "22P02");
        assert_eq!(of("Cast error: Cannot cast string '4.4.5' to value of Decimal128(38, 10) type"), "22P02");
        assert_eq!(of("Cast error: Cannot cast string 'NaN' to value of Decimal128(5, 2) type"), "0A000"); // (a page's INSERT, `CAST('NaN' AS NUMERIC)`)
        assert_eq!(of("Arrow error: Csv error: incorrect number of fields for line 1, expected 0 got more than 0"), "22P04"); // (a read_csv over a file of blank lines: a malformed file, not a 500)
        assert_eq!(super::of(&super::coded("40001", "could not serialize access due to concurrent update")), "40001");
        assert_eq!(super::of(&super::coded("3D000", "no database x (CREATE DATABASE x)")), "3D000"); // (USE of a database that isn't there)
        assert_eq!(super::named("invalid_catalog_name"), Some("3D000"));
        assert_eq!(super::of(&anyhow::Error::new(super::Violation("new row for relation \"t\" violates check constraint \"c\"".into(), "23514"))), "23514");
        assert_eq!(super::of(&anyhow::Error::new(super::Violation("invalid input value for enum mood: \"x\"".into(), "22P02"))), "22P02");
        // (a lock refusal a follower reads back as words keeps its code: "canceling statement" is a cancel, 57014, otherwise)
        assert_eq!(of("the leader at http://10.0.0.1:8080: canceling statement due to lock timeout"), "55P03");
        assert_eq!(of("deadlock detected: this write waits for a row another transaction holds"), "40P01");
        assert_eq!(of("could not obtain lock on a row: it is held by another transaction (NOWAIT)"), "55P03");
        assert_eq!(of("this node is stopping: its lock waits end, and its transaction with them"), "57P01");
        assert_eq!(of("canceling statement due to statement timeout"), "57014");
        assert_eq!(of("External error: The used disk space during the spilling process has exceeded the allowable limit of 10.00 MB. Raise PONDRA_SPILL_GB to let it spill more."), "53100");
        assert_eq!(of("Resources exhausted: Memory Exhausted while Sorting (DiskManager is disabled)"), "53200"); // (PONDRA_SPILL_GB=0: nothing spills)
        // a lake in memory past its spill cap, or the room its disk keeps (memory::full: the same way out for both)
        assert_eq!(of("Generic memory error: this process's spills may take 2 MB of disk and hold 2 MB there: raise PONDRA_SPILL_GB or PONDRA_MEMORY_LAKE_GB, or move the lake to a folder (ALTER DATABASE … SET LOCATION)"), "53100");
        assert_eq!(of("Generic memory error: the disk a lake in memory spills to has 3 MB free, and a lake keeps 256 MB: raise PONDRA_SPILL_GB or PONDRA_MEMORY_LAKE_GB, or move the lake to a folder (ALTER DATABASE … SET LOCATION)"), "53100");
        // a page's browser storage over its quota, and a write the page then undid for it: disk_full, which HTTP answers 503
        let full = of("Generic opfs error: this site's browser storage is full: Failed to execute 'write' on 'FileSystemWritableFileStream'");
        assert_eq!((full, super::http(full)), ("53100", 503));
        assert_eq!(of("t: the write was undone: the page couldn't keep it: Generic test error: this site's browser storage is full"), "53100");
    }

    #[test]
    fn http_status() {
        let h = super::http;
        // A client's mistake is a 4xx, not a 500 a proxy or a monitor would read as a server fault.
        assert_eq!(h("28P01"), 401); // sign in
        assert_eq!(h("42501"), 403); // insufficient_privilege
        assert_eq!(h("42P01"), 404); // undefined_table
        assert_eq!(h("42703"), 404); // undefined_column
        assert_eq!(h("42883"), 404); // undefined_function
        assert_eq!(h("42704"), 404); // undefined_object (a type)
        assert_eq!(h("3F000"), 404); // invalid_schema_name
        assert_eq!(h("3D000"), 404); // invalid_catalog_name (unknown database)
        assert_eq!(h("42P07"), 409); // duplicate_table
        assert_eq!(h("23505"), 409); // unique_violation
        assert_eq!(h("40001"), 409); // serialization_failure (retry)
        assert_eq!(h("40003"), 500); // statement_completion_unknown: may have landed, not one to try again
        assert_eq!(h("55000"), 409); // object_not_in_prerequisite_state
        assert_eq!(h("2BP01"), 409); // dependent_objects_still_exist
        assert_eq!(h("21000"), 400); // cardinality_violation (a row changed twice in one statement)
        assert_eq!(h("23514"), 400); // check_violation
        assert_eq!(h("23502"), 400); // not_null_violation
        assert_eq!(h("22P02"), 400); // invalid_text_representation
        assert_eq!(h("22003"), 400); // numeric_value_out_of_range
        assert_eq!(h("38000"), 400); // external_routine_exception: a Python routine's own error
        assert_eq!(h("428C9"), 400); // generated_always
        assert_eq!(h("42601"), 400); // syntax_error
        assert_eq!(h("25006"), 400); // read_only_sql_transaction
        assert_eq!(h("P0001"), 400); // raise_exception (a procedure's RAISE)
        assert_eq!(h("53300"), 429); // too many of a user's queries at once
        assert_eq!(h("0A000"), 501); // feature_not_supported
        assert_eq!(h("54000"), 413); // program_limit_exceeded (a page's rows past PONDRA_WEB_SEND_MB)
        assert_eq!(h("57014"), 503); // query_canceled (timeout)
        assert_eq!(h("57P03"), 503); // cannot_connect_now (catching up / cut off)
        assert_eq!(h("58030"), 503); // io_error (bucket or node silent)
        assert_eq!(h("53200"), 503); // out_of_memory
        // Only a real fault stays a 500.
        assert_eq!(h("XX000"), 500); // internal_error
        assert_eq!(h("58000"), 500); // system_error
    }

    #[test]
    fn an_error_shown_without_its_code_keeps_its_lines_numbers() {
        let said = "ZeroDivisionError: division by zero\n  line 2: total = secret_rate / 0\n  line 5: return helper(x)";
        assert_eq!(super::unquoted(said), "ZeroDivisionError: division by zero\n  line 2\n  line 5");
        assert_eq!(super::unquoted("ValueError: a line: with a colon"), "ValueError: a line: with a colon");
    }

    #[test]
    fn answer_gives_the_status_the_code_and_the_words_together() {
        assert_eq!(super::answer(&super::coded("23505", "x"), true), (409, "23505", "x".to_string()));
        assert_eq!(super::answer(&super::coded("42P01", "no file here"), true), (404, "42P01", "no file here".to_string()));
    }

    #[test]
    fn told_cuts_a_quoted_line_only_for_a_caller_not_shown_the_code() {
        let e = anyhow::anyhow!("ZeroDivisionError: division by zero\n  line 2: total = rate / 0");
        assert_eq!(super::told(&e, true), "ZeroDivisionError: division by zero\n  line 2: total = rate / 0");
        assert_eq!(super::told(&e, false), "ZeroDivisionError: division by zero\n  line 2");
    }

    #[test]
    fn a_quoted_line_never_picks_the_code() {
        let e = anyhow::anyhow!("ValueError: bad row\n  line 3: raise ValueError('duplicate key value violates unique constraint')");
        assert_eq!(super::of(&e), "XX000");
    }
}
