//! DuckDB's extension statements (`INSTALL`, `FORCE INSTALL`, `LOAD`) for the extensions Pondra has built in, and Pondra's own
//! extensions (ADR-075 §6): `INSTALL name FROM 'file or URL'`, `UNINSTALL name`, `LOAD name`. A script that loads a built-in one
//! runs unchanged: the statement is answered with a notice saying nothing had to be done. Any other name is refused by name,
//! never answered as if it were done (principle 10). An installed extension's record is kept at `xt/<name>` and its bytes at
//! `ext/<name>/<version>/<sha256>.wasm`; E1 keeps the file and never runs it (its functions come in E2). The node's doors answer
//! the words through `set.rs`, before anything expands the statement. `INSTALL … FROM` and `UNINSTALL` are writes
//! (`write.rs`): the node that got the statement reads the file, and the leader keeps the record, so every node sees it. A host
//! that only runs SQL through the front (`pondra sql`) asks `row` instead, and answers one row naming what happened.

#[cfg(feature = "lake")]
use crate::ddl::Ddl;
#[cfg(feature = "lake")]
use crate::store::{json, Lake};
#[cfg(feature = "lake")]
use crate::write::{Request, Stmt};
use crate::codes::coded;
use crate::ext_names::FormatAdded;
#[cfg(feature = "lake")]
use anyhow::Context;
use anyhow::Result;
use datafusion::sql::sqlparser::tokenizer::Token;
#[cfg(feature = "lake")]
use std::sync::Arc;

/// What a statement comes to: its command tag, and the notice the client is told.
pub struct Said {
    pub tag: &'static str,
    pub notice: String,
}

/// DuckDB's extensions Pondra has built in, each with a few words on what in Pondra does its job. A name goes in when a
/// DuckDB script that loads it and uses its main function or a feature of it runs here unchanged (checked by hand, on the
/// binary). Each description says what does not run: a JSON array file, `timezone()`, an http(s) read with no secret.
const BUILT_IN: &[(&str, &str)] = &[
    ("httpfs", "reads s3:// files, and http(s):// files a secret covers"),
    ("parquet", "reads Parquet files"),
    ("json", "reads newline-delimited JSON files"),
    ("icu", "time zones: SET TimeZone and AT TIME ZONE"),
    ("iceberg", "reads Iceberg tables"),
    ("delta", "reads Delta tables"),
    ("aws", "reads s3:// files with the AWS credential chain"),
];

/// DuckDB's repositories: `INSTALL x FROM core` names one of these, and is answered as DuckDB answers it.
const REPOS: &[&str] = &["core", "core_nightly", "community"];

/// An installed extension's record, kept at `xt/<name>` in the catalog (ADR-075 §6): its version, its file's hash and size,
/// where it came from, who installed it and when. Its bytes are at `ext/<name>/<version>/<sha256>.wasm`.
#[derive(serde::Serialize, serde::Deserialize, Clone)]
pub struct Installed {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub version: String,
    pub sha256: String,
    pub bytes: u64,
    pub from: String,
    pub by: String,
    pub at_ms: u64,
    /// The fingerprint of the ed25519 key whose signature the file carried: `ed25519:` then the key's SHA-256 in lower-case
    /// hex. The root that key belongs to is Pondra's index, the lake's admin key, or (after the redesign) a repository. None:
    /// unsigned, installed under `PONDRA_ALLOW_UNSIGNED_EXTENSIONS` (ADR-075 §7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_by: Option<String>,
    /// Its functions, as its `describe()` said when it was installed: a session registers those its query names.
    #[serde(default)]
    pub functions: Vec<Described>,
    /// The kinds of object it adds, as its `describe()` said (step 15-5).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kinds: Vec<KindAdded>,
    /// The statements it adds, by their leading words, as its `describe()` said (step 15-5).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub statements: Vec<StatementAdded>,
    /// The file formats it adds, as its `describe()` said (step 15-6).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_formats: Vec<FormatAdded>,
    /// The hosts its requests may reach (`pondra:http`, step 15-4): its INSTALL's `WITH (network = '…')`, which granted at
    /// least those its `describe()` asks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub network: Vec<String>,
    /// The lake's secrets its calls may read, by name (`pondra:secret`, step 15-4): its INSTALL's `WITH (secrets = '…')`,
    /// which granted at least those its `describe()` names. Each is read as the lake keeps it when a query is planned.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<String>,
    /// The places its calls read files from (`pondra:files`, step 15-4): its INSTALL's `WITH (files = '…')`, URL prefixes
    /// (or a connection's, `@name/…`), a prefix of each place its `describe()` names. A call reads a file under one, and
    /// only as its caller may.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    /// Its settings, as its `describe()` declared them (`pondra:settings`, step 15-4): a session sets one under the
    /// extension's name, `SET h3.resolution = 9` (`setting`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settings: Vec<SettingAdded>,
    /// The installed extensions it needs, each with a range of their versions, as its `describe()` said (P2): INSTALL refuses
    /// it until they are there, and no INSTALL or UNINSTALL leaves it without them (`ext_requires`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requires: Vec<crate::ext_requires::Requires>,
    /// The jobs it adds, as its `describe()` said (P3): each is a task of the extension's, run as its role (`ext_jobs`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub jobs: Vec<JobAdded>,
    /// The clauses it adds, as its `describe()` said (P1): each a word a statement may carry, which its part rewrites into
    /// Pondra's SQL (`clauses`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clauses: Vec<ClauseAdded>,
}

impl Installed {
    /// Has it the clause `word`, in any case?
    pub fn has_clause(&self, word: &str) -> bool { self.clauses.iter().any(|c| c.word.eq_ignore_ascii_case(word)) }
}

/// One of an extension's settings: its name (a lower-case word, set under the extension's: `h3.resolution`), the type its
/// values take (`SETTING_TYPES`), what it is where its session didn't set it (none: no value), and one line on it.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct SettingAdded {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    #[serde(default)]
    pub about: String,
}

/// The types an extension's setting may take.
pub const SETTING_TYPES: [&str; 4] = ["text", "int", "float", "bool"];

impl SettingAdded {
    /// `value` as the setting keeps it, the text its part reads: an `int`'s digits, a `float`'s number, a `bool`'s `true` or
    /// `false` (from `on`, `yes`, `1`, `off`, `no` and `0` too, as Postgres takes them), a `text`'s as written. One that
    /// isn't of its type is refused as Postgres refuses it (22023). `of`: the extension's name.
    pub fn taken(&self, of: &str, value: &str) -> Result<String> {
        let v = value.trim();
        let taken = match self.kind.as_str() {
            "int" => v.parse::<i64>().ok().map(|n| n.to_string()),
            "float" => v.parse::<f64>().ok().filter(|f| f.is_finite()).map(|_| v.to_string()),
            "bool" => match v.to_ascii_lowercase().as_str() {
                "true" | "on" | "yes" | "1" => Some("true".to_string()),
                "false" | "off" | "no" | "0" => Some("false".to_string()),
                _ => None,
            },
            _ => Some(value.to_string()),
        };
        let what = match self.kind.as_str() {
            "int" => "a whole number",
            "float" => "a number",
            "bool" => "true or false",
            _ => "text",
        };
        taken.ok_or_else(|| coded("22023", format!("invalid value for parameter \"{of}.{}\": \"{value}\" (it takes {what})", self.name)))
    }
}

/// A kind of object an installed extension adds: its name (lower-case words, as the core's kinds are named), one line on
/// it, and the JSON Schema each object's definition is checked against before the catalog keeps it.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct KindAdded {
    pub name: String,
    #[serde(default)]
    pub about: String,
    pub schema: serde_json::Value,
}

/// A statement an installed extension adds: its leading words, upper-cased (`["CREATE", "WIDGET"]`), and one line on it.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct StatementAdded {
    pub words: Vec<String>,
    #[serde(default)]
    pub about: String,
}

/// A job an installed extension adds (P3): a name (a lower-case word, its task is `<extension>_<job>`), how often it runs
/// (`every`, read as a task's SCHEDULE is) and one line on it. INSTALL makes it a task of the extension's own, run as the
/// extension's role (`ext_jobs`).
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct JobAdded {
    pub name: String,
    pub every: String,
    #[serde(default)]
    pub about: String,
}

/// A clause an installed extension adds (P1): its word (one upper-case word, as a statement's keyword is spelled), and one line
/// on it. Its part rewrites the statements that carry the word into Pondra's SQL (`clauses::read`).
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct ClauseAdded {
    pub word: String,
    #[serde(default)]
    pub about: String,
}

/// A name an installed extension's kind may take: lower-case words of letters, digits and `_`, one space between, as the
/// core's kinds are named (`materialized view`).
pub fn kind_name_ok(name: &str) -> bool {
    !name.is_empty() && name.split(' ').all(|w| w.starts_with(|c: char| c.is_ascii_lowercase()) && w.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'))
}

/// Leading words an installed extension's statement may take: one to four upper-case words of letters, digits and `_`
/// (no name among them: what follows the words is the extension's to read).
pub fn words_ok(words: &[String]) -> bool {
    (1..=4).contains(&words.len()) && words.iter().all(|w| w.starts_with(|c: char| c.is_ascii_uppercase()) && w.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'))
}

/// One of an extension's functions as its record keeps it: its name, its arguments' and answer's types as Arrow writes them
/// (`Utf8`, `Int64`), and whether it may answer the same arguments differently.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct Described {
    pub name: String,
    pub arguments: Vec<String>,
    pub returns: String,
    #[serde(default)]
    pub volatile: bool,
    /// A table function's columns, by name and type (a scalar has none, and its `returns`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<(String, String)>,
    /// An aggregate's state columns' types, a row of them a group (step 15-5c; a scalar or a table function has none).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub state: Vec<String>,
}

/// What a statement does with a name.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Verb {
    Install,
    Load,
    Uninstall,
}

/// Where an `INSTALL` is from: one of DuckDB's repositories, a bare word that is none of them (refused: a Pondra extension is
/// named by its file), or a string, which is a file on this machine or a URL.
#[derive(Debug, PartialEq)]
enum Origin {
    Repo,
    Word(String),
    Source(String),
}

/// A statement's words: the verb, the name (lower case), what it is from, its version and its grants (`WITH (key = 'value',
/// …)`, keys lower-cased), `IF EXISTS` for an UNINSTALL, and `CASCADE` (its dependents go too; `RESTRICT`, the default, is not).
#[derive(Debug)]
struct Ask {
    verb: Verb,
    name: String,
    from: Option<Origin>,
    version: Option<String>,
    with: Vec<(String, String)>,
    if_exists: bool,
    cascade: bool,
}

/// A host a grant or a `describe()` names (step 15-4): a lower-case name or IPv4 address, or an IPv6 address in brackets,
/// with `:port` when it isn't HTTPS's own.
pub(crate) fn host_ok(host: &str) -> bool {
    let (name, port) = match host.rsplit_once(':').filter(|(n, _)| !n.starts_with('[') || n.ends_with(']')) {
        Some((n, p)) => (n, Some(p)),
        None => (host, None),
    };
    let named = match name.strip_prefix('[').and_then(|n| n.strip_suffix(']')) {
        Some(v6) => v6.parse::<std::net::Ipv6Addr>().is_ok(),
        None => !name.is_empty() && name.len() <= 253 && name.split('.').all(|l| !l.is_empty() && l.len() <= 63 && l.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')),
    };
    named && port.is_none_or(|p| p.parse::<u16>().is_ok_and(|p| p > 0))
}

/// The hosts `WITH (network = 'a, b')` grants: lower-cased, each one `host_ok`'s, or None when one isn't.
fn hosts(granted: &str) -> Option<Vec<String>> {
    let hosts: Vec<String> = granted.split(',').map(|h| h.trim().to_ascii_lowercase()).filter(|h| !h.is_empty()).collect();
    hosts.iter().all(|h| host_ok(h)).then_some(hosts)
}

/// The names `WITH (secrets = 'a, b')` grants: lower-cased, each one `secret_name_ok`'s, or None when one isn't.
fn names(granted: &str) -> Option<Vec<String>> {
    let names: Vec<String> = granted.split(',').map(|n| n.trim().to_ascii_lowercase()).filter(|n| !n.is_empty()).collect();
    names.iter().all(|n| secret_name_ok(n)).then_some(names)
}

/// May a part be lent a secret of this name? Lower-case letters, digits, _ and -, as `CREATE SECRET` names one (lower-cased).
pub(crate) fn secret_name_ok(name: &str) -> bool { !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-') }

/// May a part read files under this place? A bucket's or a web server's URL with its scheme (`s3://maps/`, `gs://…`,
/// `https://data.example/`), never a path on the node's own disk, or a connection's (`@tiles/…`); no `.` or `..` in it.
pub(crate) fn place_ok(place: &str) -> bool {
    let steps = place.split(['/', '\\']).any(|s| s == "." || s == "..") || place.to_ascii_lowercase().contains("%2e");
    let named = match place.strip_prefix('@') {
        Some(rest) => rest.split('/').next().is_some_and(|n| !n.is_empty()),
        None => !crate::ext::on_disk(place) && crate::ext_names::scheme(place) != Some("kafka") && place.split_once("://").is_some_and(|(_, at)| !at.is_empty()),
    };
    named && !steps && !place.chars().any(char::is_whitespace)
}

/// The places `WITH (files = 'a, b')` grants, each `place_ok`'s (as written: a bucket's keys are read as they are spelled),
/// or None when one isn't.
fn places(granted: &str) -> Option<Vec<String>> {
    let places: Vec<String> = granted.split(',').map(|p| p.trim().to_string()).filter(|p| !p.is_empty()).collect();
    places.iter().all(|p| place_ok(p)).then_some(places)
}

/// The grants an INSTALL may give (step 15-4).
const GRANTS: [&str; 3] = ["network", "secrets", "files"];

/// What an INSTALL's `WITH` grants an extension (step 15-4): the hosts its requests reach, the lake's secrets its calls
/// read, by name, and the places they read files from.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Grants {
    pub network: Vec<String>,
    pub secrets: Vec<String>,
    pub files: Vec<String>,
}

/// The answer to `sql` as the words say it, for the statements this file takes: `INSTALL` and `LOAD` of a name, and
/// `UNINSTALL`. A statement none of these is None, and goes on as it did.
fn read_sql(sql: &str) -> Option<Ask> {
    if !matches!(crate::text::head(sql).as_str(), "install" | "force" | "load" | "uninstall") {
        return None;
    }
    ask_read(&crate::text::tokens(sql)?.toks)
}

/// The statement the tokens are, or None when they are not one of these: `[FORCE] INSTALL name [FROM repo | 'file or URL']
/// [VERSION 'v'] [WITH (key = 'value', …)]`, `LOAD name`, `UNINSTALL [IF EXISTS] name`. The name is a word, bare or quoted,
/// or a string.
fn ask_read(tokens: &[Token]) -> Option<Ask> {
    let mut words: Vec<&Token> = tokens.iter().filter(|t| !matches!(t, Token::Whitespace(_) | Token::EOF)).collect();
    if matches!(words.last(), Some(Token::SemiColon)) {
        words.pop();
    }
    let at = |i: usize| words.get(i).copied();
    let mut i = 0;
    let forced = keyword(at(0), "force");
    if forced {
        i += 1;
    }
    let verb = match () {
        _ if keyword(at(i), "install") => Verb::Install,
        _ if keyword(at(i), "load") => Verb::Load,
        _ if keyword(at(i), "uninstall") => Verb::Uninstall,
        _ => return None,
    };
    if forced && verb != Verb::Install {
        return None; // (FORCE LOAD and FORCE UNINSTALL: none of DuckDB's statements)
    }
    i += 1;
    let mut if_exists = false;
    if verb == Verb::Uninstall && keyword(at(i), "if") && keyword(at(i + 1), "exists") {
        if_exists = true;
        i += 2;
    }
    let name = name_of(at(i))?.to_lowercase();
    i += 1;
    let mut cascade = false;
    if verb == Verb::Uninstall && (keyword(at(i), "cascade") || keyword(at(i), "restrict")) {
        cascade = keyword(at(i), "cascade");
        i += 1;
    }
    let (mut from, mut version, mut with) = (None, None, vec![]);
    if verb == Verb::Install {
        if keyword(at(i), "from") {
            from = Some(source(at(i + 1))?);
            i += 2;
        }
        if keyword(at(i), "version") {
            version = Some(name_of(at(i + 1))?);
            i += 2;
        }
        if keyword(at(i), "with") && matches!(at(i + 1), Some(Token::LParen)) {
            i += 2;
            loop {
                let (Some(Token::Word(key)), Some(Token::Eq), Some(Token::SingleQuotedString(value))) = (at(i), at(i + 1), at(i + 2)) else { return None };
                with.push((key.value.to_lowercase(), value.clone()));
                i += 3;
                match at(i) {
                    Some(Token::Comma) => i += 1,
                    Some(Token::RParen) => {
                        i += 1;
                        break;
                    }
                    _ => return None,
                }
            }
        }
    }
    (i == words.len()).then_some(Ask { verb, name, from, version, with, if_exists, cascade })
}

/// Is this token the keyword `word` (and not a quoted identifier of that name)?
fn keyword(t: Option<&Token>, word: &str) -> bool {
    matches!(t, Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word))
}

/// A name as a token: a word (bare or quoted) or a string.
fn name_of(t: Option<&Token>) -> Option<String> {
    match t? {
        Token::Word(w) => Some(w.value.clone()),
        Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => Some(s.clone()),
        _ => None,
    }
}

/// What a FROM names: a repository (as a word or a string), a bare word that is none (refused), or a string.
fn source(t: Option<&Token>) -> Option<Origin> {
    let (text, bare) = match t? {
        Token::Word(w) => (w.value.clone(), w.quote_style.is_none()),
        Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => (s.clone(), false),
        _ => return None,
    };
    Some(match (REPOS.contains(&text.to_lowercase().as_str()), bare) {
        (true, _) => Origin::Repo,
        (false, true) => Origin::Word(text),
        (false, false) => Origin::Source(text),
    })
}

fn built_in(name: &str) -> bool { BUILT_IN.iter().any(|(built, _)| *built == name) }

/// A name an extension may take: lower-case letters, digits, `_` and `-`, so it is a single part of a catalog key and a path.
pub(crate) fn valid(name: &str) -> bool { !name.is_empty() && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-') }

/// Is the statement one the node writes (a file read, a record kept or dropped) rather than one it answers from the words?
fn writes(ask: &Ask) -> bool {
    valid(&ask.name)
        && match (ask.verb, &ask.from) {
            (Verb::Uninstall, _) => true,
            (Verb::Install, Some(Origin::Source(_))) => !built_in(&ask.name) && granted(ask).is_ok(),
            _ => false,
        }
}

/// What an INSTALL's `WITH` grants (nothing without one), or why its `WITH` isn't one an INSTALL takes: a key that isn't a
/// grant (`GRANTS`) or is named twice, a host or a secret's name that isn't one, or a `WITH` on an INSTALL that reads no file.
fn granted(ask: &Ask) -> Result<Grants> {
    if let Some((other, _)) = ask.with.iter().find(|(k, _)| !GRANTS.contains(&k.as_str())) {
        return Err(coded("42601", format!("INSTALL {} WITH ({other} = …): an INSTALL grants network ('host, …'), secrets ('name, …') and files ('s3://place/, …')", ask.name)));
    }
    if let Some((key, _)) = ask.with.iter().find(|(k, _)| ask.with.iter().filter(|(o, _)| o == k).count() > 1) {
        return Err(coded("42601", format!("INSTALL {} WITH names {key} twice: name every one in one, {key} = 'a, b'", ask.name)));
    }
    if !ask.with.is_empty() && !matches!(ask.from, Some(Origin::Source(_))) {
        return Err(coded("42601", format!("INSTALL {} WITH (…): grants come with the file they are for, INSTALL {} FROM 'file or URL' WITH (…)", ask.name, ask.name)));
    }
    let mut grants = Grants::default();
    for (key, value) in &ask.with {
        match key.as_str() {
            "network" => grants.network = hosts(value).ok_or_else(|| coded("22023", format!("WITH (network = '{value}'): a host is a name or an address, with :port when it isn't HTTPS's own (443), each one apart by commas")))?,
            "secrets" => grants.secrets = names(value).ok_or_else(|| coded("22023", format!("WITH (secrets = '{value}'): a secret is named as CREATE SECRET named it (lower-case letters, digits, _ and -), each one apart by commas")))?,
            _ => grants.files = places(value).ok_or_else(|| coded("22023", format!("WITH (files = '{value}'): a place is a bucket's or a web server's URL (s3://, gs://, az://, https://, …) or a connection's (@name/…), never a path on the node's disk, each one apart by commas")))?,
        }
    }
    Ok(grants)
}

/// The answer to a statement the node gives from the words. `installed` says whether a LOAD's name has a record (the lake's).
fn answer(ask: &Ask, installed: bool) -> Result<Said> {
    let tag = match ask.verb {
        Verb::Install => "INSTALL",
        Verb::Load => "LOAD",
        Verb::Uninstall => "UNINSTALL",
    };
    let name = ask.name.as_str();
    if name.contains('/') || name.ends_with(".duckdb_extension") {
        return Err(coded("0A000", format!("{name}: a DuckDB extension file is DuckDB's own native code, which Pondra doesn't run")));
    }
    if let Some(Origin::Word(word)) = &ask.from {
        return Err(coded("0A000", format!("FROM {word}: the DuckDB repositories are core, core_nightly and community; a Pondra extension is named by its file: INSTALL {name} FROM 'path or URL' (ADR-075)")));
    }
    if !valid(name) {
        return Err(coded("0A000", format!("{name}: an extension's name is letters, digits, _ and -")));
    }
    granted(ask)?;
    if built_in(name) {
        if matches!(ask.from, Some(Origin::Source(_))) {
            return Err(coded("0A000", format!("{name} is built into Pondra: an extension can't take a built-in's name")));
        }
        let step = if ask.verb == Verb::Install { "install" } else { "load" };
        return Ok(Said { tag, notice: format!("{name} is built into Pondra: nothing to {step}") });
    }
    if ask.verb == Verb::Load && installed {
        return Ok(Said { tag, notice: format!("{name} is installed: its functions are on in every session") });
    }
    let built: Vec<&str> = BUILT_IN.iter().map(|(n, _)| *n).collect();
    Err(coded("0A000", format!("{name} isn't built into Pondra: install a Pondra extension from its file, INSTALL {name} FROM 'path or URL' (ADR-075); the DuckDB extensions built in are {}", built.join(", "))))
}

/// Is `sql` a statement the node answers from the words (and its lake's records, for a LOAD)? `set.rs` routes these to
/// `statement`; the writes (`write`) and every other statement go on as they did.
pub fn is(sql: &str) -> bool { read_sql(sql).is_some_and(|ask| !writes(&ask)) }

/// The answer to `sql` if `is` says the node answers it: a LOAD of an installed name is a notice, and anything else `answer`'s.
#[cfg(feature = "lake")]
pub async fn statement(lake: &Lake, sql: &str) -> Option<Result<Said>> {
    let ask = read_sql(sql).filter(|ask| !writes(ask))?;
    let installed = match ask.verb {
        Verb::Load => match lake.cat.get::<Installed>(&key(&ask.name)).await {
            Ok(found) => found.is_some(),
            Err(e) => return Some(Err(e)),
        },
        _ => false,
    };
    Some(answer(&ask, installed))
}

/// The statement as a row naming what happened, for a host that runs SQL through the front and has no door of its own
/// (`pondra sql`): `SELECT 'httpfs is built into Pondra: …' AS notice`. None for a statement the node answers from its lake or
/// writes, which the node is sent (a LOAD of a name that isn't built in).
pub fn row(sql: &str) -> Option<Result<String>> {
    let ask = read_sql(sql).filter(|ask| !writes(ask) && (ask.verb != Verb::Load || built_in(&ask.name)))?;
    Some(answer(&ask, false).map(|said| format!("SELECT '{}' AS notice", said.notice.replace('\'', "''"))))
}

/// The write a statement is, for `write::parse`: `INSTALL name FROM 'file or URL'`, which the node that got it reads (`fetch`),
/// or `UNINSTALL name`, which the leader carries out. None for the rest.
#[cfg(feature = "lake")]
pub fn write(sql: &str) -> Option<Stmt> {
    let ask = read_sql(sql).filter(writes)?;
    let Grants { network, secrets, files } = granted(&ask).ok()?; // (`writes` asked it: a WITH that isn't one is `answer`'s to refuse)
    let d = match (ask.verb, ask.from) {
        (Verb::Uninstall, _) => Ddl::UninstallExtension { name: ask.name, if_exists: ask.if_exists, cascade: ask.cascade },
        (_, Some(Origin::Source(from))) => Ddl::FetchExtension { name: ask.name, from, version: ask.version, network, secrets, files },
        _ => return None,
    };
    Some(Stmt::Ddl(vec![d]))
}

/// A record's catalog key.
#[cfg(feature = "lake")]
pub(crate) fn key(name: &str) -> String { format!("xt/{name}") }

/// The extension host (`ext_host.rs`): what runs an installed extension's part. A build without it (`wasm-host` off) keeps
/// the records and answers the statements, and refuses what needs a part run (`no_host`).
#[cfg(feature = "lake")]
pub struct Host {
    /// The file of an INSTALL … FROM, checked as a part and kept under its hash: its record (`fetch` sends it to the leader).
    pub keep: for<'a> fn(&'a Lake, &'a str, &'a str, Option<String>, Grants, Vec<u8>, &'a str) -> futures::future::BoxFuture<'a, Result<Installed>>,
    /// The installed extensions' functions a statement calls, registered in its session.
    pub functions: for<'a> fn(&'a Lake, &'a datafusion::prelude::SessionContext, &'a (dyn Fn(&str) -> bool + Sync)) -> futures::future::BoxFuture<'a, Result<()>>,
    /// An installed extension's job (P3), run as its role: asked for its SQL, which is carried out as the role, under the run's
    /// id (`runs::attempt`). Its answer is the job's; `{}` means nothing to do.
    pub job: for<'a> fn(&'a crate::app::App, &'a str, &'a str, &'a crate::routines::Who, Option<String>) -> futures::future::BoxFuture<'a, Result<crate::answer::Answer>>,
    /// An installed extension's clause (P1), answered in so many seconds as a pure function of the statement's text (`ext_host::clause`): the
    /// part's answer, its text as `clauses::read` checked it.
    pub clause: for<'a> fn(&'a Lake, &'a str, &'a Installed, &'a str, &'a str, Vec<u32>, f64) -> futures::future::BoxFuture<'a, Result<String>>,
}

/// The registry's extension host: one, or none.
#[cfg(feature = "lake")]
#[derive(Default)]
pub struct Hosts(Option<&'static Host>);
#[cfg(feature = "lake")]
impl crate::registry::Section for Hosts { const NAME: &'static str = "extension host"; }
#[cfg(feature = "lake")]
impl Hosts {
    pub fn set(&mut self, h: &'static Host) { self.0 = Some(h) }
    /// This build's extension host, if it has one.
    pub fn get() -> Option<&'static Host> { crate::registry::get().find::<Hosts>().and_then(|h| h.0) }
}

/// `INSTALL name FROM 'file or URL'` on the node the statement reached. The file is read here (a path on this machine, or a URL
/// through the store of the secret that covers it), checked, and kept under its hash, so any node can read it; then the record
/// goes to the leader: under this node's lock when it leads, else sent to it, as `backup::statement` sends its attach.
#[cfg(feature = "lake")]
pub async fn fetch(lake: &Lake, lock: Option<&crate::lake_lock::LakeLock>, d: Ddl, by: &str, scope: &crate::rights::Scope) -> Result<serde_json::Value> {
    let Ddl::FetchExtension { name, from, version, network, secrets, files } = d else { anyhow::bail!("only INSTALL … FROM is read on the node") };
    let Some(host) = Hosts::get() else { return Err(coded("0A000", format!("{name}: {}", no_host()))) };
    unsigned_allowed(&name)?;
    let max = crate::env::value::<u64>("PONDRA_EXTENSION_FILE_MB") * (1 << 20);
    let bytes = bytes_of(lake, &from, max, scope).await?;
    let record = (host.keep)(lake, &name, &from, version, Grants { network, secrets, files }, bytes, by).await?;
    let install = Ddl::InstallExtension { name, record };
    match lock {
        Some(lock) => {
            let _guard = lock.lock().await;
            crate::ddl::apply(lake, install, &crate::auth::Principal::node()).await // (its record, kept by the node: nothing planned)
        }
        None => Box::pin(crate::write::send(&lake.url, Request::Ddl(install, None, None), &lake.node)).await,
    }
}

/// The file's bytes: a path on this machine (`std::fs`), or a URL read through the store its secret makes, as `read_parquet`
/// reads one. The check every read makes comes first (`ext::check_url`: a path on the server's disk is the node's owner's, and a
/// URL needs a secret that covers it). A file over `max` is refused before it is read whole.
/// Unsigned is every extension in 0.80: a node installs or runs one only when its admin starts it with
/// `PONDRA_ALLOW_UNSIGNED_EXTENSIONS=true`. Asked of each node as it loads a part (`ext_host::part`), not only at INSTALL: a record
/// another node installed, a backup restored or a branch copied is run only where its admin allowed it (audit 11-01 H1).
#[cfg(feature = "lake")]
pub(crate) fn unsigned_allowed(name: &str) -> Result<()> {
    if !crate::env::flag("PONDRA_ALLOW_UNSIGNED_EXTENSIONS") {
        return Err(coded("0A000", format!("{name} is unsigned: this node loads unsigned extensions only when it runs with PONDRA_ALLOW_UNSIGNED_EXTENSIONS=true (an admin's choice, as DuckDB's allow_unsigned_extensions is)")));
    }
    Ok(())
}

/// Whether a record's `sha256` may name a file: 64 lower-case hex digits, as `ext_host::keep` writes it. Checked before it names a key
/// in the lake or a file in the compiled-code cache (`wasm::compiled`): a record is read from a bucket, and a path there would
/// name a file elsewhere on the node's disk.
pub(crate) fn sha_ok(sha256: &str) -> bool {
    sha256.len() == 64 && sha256.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The record names the bytes in the lake: its `sha256` is a hash, and the file under it hashes to it. Asked by the leader
/// as it keeps a record (`install`: a raw `/cluster/ddl` request may carry one its caller built) and by each node as it
/// loads one (`ext_host::part`: a bucket writer may have swapped the file). Not so: XX001, INSTALL it again.
#[cfg(feature = "lake")]
pub(crate) async fn the_file(lake: &Lake, name: &str, r: &Installed) -> Result<bytes::Bytes> {
    let again = |why: String| coded("XX001", format!("the extension {name} {why}: INSTALL it again"));
    if !sha_ok(&r.sha256) {
        return Err(again(format!("names no file (its record's sha256 {:?} isn't 64 hex digits)", r.sha256)));
    }
    let bytes = lake.object(&file_key(name, &r.version, &r.sha256)).await.with_context(|| format!("reading the file of the extension {name}"))?;
    if crate::text::hex(&crate::text::sha256(&bytes)) != r.sha256 {
        return Err(again("has a file that isn't the one installed (its SHA-256 isn't the record's)".to_string()));
    }
    Ok(bytes)
}

#[cfg(feature = "lake")]
async fn bytes_of(lake: &Lake, from: &str, max: u64, scope: &crate::rights::Scope) -> Result<Vec<u8>> {
    use object_store_df::ObjectStoreExt as _;
    crate::ext::check_url(lake, from, scope).await?;
    let too_big = |size: u64| coded("54000", format!("{} is {} MB: a Pondra extension's file is at most {} MB (PONDRA_EXTENSION_FILE_MB)", file_of(from), size >> 20, max >> 20));
    if crate::ext::on_disk(from) {
        let path = from.strip_prefix("file://").unwrap_or(from);
        let size = std::fs::metadata(path).with_context(|| format!("reading {from}"))?.len();
        if size > max {
            return Err(too_big(size));
        }
        return Ok(std::fs::read(path).with_context(|| format!("reading {from}"))?);
    }
    let (store, at) = crate::ext::store(lake, from, scope).await?;
    let got = store.get(&at).await?;
    if got.meta.size > max {
        return Err(too_big(got.meta.size));
    }
    Ok(got.bytes().await?.to_vec())
}

/// Why this build runs no extension's part, and where one runs: a page has no host for one yet (X3 in the plan: after
/// 1.0), and a node built without the `wasm-host` feature (a lean build, Cargo.toml) leaves the host out.
#[cfg(feature = "lake")]
pub(crate) fn no_host() -> String {
    if cfg!(feature = "doors") {
        format!("this lean build leaves out the extension host (built without the wasm-host feature): {}", crate::codes::IN_THE_STANDARD_BUILD)
    } else {
        "extensions in the page come after 1.0 (X3 in the plan): a node runs them".into() // (a build without doors: the page's)
    }
}

/// Refuses functions whose names are taken: by the engine's own functions (`upper`), the lake's routines, or another
/// installed extension's (an extension installed again over itself takes its own names back). A function's name is a
/// plain lower-case word, so a query names it as it names any function. A kind's name is refused when the build or another
/// installed extension has that kind, and a statement's words when they begin as a statement of the core's, a built-in
/// extension's or another installed one's does, or another's begin as they do: the core's statements are read first, and a
/// later release's words win (`statements::taken_by`).
#[cfg(feature = "wasm-host")]
pub(crate) async fn clash(lake: &Lake, name: &str, functions: &[Described], kinds: &[KindAdded], statements: &[StatementAdded], formats: &[FormatAdded], clauses: &[ClauseAdded]) -> Result<()> {
    let state = lake.session().state();
    let routines = crate::routines::listed(lake).await?;
    let others = listed(lake).await?;
    for f in functions {
        let n = f.name.as_str();
        if !crate::text::plain(n) {
            return Err(coded("42602", format!("{name}'s function {n}: a function's name is lower-case letters, digits and _")));
        }
        if state.scalar_functions().contains_key(n) || state.aggregate_functions().contains_key(n) || state.window_functions().contains_key(n) || state.table_functions().contains_key(n) {
            return Err(coded("42723", format!("{name}'s function {n}: Pondra has a function {n} already")));
        }
        if routines.iter().any(|(r, _)| r == n) {
            return Err(coded("42723", format!("{name}'s function {n}: the routine {n} has that name; drop it or install another file")));
        }
        if let Some((other, _)) = others.iter().find(|(o, r)| o != name && r.functions.iter().any(|g| g.name == n)) {
            return Err(coded("42723", format!("{name}'s function {n}: the extension {other} has a function {n} already")));
        }
        if let Some((other, _)) = others.iter().find(|(o, r)| o != name && r.has_clause(n)) {
            return Err(coded("42723", format!("{name}'s function {n}: the extension {other} has a clause {} already", n.to_uppercase())));
        }
    }
    let others = || others.iter().filter(|(o, _)| o != name);
    for k in kinds {
        let n = k.name.as_str();
        if crate::objects::kind(n).is_some() {
            return Err(coded("42710", format!("{name}'s kind {n}: Pondra has a kind {n} already")));
        }
        if let Some((other, _)) = others().find(|(_, r)| r.kinds.iter().any(|o| o.name == n)) {
            return Err(coded("42710", format!("{name}'s kind {n}: the extension {other} has a kind {n} already")));
        }
    }
    let begins = |a: &[String], b: &[String]| a.iter().zip(b).all(|(x, y)| x == y);
    for s in statements {
        let words: Vec<&str> = s.words.iter().map(String::as_str).collect();
        if let Some(by) = crate::statements::taken_by(&words) {
            let by = if by == crate::statements::CORE { "Pondra".to_string() } else { format!("the built-in extension {by}") };
            return Err(coded("42710", format!("{name}'s statement {}: {by} has a statement that begins so", s.words.join(" "))));
        }
        if let Some((other, _)) = others().find(|(_, r)| r.statements.iter().any(|o| begins(&o.words, &s.words))) {
            return Err(coded("42710", format!("{name}'s statement {}: the extension {other} has a statement that begins so", s.words.join(" "))));
        }
        if let Some((other, _)) = others().find(|(_, r)| s.words.first().is_some_and(|w| r.has_clause(w))) {
            return Err(coded("42710", format!("{name}'s statement {}: the extension {other} has a clause {} already", s.words.join(" "), s.words[0])));
        }
    }
    // (a clause's word is none of SQL's or Pondra's (`clauses::reserved`), nor a statement's leading word, a function's name, nor
    // another installed extension's clause or statement: a clause is found in any statement, so two can't both claim one)
    for c in clauses {
        let w = c.word.as_str();
        if let Some(why) = crate::clauses::reserved(w) {
            return Err(coded("42710", format!("{name}'s clause {w}: {why}")));
        }
        let lower = w.to_ascii_lowercase();
        let l = lower.as_str();
        let built_in = state.scalar_functions().contains_key(l) || state.table_functions().contains_key(l) || state.aggregate_functions().contains_key(l) || state.window_functions().contains_key(l);
        if built_in || routines.iter().any(|(r, x)| x.kind != crate::expander::Kind::Procedure && crate::text::split(r).1 == l) || others().any(|(_, r)| r.functions.iter().any(|f| f.name == l)) {
            return Err(coded("42710", format!("{name}'s clause {w}: a function {lower} is there already")));
        }
        if let Some((other, _)) = others().find(|(_, r)| r.has_clause(w) || r.statements.iter().any(|s| s.words.first().is_some_and(|f| f == w))) {
            return Err(coded("42710", format!("{name}'s clause {w}: the extension {other} has a clause or statement {w} already")));
        }
    }
    // (a file format's name, and `read_<name>`, are no built-in format's or read function's, nor a function's; its endings
    // are no built-in format's or compression's; and neither is another installed extension's: step 15-6)
    for f in formats {
        let n = f.name.as_str();
        let reads = format!("read_{n}");
        if ["parquet", "csv", "json", "arrow", "delta", "iceberg", "kafka", "share"].contains(&n) || crate::table_formats::named(n).is_some() || crate::ext_names::reader(&reads).is_some() {
            return Err(coded("42710", format!("{name}'s file format {n}: Pondra reads {n} already")));
        }
        if state.table_functions().contains_key(&reads) || routines.iter().any(|(r, _)| *r == reads) {
            return Err(coded("42710", format!("{name}'s file format {n}: {reads} is a function already")));
        }
        if let Some((other, _)) = others().find(|(_, r)| r.file_formats.iter().any(|o| o.name == n) || r.functions.iter().any(|g| g.name == reads)) {
            return Err(coded("42710", format!("{name}'s file format {n}: the extension {other} has a file format {n} or a function {reads}")));
        }
        for end in &f.suffixes {
            if crate::ext_names::format_of(&format!("x.{end}"), &[]).is_ok() || crate::ext_names::compression_of(&format!("x.{end}")).is_some() {
                return Err(coded("42710", format!("{name}'s file format {n}: a name ending in .{end} is read by Pondra already")));
            }
            if let Some((other, _)) = others().find(|(_, r)| r.file_formats.iter().any(|o| o.suffixes.contains(end))) {
                return Err(coded("42710", format!("{name}'s file format {n}: a name ending in .{end} is read by the extension {other}")));
            }
        }
    }
    Ok(())
}

/// The installed extensions' functions a statement calls, in its session: the host's (`Hosts`), or, in a build without one, a
/// refusal naming the extension (as INSTALL is refused, not an unknown function: audit 11-01 L2).
#[cfg(feature = "lake")]
pub async fn functions(lake: &Lake, ctx: &datafusion::prelude::SessionContext, calls: &(dyn Fn(&str) -> bool + Sync)) -> Result<()> {
    if let Some(host) = Hosts::get() {
        return (host.functions)(lake, ctx, calls).await;
    }
    match named(listed(lake).await?, calls).first() {
        Some((name, _)) => Err(coded("0A000", format!("{name} is an extension, and {}", no_host()))),
        None => Ok(()),
    }
}

/// Does `sql`, or a view it reads, call one of the installed extensions' functions that `which` picks? The views are read
/// only when an extension has such a function and `sql` alone doesn't name it (most lakes have no extension).
#[cfg(feature = "wasm-host")]
pub async fn calls(lake: &Lake, sql: &str, which: impl Fn(&Installed, &Described) -> bool, scope: &crate::rights::Scope) -> bool {
    let Ok(installed) = listed(lake).await else { return true };
    let names: Vec<&str> = installed.iter().flat_map(|(_, r)| r.functions.iter().filter(|f| which(r, f))).map(|f| f.name.as_str()).collect();
    if names.is_empty() || names.iter().any(|n| crate::text::mentions(sql, n)) {
        return !names.is_empty();
    }
    match crate::routines::with_views(lake, sql, scope).await {
        Ok(text) => names.iter().any(|n| crate::text::mentions(&text, n)),
        Err(_) => true,
    }
}

/// The leader keeps a record (`Ddl::InstallExtension`): the same file, asking the same of the others, already installed is
/// answered "unchanged"; any other replaces the record there, if any, once what it requires is installed (`needs_met`).
/// A record is checked again here, whoever sent it (`fetch` from any node, or a raw `/cluster/ddl` request): its file is in
/// the lake under its hash (`the_file`), and its functions' names are free (`clash`).
#[cfg(feature = "lake")]
pub async fn install(lake: &Lake, name: &str, record: Installed) -> Result<serde_json::Value> {
    the_file(lake, name, &record).await?;
    #[cfg(feature = "wasm-host")]
    clash(lake, name, &record.functions, &record.kinds, &record.statements, &record.file_formats, &record.clauses).await?;
    let have = lake.cat.get::<Installed>(&key(name)).await?;
    // (its jobs' tasks and role, as they are to be: a role that went missing is made again, so "unchanged" needs none)
    let jobs = crate::ext_jobs::made(lake, name, &record, have.as_ref()).await?;
    if let Some(have) = &have {
        if have.sha256 == record.sha256 && have.requires == record.requires && have.jobs == record.jobs && have.clauses == record.clauses && jobs.is_empty() {
            return Ok(serde_json::json!({"extension": name, "unchanged": true, "notice": format!("{name} is unchanged: the same file is installed ({})", have.version)}));
        }
    }
    needs_met(&listed(lake).await?, name, &record.version, &record.requires)?;
    let mut out = serde_json::json!({"extension": name, "version": record.version, "sha256": record.sha256});
    if let Some(notice) = &jobs.notice {
        out["notice"] = notice.clone().into();
    }
    let puts = std::iter::once((key(name), json(&record))).chain(jobs.puts).collect();
    lake.cat.commit(puts, &jobs.removals).await?;
    Ok(out)
}

/// What an extension needs is there when it is installed (P2), checked by the leader (`install`; `keep` asks nothing: its
/// node's catalog may lag). Asked in this order: it needs itself (by its name or through others: 42P17); what it requires is
/// installed, each at a version that fits (42704 when one isn't, else 55000, all named); and every extension that requires it
/// still fits its version (2BP01). `installed` may hold its own old record: that one is not asked.
#[cfg(feature = "lake")]
fn needs_met(installed: &[(String, Installed)], name: &str, version: &str, requires: &[crate::ext_requires::Requires]) -> Result<()> {
    let others: Vec<(String, Installed)> = installed.iter().filter(|(o, _)| o != name).cloned().collect();
    if let Some(q) = requires.iter().find(|q| q.name == name) {
        return Err(coded("42P17", format!("{name} requires {q}: an extension can't need itself")));
    }
    let back = crate::ext_requires::dependents(&others, name);
    if let Some(q) = requires.iter().find(|q| back.contains(&q.name)) {
        return Err(coded("42P17", format!("{name} requires {q}, which needs {name} through others: an extension can't need itself")));
    }
    let missing = crate::ext_requires::unmet(&others, requires);
    if !missing.is_empty() {
        let code = if missing.iter().any(|(_, have)| have.is_none()) { "42704" } else { "55000" };
        let parts: Vec<String> = missing
            .iter()
            .map(|(q, have)| match have {
                None => format!("{q}, which isn't installed: INSTALL {} first", q.name),
                Some(v) => format!("{q}, and {} {v} is installed: INSTALL a version of {} that fits", q.name, q.name),
            })
            .collect();
        return Err(coded(code, format!("{name} requires {}", parts.join("; "))));
    }
    for (other, r) in &others {
        if let Some(q) = r.requires.iter().find(|q| q.name == name && !crate::ext_requires::fits(version, &q.version)) {
            return Err(coded("2BP01", format!("{other} requires {q}: {name} {version} doesn't fit it")));
        }
    }
    Ok(())
}

/// The keys of the objects of an extension's kinds (`xo/<name>/<kind>/<name>`), read from the catalog.
#[cfg(feature = "lake")]
async fn object_keys(lake: &Lake, name: &str) -> Result<Vec<String>> {
    let prefix = format!("xo/{name}/");
    Ok(lake.cat.scan::<serde_json::Value>(&prefix, &format!("xo/{name}0")).await?.into_iter().map(|(k, _)| k).collect())
}

/// An object's key as the words name it: `widget w1` (its kind, a space, its name: a kind has spaces).
#[cfg(feature = "lake")]
fn object_label(key: &str) -> String { key.splitn(3, '/').nth(2).unwrap_or_default().replacen('/', " ", 1) }

/// A list of objects as a refusal or a notice names them: the first five, then `, …`.
#[cfg(feature = "lake")]
fn named_objects(keys: &[String]) -> String {
    let first: Vec<String> = keys.iter().take(5).map(|k| object_label(k)).collect();
    format!("{}{}", first.join(", "), if keys.len() > 5 { ", …" } else { "" })
}

/// The leader drops a record (`Ddl::UninstallExtension`). Its bytes stay: they are named by their hash, and nothing else is
/// removed. Not installed: 42704, or a notice with `IF EXISTS`. Refused (2BP01), naming them, while other extensions require
/// it or its kinds have objects; `cascade` takes those extensions, and the objects of all their kinds, in the same commit.
#[cfg(feature = "lake")]
pub async fn uninstall(lake: &Lake, name: &str, if_exists: bool, cascade: bool) -> Result<serde_json::Value> {
    if lake.cat.get::<Installed>(&key(name)).await?.is_none() {
        if !if_exists {
            return Err(coded("42704", format!("extension {name} is not installed")));
        }
        return Ok(serde_json::json!({"extension": name, "removed": false, "notice": format!("extension {name} is not installed, skipping")}));
    }
    let dependent = crate::ext_requires::dependents(&listed(lake).await?, name);
    if !dependent.is_empty() && !cascade {
        return Err(coded("2BP01", format!("extension {name} is required by {}: UNINSTALL {name} CASCADE takes them too", dependent.join(", "))));
    }
    let taken: Vec<String> = std::iter::once(name.to_string()).chain(dependent.iter().cloned()).collect();
    let mut objects = vec![];
    for x in &taken {
        objects.extend(object_keys(lake, x).await?);
    }
    let plural = |n: usize| if n == 1 { "" } else { "s" };
    if !objects.is_empty() && !cascade {
        return Err(coded("2BP01", format!("extension {name} still has {} object{} of its kinds ({}): drop them first, or UNINSTALL {name} CASCADE", objects.len(), plural(objects.len()), named_objects(&objects))));
    }
    let mut took = vec![];
    if !dependent.is_empty() {
        took.push(format!("the extension{} {}", plural(dependent.len()), dependent.join(", ")));
    }
    if !objects.is_empty() {
        took.push(format!("{} object{} ({})", objects.len(), plural(objects.len()), named_objects(&objects)));
    }
    let jobs = crate::ext_jobs::gone(lake, &taken).await?; // (their jobs' tasks and ticks, and roles: in this same commit)
    let removals: Vec<String> = taken.iter().map(|x| key(x)).chain(objects).chain(jobs.removals).collect();
    lake.cat.commit(jobs.puts, &removals).await?;
    let mut out = serde_json::json!({"extension": name, "removed": true});
    if !took.is_empty() {
        out["notice"] = format!("UNINSTALL {name} took {}", took.join(" and ")).into();
    }
    Ok(out)
}

/// Where an extension's file is kept: `ext/<name>/<version>/<sha256>.wasm`, in the lake whose record names it.
#[cfg(feature = "lake")]
pub(crate) fn file_key(name: &str, version: &str, sha256: &str) -> String { format!("ext/{name}/{version}/{sha256}.wasm") }

/// The files a catalog's records name, for a branch to copy with them (`branch.rs`): a branch is a lake of its own, and keeps
/// the file of each extension it holds, as it keeps its workspace's files. (A backup copies `ext/` whole: `backup.rs`.)
#[cfg(feature = "lake")]
pub fn files(catalog: &std::collections::BTreeMap<String, bytes::Bytes>) -> Vec<String> {
    let records = catalog.range("xt/".to_string().."xt0".to_string());
    records.filter_map(|(k, v)| Some((k.strip_prefix("xt/")?, serde_json::from_slice::<Installed>(v).ok()?))).map(|(name, r)| file_key(name, &r.version, &r.sha256)).collect()
}

/// The installed extensions as the catalog last read them, with the last commit before it that wrote more than rows (`moved`):
/// one lake, one entry (`listed`), and the words of their clauses (`clauses`), picked out as they are read, since every statement asks for those.
#[cfg(feature = "lake")]
#[derive(Default)]
pub struct Listed(crate::lake_state::ByVersion<Arc<Read>>);

/// What `Listed` keeps.
#[cfg(feature = "lake")]
pub(crate) struct Read {
    pub all: Vec<(String, Installed)>,
    /// Each clause's word and the place in `all` of its extension; a word Pondra takes itself now is left out (`clauses::reserved`).
    pub clauses: Vec<(String, usize)>,
}

#[cfg(feature = "lake")]
impl crate::lake_state::LakeState for Listed {
    const NAME: &'static str = "extensions_listed";
    const ABOUT: &'static str = "the installed extensions, as the catalog last read them";
    fn make() -> Self { Listed::default() }
}

/// The installed extensions with their records, by name: read again only after a commit that wrote more than rows (`moved`),
/// since every query asks, some twice.
#[cfg(feature = "lake")]
pub async fn listed(lake: &Lake) -> Result<Vec<(String, Installed)>> { Ok(read(lake).await?.all.clone()) }

/// The last commit that changed anything but tables' entries and rows, an extension's record among it (`Catalog::rest`): what `Listed`
/// is kept by, so a commit of rows reads it no more. None where a read may not see that commit yet, or the version isn't known.
#[cfg(feature = "lake")]
fn moved(lake: &Lake) -> Option<u64> {
    let at = lake.cat.version()?;
    Some(lake.cat.rest()).filter(|rest| *rest <= at)
}

/// Is it known, without a wait, that no installed extension has a clause? What each statement asks first (`clauses.rs`).
#[cfg(feature = "lake")]
pub(crate) fn no_clauses(lake: &Lake) -> bool {
    lake.state::<Listed>().ok().and_then(|seen| seen.0.at(moved(lake)?)).is_some_and(|r| r.clauses.is_empty())
}

/// `listed`, shared rather than copied, with the clauses' words.
#[cfg(feature = "lake")]
pub(crate) async fn read(lake: &Lake) -> Result<Arc<Read>> {
    let seen = lake.state::<Listed>()?;
    seen.0.get(moved(lake), || async {
        let all: Vec<(String, Installed)> = lake.cat.scan::<Installed>("xt/", "xt0").await?.into_iter().map(|(k, v)| (k["xt/".len()..].to_string(), v)).collect();
        let words = all.iter().enumerate().flat_map(|(i, (_, r))| r.clauses.iter().map(move |c| (c.word.clone(), i)));
        let clauses = words.filter(|(w, _)| crate::clauses::reserved(w).is_none()).collect();
        Ok(Arc::new(Read { all, clauses }))
    }).await
}

/// `SET <extension>.<name> = value` (`pondra:settings`, step 15-4), where `n`'s first part names one of the lake's installed
/// extensions: the value as its setting keeps it (`SettingAdded::taken`), or refused, a name it doesn't declare as
/// Postgres refuses one (42704, naming those it does). None: no installed extension is named so.
#[cfg(feature = "lake")]
pub async fn setting(lake: &Lake, n: &str, value: &str) -> Option<Result<String>> {
    let (of, name) = n.split_once('.')?;
    let installed = match listed(lake).await {
        Ok(installed) => installed,
        Err(e) => return Some(Err(e)),
    };
    let (_, r) = installed.iter().find(|(x, _)| x == of)?;
    Some(match r.settings.iter().find(|s| s.name == name) {
        Some(s) => s.taken(of, value),
        None => {
            let has = match r.settings.is_empty() {
                true => "none".to_string(),
                false => r.settings.iter().map(|s| format!("{of}.{}", s.name)).collect::<Vec<_>>().join(", "),
            };
            Err(coded("42704", format!("unrecognized configuration parameter \"{n}\": the extension {of}'s settings are {has}")))
        }
    })
}

/// `setting` as the settings section asks it (`settings::Installed`), the lake as `Any`.
#[cfg(feature = "lake")]
fn setting_of<'a>(lake: &'a (dyn std::any::Any + Send + Sync), n: &'a str, value: &'a str) -> futures::future::BoxFuture<'a, Option<Result<String>>> {
    Box::pin(async move { setting(lake.downcast_ref::<Lake>()?, n, value).await })
}

/// The file formats the lake's installed extensions add (step 15-6): what `read_<format>(…)` and a path's ending name.
#[cfg(feature = "lake")]
pub async fn formats(lake: &Lake) -> Result<Vec<FormatAdded>> {
    Ok(listed(lake).await?.into_iter().flat_map(|(_, r)| r.file_formats).collect())
}

/// The installed extensions with a function a statement `calls`.
#[cfg(feature = "lake")]
pub(crate) fn named(installed: Vec<(String, Installed)>, calls: &(dyn Fn(&str) -> bool + Sync)) -> Vec<(String, Installed)> {
    installed.into_iter().filter(|(_, r)| r.functions.iter().any(|f| calls(&f.name))).collect()
}

/// The file's own name (`words-0.1.wasm`), for what is said of it: the part after its last `/`, before any `?` or `#`.
pub(crate) fn file_of(from: &str) -> String {
    from.split(['?', '#']).next().unwrap_or(from).rsplit('/').next().unwrap_or(from).to_string()
}

/// Installed extensions of this lake and those attached (`extension.rs`): by name, their records are read with `SHOW EXTENSIONS`.
/// Registered by `INSTALLED_EXTENSIONS`.
#[cfg(feature = "lake")]
pub(crate) const EXTENSIONS: crate::objects::Lister = crate::objects::Lister { family: "extension", list: list_extensions };

#[cfg(feature = "lake")]
fn list_extensions<'a>(lake: &'a Lake, scope: &'a crate::rights::Scope, form: crate::objects::Form) -> futures::future::BoxFuture<'a, Result<Vec<crate::objects::Object>>> {
    Box::pin(async move {
        let mut out = vec![];
        for (name, l) in crate::objects::lakes_for(lake, scope, form).await {
            out.extend(listed(&l).await?.into_iter().map(|(n, _)| crate::objects::Object::new("extension", &name, &n, None)));
        }
        Ok(out)
    })
}

/// The lake's installed extensions as the engine has them: `extensions()`, the functions a statement names (`functions`), the
/// records' lists, settings, prefixes and formats; the host that runs a part comes with `ext_host::EXT_HOST`.
#[cfg(feature = "lake")]
pub static INSTALLED_EXTENSIONS: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "installed extensions",
    requires: &["engine"],
    register: |r| {
        let sets = r.section_mut::<crate::engine::Functions>();
        sets.lake("extensions", register);
        // (only those it calls, even where it asks for every function: loading a part is not free, `functions`)
        sets.mentioned("installed", |lake, ctx, calls| Box::pin(async move { functions(lake, ctx, &|n| calls.names(ctx, n)).await }));
        r.section_mut::<crate::lake_state::Registered>().add::<Listed>();
        r.section_mut::<crate::lake_state::Registered>().add::<crate::clauses::Answers>(); // (the answers the installed extensions' clauses gave, by text: `clauses::read`)
        r.section_mut::<crate::objects::Listers>().add(&EXTENSIONS);
        let lists = r.section_mut::<crate::lists::Mores>();
        lists.add(crate::lists::More { list: "kinds", rows: kind_rows });
        lists.add(crate::lists::More { list: "statements", rows: statement_rows });
        lists.add(crate::lists::More { list: "settings", rows: setting_rows });
        r.section_mut::<crate::settings::Installed>().set(setting_of);
        r.section_mut::<crate::records::Prefixes>().add(PREFIXES);
        r.section_mut::<crate::ext_names::FormatHost>().lists(|lake| Box::pin(formats(lake)));
    },
};

/// The extension host's own records beside the `extension` kind's (`xt/`).
#[cfg(feature = "lake")]
const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "xo/", owner: "extension", holds: "an installed extension's objects: xo/<extension>/<kind>/<name>, each a definition its kind's schema checked" }];

/// The installed extensions as `listed` last read them on `lake` (a session reads them before its lists: `functions`).
#[cfg(feature = "lake")]
fn last_listed(lake: &dyn std::any::Any) -> Vec<(String, Installed)> {
    let Some(seen) = lake.downcast_ref::<Lake>().and_then(|l| l.state::<Listed>().ok()) else { return vec![] };
    seen.0.last().map(|read| read.all.clone()).unwrap_or_default()
}

/// `pondra.settings`' rows for the lake's installed extensions' settings, in its columns (`settings::rows`): each by its
/// extension's name and its own (`h3.resolution`), a session's to set, its value what the session reading it set, else its
/// default.
#[cfg(feature = "lake")]
fn setting_rows(lake: &dyn std::any::Any) -> Vec<serde_json::Value> {
    let mut out = vec![];
    for (of, r) in last_listed(lake) {
        for s in &r.settings {
            let name = format!("{of}.{}", s.name);
            let value = crate::set::shown(&name).or_else(|| s.default.clone());
            out.push(serde_json::json!({"name": name, "variable": null, "type": s.kind, "default_value": s.default, "value": value,
                "scope": "session", "change": "own", "who": "session", "session": true}));
        }
    }
    out
}

/// `pondra.kinds`' rows for the lake's installed extensions' kinds, in its columns (`objects::rows`): each statement of its
/// extension whose words end in the kind's name is one of its statements.
#[cfg(feature = "lake")]
fn kind_rows(lake: &dyn std::any::Any) -> Vec<serde_json::Value> {
    let mut out = vec![];
    for (_, r) in last_listed(lake) {
        for k in &r.kinds {
            let spelled = k.name.to_uppercase();
            let statements: Vec<String> = r.statements.iter().map(|s| s.words.join(" ")).filter(|w| w.ends_with(&spelled)).collect();
            out.push(serde_json::json!({"kind": k.name, "is": "object", "family": k.name, "inside": null, "statements": statements, "privileges": [],
                "on_clone": "copy", "in_project": false, "undrop": false, "secret": false, "lists": null, "about": k.about, "also": []}));
        }
    }
    out
}

/// `pondra.statements`' rows for the lake's installed extensions' statements, in its columns (`statements::rows`). One whose
/// words a statement of the core's or a built-in extension's now begins as (a later release's) is shadowed: the core's is
/// read first.
#[cfg(feature = "lake")]
fn statement_rows(lake: &dyn std::any::Any) -> Vec<serde_json::Value> {
    let mut out = vec![];
    for (name, r) in last_listed(lake) {
        for s in &r.statements {
            let words: Vec<&str> = s.words.iter().map(String::as_str).collect();
            let shadowed = crate::statements::taken_by(&words).map(|by| format!("shadowed: {} has a statement that begins so, read first", if by == crate::statements::CORE { "Pondra" } else { by }));
            out.push(serde_json::json!({"statement": s.words.join(" "), "extension": name, "about": s.about, "right": "what it names", "needs": [], "refused": shadowed, "example": null, "code": null}));
        }
        // (a clause is listed as a statement with its word among the words: `… SESSIONIZE …`; one that Pondra now takes is shadowed)
        for c in &r.clauses {
            let refused = crate::clauses::reserved(&c.word).map(|why| format!("shadowed: {why}, so the clause is not read"));
            out.push(serde_json::json!({"statement": format!("… {} …", c.word), "extension": name, "about": c.about, "right": "what it names", "needs": [], "refused": refused, "example": null, "code": null}));
        }
    }
    out
}

/// `extensions()`: each extension's name, version, file's hash and size, where it came from, who installed it and when,
/// which key signed it (`signed_by`, NULL when unsigned), whether it is built in (the DuckDB names, with the version
/// `built in`), and what its grants give it: the hosts it reaches (`network`), the secrets it reads, by name (`secrets`),
/// and the places it reads files from (`files`, step 15-4), and what it requires of the others (`requires`, P2, `; `-apart
/// since a range has commas). `SHOW EXTENSIONS` reads it.
#[cfg(feature = "lake")]
pub fn register(ctx: &datafusion::prelude::SessionContext, lake: std::sync::Weak<Lake>) {
    ctx.register_udtf("extensions", Arc::new(Listing(lake)));
}

#[cfg(feature = "lake")]
#[derive(Debug)]
struct Listing(std::sync::Weak<Lake>);

#[cfg(feature = "lake")]
impl datafusion::catalog::TableFunctionImpl for Listing {
    fn call(&self, _: &[datafusion::prelude::Expr]) -> datafusion::error::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        Ok(Arc::new(Extensions(crate::store::Lake::of(&self.0)?)))
    }
}

#[cfg(feature = "lake")]
struct Extensions(Arc<Lake>);

#[cfg(feature = "lake")]
impl std::fmt::Debug for Extensions {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "extensions()") }
}

#[cfg(feature = "lake")]
#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for Extensions {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("version", DataType::Utf8, false),
            Field::new("sha256", DataType::Utf8, true),
            Field::new("bytes", DataType::UInt64, true),
            Field::new("installed_from", DataType::Utf8, true),
            Field::new("installed_by", DataType::Utf8, true),
            Field::new("installed_at", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new("signed_by", DataType::Utf8, true),
            Field::new("built_in", DataType::Boolean, false),
            Field::new("network", DataType::Utf8, true),
            Field::new("secrets", DataType::Utf8, true),
            Field::new("files", DataType::Utf8, true),
            Field::new("requires", DataType::Utf8, true),
        ]))
    }
    fn table_type(&self) -> datafusion::datasource::TableType { datafusion::datasource::TableType::View }

    async fn scan(&self, state: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, _: &[datafusion::prelude::Expr], _: Option<usize>) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        use datafusion::arrow::array::{Array, BooleanArray, StringArray, TimestampMillisecondArray, UInt64Array};
        let e = |e: anyhow::Error| datafusion::error::DataFusionError::External(e.into());
        let installed = listed(&self.0).await.map_err(e)?;
        // (the built-in seven first, with no record; then the installed, by name)
        let rows: Vec<(String, Option<Installed>)> = BUILT_IN.iter().map(|(n, _)| (n.to_string(), None)).chain(installed.into_iter().map(|(n, r)| (n, Some(r)))).collect();
        let columns: Vec<Arc<dyn Array>> = vec![
            Arc::new(rows.iter().map(|(n, _)| Some(n.as_str())).collect::<StringArray>()),
            Arc::new(rows.iter().map(|(_, r)| Some(r.as_ref().map_or("built in", |r| r.version.as_str()))).collect::<StringArray>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().map(|r| r.sha256.as_str())).collect::<StringArray>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().map(|r| r.bytes)).collect::<UInt64Array>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().map(|r| r.from.as_str())).collect::<StringArray>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().map(|r| r.by.as_str())).collect::<StringArray>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().map(|r| r.at_ms as i64)).collect::<TimestampMillisecondArray>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().and_then(|r| r.signed_by.as_deref())).collect::<StringArray>()),
            Arc::new(BooleanArray::from(rows.iter().map(|(_, r)| r.is_none()).collect::<Vec<bool>>())),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().filter(|r| !r.network.is_empty()).map(|r| r.network.join(", "))).collect::<StringArray>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().filter(|r| !r.secrets.is_empty()).map(|r| r.secrets.join(", "))).collect::<StringArray>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().filter(|r| !r.files.is_empty()).map(|r| r.files.join(", "))).collect::<StringArray>()),
            Arc::new(rows.iter().map(|(_, r)| r.as_ref().filter(|r| !r.requires.is_empty()).map(|r| r.requires.iter().map(|q| q.to_string()).collect::<Vec<_>>().join("; "))).collect::<StringArray>()),
        ];
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(self.schema(), columns)?;
        datafusion::catalog::MemTable::try_new(self.schema(), vec![vec![batch]])?.scan(state, projection, &[], None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A kind's name is lower-case words, as the core's are; a statement's words one to four upper-case words.
    #[test]
    fn a_kinds_name_and_a_statements_words_are_spelled_as_the_cores() {
        assert!(kind_name_ok("widget") && kind_name_ok("big widget") && kind_name_ok("w_2"));
        assert!(!kind_name_ok("") && !kind_name_ok("Widget") && !kind_name_ok("big  widget") && !kind_name_ok("2w") && !kind_name_ok("w-x"));
        let w = |s: &[&str]| words_ok(&s.iter().map(|w| w.to_string()).collect::<Vec<_>>());
        assert!(w(&["CREATE", "WIDGET"]) && w(&["LOG"]) && w(&["A", "B", "C", "D"]));
        assert!(!w(&[]) && !w(&["create"]) && !w(&["A", "B", "C", "D", "E"]) && !w(&["CREATE", "*"]));
    }

    fn answered(sql: &str) -> Result<Said> {
        let ask = read_sql(sql).unwrap_or_else(|| panic!("{sql}: not an extension statement"));
        answer(&ask, false)
    }

    fn asked(sql: &str) -> Ask {
        read_sql(sql).unwrap_or_else(|| panic!("{sql}: not an extension statement"))
    }

    #[test]
    fn every_form_is_read() {
        let forms = [
            ("INSTALL httpfs", "INSTALL"),
            ("install httpfs;", "INSTALL"),
            ("INSTALL 'httpfs'", "INSTALL"),
            ("INSTALL \"httpfs\"", "INSTALL"),
            ("FORCE INSTALL httpfs", "INSTALL"),
            ("force install HTTPFS", "INSTALL"),
            ("INSTALL httpfs FROM community", "INSTALL"),
            ("INSTALL httpfs FROM 'community' VERSION 'v1.0'", "INSTALL"),
            ("-- a note\nINSTALL httpfs", "INSTALL"),
            ("LOAD httpfs", "LOAD"),
            ("load 'httpfs'", "LOAD"),
            ("LOAD \"httpfs\";", "LOAD"),
        ];
        for (sql, tag) in forms {
            let said = answered(sql).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            assert_eq!(said.tag, tag, "{sql}");
            assert!(said.notice.starts_with("httpfs is built into Pondra: nothing to "), "{sql}: {}", said.notice);
        }
    }

    #[test]
    fn a_built_in_name_is_told_nothing_had_to_be_done() {
        assert_eq!(answered("INSTALL httpfs").unwrap().notice, "httpfs is built into Pondra: nothing to install");
        assert_eq!(answered("LOAD httpfs").unwrap().notice, "httpfs is built into Pondra: nothing to load");
    }

    #[test]
    fn any_other_name_is_refused_by_name() {
        for sql in ["INSTALL spatial", "LOAD spatial", "FORCE INSTALL 'spatial'", "INSTALL spatial FROM community"] {
            let e = answered(sql).err().unwrap_or_else(|| panic!("{sql}: answered"));
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
            let words = format!("{e:#}");
            assert!(words.starts_with("spatial isn't built into Pondra") && words.contains("(ADR-075)") && words.contains("httpfs"), "{words}");
        }
    }

    #[test]
    fn a_duckdb_extension_file_is_refused() {
        for sql in ["LOAD '/x/y.duckdb_extension'", "LOAD 'y.duckdb_extension'", "INSTALL 'x/httpfs'"] {
            let e = answered(sql).err().unwrap_or_else(|| panic!("{sql}: answered"));
            assert_eq!(crate::codes::of(&e), "0A000", "{sql}");
        }
    }

    #[test]
    fn the_rest_is_not_an_extension_statement() {
        for sql in [
            "LOAD DATA LOCAL INPATH 'x.csv' INTO TABLE t",
            "SELECT 1",
            "INSTALL",
            "INSTALL httpfs; SELECT 1",
            "FORCE LOAD httpfs",
            "FORCE UNINSTALL words",
            "INSTALL httpfs EXTRA",
            "LOAD httpfs, parquet",
            "LOAD_DATA x",
            "SET x = 1",
            "UNINSTALL",
            "UNINSTALL words EXTRA",
        ] {
            assert!(read_sql(sql).is_none(), "{sql}");
            assert!(!is(sql), "{sql}");
        }
    }

    #[test]
    fn a_row_names_it_for_a_host_with_no_door_of_its_own() {
        assert_eq!(row("INSTALL httpfs").unwrap().unwrap(), "SELECT 'httpfs is built into Pondra: nothing to install' AS notice");
        assert_eq!(row("LOAD aws").unwrap().unwrap(), "SELECT 'aws is built into Pondra: nothing to load' AS notice");
        assert_eq!(crate::codes::of(&row("INSTALL spatial").unwrap().unwrap_err()), "0A000");
        assert!(row("SELECT 1").is_none());
        assert!(row("INSTALL words FROM '/data/words-0.1.wasm'").is_none(), "a write: the node that gets it reads the file");
        assert!(row("UNINSTALL words").is_none());
    }

    #[test]
    fn the_pondra_forms_are_read_in_their_words() {
        let a = asked("INSTALL words FROM '/data/words-0.1.wasm'");
        assert_eq!((a.verb, a.name.as_str(), a.from, a.version), (Verb::Install, "words", Some(Origin::Source("/data/words-0.1.wasm".into())), None));
        let a = asked("install WORDS from 'https://x.org/words.wasm' version '0.1';");
        assert_eq!((a.name.as_str(), a.from, a.version), ("words", Some(Origin::Source("https://x.org/words.wasm".into())), Some("0.1".into())));
        assert_eq!(asked("INSTALL words FROM community").from, Some(Origin::Repo));
        assert_eq!(asked("INSTALL words FROM spatial").from, Some(Origin::Word("spatial".into())));
        assert_eq!(asked("INSTALL words FROM 'core_nightly'").from, Some(Origin::Repo));
        let a = asked("UNINSTALL words");
        assert_eq!((a.verb, a.name.as_str(), a.if_exists), (Verb::Uninstall, "words", false));
        assert!(asked("UNINSTALL IF EXISTS Words").if_exists);
        // (CASCADE takes the dependents and their objects, RESTRICT (the default) doesn't; neither reads anywhere else)
        assert!(asked("UNINSTALL words CASCADE").cascade && asked("uninstall if exists words cascade;").cascade);
        assert!(!asked("UNINSTALL words RESTRICT").cascade && !asked("UNINSTALL words").cascade);
        assert!(read_sql("UNINSTALL a CASCADE b").is_none(), "a name after CASCADE is no statement");
        assert!(read_sql("UNINSTALL a CASCADE RESTRICT").is_none() && read_sql("INSTALL a CASCADE").is_none(), "one of the two, after the name, and UNINSTALL only");
        let a = asked("INSTALL maps FROM '/data/maps.wasm' VERSION '1.0' WITH (Network = 'api.maps.example, Tiles.Example:8443')");
        assert_eq!(granted(&a).unwrap().network, ["api.maps.example", "tiles.example:8443"], "its grants, lower-cased");
        assert_eq!(a.version.as_deref(), Some("1.0"));
        assert!(read_sql("INSTALL maps FROM '/data/maps.wasm' WITH (network = 'a.example'").is_none(), "a WITH not closed isn't the statement");
        assert!(read_sql("INSTALL maps FROM '/data/maps.wasm' WITH network = 'a.example'").is_none());
    }

    /// An INSTALL grants its file's requests the hosts `WITH (network = '…')` names (step 15-4): a name or an address, with a
    /// port when it isn't HTTPS's own. Any other grant, a host that isn't one, or a WITH with no file to grant is refused.
    #[cfg(feature = "lake")]
    #[test]
    fn an_install_grants_the_hosts_its_with_names() {
        assert!(host_ok("api.example.com") && host_ok("example.com:8443") && host_ok("10.0.0.5") && host_ok("[2001:db8::1]:443") && host_ok("localhost"));
        assert!(!host_ok("") && !host_ok("Example.com") && !host_ok("https://example.com") && !host_ok("example.com/x") && !host_ok("example.com:0"));
        assert!(!host_ok("a..b") && !host_ok("example.com:99999") && !host_ok("[not:v6]") && !host_ok("*.example.com"));
        assert!(!is("INSTALL maps FROM '/data/maps.wasm' WITH (network = 'a.example')"), "a write, with its grant");
        let grants = match write("INSTALL maps FROM '/data/maps.wasm' WITH (network = 'a.example, b.example')") {
            Some(Stmt::Ddl(d)) => match &d[..] {
                [Ddl::FetchExtension { network, .. }] => network.clone(),
                _ => vec![],
            },
            _ => vec![],
        };
        assert_eq!(grants, ["a.example", "b.example"], "INSTALL … FROM with its grant is a fetch carrying it");
        let refused = |sql: &str| answered(sql).err().map(|e| (crate::codes::of(&e).to_string(), format!("{e:#}"))).unwrap_or_default();
        let (code, said) = refused("INSTALL maps FROM '/data/maps.wasm' WITH (paths = 's3://maps/')");
        assert!(code == "42601" && said.contains("an INSTALL grants network ('host, …'), secrets ('name, …') and files ('s3://place/, …')"), "{said}");
        let (code, said) = refused("INSTALL maps FROM '/data/maps.wasm' WITH (network = 'https://a.example/')");
        assert!(code == "22023" && said.starts_with("WITH (network = 'https://a.example/'): a host is a name or an address"), "{said}");
        let (code, said) = refused("INSTALL maps FROM '/data/maps.wasm' WITH (network = 'a.example', network = 'b.example')");
        assert!(code == "42601" && said.contains("names network twice"), "{said}");
        let (code, said) = refused("INSTALL maps WITH (network = 'a.example')");
        assert!(code == "42601" && said.contains("grants come with the file they are for"), "{said}");
        assert!(write("INSTALL maps FROM '/data/maps.wasm' WITH (paths = 'k')").is_none(), "answered, not written");
        // (and the lake's secrets its calls read, by name, beside the hosts: step 15-4)
        let a = asked("INSTALL maps FROM '/data/maps.wasm' WITH (network = 'a.example', Secrets = 'Maps_Key, tiles-key')");
        assert_eq!(granted(&a).unwrap(), Grants { network: vec!["a.example".into()], secrets: vec!["maps_key".into(), "tiles-key".into()], ..Grants::default() });
        let (code, said) = refused("INSTALL maps FROM '/data/maps.wasm' WITH (secrets = 'maps key')");
        assert!(code == "22023" && said.starts_with("WITH (secrets = 'maps key'): a secret is named as CREATE SECRET named it"), "{said}");
        let (code, said) = refused("INSTALL maps FROM '/data/maps.wasm' WITH (secrets = 'a', secrets = 'b')");
        assert!(code == "42601" && said.contains("names secrets twice"), "{said}");
        assert!(matches!(write("INSTALL maps FROM '/data/maps.wasm' WITH (secrets = 'k')"), Some(Stmt::Ddl(d)) if matches!(&d[..], [Ddl::FetchExtension { secrets, .. }] if secrets == &["k"])));
        // (and the places its calls read files from, as written: a bucket's keys are read as they are spelled)
        let a = asked("INSTALL maps FROM '/data/maps.wasm' WITH (files = 's3://Maps/Tiles/, @drop/in/ ,https://data.example/x')");
        assert_eq!(granted(&a).unwrap().files, ["s3://Maps/Tiles/", "@drop/in/", "https://data.example/x"]);
        for bad in ["/etc/", "file:///etc/", "s3://maps/../other/", "@/x", "s3://", "kafka://t", "s3://a b/"] {
            let (code, said) = refused(&format!("INSTALL maps FROM '/data/maps.wasm' WITH (files = '{bad}')"));
            assert!(code == "22023" && said.contains("a place is a bucket's or a web server's URL"), "{bad}: {said}");
        }
    }

    #[test]
    fn what_the_node_writes_and_what_it_answers() {
        assert!(!is("INSTALL words FROM '/data/words-0.1.wasm'"), "a write, not an answer");
        assert!(!is("UNINSTALL words"));
        assert!(is("INSTALL httpfs") && is("INSTALL words") && is("LOAD words") && is("INSTALL words FROM community"));
        assert!(is("INSTALL httpfs FROM 'https://x.org/httpfs.wasm'"), "answered from the words, as a built-in's name is refused");
        let e = answered("INSTALL httpfs FROM 'https://x.org/httpfs.wasm'").err().unwrap();
        assert!(format!("{e:#}").contains("can't take a built-in's name"));
        let e = answered("INSTALL words FROM spatial").err().unwrap();
        assert!(format!("{e:#}").starts_with("FROM spatial: the DuckDB repositories"), "{e:#}");
        assert!(answered("INSTALL 'a/b' FROM 'x'").is_err_and(|e| crate::codes::of(&e) == "0A000"));
    }

    #[test]
    fn an_old_record_reads_unsigned_and_a_signers_fingerprint_round_trips() {
        let old = r#"{"version":"0.1.0","sha256":"ab","bytes":3,"from":"x","by":"admin","at_ms":1}"#;
        let r: Installed = serde_json::from_str(old).unwrap();
        assert_eq!(r.signed_by, None);
        let text = serde_json::to_string(&r).unwrap();
        assert!(!text.contains("signed_by"), "{text}");
        let signed = Installed { signed_by: Some("ed25519:0f".to_string()), ..r };
        let back: Installed = serde_json::from_str(&serde_json::to_string(&signed).unwrap()).unwrap();
        assert_eq!(back.signed_by.as_deref(), Some("ed25519:0f"));
    }

    #[test]
    fn a_file_is_named_by_its_last_part() {
        assert_eq!(file_of("https://x.org/a/words-0.2.wasm?sig=1"), "words-0.2.wasm");
        assert_eq!(file_of("/data/words-0.1.wasm"), "words-0.1.wasm");
        assert!(valid("words") && valid("my-ext_2") && !valid("a/b") && !valid("") && !valid("Words"));
    }

    /// `UNINSTALL … CASCADE` is written with its flag, which the leader reads (`ddl::Ddl::UninstallExtension`).
    #[cfg(feature = "lake")]
    #[test]
    fn an_uninstall_cascade_is_written_with_its_flag() {
        assert!(matches!(write("UNINSTALL words CASCADE"), Some(Stmt::Ddl(d)) if matches!(&d[..], [Ddl::UninstallExtension { cascade: true, .. }])));
        assert!(matches!(write("UNINSTALL words"), Some(Stmt::Ddl(d)) if matches!(&d[..], [Ddl::UninstallExtension { cascade: false, .. }])));
    }

    /// A setting's value is kept as its part reads it, of its type or refused (`SettingAdded::taken`).
    #[test]
    fn a_settings_value_is_taken_in_its_type() {
        let of = |kind: &str| SettingAdded { name: "s".into(), kind: kind.into(), default: None, about: String::new() };
        let took = |kind: &str, v: &str| of(kind).taken("x", v).ok();
        assert_eq!([took("int", "-12"), took("int", "1.5"), took("int", "")], [Some("-12".into()), None, None]);
        assert_eq!([took("float", "1.5"), took("float", "1e3"), took("float", "NaN"), took("float", "inf")], [Some("1.5".into()), Some("1e3".into()), None, None]);
        assert_eq!([took("bool", "ON"), took("bool", "no"), took("bool", "1"), took("bool", "maybe")], [Some("true".into()), Some("false".into()), Some("true".into()), None]);
        assert_eq!(took("text", " as written "), Some(" as written ".into()), "text is kept as written");
    }

}
