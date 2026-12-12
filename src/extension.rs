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
/// …)`, keys lower-cased), and `IF EXISTS` for an UNINSTALL.
#[derive(Debug)]
struct Ask {
    verb: Verb,
    name: String,
    from: Option<Origin>,
    version: Option<String>,
    with: Vec<(String, String)>,
    if_exists: bool,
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
    read(&crate::text::tokens(sql)?.toks)
}

/// The statement the tokens are, or None when they are not one of these: `[FORCE] INSTALL name [FROM repo | 'file or URL']
/// [VERSION 'v'] [WITH (key = 'value', …)]`, `LOAD name`, `UNINSTALL [IF EXISTS] name`. The name is a word, bare or quoted,
/// or a string.
fn read(tokens: &[Token]) -> Option<Ask> {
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
    (i == words.len()).then_some(Ask { verb, name, from, version, with, if_exists })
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
fn valid(name: &str) -> bool { !name.is_empty() && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-') }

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
        (Verb::Uninstall, _) => Ddl::UninstallExtension { name: ask.name, if_exists: ask.if_exists },
        (_, Some(Origin::Source(from))) => Ddl::FetchExtension { name: ask.name, from, version: ask.version, network, secrets, files },
        _ => return None,
    };
    Some(Stmt::Ddl(vec![d]))
}

/// A record's catalog key.
#[cfg(feature = "lake")]
fn key(name: &str) -> String { format!("xt/{name}") }

/// `INSTALL name FROM 'file or URL'` on the node the statement reached. The file is read here (a path on this machine, or a URL
/// through the store of the secret that covers it), checked, and kept under its hash, so any node can read it; then the record
/// goes to the leader: under this node's lock when it leads, else sent to it, as `backup::statement` sends its attach.
#[cfg(feature = "lake")]
pub async fn fetch(lake: &Lake, lock: Option<&crate::lake_lock::LakeLock>, d: Ddl, by: &str, scope: &crate::rights::Scope) -> Result<serde_json::Value> {
    let Ddl::FetchExtension { name, from, version, network, secrets, files } = d else { anyhow::bail!("only INSTALL … FROM is read on the node") };
    if !cfg!(feature = "wasm-host") {
        return Err(coded("0A000", format!("{name}: {}", no_host())));
    }
    unsigned_allowed(&name)?;
    let max = crate::env::value::<u64>("PONDRA_EXTENSION_FILE_MB") * (1 << 20);
    let bytes = bytes_of(lake, &from, max, scope).await?;
    let record = keep(lake, &name, &from, version, Grants { network, secrets, files }, bytes, by).await?;
    let install = Ddl::InstallExtension { name, record };
    match lock {
        Some(lock) => {
            let _guard = lock.lock().await;
            crate::ddl::apply(lake, install, &crate::auth::Principal::node()).await // (its record, kept by the node: nothing planned)
        }
        None => Box::pin(crate::write::send(&lake.url, Request::Ddl(install), &lake.node)).await,
    }
}

/// The file's bytes: a path on this machine (`std::fs`), or a URL read through the store its secret makes, as `read_parquet`
/// reads one. The check every read makes comes first (`ext::check_url`: a path on the server's disk is the node's owner's, and a
/// URL needs a secret that covers it). A file over `max` is refused before it is read whole.
/// Unsigned is every extension in 0.80: a node installs or runs one only when its admin starts it with
/// `PONDRA_ALLOW_UNSIGNED_EXTENSIONS=true`. Asked of each node as it loads a part (`part`), not only at INSTALL: a record
/// another node installed, a backup restored or a branch copied is run only where its admin allowed it (audit 11-01 H1).
#[cfg(feature = "lake")]
fn unsigned_allowed(name: &str) -> Result<()> {
    if !crate::env::flag("PONDRA_ALLOW_UNSIGNED_EXTENSIONS") {
        return Err(coded("0A000", format!("{name} is unsigned: this node loads unsigned extensions only when it runs with PONDRA_ALLOW_UNSIGNED_EXTENSIONS=true (an admin's choice, as DuckDB's allow_unsigned_extensions is)")));
    }
    Ok(())
}

/// Whether a record's `sha256` may name a file: 64 lower-case hex digits, as `keep` writes it. Checked before it names a key
/// in the lake or a file in the compiled-code cache (`wasm::compiled`): a record is read from a bucket, and a path there would
/// name a file elsewhere on the node's disk.
pub(crate) fn sha_ok(sha256: &str) -> bool {
    sha256.len() == 64 && sha256.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The record names the bytes in the lake: its `sha256` is a hash, and the file under it hashes to it. Asked by the leader
/// as it keeps a record (`install`: a raw `/cluster/ddl` request may carry one its caller built) and by each node as it
/// loads one (`part`: a bucket writer may have swapped the file). Not so: XX001, INSTALL it again.
#[cfg(feature = "lake")]
async fn the_file(lake: &Lake, name: &str, r: &Installed) -> Result<bytes::Bytes> {
    let again = |why: String| coded("XX001", format!("the extension {name} {why}: INSTALL it again"));
    if !sha_ok(&r.sha256) {
        return Err(again(format!("names no file (its record's sha256 {:?} isn't 64 hex digits)", r.sha256)));
    }
    let bytes = lake.object(&file_key(name, &r.version, &r.sha256)).await.with_context(|| format!("reading the file of the extension {name}"))?;
    if crate::text::hex(&crate::crypto::sha256(&bytes)) != r.sha256 {
        return Err(again("has a file that isn't the one installed (its SHA-256 isn't the record's)".to_string()));
    }
    Ok(bytes)
}

/// An extension's functions as its record keeps them, from its loaded part.
#[cfg(feature = "wasm-host")]
fn described(part: &crate::wasm::Loaded) -> Vec<Described> {
    part.functions.iter().map(|f| Described {
        name: f.name.clone(),
        arguments: f.arguments.iter().map(ToString::to_string).collect(),
        returns: f.returns.to_string(),
        volatile: f.volatile,
        columns: f.columns.iter().map(|(n, t)| (n.clone(), t.to_string())).collect(),
        state: f.state.iter().map(ToString::to_string).collect(),
    }).collect()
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

/// Checks the file's bytes, loads them (`wasm::load`: compiled, and asked what it has), and keeps them at
/// `ext/<name>/<version>/<sha256>.wasm` (content-addressed: a file already there is kept already); then makes the record of
/// them, its version and functions as the file says, and what `grants` gives it: the hosts its requests reach, the secrets
/// its calls read and the places they read files from. A file that isn't WebAssembly is refused by its name, one that isn't
/// a component Pondra can load saying why, a `VERSION` the file doesn't say by both versions, a function whose name another
/// function has by that name (`clash`), and a part that asks to reach a host, read a secret or read files from a place
/// `grants` doesn't cover by the `WITH` that would (42501: the admin who installs it says what it reaches and reads, all in
/// one `WITH`, since what it reads it can send to what it reaches). `by`: who installs it, a name (none: the node's own,
/// "admin").
#[cfg(feature = "wasm-host")]
pub async fn keep(lake: &Lake, name: &str, from: &str, version: Option<String>, grants: Grants, bytes: Vec<u8>, by: &str) -> Result<Installed> {
    let file = file_of(from);
    if !bytes.starts_with(b"\0asm") {
        return Err(coded("22023", format!("{file} is not a WebAssembly file")));
    }
    let sha256 = crate::text::hex(&crate::crypto::sha256(&bytes));
    let part = part_of(bytes.clone(), &sha256, &format!("{name} ({file})")).await?;
    if let Some(asked) = version.filter(|v| *v != part.version) {
        return Err(coded("22023", format!("{file} is {} {}, not {asked}", part.name, part.version)));
    }
    let version = part.version.clone();
    let Grants { network, secrets, files } = grants;
    let hosts: Vec<&String> = part.asks.iter().filter(|h| !network.contains(h)).collect();
    let reads: Vec<&String> = part.secrets.iter().filter(|n| !secrets.contains(n)).collect();
    let places: Vec<&String> = part.files.iter().filter(|p| !files.iter().any(|g| crate::wasm::under(p, g))).collect();
    if !hosts.is_empty() || !reads.is_empty() || !places.is_empty() {
        let list = |them: &[&String]| them.iter().map(|h| h.as_str()).collect::<Vec<_>>().join(", ");
        let with = |granted: &[String], asked: &[&String], key: &str| {
            let all: Vec<&String> = granted.iter().chain(asked.iter().copied()).collect();
            (!all.is_empty()).then(|| format!("{key} = '{}'", list(&all)))
        };
        let mut what = vec![];
        if !hosts.is_empty() {
            what.push(format!("reaches {}", list(&hosts)));
        }
        if !reads.is_empty() {
            what.push(format!("reads the secret{} {}", if reads.len() > 1 { "s" } else { "" }, list(&reads)));
        }
        if !places.is_empty() {
            what.push(format!("reads files under {}", list(&places)));
        }
        let with: Vec<String> = [with(&network, &hosts, "network"), with(&secrets, &reads, "secrets"), with(&files, &places, "files")].into_iter().flatten().collect();
        return Err(coded("42501", format!("{name} ({file}) {}: grant it as you install it, INSTALL {name} FROM '{from}' WITH ({})", what.join(" and "), with.join(", "))));
    }
    let functions = described(&part);
    clash(lake, name, &functions, &part.kinds, &part.statements, &part.formats).await?;
    let size = bytes.len() as u64;
    let at = file_key(name, &version, &sha256);
    match lake.put(&at, bytes).await {
        Ok(()) => {}
        // (these bytes are kept already, unless another file was put under their hash: refused, as `part` would refuse it)
        Err(e) if matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::AlreadyExists { .. })) => {
            if crate::text::hex(&crate::crypto::sha256(&lake.object(&at).await?)) != sha256 {
                return Err(coded("XX001", format!("{at} holds another file than its name says: remove it, then INSTALL {name} again")));
            }
        }
        Err(e) => return Err(e),
    }
    Ok(Installed {
        version,
        sha256,
        bytes: size,
        from: kept_from(from),
        by: if by.is_empty() { "admin".to_string() } else { by.to_string() },
        at_ms: crate::log::now_ms(),
        signed_by: None,
        functions,
        kinds: part.kinds.clone(),
        statements: part.statements.clone(),
        file_formats: part.formats.clone(),
        network,
        secrets,
        files,
        settings: part.settings.clone(),
    })
}

/// Why this build runs no extension's part, and where one runs: a page has no host for one yet (X3 in the plan: after
/// 1.0), and a node built without the `wasm-host` feature (a lean build, Cargo.toml) leaves the host out.
#[cfg(feature = "lake")]
fn no_host() -> String {
    if cfg!(target_arch = "wasm32") {
        "extensions in the page come after 1.0 (X3 in the plan): a node runs them".into()
    } else {
        format!("this lean build leaves out the extension host (built without the wasm-host feature): {}", crate::codes::IN_THE_STANDARD_BUILD)
    }
}

/// A build with no host for an extension's part (`no_host`); `fetch` refuses before this.
#[cfg(all(feature = "lake", not(feature = "wasm-host")))]
pub async fn keep(_: &Lake, name: &str, _: &str, _: Option<String>, _: Grants, _: Vec<u8>, _: &str) -> Result<Installed> {
    Err(coded("0A000", format!("{name}: {}", no_host())))
}

/// Refuses functions whose names are taken: by the engine's own functions (`upper`), the lake's routines, or another
/// installed extension's (an extension installed again over itself takes its own names back). A function's name is a
/// plain lower-case word, so a query names it as it names any function. A kind's name is refused when the build or another
/// installed extension has that kind, and a statement's words when they begin as a statement of the core's, a built-in
/// extension's or another installed one's does, or another's begin as they do: the core's statements are read first, and a
/// later release's words win (`statements::taken_by`).
#[cfg(feature = "wasm-host")]
async fn clash(lake: &Lake, name: &str, functions: &[Described], kinds: &[KindAdded], statements: &[StatementAdded], formats: &[FormatAdded]) -> Result<()> {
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

/// The parts loaded in this process, by their file's SHA-256: a part holds no lake's state and its file never changes under
/// its hash, so one serves every lake and node in the process. (Kept until the process ends: an extension installed again is
/// a new file, a new entry.)
#[cfg(feature = "wasm-host")]
static PARTS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Arc<crate::wasm::Loaded>>>> = std::sync::LazyLock::new(Default::default);

/// A part from its bytes, compiled off the async threads (a megabyte takes Cranelift a second the first time; the disk cache
/// makes it milliseconds after) and kept in `PARTS`. One that needs a capability this Pondra doesn't offer is refused naming
/// `who` and the import (`words (words-0.2.wasm) needs pondra:http/http@2.0.0, …`, 0A000).
#[cfg(feature = "wasm-host")]
async fn part_of(bytes: Vec<u8>, sha256: &str, who: &str) -> Result<Arc<crate::wasm::Loaded>> {
    if let Some(p) = PARTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(sha256) {
        return Ok(p.clone());
    }
    let sha = sha256.to_string();
    let loaded = tokio::task::spawn_blocking(move || crate::wasm::load(&bytes, &sha)).await?;
    let part = Arc::new(loaded.map_err(|e| match crate::codes::of(&e) {
        "0A000" => coded("0A000", format!("{who} {e}")),
        _ => e,
    })?);
    PARTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(sha256.to_string(), part.clone());
    Ok(part)
}

/// An installed extension's part, on a node its admin allows unsigned extensions on (`unsigned_allowed`): from `PARTS`, else
/// its file read from the lake its record is in, hashing to the record's `sha256` (`the_file`). Its functions are those its
/// record names, or it is refused (XX001): a record is what a session registers by, and a node runs only what was installed.
#[cfg(feature = "wasm-host")]
async fn part(lake: &Lake, name: &str, r: &Installed) -> Result<Arc<crate::wasm::Loaded>> {
    unsigned_allowed(name)?;
    let cached = PARTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&r.sha256).cloned();
    let part = match cached {
        Some(p) => p,
        None => part_of(the_file(lake, name, r).await?.to_vec(), &r.sha256, name).await?,
    };
    if described(&part) != r.functions || part.kinds != r.kinds || part.statements != r.statements || part.formats != r.file_formats || part.settings != r.settings {
        return Err(coded("XX001", format!("the extension {name}'s file doesn't have the functions, kinds, statements, file formats and settings its record names: INSTALL it again")));
    }
    if r.network.is_empty() && r.secrets.is_empty() && r.files.is_empty() {
        return Ok(part);
    }
    // (its calls' requests reach what this lake's record grants, and read the secrets it lends (`pondra:secret`, step 15-4),
    // each by its name as the lake keeps it now: its fields and `type`, or why its calls can't read it. The lake's own secret
    // alone, never a session's temporary one of that name, nor a key lent to a branch to read its base with, ADR-058)
    let mut lent = Vec::with_capacity(r.secrets.len());
    for name in &r.secrets {
        let fields = match lake.cat.get::<crate::ext::Secret>(&crate::ext::secret_key(name)).await? {
            Some(s) if !s.lent => crate::ext::reveal_secret(name, &s).map_err(|e| format!("{e:#}")).map(|mut v| {
                v.entry("type".into()).or_insert(s.kind.clone());
                v.into_iter().collect()
            }),
            _ => Err(format!("the lake has no secret {name} now: an admin makes it, CREATE SECRET {name} (TYPE …)")),
        };
        lent.push((name.clone(), fields));
    }
    // (and read files under the places it names)
    Ok(Arc::new(part.granted(&r.network, &r.files, lent)))
}

/// The functions of the lake's installed extensions a statement `calls` (the query and the views it reads: `mentioned.rs`), in
/// its session (`query::session_for`): each a scalar function by its own name, run by its extension's part. An extension no
/// query names is never loaded, so one whose file can't be read fails only the queries that call it. On every node a spread
/// query reaches, its session registers the same, from the same records.
#[cfg(feature = "wasm-host")]
pub async fn functions(lake: &Lake, ctx: &datafusion::prelude::SessionContext, calls: &(dyn Fn(&str) -> bool + Sync)) -> Result<()> {
    let installed = listed(lake).await?;
    if installed.is_empty() {
        return Ok(());
    }
    for (name, r) in &named(installed, calls) {
        let part = part(lake, name, r).await?;
        // (its calls read the settings the session has now, as it plans the query: every call of the query reads the same)
        let set = crate::set::of_extension(name);
        let part = match set.is_empty() {
            true => part,
            false => Arc::new(part.set(&set)),
        };
        // (its file reads are its caller's: the query runs on this node alone, `routines::pinned`, in a session whose scope is
        // its caller's, `Scope::onto`; a node running another's share of a query reads as itself, and never calls these)
        let part = call::Caller::of(lake, part, r, crate::rights::Scope::of_session(ctx.state_ref().read().config()));
        for f in &part.functions {
            if f.is_table() {
                ctx.register_udtf(&f.name, Arc::new(TableCall { part: part.clone(), function: f.clone() }));
            } else if f.is_aggregate() {
                ctx.register_udaf(datafusion::logical_expr::AggregateUDF::new_from_impl(call::fold::Folded::new(part.clone(), f)));
            } else {
                ctx.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(call::Call::new(part.clone(), f)));
            }
        }
    }
    Ok(())
}

/// A build with no host for an extension's part (`no_host`): a query naming a function of one of the lake's installed
/// extensions is refused by its name, as INSTALL is, not as an unknown function (audit 11-01 L2).
#[cfg(all(feature = "lake", not(feature = "wasm-host")))]
pub async fn functions(lake: &Lake, _: &datafusion::prelude::SessionContext, calls: &(dyn Fn(&str) -> bool + Sync)) -> Result<()> {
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

/// One of an extension's table functions in a session: `f(…)` in FROM, its arguments values worked out once, as a
/// Python table function's are (`pyfn::TableFn`).
#[cfg(feature = "wasm-host")]
#[derive(Debug)]
struct TableCall {
    part: Arc<crate::wasm::Loaded>,
    function: crate::wasm::Function,
}

#[cfg(feature = "wasm-host")]
impl datafusion::catalog::TableFunctionImpl for TableCall {
    fn call(&self, args: &[datafusion::prelude::Expr]) -> datafusion::error::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        use datafusion::optimizer::simplify_expressions::ExprSimplifier;
        let simplifier = ExprSimplifier::new(datafusion::logical_expr::simplify::SimplifyContext::builder().with_current_time().build());
        let mut values = vec![];
        for a in args {
            match simplifier.simplify(crate::optimize::whole_literals(a.clone())?)? {
                datafusion::prelude::Expr::Literal(v, _) => values.push(v.to_array()?),
                e => return datafusion::common::plan_err!("{}: its arguments are values (worked out once), not {e}", self.function.name),
            }
        }
        Ok(Arc::new(Called { part: self.part.clone(), function: self.function.clone(), values }))
    }
}

/// A table function called with its arguments: its rows, streamed from the part as the query reads them.
#[cfg(feature = "wasm-host")]
#[derive(Debug)]
struct Called {
    part: Arc<crate::wasm::Loaded>,
    function: crate::wasm::Function,
    values: Vec<datafusion::arrow::array::ArrayRef>,
}

#[cfg(feature = "wasm-host")]
#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for Called {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef { self.function.schema() }
    fn table_type(&self) -> datafusion::datasource::TableType { datafusion::datasource::TableType::Temporary }

    async fn scan(&self, _: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, _: &[datafusion::prelude::Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let rows: Arc<dyn datafusion::physical_plan::streaming::PartitionStream> = Arc::new(Streamed { part: self.part.clone(), function: self.function.name.clone(), values: self.values.clone(), schema: self.function.schema() });
        Ok(Arc::new(datafusion::physical_plan::streaming::StreamingTableExec::try_new(self.function.schema(), vec![rows], projection, [], false, limit)?))
    }
}

/// The call's rows as one stream, a batch each time the query asks for one: opened, and each batch made, on a blocking
/// thread for as long as that takes within the call's limits (`calling`), and no thread held between them. A query that
/// stops reading drops the stream, and with it the call. (Made two batches ahead on a thread of its own, a call held that
/// thread while a slow client wasn't reading: audit 11-01 M1.)
#[cfg(feature = "wasm-host")]
#[derive(Debug)]
struct Streamed {
    part: Arc<crate::wasm::Loaded>,
    function: String,
    values: Vec<datafusion::arrow::array::ArrayRef>,
    schema: datafusion::arrow::datatypes::SchemaRef,
}

#[cfg(feature = "wasm-host")]
impl datafusion::physical_plan::streaming::PartitionStream for Streamed {
    fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef { &self.schema }

    fn execute(&self, _: Arc<datafusion::execution::TaskContext>) -> datafusion::execution::SendableRecordBatchStream {
        use datafusion::error::DataFusionError;
        enum At {
            Start(Arc<crate::wasm::Loaded>, String, Vec<datafusion::arrow::array::ArrayRef>),
            Open(Box<crate::wasm::Rows>),
        }
        let gone = |e: tokio::task::JoinError| DataFusionError::External(Box::new(e));
        let start = At::Start(self.part.clone(), self.function.clone(), self.values.clone());
        let batches = futures::stream::try_unfold(start, move |at| async move {
            let (rows, batch) = tokio::task::spawn_blocking(move || {
                let mut rows = match at {
                    At::Start(part, function, values) => Box::new(calling(|| part.rows(&function, &values, crate::wasm::Limits::now()))?),
                    At::Open(rows) => rows,
                };
                let batch = calling(|| rows.next())?;
                anyhow::Ok((rows, batch))
            })
            .await
            .map_err(gone)?
            .map_err(crate::codes::for_datafusion)?;
            Ok::<_, DataFusionError>(batch.map(|b| (b, At::Open(rows))))
        });
        Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

/// Runs one extension call (a scalar function's batch, a table function's opening or next batch), waiting while
/// [`CALLS`] others run: each holds a thread for as long as its batch takes, up to `PONDRA_EXTENSION_SECS`, and past
/// that many the queries that call more wait their turn rather than take every thread of the node (audit 11-01 M1).
#[cfg(feature = "wasm-host")]
pub(crate) fn calling<T>(f: impl FnOnce() -> T) -> T {
    use std::sync::{Condvar, LazyLock, Mutex};
    static TURNS: LazyLock<(Mutex<usize>, Condvar)> = LazyLock::new(|| (Mutex::new(0), Condvar::new()));
    struct Turn;
    impl Drop for Turn {
        fn drop(&mut self) {
            *TURNS.0.lock().unwrap_or_else(|e| e.into_inner()) -= 1;
            TURNS.1.notify_one();
        }
    }
    let mut busy = TURNS.0.lock().unwrap_or_else(|e| e.into_inner());
    while *busy >= *CALLS {
        busy = TURNS.1.wait(busy).unwrap_or_else(|e| e.into_inner());
    }
    *busy += 1;
    drop(busy);
    let _turn = Turn;
    f()
}

/// How many extension calls a node runs at once: one a core.
#[cfg(feature = "wasm-host")]
static CALLS: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| crate::env::cores().max(1));

/// An extension's scalar functions (`Call`) and aggregates (`fold::Folded`) in a session, each batch to its part.
#[cfg(feature = "wasm-host")]
mod call {
    use super::*;

    /// The caller of a query or statement that calls an extension, as its part's file reads take it (`pondra:files`, step 15-4):
    /// the lake, and the caller's scope, so a part reads only a file its caller may (`ext::check_url`), through the store a
    /// secret covering it makes for that caller, as the caller's own `read_parquet` would. A file on the node's own disk is no
    /// extension's to read, whoever calls it. Its reads run on the extensions' runtime, with none of the request's task-locals:
    /// the program that started the node reads as its scope says, as anyone else does.
    pub(super) struct Caller {
        pub(super) lake: std::sync::Weak<Lake>,
        pub(super) scope: crate::rights::Scope,
    }

    impl Caller {
        /// A part `r` grants files to, its reads made as `scope` may: the part as it was for one that grants none.
        pub(super) fn of(lake: &Lake, part: Arc<crate::wasm::Loaded>, r: &Installed, scope: crate::rights::Scope) -> Arc<crate::wasm::Loaded> {
            match r.files.is_empty() {
                true => part,
                false => Arc::new(part.called_by(Arc::new(Caller { lake: Arc::downgrade(&lake.arc()), scope }))),
            }
        }

        /// The store `url` is read through for this caller, and its path there, once the caller may read it.
        fn opened(&self, url: String) -> impl std::future::Future<Output = Result<(Arc<dyn object_store_df::ObjectStore>, object_store_df::path::Path)>> + Send + 'static {
            let (lake, scope) = (self.lake.clone(), self.scope.clone());
            async move {
                let lake = lake.upgrade().context("the lake was closed")?;
                if crate::connections::named_in(&url).is_none() && crate::ext::on_disk(&url) {
                    return Err(coded("42501", format!("{url} is a path on the node's own disk, which an extension doesn't read")));
                }
                crate::ext::check_url(&lake, &url, &scope).await?;
                crate::ext::store_following(&lake, &url, &scope, false).await // (a web address's redirects unfollowed: its grant names this place, not where it sends the read, audit 12-08 M3)
            }
        }
    }

    /// What answers the queries of a statement an extension carries out (`pondra:request`, step 15-4): read-only SQL as the
    /// statement's caller, one deeper, on the node's runtime; its rows whole as Arrow IPC, within the call's memory and time.
    pub(super) struct Asker {
        pub(super) app: crate::app::App,
        pub(super) who: crate::routines::Who,
        pub(super) runtime: tokio::runtime::Handle,
        /// The caller's session, if its statement ran in one (`statement::Session::current`): its queries run in it, as the caller's own would.
        pub(super) session: Option<crate::statement::Session>,
    }

    impl crate::wasm::Asks for Asker {
        fn query(&self, sql: String, until: crate::clock::Instant, room: usize) -> Result<Vec<u8>> {
            if crate::statement::is_write(&sql) || crate::statement::changes_session(&sql) { // (nor the caller's session: it runs in it)
                return Err(crate::statement::refused(&sql).unwrap_or_else(|| coded("25006", "a statement's query reads: what it changes goes in its {\"sql\": …} answer, run as its caller")));
            }
            let (app, who) = (self.app.clone(), crate::routines::Who { role: crate::auth::Role::Read, ..self.who.clone() });
            let session = self.session.clone();
            let asked = self.runtime.spawn(async move {
                // (in the caller's session: its time zone, search_path and temporary tables, as its own query would be: audit 12-08 L1)
                crate::statement::in_session(session, async move {
                    use futures::TryStreamExt;
                    let mut rows = Box::pin(crate::routines::deeper(&app, &sql, &who, None)).await?.batches();
                    let (mut batches, mut bytes) = (Vec::new(), 0);
                    while let Some(b) = rows.try_next().await? {
                        bytes += b.get_array_memory_size();
                        if bytes > room {
                            return Err(coded("53200", format!("a statement's query answered more rows than its call has memory for ({} MB left)", room >> 20)));
                        }
                        batches.push(b);
                    }
                    crate::answer::ipc(&batches)
                }).await
            });
            let stop = asked.abort_handle();
            let left = until.saturating_duration_since(crate::clock::now());
            match self.runtime.block_on(tokio::time::timeout(left, asked)) {
                Ok(answered) => answered.map_err(|e| anyhow::anyhow!("the query stopped: {e}"))?,
                Err(_) => {
                    stop.abort();
                    Err(coded("57014", "a statement's query ran past its call's time"))
                }
            }
        }
    }

    impl crate::wasm::Reads for Caller {
        fn size(&self, url: String) -> futures::future::BoxFuture<'static, Result<u64>> {
            use object_store_df::ObjectStoreExt as _;
            let opened = self.opened(url);
            Box::pin(async move {
                let (store, at) = opened.await?;
                Ok(store.head(&at).await?.size)
            })
        }

        fn read(&self, url: String, range: std::ops::Range<u64>) -> futures::future::BoxFuture<'static, Result<bytes::Bytes>> {
            use object_store_df::ObjectStoreExt as _;
            let opened = self.opened(url);
            Box::pin(async move {
                let (store, at) = opened.await?;
                let size = store.head(&at).await?.size;
                let range = range.start.min(size)..range.end.min(size);
                if range.is_empty() {
                    return Ok(bytes::Bytes::new());
                }
                Ok(store.get_range(&at, range).await?)
            })
        }
    }

    /// `ctx`, ready to read files of `format`, which an installed extension adds (step 15-6, `ext_names::formats_into`): its
    /// part loaded, and the format in the session's `ext_names::Formats`, which `ext_names::file_format` reads. Only the
    /// extension a read names is loaded.
    pub(super) async fn formats_into(lake: &Lake, ctx: &datafusion::prelude::SessionContext, format: &str) -> Result<()> {
        let had = ctx.state().config().get_extension::<crate::ext_names::Formats>();
        let Some((name, r, added)) = listed(lake).await?.into_iter().find_map(|(n, r)| r.file_formats.iter().find(|f| f.name == format).cloned().map(|f| (n, r, f))) else { return Ok(()) };
        let part = part(lake, &name, &r).await?;
        let mut all = had.map(|f| (*f).clone()).unwrap_or_default();
        let (suffix, options) = (added.suffixes.first().cloned().unwrap_or_else(|| format.to_string()), added.options.clone());
        let make: crate::ext_names::MakeFormat = Arc::new(move |given| crate::wasm::format::format(part.clone(), &added, given));
        all.0.insert(format.to_string(), crate::ext_names::Added { suffix, options, make });
        ctx.state_ref().write().config_mut().set_extension(Arc::new(all));
        Ok(())
    }

    /// An extension's aggregates in a session (`Folded`, step 15-5c): the host keeps each group's state, a row of the
    /// aggregate's `state` columns (NULL for a group not yet seen), and each batch's rows go to the part with the states of the
    /// groups they touch, a fresh instance a call (`wasm::Loaded::fold`). The part keeps nothing between calls, so a partial
    /// aggregate's state is those columns, and its final aggregate on another node merges them (`merge`).
    pub(super) mod fold {
        use super::*;
        use crate::wasm::Fold;
        use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, UInt32Array};
        use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
        use datafusion::logical_expr::utils::format_state_name;
        use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility};

        /// One of an extension's aggregates in a session.
        #[derive(Debug)]
        pub(in crate::extension) struct Folded {
            function: crate::wasm::Function,
            signature: Signature,
            part: Arc<crate::wasm::Loaded>,
        }

        impl Folded {
            pub(in crate::extension) fn new(part: Arc<crate::wasm::Loaded>, f: &crate::wasm::Function) -> Self {
                let signature = if f.arguments.is_empty() { Signature::nullary(Volatility::Immutable) } else { Signature::exact(f.arguments.clone(), Volatility::Immutable) };
                Folded { function: f.clone(), signature, part }
            }
        }

        // (one aggregate of one file: the same name and hash is the same aggregate)
        impl PartialEq for Folded {
            fn eq(&self, other: &Self) -> bool { self.function.name == other.function.name && Arc::ptr_eq(&self.part, &other.part) }
        }
        impl Eq for Folded {}
        impl std::hash::Hash for Folded {
            fn hash<H: std::hash::Hasher>(&self, h: &mut H) { (&self.function.name, Arc::as_ptr(&self.part)).hash(h) }
        }

        impl AggregateUDFImpl for Folded {
            fn name(&self) -> &str { &self.function.name }
            fn signature(&self) -> &Signature { &self.signature }
            fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> { Ok(self.function.returns.clone()) }
            fn state_fields(&self, args: StateFieldsArgs) -> datafusion::error::Result<Vec<FieldRef>> {
                Ok(self.function.state.iter().enumerate().map(|(i, t)| Arc::new(Field::new(format_state_name(args.name, &format!("s{i}")), t.clone(), true))).collect())
            }
            fn accumulator(&self, _: AccumulatorArgs) -> datafusion::error::Result<Box<dyn Accumulator>> { Ok(Box::new(One(States::new(self)))) }
            fn groups_accumulator_supported(&self, _: AccumulatorArgs) -> bool { true }
            fn create_groups_accumulator(&self, _: AccumulatorArgs) -> datafusion::error::Result<Box<dyn GroupsAccumulator>> { Ok(Box::new(States::new(self))) }
            fn create_sliding_accumulator(&self, _: AccumulatorArgs) -> datafusion::error::Result<Box<dyn Accumulator>> {
                Ok(Box::new(Frame { one: One(States::new(self)), held: Default::default(), gone: 0, stale: false }))
            }
        }

        /// The most groups one call of an aggregate's finish is given: a call's memory and time are an instance's (256 MB, 30 s),
        /// so many groups are finished a slice at a time (audit 12-06 M8).
        const FINISH_GROUPS: usize = 65_536;

        /// The groups' states. A group's latest is a row of one of `chunks`, at `at[g]` (chunk, row): a call's answers become a
        /// new chunk and the groups it touched point into it, so a batch costs what it touches, not what the groups hold. Chunk
        /// 0 is a row of NULLs, a new group's state. When the chunks hold more than twice the groups they are made one again.
        #[derive(Debug)]
        struct States {
            part: Arc<crate::wasm::Loaded>,
            function: crate::wasm::Function,
            chunks: Vec<Vec<ArrayRef>>,
            at: Vec<(usize, usize)>,
            rows: usize,
            /// A group's place among the batch's touched groups while a batch is read, `u32::MAX` otherwise.
            place: Vec<u32>,
            /// The part's instance, kept between this accumulator's batches (`wasm::Folding`).
            kept: std::sync::Mutex<Option<crate::wasm::Folding>>,
        }

        impl States {
            fn new(f: &Folded) -> Self {
                let none = f.function.state.iter().map(|t| datafusion::arrow::array::new_null_array(t, 1)).collect();
                States { part: f.part.clone(), function: f.function.clone(), chunks: vec![none], at: vec![], rows: 1, place: vec![], kept: Default::default() }
            }

            /// No groups yet, for the same aggregate.
            fn fresh(&self) -> Self {
                States { part: self.part.clone(), function: self.function.clone(), chunks: vec![self.chunks[0].clone()], at: vec![], rows: 1, place: vec![], kept: Default::default() }
            }

            /// A call of the part, on the node's runtime as a scalar's call is (`call::Call`'s `invoke_with_args`), on the
            /// instance this accumulator keeps.
            fn call(&self, step: Fold, states: &[ArrayRef], rows: &[ArrayRef], groups: &UInt32Array) -> datafusion::error::Result<Vec<ArrayRef>> {
                let call = || calling(|| {
                    let mut kept = self.kept.lock().unwrap_or_else(|e| e.into_inner());
                    self.part.fold(&mut kept, step, &self.function.name, states, rows, groups, crate::wasm::Limits::now())
                });
                let answer = match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
                    Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(call),
                    _ => call(),
                };
                answer.map_err(crate::codes::for_datafusion)
            }

            /// The states at `which` (a chunk and a row each), as columns.
            fn columns(&self, which: &[(usize, usize)]) -> datafusion::error::Result<Vec<ArrayRef>> {
                (0..self.function.state.len())
                    .map(|c| {
                        let arrays: Vec<&dyn Array> = self.chunks.iter().map(|ch| ch[c].as_ref()).collect();
                        Ok(datafusion::arrow::compute::interleave(&arrays, which)?)
                    })
                    .collect()
            }

            /// Room for `total` groups, a new one's state NULL.
            fn grow(&mut self, total: usize) {
                if self.at.len() < total {
                    self.at.resize(total, (0, 0));
                    self.place.resize(total, u32::MAX);
                }
            }

            /// `values`' rows (a column an argument, or other partials' state columns for `Merge`) folded into their groups'
            /// states, `total` groups so far: one call for the groups the batch touches, numbered in the order first seen.
            fn fold(&mut self, step: Fold, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> datafusion::error::Result<()> {
                self.grow(total);
                let (mut kept, mut local, mut touched) = (Vec::with_capacity(groups.len()), Vec::with_capacity(groups.len()), vec![]);
                for (r, &g) in groups.iter().enumerate() {
                    if filter.is_some_and(|f| !f.is_valid(r) || !f.value(r)) {
                        continue;
                    }
                    if self.place[g] == u32::MAX {
                        self.place[g] = touched.len() as u32;
                        touched.push(g);
                    }
                    kept.push(r as u32);
                    local.push(self.place[g]);
                }
                touched.iter().for_each(|&g| self.place[g] = u32::MAX);
                if kept.is_empty() {
                    return Ok(());
                }
                let rows: Vec<ArrayRef> = match kept.len() == groups.len() {
                    true => values.to_vec(),
                    false => {
                        let kept = UInt32Array::from(kept);
                        values.iter().map(|v| datafusion::arrow::compute::take(v, &kept, None)).collect::<Result<_, _>>()?
                    }
                };
                let which: Vec<(usize, usize)> = touched.iter().map(|&g| self.at[g]).collect();
                let answered = self.call(step, &self.columns(&which)?, &rows, &UInt32Array::from(local))?;
                let chunk = self.chunks.len();
                self.chunks.push(answered);
                self.rows += touched.len();
                touched.iter().enumerate().for_each(|(i, &g)| self.at[g] = (chunk, i));
                self.compact()
            }

            /// The chunks made one, when they hold more than twice the groups (or are many): each group's state, in order.
            fn compact(&mut self) -> datafusion::error::Result<()> {
                if self.rows <= 2 * self.at.len() + 1024 && self.chunks.len() <= 256 {
                    return Ok(());
                }
                let one = self.columns(&self.at)?;
                self.chunks.truncate(1);
                self.chunks.push(one);
                self.at.iter_mut().enumerate().for_each(|(g, a)| *a = (1, g));
                self.rows = 1 + self.at.len();
                Ok(())
            }

            /// The answers (`finish`) of the groups 0..n.
            fn answers(&self, n: usize) -> datafusion::error::Result<ArrayRef> {
                if n == 0 {
                    return Ok(datafusion::arrow::array::new_empty_array(&self.function.returns));
                }
                let slices = self.at[..n].chunks(FINISH_GROUPS).map(|at| {
                    Ok(self.call(Fold::Finish, &self.columns(at)?, &[], &UInt32Array::from(Vec::<u32>::new()))?.remove(0))
                });
                let answers: Vec<ArrayRef> = slices.collect::<datafusion::error::Result<_>>()?;
                if answers.len() == 1 {
                    return Ok(answers[0].clone());
                }
                Ok(datafusion::arrow::compute::concat(&answers.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?)
            }

            /// How many groups `emit_to` lets go of.
            fn emitted(&self, emit_to: EmitTo) -> usize {
                match emit_to {
                    EmitTo::All => self.at.len(),
                    EmitTo::First(k) => k.min(self.at.len()),
                }
            }

            /// Lets the first `n` groups go, the rest numbered from 0.
            fn let_go(&mut self, n: usize) {
                self.at.drain(..n);
                self.place.truncate(self.at.len());
            }
        }

        impl GroupsAccumulator for States {
            fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> datafusion::error::Result<()> {
                self.fold(Fold::Update, values, groups, filter, total)
            }
            fn merge_batch(&mut self, values: &[ArrayRef], groups: &[usize], total: usize) -> datafusion::error::Result<()> {
                self.fold(Fold::Merge, values, groups, None, total)
            }
            /// Each row its own group's state (a partial aggregate that stops grouping): one call, a group a row.
            fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> datafusion::error::Result<Vec<ArrayRef>> {
                let n = values.first().map_or(0, |v| v.len());
                let mut each = self.fresh();
                each.fold(Fold::Update, values, &(0..n).collect::<Vec<_>>(), filter, n)?;
                each.grow(n);
                each.columns(&each.at)
            }
            fn evaluate(&mut self, emit_to: EmitTo) -> datafusion::error::Result<ArrayRef> {
                let n = self.emitted(emit_to);
                let out = self.answers(n)?;
                self.let_go(n);
                Ok(out)
            }
            fn state(&mut self, emit_to: EmitTo) -> datafusion::error::Result<Vec<ArrayRef>> {
                let n = self.emitted(emit_to);
                let out = self.columns(&self.at[..n])?;
                self.let_go(n);
                Ok(out)
            }
            /// The states held, and the kept instance's memory, so the memory pool sees both.
            fn size(&self) -> usize {
                let held: usize = self.chunks.iter().flatten().map(|c| c.get_array_memory_size()).sum();
                let instance = self.kept.lock().unwrap_or_else(|e| e.into_inner()).as_ref().map_or(0, |f| f.bytes());
                held + instance + self.at.capacity() * size_of::<(usize, usize)>() + self.place.capacity() * size_of::<u32>()
            }
        }

        /// One group (no GROUP BY, or a window's frame): `States` with group 0.
        #[derive(Debug)]
        struct One(States);

        impl One {
            fn ones(values: &[ArrayRef]) -> Vec<usize> { vec![0; values.first().map_or(0, |v| v.len())] }
        }

        impl Accumulator for One {
            fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.0.fold(Fold::Update, values, &Self::ones(values), None, 1)
            }
            fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.0.fold(Fold::Merge, states, &Self::ones(states), None, 1)
            }
            fn state(&mut self) -> datafusion::error::Result<Vec<ScalarValue>> {
                self.0.grow(1);
                self.0.columns(&self.0.at[..1])?.iter().map(|c| ScalarValue::try_from_array(c, 0)).collect()
            }
            fn evaluate(&mut self) -> datafusion::error::Result<ScalarValue> {
                self.0.grow(1);
                ScalarValue::try_from_array(&self.0.answers(1)?, 0)
            }
            fn size(&self) -> usize { size_of::<Self>() + self.0.size() }
        }

        /// A window's sliding frame: the rows in it, folded again from the first still in it once rows have left, since an
        /// extension's state is folded and never taken apart.
        #[derive(Debug)]
        struct Frame {
            one: One,
            held: std::collections::VecDeque<Vec<ArrayRef>>,
            /// Rows that have left the frame, not yet let go of.
            gone: usize,
            stale: bool,
        }

        impl Frame {
            /// The state folded again from the rows still in the frame, if any have left it.
            fn refold(&mut self) -> datafusion::error::Result<()> {
                if !self.stale {
                    return Ok(());
                }
                while let Some(first) = self.held.front() {
                    let n = first.first().map_or(0, |c| c.len());
                    if self.gone < n {
                        if self.gone > 0 {
                            let rest = first.iter().map(|c| c.slice(self.gone, n - self.gone)).collect();
                            self.held[0] = rest;
                        }
                        break;
                    }
                    self.gone -= n;
                    self.held.pop_front();
                }
                self.gone = 0;
                self.one = One(self.one.0.fresh());
                if !self.held.is_empty() {
                    let columns = (0..self.held[0].len())
                        .map(|c| datafusion::arrow::compute::concat(&self.held.iter().map(|b| b[c].as_ref()).collect::<Vec<_>>()))
                        .collect::<Result<Vec<_>, _>>()?;
                    self.one.update_batch(&columns)?;
                }
                self.stale = false;
                Ok(())
            }
        }

        impl Accumulator for Frame {
            fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.held.push_back(values.to_vec());
                if self.stale { Ok(()) } else { self.one.update_batch(values) }
            }
            fn retract_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.gone += values.first().map_or(0, |v| v.len());
                self.stale = true;
                Ok(())
            }
            fn supports_retract_batch(&self) -> bool { true }
            fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.refold()?;
                self.one.merge_batch(states)
            }
            fn state(&mut self) -> datafusion::error::Result<Vec<ScalarValue>> {
                self.refold()?;
                self.one.state()
            }
            fn evaluate(&mut self) -> datafusion::error::Result<ScalarValue> {
                self.refold()?;
                self.one.evaluate()
            }
            fn size(&self) -> usize {
                size_of::<Self>() + self.one.size() + self.held.iter().flatten().map(|c| c.get_array_memory_size()).sum::<usize>()
            }
        }
    }

    /// One of an extension's functions in a session: its batches go to the part, a fresh instance for each (`wasm::Loaded::call`).
    #[derive(Debug)]
    pub(super) struct Call {
        function: String,
        returns: datafusion::arrow::datatypes::DataType,
        signature: datafusion::logical_expr::Signature,
        part: Arc<crate::wasm::Loaded>,
    }

    impl Call {
        pub(super) fn new(part: Arc<crate::wasm::Loaded>, f: &crate::wasm::Function) -> Self {
            use datafusion::logical_expr::{Signature, Volatility};
            let volatility = if f.volatile { Volatility::Volatile } else { Volatility::Immutable };
            let signature = if f.arguments.is_empty() { Signature::nullary(volatility) } else { Signature::exact(f.arguments.clone(), volatility) };
            Call { function: f.name.clone(), returns: f.returns.clone(), signature, part }
        }
    }

    // (one function of one file: the same name and hash is the same function)
    impl PartialEq for Call {
        fn eq(&self, other: &Self) -> bool { self.function == other.function && Arc::ptr_eq(&self.part, &other.part) }
    }
    impl Eq for Call {}
    impl std::hash::Hash for Call {
        fn hash<H: std::hash::Hasher>(&self, h: &mut H) { (&self.function, Arc::as_ptr(&self.part)).hash(h) }
    }

    impl datafusion::logical_expr::ScalarUDFImpl for Call {
        fn name(&self) -> &str { &self.function }
        fn signature(&self) -> &datafusion::logical_expr::Signature { &self.signature }
        fn return_type(&self, _: &[datafusion::arrow::datatypes::DataType]) -> datafusion::error::Result<datafusion::arrow::datatypes::DataType> { Ok(self.returns.clone()) }

        fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
            use datafusion::logical_expr::ColumnarValue;
            let rows = args.number_rows;
            let columns = args.args.iter().map(|a| match a {
                ColumnarValue::Array(a) => Ok(a.clone()),
                ColumnarValue::Scalar(s) => s.to_array_of_size(rows),
            }).collect::<datafusion::error::Result<Vec<_>>>()?;
            // (on the node's runtime its worker first hands its other tasks to another, so a call that takes seconds holds no
            // door or heartbeat behind it: audit 11-01 M1; elsewhere, a test's one-thread runtime or a blocking thread, as it is)
            let call = || calling(|| self.part.call(&self.function, &columns, rows));
            let answer = match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
                Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(call),
                _ => call(),
            };
            answer.map(ColumnarValue::Array).map_err(crate::codes::for_datafusion)
        }
    }
}

/// The leader keeps a record (`Ddl::InstallExtension`): the same file already installed is answered "unchanged"; any other
/// replaces the record there, if any.
/// A record is checked again here, whoever sent it (`fetch` from any node, or a raw `/cluster/ddl` request): its file is in
/// the lake under its hash (`the_file`), and its functions' names are free (`clash`).
#[cfg(feature = "lake")]
pub async fn install(lake: &Lake, name: &str, record: Installed) -> Result<serde_json::Value> {
    the_file(lake, name, &record).await?;
    #[cfg(feature = "wasm-host")]
    clash(lake, name, &record.functions, &record.kinds, &record.statements, &record.file_formats).await?;
    if let Some(have) = lake.cat.get::<Installed>(&key(name)).await? {
        if have.sha256 == record.sha256 {
            return Ok(serde_json::json!({"extension": name, "unchanged": true, "notice": format!("{name} is unchanged: the same file is installed ({})", have.version)}));
        }
    }
    let out = serde_json::json!({"extension": name, "version": record.version, "sha256": record.sha256});
    lake.cat.commit(vec![(key(name), json(&record))], &[]).await?;
    Ok(out)
}

/// The leader drops a record (`Ddl::UninstallExtension`). Its bytes stay: they are named by their hash, and nothing else is
/// removed. Not installed: 42704, or a notice with `IF EXISTS`. One whose kinds still have objects is refused naming them
/// (2BP01): drop them first.
#[cfg(feature = "lake")]
pub async fn uninstall(lake: &Lake, name: &str, if_exists: bool) -> Result<serde_json::Value> {
    if lake.cat.get::<Installed>(&key(name)).await?.is_none() {
        if !if_exists {
            return Err(coded("42704", format!("extension {name} is not installed")));
        }
        return Ok(serde_json::json!({"extension": name, "removed": false, "notice": format!("extension {name} is not installed, skipping")}));
    }
    let prefix = format!("xo/{name}/");
    let left: Vec<String> = lake.cat.scan::<serde_json::Value>(&prefix, &format!("xo/{name}0")).await?.into_iter().map(|(k, _)| k[prefix.len()..].replacen('/', " ", 1)).collect();
    if !left.is_empty() {
        let named = left.iter().take(5).cloned().collect::<Vec<_>>().join(", ");
        return Err(coded("2BP01", format!("extension {name} still has {} object{} of its kinds ({named}{}): drop them first", left.len(), if left.len() == 1 { "" } else { "s" }, if left.len() > 5 { ", …" } else { "" })));
    }
    lake.cat.commit(vec![], &[key(name)]).await?;
    Ok(serde_json::json!({"extension": name, "removed": true}))
}

/// Where an extension's file is kept: `ext/<name>/<version>/<sha256>.wasm`, in the lake whose record names it.
#[cfg(feature = "lake")]
fn file_key(name: &str, version: &str, sha256: &str) -> String { format!("ext/{name}/{version}/{sha256}.wasm") }

/// The files a catalog's records name, for a branch to copy with them (`branch.rs`): a branch is a lake of its own, and keeps
/// the file of each extension it holds, as it keeps its workspace's files. (A backup copies `ext/` whole: `backup.rs`.)
#[cfg(feature = "lake")]
pub fn files(catalog: &std::collections::BTreeMap<String, bytes::Bytes>) -> Vec<String> {
    let records = catalog.range("xt/".to_string().."xt0".to_string());
    records.filter_map(|(k, v)| Some((k.strip_prefix("xt/")?, serde_json::from_slice::<Installed>(v).ok()?))).map(|(name, r)| file_key(name, &r.version, &r.sha256)).collect()
}

/// The installed extensions as the catalog last read them, with the catalog version they were read at: one lake, one entry
/// (`listed`).
#[cfg(feature = "lake")]
#[derive(Default)]
pub struct Listed(std::sync::Mutex<Option<(u64, Arc<Vec<(String, Installed)>>)>>);

#[cfg(feature = "lake")]
impl crate::lake_state::LakeState for Listed {
    const NAME: &'static str = "extensions_listed";
    const ABOUT: &'static str = "the installed extensions, as the catalog last read them";
    fn make() -> Self { Listed::default() }
}

/// The installed extensions with their records, by name: read again only after a commit, as `routines::listed` is (every
/// query asks, some twice).
#[cfg(feature = "lake")]
pub async fn listed(lake: &Lake) -> Result<Vec<(String, Installed)>> {
    let seen = lake.state::<Listed>()?;
    let version = lake.cat.version();
    if let (Some(v), Some((at, all))) = (version, seen.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref()) {
        if *at == v {
            return Ok(all.to_vec());
        }
    }
    let all: Arc<Vec<(String, Installed)>> = Arc::new(lake.cat.scan::<Installed>("xt/", "xt0").await?.into_iter().map(|(k, v)| (k["xt/".len()..].to_string(), v)).collect());
    if let Some(v) = version {
        *seen.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some((v, all.clone()));
    }
    Ok(all.to_vec())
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
fn named(installed: Vec<(String, Installed)>, calls: &(dyn Fn(&str) -> bool + Sync)) -> Vec<(String, Installed)> {
    installed.into_iter().filter(|(_, r)| r.functions.iter().any(|f| calls(&f.name))).collect()
}

/// Where a record says its file came from: the file or URL as INSTALL named it, without a URL's query or fragment (a presigned
/// URL's signature is a credential, and the record is shown to every reader by `extensions()`).
#[cfg(feature = "wasm-host")]
fn kept_from(from: &str) -> String { from.split(['?', '#']).next().unwrap_or(from).to_string() }

/// The file's own name (`words-0.1.wasm`), for what is said of it: the part after its last `/`, before any `?` or `#`.
fn file_of(from: &str) -> String {
    from.split(['?', '#']).next().unwrap_or(from).rsplit('/').next().unwrap_or(from).to_string()
}

/// Installed extensions of this lake and those attached (`extension.rs`): by name, their records are read with `SHOW EXTENSIONS`.
/// Registered by `EXT_HOST`.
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

/// The host of installed extensions (`ext_host`), as an extension: it gives the session each lake keeps `extensions()`, and
/// each statement's the functions of the installed extensions it names; the lake keeps what `listed` read (`Listed`).
#[cfg(feature = "lake")]
pub static EXT_HOST: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "ext_host",
    requires: &["engine"],
    register: |r| {
        let sets = r.section_mut::<crate::engine::Functions>();
        sets.lake("extensions", register);
        // (only those it calls, even where it asks for every function: loading a part is not free, `functions`)
        sets.mentioned("installed", |lake, ctx, calls| Box::pin(async move { functions(lake, ctx, &|n| calls.names(ctx, n)).await }));
        r.section_mut::<crate::lake_state::Registered>().add::<Listed>();
        r.section_mut::<crate::objects::Listers>().add(&EXTENSIONS);
        let lists = r.section_mut::<crate::lists::Mores>();
        lists.add(crate::lists::More { list: "kinds", rows: kind_rows });
        lists.add(crate::lists::More { list: "statements", rows: statement_rows });
        lists.add(crate::lists::More { list: "settings", rows: setting_rows });
        r.section_mut::<crate::settings::Installed>().set(setting_of);
        r.section_mut::<crate::records::Prefixes>().add(PREFIXES);
        r.section_mut::<crate::ext_names::FormatHost>().lists(|lake| Box::pin(formats(lake)));
        #[cfg(feature = "wasm-host")]
        {
            r.section_mut::<crate::statements::Installs>().set(asked::ask, keep_object, asked::claims);
            r.section_mut::<crate::ext_names::FormatHost>().loads(|lake, ctx, format| Box::pin(call::formats_into(lake, ctx, format)));
            // (a call's work is its part's, which no row count bounds: a plan that makes one is never light)
            r.section_mut::<crate::query::OwnCode>().add(|f| f.inner().is::<call::Call>(), |f| f.inner().is::<call::fold::Folded>());
        }
    },
};

/// The extension host's own records beside the `extension` kind's (`xt/`).
#[cfg(feature = "lake")]
const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "xo/", owner: "extension", holds: "an installed extension's objects: xo/<extension>/<kind>/<name>, each a definition its kind's schema checked" }];

/// The lake's installed statements, asked of on the node (`statements::Installs`), off the page: a page runs no
/// extension's part.
#[cfg(feature = "wasm-host")]
mod asked {
    use super::*;

    /// The installed statement `sql` is: its extension, its record and its entry, the one with the most words where two begin
    /// it.
    pub(super) fn found<'i>(installed: &'i [(String, Installed)], sql: &str) -> Option<(&'i String, &'i Installed, &'i StatementAdded)> {
        if installed.iter().all(|(_, r)| r.statements.is_empty()) {
            return None;
        }
        let said = crate::words::Words::of(sql)?;
        installed.iter().flat_map(|(n, r)| r.statements.iter().map(move |s| (n, r, s))).filter(|(_, _, s)| said.begins(&s.words.iter().map(String::as_str).collect::<Vec<_>>())).max_by_key(|(_, _, s)| s.words.len())
    }

    /// `statements::Installs`' claims: whether `sql` is one of the lake's installed statements.
    pub(super) fn claims<'a>(lake: &'a Lake, sql: &'a str) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(found(&listed(lake).await?, sql).is_some()) })
    }

    /// The statement `sql` is, if a lake's installed extension adds it (`statements::Installs::ask`): the entry whose words
    /// begin it, the longest where two do. Run on its own, by any caller (step 15-3): the extension's part is asked what it
    /// means (`Loaded::statement`), and its answer carried out as the caller, with the caller's rights (`answered`).
    pub(super) fn ask<'a>(app: &'a crate::app::App, sql: &'a str, who: &'a crate::routines::Who, job: Option<String>) -> futures::future::BoxFuture<'a, Result<Option<crate::answer::Answer>>> {
        Box::pin(async move {
            let installed = listed(&app.lake).await?;
            let Some((name, r, s)) = found(&installed, sql) else { return Ok(None) };
            let words = s.words.join(" ");
            if crate::txn::open() {
                return Err(coded("0A000", format!("{words} is the extension {name}'s, and runs on its own: not inside BEGIN … COMMIT")));
            }
            if who.depth >= 16 {
                return Err(coded("54001", format!("{words}: statements an extension answered with, 16 deep (a loop?)")));
            }
            let part = call::Caller::of(&app.lake, part(&app.lake, name, r).await?, r, who.scope.clone());
            let part = part.asked_by(Arc::new(call::Asker { app: app.clone(), who: who.clone(), runtime: tokio::runtime::Handle::current(), session: crate::statement::Session::current() }));
            let (text, w) = (sql.to_string(), words.clone());
            let answer = tokio::task::spawn_blocking(move || part.statement(&w, &text, crate::wasm::Limits::now())).await??;
            answered(app, name, r, &words, sql, answer, who, job).await.map(|a| Some(a.kinded(crate::answer::Kind::new(words.clone()), None)))
        })
    }
}

/// What an extension's statement answered, carried out as its caller: `{"sql": […]}` run in order through
/// `routines::one`, one deeper, the last one's answer given, each under a job of its own (`{job}:{i}`, as a script's
/// statements are: one job for all of them answered every write after the first a duplicate, 12-05 audit H4); `{"put": …}` or `{"drop": …}` of an object of one of its kinds,
/// sent to the leader (`keep_object`) once the caller may define the lake (an admin's right, as CREATE VIEW's: 42501). Anything
/// else is refused in the extension's name (38000).
#[cfg(feature = "wasm-host")]
#[allow(clippy::too_many_arguments)]
async fn answered(app: &crate::app::App, name: &str, r: &Installed, words: &str, sql: &str, answer: serde_json::Value, who: &crate::routines::Who, job: Option<String>) -> Result<crate::answer::Answer> {
    let wrong = |why: &str| coded("38000", format!("{name}'s {words} answered {why}"));
    if let Some(all) = answer.get("sql") {
        let all = all.as_array().ok_or_else(|| wrong("\"sql\" that isn't a list of statements"))?;
        let mut last = crate::answer::Answer::done(serde_json::json!({"command": words}));
        for (i, s) in all.iter().enumerate() {
            let s = s.as_str().ok_or_else(|| wrong("a statement that isn't text"))?;
            last = Box::pin(crate::routines::deeper(app, s, who, job.as_ref().map(|j| format!("{j}:{i}")))).await?;
        }
        return Ok(last);
    }
    let (put, of) = match (answer.get("put"), answer.get("drop")) {
        (Some(p), None) => (true, p),
        (None, Some(d)) => (false, d),
        _ => return Err(wrong("neither {\"sql\": …}, {\"put\": …} nor {\"drop\": …}")),
    };
    let (kind, object) = (of["kind"].as_str().unwrap_or_default(), of["name"].as_str().unwrap_or_default());
    if !r.kinds.iter().any(|k| k.name == kind) {
        return Err(wrong(&format!("an object of the kind {kind:?}, which isn't one of its kinds")));
    }
    if !valid(object) {
        return Err(wrong(&format!("an object named {object:?}: a name is lower-case letters, digits, _ and -")));
    }
    // (keeping or dropping an object defines the lake, as CREATE VIEW does: the caller's right, step 15-3)
    crate::rights::may(&who.asker(), crate::rights::Action::Define, crate::rights::Object::Lake)?;
    let tree = serde_json::json!({"extension": name, "kind": kind, "name": object, "definition": if put { of["definition"].clone() } else { serde_json::Value::Null }, "text": sql, "by": who.name()});
    let stmt = crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Entry { words: crate::statements::INSTALLED.to_string(), object: format!("xo/{name}/{kind}/{object}"), tree }]);
    let said = crate::write::on_node_as(app, stmt, job, who.files, &who.asker()).await?;
    Ok(crate::answer::Answer::done(said))
}

/// Leader: an object of an installed extension's kind kept (`definition` given) or dropped, as `answered` sent it. Checked
/// again here: the extension is installed and has the kind, and the definition fits the kind's schema (`fits`).
#[cfg(feature = "wasm-host")]
fn keep_object(lake: &Lake, tree: serde_json::Value) -> futures::future::BoxFuture<'_, Result<serde_json::Value>> {
    Box::pin(async move {
        let text = |k: &str| tree[k].as_str().unwrap_or_default().to_string();
        let (extension, kind, name) = (text("extension"), text("kind"), text("name"));
        let r = lake.cat.get::<Installed>(&key(&extension)).await?.with_context(|| format!("extension {extension} is not installed"))?;
        let k = r.kinds.iter().find(|k| k.name == kind).with_context(|| format!("the extension {extension} has no kind {kind}"))?;
        let at = format!("xo/{extension}/{kind}/{name}"); // (an object's key: `PREFIXES`)
        let have = lake.cat.get::<serde_json::Value>(&at).await?;
        if tree["definition"].is_null() {
            if have.is_none() {
                return Err(coded("42704", format!("{kind} {name} does not exist")));
            }
            lake.cat.commit(vec![], &[at]).await?;
            return Ok(serde_json::json!({"command": format!("DROP {}", kind.to_uppercase()), kind: name}));
        }
        fits(&tree["definition"], &k.schema, &format!("{kind} {name}")).map_err(|e| coded("22023", format!("{e}")))?;
        let record = serde_json::json!({"definition": tree["definition"], "text": tree["text"], "by": tree["by"], "at_ms": crate::log::now_ms()});
        lake.cat.commit(vec![(at, json(&record))], &[]).await?;
        Ok(serde_json::json!({"command": format!("{} {}", if have.is_some() { "REPLACE" } else { "CREATE" }, kind.to_uppercase()), kind: name}))
    })
}

/// Whether `v` fits `schema`, a JSON Schema's small part an extension's kind may use: `type` (object, array, string,
/// integer, number, boolean, null), an object's `properties` and `required`, an array's `items`, and `enum`. Other words
/// are passed over. The first place it doesn't fit is named (`widget w1: size: not an integer`).
#[cfg(feature = "wasm-host")]
fn fits(v: &serde_json::Value, schema: &serde_json::Value, at: &str) -> Result<()> {
    use serde_json::Value;
    let is = |t: &str| match t {
        "object" => v.is_object(),
        "array" => v.is_array(),
        "string" => v.is_string(),
        "integer" => v.is_i64() || v.is_u64(),
        "number" => v.is_number(),
        "boolean" => v.is_boolean(),
        "null" => v.is_null(),
        _ => true,
    };
    if let Some(t) = schema["type"].as_str() {
        anyhow::ensure!(is(t), "{at}: not {} {t}", if t.starts_with(['a', 'e', 'i', 'o', 'u']) { "an" } else { "a" });
    }
    if let Some(allowed) = schema["enum"].as_array() {
        anyhow::ensure!(allowed.contains(v), "{at}: {v} is none of {}", Value::Array(allowed.clone()));
    }
    if let Value::Object(fields) = v {
        for need in schema["required"].as_array().map(Vec::as_slice).unwrap_or_default().iter().filter_map(Value::as_str) {
            anyhow::ensure!(fields.contains_key(need), "{at}: {need} is missing");
        }
        if let Value::Object(props) = &schema["properties"] {
            for (k, s) in props {
                if let Some(field) = fields.get(k) {
                    fits(field, s, &format!("{at}: {k}"))?;
                }
            }
        }
    }
    if let (Value::Array(items), Some(each)) = (v, schema.get("items")) {
        for (i, item) in items.iter().enumerate() {
            fits(item, each, &format!("{at}[{i}]"))?;
        }
    }
    Ok(())
}

/// The installed extensions as `listed` last read them on `lake` (a session reads them before its lists: `functions`).
#[cfg(feature = "lake")]
fn last_listed(lake: &dyn std::any::Any) -> Vec<(String, Installed)> {
    let Some(seen) = lake.downcast_ref::<Lake>().and_then(|l| l.state::<Listed>().ok()) else { return vec![] };
    let last = seen.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    last.as_ref().map(|(_, all)| all.to_vec()).unwrap_or_default()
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
    }
    out
}

/// `extensions()`: each extension's name, version, file's hash and size, where it came from, who installed it and when,
/// which key signed it (`signed_by`, NULL when unsigned), whether it is built in (the DuckDB names, with the version
/// `built in`), and what its grants give it: the hosts it reaches (`network`), the secrets it reads, by name (`secrets`),
/// and the places it reads files from (`files`, step 15-4). `SHOW EXTENSIONS` reads it.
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
        ];
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(self.schema(), columns)?;
        datafusion::catalog::MemTable::try_new(self.schema(), vec![vec![batch]])?.scan(state, projection, &[], None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An installed kind's objects are checked against its schema's small part (type, required, properties, enum, items), the
    /// first place one doesn't fit named; other words of a schema are passed over.
    #[test]
    fn a_definition_fits_its_kinds_schema_or_is_refused_saying_where() {
        let schema = serde_json::json!({"type": "object", "required": ["size"], "additionalProperties": false, "properties": {"size": {"type": "integer"},
            "color": {"type": "string", "enum": ["red", "blue"]}, "tags": {"type": "array", "items": {"type": "string"}}}});
        let fit = |v: serde_json::Value| fits(&v, &schema, "widget w").map_err(|e| e.to_string());
        assert_eq!(fit(serde_json::json!({"size": 3, "color": "red", "tags": ["a"], "other": 1})), Ok(()));
        assert_eq!(fit(serde_json::json!({"color": "red"})).unwrap_err(), "widget w: size is missing");
        assert_eq!(fit(serde_json::json!({"size": "3"})).unwrap_err(), "widget w: size: not an integer");
        assert_eq!(fit(serde_json::json!({"size": 3, "color": "pink"})).unwrap_err(), r#"widget w: color: "pink" is none of ["red","blue"]"#);
        assert_eq!(fit(serde_json::json!({"size": 3, "tags": ["a", 2]})).unwrap_err(), "widget w: tags[1]: not a string");
        assert_eq!(fit(serde_json::json!([1])).unwrap_err(), "widget w: not an object");
    }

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

    /// `tests/extensions/words` (tools/extension_fixture.sh): word_count, shout and boom.
    #[cfg(feature = "lake")]
    const WORDS: &[u8] = include_bytes!("../tests/fixtures/extensions/words-0.1.wasm");

    /// The record and the bytes: the file loaded and asked what it has, kept under its hash, a second copy kept already;
    /// a file that isn't WebAssembly, or isn't a component, refused by its name; a VERSION the file doesn't say, and functions
    /// another extension has, refused; the record's replacing or unchanged, and dropping it, as the leader does them.
    #[cfg(feature = "lake")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_installed_extension_is_kept_until_uninstalled() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-extension-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let e = keep(&lake, "words", "/data/words-0.1.txt", None, Grants::default(), b"text".to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("22023", "words-0.1.txt is not a WebAssembly file".to_string()));
        let e = keep(&lake, "words", "/data/module.wasm", None, Grants::default(), b"\0asm\x01\0\0\0".to_vec(), "").await.err().unwrap();
        assert!(crate::codes::of(&e) == "22023" && format!("{e:#}").contains("not a WebAssembly component"), "{e:#}");

        let first = keep(&lake, "words", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await?;
        assert_eq!((first.version.as_str(), first.bytes as usize), ("0.1", WORDS.len()), "the version is the file's own");
        assert_eq!(first.functions[0], Described { name: "word_count".into(), arguments: vec!["Utf8".into()], returns: "Int64".into(), volatile: false, columns: vec![], state: vec![] });
        let e = keep(&lake, "words", "/data/words.wasm", Some("0.2".into()), Grants::default(), WORDS.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("22023", "words.wasm is words 0.1, not 0.2".to_string()));
        let again = keep(&lake, "words", "https://x.org/words.wasm", Some("0.1".into()), Grants::default(), WORDS.to_vec(), "").await?;
        assert_eq!(again.sha256, first.sha256, "the same bytes are kept once");
        let out = install(&lake, "words", first.clone()).await?;
        assert_eq!(out["sha256"], serde_json::json!(first.sha256));
        assert_eq!(install(&lake, "words", again).await?["unchanged"], true, "the same file is unchanged");
        let names: Vec<String> = listed(&lake).await?.into_iter().map(|(n, _)| n).collect();
        assert_eq!(names, ["words"]);
        assert!(keep(&lake, "words", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await.is_ok(), "installed again over itself: its own names");
        let e = keep(&lake, "words2", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42723", "words2's function word_count: the extension words has a function word_count already".to_string()));
        let upper = Described { name: "upper".into(), arguments: vec!["Utf8".into()], returns: "Utf8".into(), volatile: false, columns: vec![], state: vec![] };
        let e = clash(&lake, "mine", &[upper], &[], &[], &[]).await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42723", "mine's function upper: Pondra has a function upper already".to_string()));
        // (a branch copies the file each record names: there it is)
        let named = files(&lake.cat.scan_raw("", "\x7f").await?);
        assert_eq!(named, [format!("ext/words/0.1/{}.wasm", first.sha256)]);
        assert_eq!(lake.object(&named[0]).await?.to_vec(), WORDS, "the file is kept where its record says");

        assert_eq!(uninstall(&lake, "words", false).await?["removed"], true);
        assert!(listed(&lake).await?.is_empty());
        let e = uninstall(&lake, "words", false).await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42704", "extension words is not installed".to_string()));
        assert_eq!(uninstall(&lake, "words", true).await?["removed"], false, "IF EXISTS takes nothing and says so");
        // (a part that reaches hosts is installed only when its INSTALL grants each: step 15-4)
        let e = keep(&lake, "fetched", "/data/fetched-0.1.wasm", None, Grants { network: vec!["api.other.example".into()], ..Grants::default() }, FETCHED.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "fetched (fetched-0.1.wasm) reaches example.com: grant it as you install it, INSTALL fetched FROM '/data/fetched-0.1.wasm' WITH (network = 'api.other.example, example.com')".to_string()));
        let granted = keep(&lake, "fetched", "/data/fetched-0.1.wasm", None, Grants { network: vec!["example.com".into(), "api.other.example".into()], ..Grants::default() }, FETCHED.to_vec(), "").await?;
        assert_eq!(granted.network, ["example.com", "api.other.example"], "its record keeps what was granted");
        assert!(granted.functions.iter().all(|f| f.volatile), "requests make its functions volatile");
        install(&lake, "fetched", granted).await?;
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true"); // (a node loads a part only so: `unsigned_allowed`)
        let (_, r) = listed(&lake).await?.into_iter().find(|(n, _)| n == "fetched").unwrap();
        assert_eq!(part(&lake, "fetched", &r).await?.network(), ["example.com", "api.other.example"], "a lake's record grants its part's calls");
        // Settings (`pondra:settings`, step 15-4): its record keeps those its describe() declares, and SET checks a value
        // against its type, by the extension's name and the setting's
        let tuned = keep(&lake, "tuned", "/data/tuned-0.1.wasm", None, Grants::default(), TUNED.to_vec(), "").await?;
        assert_eq!(tuned.settings.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(), ["greeting", "times", "loud", "ratio"], "its record keeps its settings");
        install(&lake, "tuned", tuned).await?;
        assert_eq!(setting(&lake, "tuned.loud", "on").await.transpose()?, Some("true".to_string()), "a bool as Postgres takes one");
        assert_eq!(setting(&lake, "tuned.times", " 3 ").await.transpose()?, Some("3".to_string()));
        let e = setting(&lake, "tuned.times", "often").await.unwrap().unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("22023", "invalid value for parameter \"tuned.times\": \"often\" (it takes a whole number)"));
        let e = setting(&lake, "tuned.volume", "11").await.unwrap().unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("42704", "unrecognized configuration parameter \"tuned.volume\": the extension tuned's settings are tuned.greeting, tuned.times, tuned.loud, tuned.ratio"));
        assert!(setting(&lake, "fetched.x", "1").await.unwrap().is_err(), "an extension with no settings has none to set");
        assert!(setting(&lake, "other.x", "1").await.is_none() && setting(&lake, "timezone", "UTC").await.is_none(), "no installed extension is named so");
        let (_, r) = listed(&lake).await?.into_iter().find(|(n, _)| n == "tuned").unwrap();
        assert_eq!(part(&lake, "tuned", &r).await?.settings, r.settings, "its record's settings are its part's");
        // Secrets (`pondra:secret`, step 15-4): a part that reads one is installed only when its INSTALL lends it (the refusal
        // says every grant in one WITH: what it reads it can send to what it reaches); its calls read the lake's secret as
        // it is when its part is loaded for a query, so the next query reads one made again, and none once it is dropped
        let e = keep(&lake, "keyed", "/data/keyed-0.1.wasm", None, Grants { network: vec!["a.example".into()], ..Grants::default() }, KEYED.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "keyed (keyed-0.1.wasm) reads the secret maps_key: grant it as you install it, INSTALL keyed FROM '/data/keyed-0.1.wasm' WITH (network = 'a.example', secrets = 'maps_key')".to_string()));
        let keyed = keep(&lake, "keyed", "/data/keyed-0.1.wasm", None, Grants { secrets: vec!["maps_key".into()], ..Grants::default() }, KEYED.to_vec(), "").await?;
        assert_eq!(keyed.secrets, ["maps_key"], "its record keeps what was lent");
        install(&lake, "keyed", keyed).await?;
        let (_, r) = listed(&lake).await?.into_iter().find(|(n, _)| n == "keyed").unwrap();
        let token = |p: Arc<crate::wasm::Loaded>| {
            use datafusion::arrow::array::{Array as _, AsArray as _, StringArray};
            let a = p.call("key_field", &[Arc::new(StringArray::from(vec!["token"])) as datafusion::arrow::array::ArrayRef], 1)?;
            Ok::<_, anyhow::Error>(a.as_string::<i32>().is_valid(0).then(|| a.as_string::<i32>().value(0).to_string()))
        };
        let e = token(part(&lake, "keyed", &r).await?).unwrap_err();
        assert!(format!("{e:#}").contains("the lake has no secret maps_key now: an admin makes it, CREATE SECRET maps_key (TYPE …)"), "{e:#}");
        let made = |token: &str| [("type", "generic"), ("token", token)].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        crate::ext::create(&lake, "maps_key", made("abc"), false, false).await?;
        assert_eq!(token(part(&lake, "keyed", &r).await?)?.as_deref(), Some("abc"), "the lake's secret, as it is now");
        crate::ext::create(&lake, "maps_key", made("xyz"), true, false).await?;
        assert_eq!(token(part(&lake, "keyed", &r).await?)?.as_deref(), Some("xyz"), "made again: the next query reads it so");
        crate::ext::drop(&lake, "maps_key", false, true).await?;
        assert!(token(part(&lake, "keyed", &r).await?).is_err(), "dropped: none");
        // Files (`pondra:files`, step 15-4): a part that names a place is installed only when its INSTALL grants a prefix of
        // it; its record keeps the places granted; and a call reads a file as its caller may: never the node's own disk, and
        // a bucket only through a secret that covers it for that caller
        let e = keep(&lake, "peeked", "/data/peeked-0.1.wasm", None, Grants { files: vec!["s3://peek/shut/".into()], ..Grants::default() }, PEEKED.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "peeked (peeked-0.1.wasm) reads files under s3://peek/open/: grant it as you install it, INSTALL peeked FROM '/data/peeked-0.1.wasm' WITH (files = 's3://peek/shut/, s3://peek/open/')".to_string()));
        let peeked = keep(&lake, "peeked", "/data/peeked-0.1.wasm", None, Grants { files: vec!["s3://peek/".into()], ..Grants::default() }, PEEKED.to_vec(), "").await?;
        assert_eq!(peeked.files, ["s3://peek/"], "a prefix of its place grants it; its record keeps what was granted");
        let caller = |scope: crate::rights::Scope| super::call::Caller { lake: Arc::downgrade(&lake.arc()), scope };
        use crate::wasm::Reads as _;
        let e = caller(crate::rights::Scope::everything()).size("/etc/hostname".into()).await.unwrap_err();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "/etc/hostname is a path on the node's own disk, which an extension doesn't read".to_string()));
        let e = caller(crate::rights::Scope::nothing()).read("s3://peek/a.txt".into(), 0..10).await.unwrap_err();
        assert!(crate::codes::of(&e) == "42501" && format!("{e:#}").contains("no secret covers s3://peek/a.txt"), "{e:#}");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// `tests/extensions/tuned` (tools/extension_fixture.sh): settings.
    #[cfg(feature = "lake")]
    const TUNED: &[u8] = include_bytes!("../tests/fixtures/extensions/tuned-0.1.wasm");

    /// `tests/extensions/keyed` (tools/extension_fixture.sh): secrets.
    #[cfg(feature = "lake")]
    const KEYED: &[u8] = include_bytes!("../tests/fixtures/extensions/keyed-0.1.wasm");

    /// `tests/extensions/peeked` (tools/extension_fixture.sh): files.
    #[cfg(feature = "lake")]
    const PEEKED: &[u8] = include_bytes!("../tests/fixtures/extensions/peeked-0.1.wasm");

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

    /// `tests/extensions/fetched` (tools/extension_fixture.sh): requests, asking to reach example.com.
    #[cfg(feature = "lake")]
    const FETCHED: &[u8] = include_bytes!("../tests/fixtures/extensions/fetched-0.1.wasm");

    /// No more extension calls run at once than `CALLS`: the rest wait their turn.
    #[cfg(feature = "lake")]
    #[test]
    fn calls_past_one_a_core_wait_their_turn() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        static NOW: AtomicUsize = AtomicUsize::new(0);
        static MOST: AtomicUsize = AtomicUsize::new(0);
        let threads: Vec<_> = (0..*CALLS + 3).map(|_| std::thread::spawn(|| calling(|| {
            MOST.fetch_max(NOW.fetch_add(1, SeqCst) + 1, SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(30));
            NOW.fetch_sub(1, SeqCst);
        }))).collect();
        for t in threads {
            t.join().unwrap();
        }
        assert!(MOST.load(SeqCst) <= *CALLS, "{} at once, past {}", MOST.load(SeqCst), *CALLS);
    }

    /// In a query: an installed extension's functions answer by their own names, over a column of strings as a table reads
    /// it (a view of strings, cast to the type describe() gave), for each row and its NULLs; its own error is 38000 in its
    /// words; and once uninstalled, its names are no function. (On a runtime of many threads, as the node's: a scalar call
    /// hands its worker's other tasks on first, `block_in_place`.)
    #[cfg(feature = "lake")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_installed_extensions_functions_answer_in_a_query() -> Result<()> {
        use datafusion::arrow::array::{AsArray, Int64Array};
        let dir = std::env::temp_dir().join(format!("pondra-extension-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        // (each node asks the switch as it loads a part, the node this test is included: `unsigned_allowed`)
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true");
        let record = keep(&lake, "words", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await?;
        install(&lake, "words", record).await?;
        let run = |sql: &'static str| {
            let lake = &lake;
            async move {
                let ctx = crate::query::session_for(lake, sql, "", None, &crate::auth::Principal::node().scope).await?;
                anyhow::Ok(ctx.sql(sql).await?.collect().await?)
            }
        };
        let got = run("SELECT word_count(t) AS n, shout(t) AS s FROM (VALUES (arrow_cast('a quick test', 'Utf8View')), (NULL), ('')) AS v(t)").await?;
        assert_eq!(got[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>(), &Int64Array::from(vec![Some(3), None, Some(0)]));
        assert_eq!(got[0].column(1).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("A QUICK TEST"), None, Some("")]);
        let got = run("SELECT count(*) AS n, sum(i) AS s FROM series(2500)").await?;
        assert_eq!(got[0].column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 2500 * 2501 / 2, "a table function's rows, every batch");
        let got = run("SELECT word FROM words_of('to be or not') WHERE place > 2 ORDER BY place").await?;
        assert_eq!(got[0].column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("or"), Some("not")]);
        assert!(run("SELECT * FROM series(2500) LIMIT 3").await?.iter().map(|b| b.num_rows()).sum::<usize>() == 3, "a query that stops reading lets the call go");
        let e = run("SELECT boom(1)").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), crate::codes::words(&e)), ("38000", "words's boom: boom always fails".to_string()));
        uninstall(&lake, "words", false).await?;
        assert!(run("SELECT word_count('a b')").await.is_err(), "uninstalled: no such function");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A file format an installed extension adds (step 15-6, `tests/extensions/csvw`) is read as the built-in formats are: by
    /// a path's ending, by `read_csvw(…)` with its own options, a folder's files of it, a file of many pieces; its rows are the
    /// built-in CSV reader's. A compressed name, an option it doesn't take, and once uninstalled its ending, are refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_extensions_file_format_reads_as_the_built_in_ones() -> Result<()> {
        /// One statement as `pondra sql` runs it (`cli.rs`), for a caller that is the program that started the node or not.
        async fn run(lake: &Lake, owner: bool, sql: &str) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
            let node = &crate::auth::Principal::node().scope;
            crate::ext::scope(owner, async { // (the whole statement, its front's rewrites too, as a door scopes it: `statement::sql`)
                let expanded = crate::routines::expand(lake, sql, node).await?;
                let planned = crate::sys::planned(&expanded)?;
                anyhow::Ok(crate::engine::with_files(crate::query::session_for(lake, &expanded, "", None, node).await?).sql(&planned).await?.collect().await?)
            })
            .await
        }
        const CSVW: &[u8] = include_bytes!("../tests/fixtures/extensions/csvw-0.1.wasm");
        let dir = std::env::temp_dir().join(format!("pondra-formats-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true");
        let record = keep(&lake, "csvw", "/data/csvw-0.1.wasm", None, Grants::default(), CSVW.to_vec(), "").await?;
        assert_eq!(record.file_formats[0].name, "csvw");
        install(&lake, "csvw", record).await?;
        let sales = b"id,name,amount\n1,ann,2.5\n2,\"bo, jr\",3\n3,cy,\n".to_vec();
        for name in ["sales.csvw", "sales.csv", "parts/a.csvw", "parts/b.csvw"] {
            lake.put(&format!("files/{name}"), sales.clone()).await?;
        }
        lake.put("files/semi.csvw", b"1;x\n2;y\n".to_vec()).await?;
        // (a file of more than one piece: 8 MiB each)
        let big: String = (0..600_000).map(|i| format!("{i},row {i}\n")).collect();
        assert!(big.len() > 8 << 20);
        lake.put("files/big.csvw", format!("n,label\n{big}").into_bytes()).await?;
        let int = |b: &[datafusion::arrow::record_batch::RecordBatch], c: usize| datafusion::arrow::compute::cast(b[0].column(c), &datafusion::arrow::datatypes::DataType::Int64).unwrap().as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap().value(0);
        let got = run(&lake, false, "SELECT sum(id) AS s, count(*) AS n, count(amount) AS a FROM 'sales.csvw'").await?;
        assert_eq!((int(&got, 0), int(&got, 1), int(&got, 2)), (6, 3, 2), "by its ending");
        let got = run(&lake, false, "SELECT count(*) AS n FROM (SELECT * FROM 'sales.csvw' EXCEPT SELECT * FROM 'sales.csv') AS d").await?;
        assert_eq!(int(&got, 0), 0, "the built-in reader's rows");
        let typed = run(&lake, false, "SELECT * FROM read_csvw('sales.csvw')").await?;
        assert_eq!(typed[0].schema(), run(&lake, false, "SELECT * FROM 'sales.csv'").await?[0].schema(), "and its types");
        let got = run(&lake, false, "SELECT column_1 AS n FROM read_csvw('semi.csvw', delim => ';', header => 'false') WHERE column_2 = 'y'").await?;
        assert_eq!(int(&got, 0), 2, "its own options");
        let got = run(&lake, false, "SELECT count(*) AS n FROM read_csvw('parts/')").await?;
        assert_eq!(int(&got, 0), 6, "a folder's files of the format");
        let got = run(&lake, false, "SELECT count(*) AS n, sum(n) AS s FROM 'big.csvw'").await?;
        assert_eq!((int(&got, 0), int(&got, 1)), (600_000, 599_999 * 600_000 / 2), "a file of many pieces");
        let e = run(&lake, false, "SELECT * FROM read_csvw('sales.csvw', bogus => 'x')").await.unwrap_err();
        assert!(format!("{e:#}").contains("read_csvw has no option bogus"), "{e:#}");
        let e = run(&lake, false, "SELECT * FROM 'sales.csvw.gz'").await.unwrap_err();
        assert!(format!("{e:#}").contains("csvw files are read as they are, not compressed"), "{e:#}");
        // COPY … TO writes the format through the part (15-6b): a file by its ending, a folder, PARTITION_BY folders, and its
        // own options; each read back as written.
        let out = std::env::temp_dir().join(format!("pondra-formats-out-{}", uuid::Uuid::new_v4())); // (beside the lake: its own files aren't COPY's)
        let copy = |sql: String, to: String, options: &[(&str, &str)]| {
            let options: std::collections::BTreeMap<String, String> = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            let (lake, node) = (&lake, crate::auth::Principal::node().scope);
            async move { crate::ext::scope(true, async { crate::copy::copy_to(lake, &sql, &to, &options, &crate::spmd::Over { nodes: vec![], live: 1 }, "", &node).await }).await }
        };
        let o = |p: &str| format!("{}/{p}", out.display());
        let lf = |p: &str| format!("{}/files/{p}", dir.display()); // (the lake's files by their paths: an owner's relative name is its own disk's)
        let said = copy(format!("SELECT * FROM '{}'", lf("sales.csv")), o("one.csvw"), &[]).await?;
        assert_eq!(said["copied"], 3, "{said}");
        assert_eq!(std::fs::read_to_string(out.join("one.csvw"))?.lines().next(), Some("id,name,amount"), "a header, as the built-in writer's");
        let got = run(&lake, true, &format!("SELECT count(*) AS n FROM (SELECT * FROM '{}' EXCEPT SELECT * FROM '{}') AS d", o("one.csvw"), lf("sales.csv"))).await?;
        assert_eq!(int(&got, 0), 0, "read back as written");
        copy(format!("SELECT * FROM '{}'", lf("big.csvw")), o("many/"), &[("format", "csvw")]).await?;
        let got = run(&lake, true, &format!("SELECT count(*) AS n, sum(n) AS s FROM read_csvw('{}')", o("many/"))).await?;
        assert_eq!((int(&got, 0), int(&got, 1)), (600_000, 599_999 * 600_000 / 2), "a folder of the format's files");
        copy(format!("SELECT id, name, amount, id % 2 AS odd FROM '{}'", lf("sales.csv")), o("parted/"), &[("format", "csvw"), ("partition_by", "odd"), ("delim", ";")]).await?;
        assert!(std::fs::read_dir(out.join("parted"))?.count() == 2, "a folder a value");
        let got = run(&lake, true, &format!("SELECT sum(id) AS s FROM read_csvw('{}', delim => ';') WHERE odd = 1", o("parted/"))).await?;
        assert_eq!(int(&got, 0), 4, "its own options, by value");
        // (past MOST_OPEN, two in tests, the rows of a partition go to files beside its first: all 600,000 read back)
        copy(format!("SELECT n, label, n % 3 AS third FROM '{}'", lf("big.csvw")), o("thirds/"), &[("format", "csvw"), ("partition_by", "third")]).await?;
        assert!(std::fs::read_dir(out.join("thirds"))?.count() == 3, "a folder a value");
        let files = std::fs::read_dir(out.join("thirds"))?.map(|d| Ok::<_, std::io::Error>(std::fs::read_dir(d?.path())?.count())).sum::<std::io::Result<usize>>()?;
        assert!(files > 3, "more files than values: {files}");
        let got = run(&lake, true, &format!("SELECT count(*) AS n, sum(n) AS s FROM read_csvw('{}')", o("thirds/"))).await?;
        assert_eq!((int(&got, 0), int(&got, 1)), (600_000, 599_999 * 600_000 / 2), "every row, in the files beside");
        let e = copy("SELECT 1 AS a".into(), o("x.csvw"), &[("delimiter", ";")]).await.unwrap_err();
        assert!(format!("{e:#}").contains("delimiter isn't csvw's option (delim, header"), "{e:#}");
        let e = copy("SELECT 1 AS a".into(), o("x.csvw.gz"), &[]).await.unwrap_err();
        assert!(format!("{e:#}").contains("not compressed"), "{e:#}");
        uninstall(&lake, "csvw", false).await?;
        let e = run(&lake, false, "SELECT * FROM 'sales.csvw'").await.unwrap_err();
        assert!(format!("{e:#}").contains("which format?"), "uninstalled: {e:#}");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&out);
        Ok(())
    }

    /// An aggregate over 140,000 groups (more than two slices of its finish) answers each group as the built-in one does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_aggregate_finishes_many_groups_a_slice_at_a_time() -> Result<()> {
        /// One statement as `pondra sql` runs it (`cli.rs`), for a caller that is the program that started the node or not.
        async fn run(lake: &Lake, owner: bool, sql: &str) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
            let node = &crate::auth::Principal::node().scope;
            crate::ext::scope(owner, async { // (the whole statement, its front's rewrites too, as a door scopes it: `statement::sql`)
                let expanded = crate::routines::expand(lake, sql, node).await?;
                let planned = crate::sys::planned(&expanded)?;
                anyhow::Ok(crate::engine::with_files(crate::query::session_for(lake, &expanded, "", None, node).await?).sql(&planned).await?.collect().await?)
            })
            .await
        }
        const FOLDS: &[u8] = include_bytes!("../tests/fixtures/extensions/folds-0.1.wasm");
        let dir = std::env::temp_dir().join(format!("pondra-aggregates-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true");
        let record = keep(&lake, "folds", "/data/folds-0.1.wasm", None, Grants::default(), FOLDS.to_vec(), "").await?;
        install(&lake, "folds", record).await?;
        let int = |b: &[datafusion::arrow::record_batch::RecordBatch], c: usize| datafusion::arrow::compute::cast(b[0].column(c), &datafusion::arrow::datatypes::DataType::Int64).unwrap().as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap().value(0);
        let got = run(&lake, false, "SELECT count(*) AS n, sum(CASE WHEN abs(a - b) < 1e-9 THEN 1 ELSE 0 END) AS same FROM (SELECT g, geo_mean(x) AS a, exp(avg(ln(x))) AS b FROM (SELECT v % 140000 AS g, CAST(v % 7 + 1 AS DOUBLE) AS x FROM range(280000) AS t(v)) AS r GROUP BY g) AS d").await?;
        assert_eq!((int(&got, 0), int(&got, 1)), (140_000, 140_000), "every group's geo_mean is the built-in one's");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
