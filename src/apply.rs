//! Plan and apply (ADR-047 §4): a project, files that say what every object is, made true in a
//! database; and a database written out as such files (`export`).
//!
//! - **A project** is files: `pondra.toml` (its name, and each environment's values and attached
//!   catalogs), `objects/**/*.sql` (definitions in any layout, several to a file), `migrations/*.sql`
//!   (one-off steps, each run once in each database, in name order, after what is added and before
//!   what is replaced: a backfill finds its new column, a rename makes a table match again) and
//!   `tests/*.sql` (queries: any row back is a failure). The command line sends the folder;
//!   `CALL plan('files/sales')` reads one kept in the workspace.
//! - **The plan** compares each object the project declares with the database: its fingerprint (its
//!   statement's tokens, comments, spacing and case aside, with the values bound into it) against
//!   what the last apply recorded, and against the object as the database has it now (`export`'s
//!   statement for it). A table is compared column by column: columns added at the end become
//!   `ADD COLUMN`, widened ones `ALTER COLUMN … TYPE`, changed options `ALTER TABLE … SET`; a column
//!   gone, renamed, moved or narrowed, or another key, is refused with the migration to write.
//!   Anything else that changed is made again (`CREATE OR REPLACE`), a materialized view with what
//!   follows it. An object no longer declared is kept, unless the apply prunes.
//! - **An apply** carries out the plan it was shown (refused if the database changed since), one at a
//!   time per database (`dl`, kept fresh while it runs), each statement as the caller under its own
//!   part of the apply's job, then the tests. Each is an entry `dp/<n>` (`pondra.applies`), each
//!   migration once `dm/<project>/<file>`, and its files are kept under `files/.deploys/<n>/`. Run
//!   again, an apply finds nothing to do: that is also how one that stopped half way is finished.
//!   The stored keys and folder keep the old word, deploy (`dl`, `dp/`, `dm/`, `files/.deploys/`, the
//!   job ids): they are the lake's format, so a rename must not move them.
//! - **One owner per object**: an apply refuses to change an object another project's apply made.
//!   In a branch, the tasks an apply makes start suspended, as the branch's own did (ADR-047 §3).

use crate::objects::{ident, materialized_sql, name_sql as quoted, routine_sql, sql_type, table_sql, task_sql}; // (`SHOW CREATE`'s statements: an export reads as it does)
use crate::answer::Answer;
use crate::routines::Who;
use crate::app::App;
use crate::branch::{Identity, BRANCH_ENV, IDENTITY}; // (what a database is: `branch` keeps it, as a clone makes it)
use crate::store::{json, Lake, TableMeta};
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::tokenizer::Token;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::{BTreeMap, HashMap};

const LOCK: &str = "dl"; // (the apply under way: its number and when it last said it was alive. A stored key keeps the old word: the lake's format is its name)
const STALE_MS: u64 = 120_000;
// (stored keys keep the old word, deploy: "dp" and "dm" are the lake's format, and a rename must not move them)
fn record_key(n: u64) -> String { format!("dp/{n:010}") }
pub(crate) fn migration_key(project: &str, file: &str) -> String { format!("dm/{project}/{file}") }

/// The `project` extension (a project's plans, applies and migrations), as the registry knows it: its catalog records.
pub static PROJECT: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "project",
    requires: &[],
    register: |r| r.section_mut::<crate::records::Prefixes>().add(PREFIXES),
};

/// A project's records in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: "dp/", owner: "apply", holds: "each apply of a project, by number (record_key)" },
    crate::records::Prefix { prefix: "dm/", owner: "apply", holds: "the migrations a project has run (migration_key)" },
    crate::records::Prefix { prefix: LOCK, owner: "apply", holds: "the apply under way, and when it last said it was alive" },
    crate::records::Prefix { prefix: IDENTITY, owner: "apply", holds: "which environment the database is, and the ones it may never be" },
];

/// The one rule for a database's environment: `asked` (the env an apply names) is bound by the first apply, and
/// refused for another. `Ok(None)`: nothing to bind. Pure: `ask` checks it, `keep` binds it under the lock.
fn bind(db: &str, have: Option<&Identity>, asked: Option<&str>, by: &str, now: u64) -> Result<Option<Identity>> {
    let Some(asked) = asked else { return Ok(None) };
    if let Some(env) = have.and_then(|h| h.env.as_deref()) {
        if env.eq_ignore_ascii_case(asked) {
            return Ok(None);
        }
        return Err(crate::codes::coded("42501", format!("permission denied: {db} is {env}'s database (its first apply named it), so an apply here can't name env => '{asked}': apply {asked} to its own database")));
    }
    if have.is_some_and(|h| h.not.iter().any(|n| n.eq_ignore_ascii_case(asked))) {
        return Err(crate::codes::coded("42501", format!("permission denied: {db} was cloned from {asked}'s database, so it is never {asked}: apply it as its own environment (a branch's is {BRANCH_ENV}), and {asked} to its own database")));
    }
    let id = have.map_or_else(|| uuid::Uuid::new_v4().simple().to_string(), |h| h.id.clone());
    let not = have.map(|h| h.not.clone()).unwrap_or_default();
    Ok(Some(Identity { id, env: Some(asked.to_string()), not, at_ms: now, by: by.into() }))
}

/// What is asked of a project: `POST /plan`, `/apply`, `/test`, `/status` and `/capture` (`CALL plan`, `CALL
/// apply`, `CALL status`; capture writes files, so only the command line and `POST /capture` ask it).
#[derive(Clone, Copy, PartialEq)]
pub enum Verb {
    Plan,
    Apply,
    Test,
    Status,
    Capture,
}

/// An apply, plan or test asked for: the project's files, as the command line sends them.
#[derive(Deserialize, Default)]
pub struct Ask {
    pub files: BTreeMap<String, String>, // its path in the project → its text
    #[serde(default)]
    pub env: Option<String>, // whose `[env.…]` values and attached catalogs
    #[serde(default)]
    pub commit: Option<String>, // git's, when the project is in git
    #[serde(default)]
    pub secrets: BTreeMap<String, String>, // `$name` values from the applying machine: bound, never kept
    #[serde(default)]
    pub test: bool, // an apply's: its tests after it
    #[serde(default)]
    pub prune: bool, // drop what the project no longer declares
    #[serde(default)]
    pub plan: Option<String>, // an apply's: the plan it showed, refused if that is no longer the plan
    #[serde(default)]
    pub names: Vec<String>, // a capture's: the objects it writes (none: all of them)
    #[serde(default)]
    pub kind: Option<String>, // what this apply is, as the caller says: release, hotfix or emergency
    #[serde(default)]
    pub tag: Option<String>, // the release's tag
    #[serde(default)]
    pub run: Option<String>, // a link to the CI run that sent it
    #[serde(default)]
    pub change: Option<String>, // a change reference: a pull request or ticket
    #[serde(default)]
    pub reason: Option<String>, // why, in the caller's words: an emergency's (E10)
}

#[derive(Deserialize, Default)]
struct Toml {
    #[serde(default)]
    project: Section,
    #[serde(default)]
    env: BTreeMap<String, Env>,
}

#[derive(Deserialize, Default)]
struct Section {
    #[serde(default)]
    name: String,
}

#[derive(Deserialize, Default)]
struct Env {
    #[serde(default)]
    values: BTreeMap<String, toml::Value>,
    #[serde(default)]
    attach: BTreeMap<String, Attach>,
    #[serde(default)]
    protected: bool, // (its database is protected once an apply has made it true: `protect.rs`)
}

#[derive(Deserialize, Clone)]
struct Attach {
    url: String,
    #[serde(default, rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    read_only: bool, // ATTACH's READ_ONLY
    #[serde(default)]
    endpoint: Option<String>, // ATTACH's ENDPOINT (TYPE iceberg's)
}

/// The ATTACH that makes an environment's attachment: its url, then the options it sets (as ATTACH takes them).
fn attach_sql(name: &str, a: &Attach) -> String {
    let mut opts: Vec<String> = vec![];
    if let Some(t) = &a.kind {
        opts.push(format!("TYPE {t}"));
    }
    if a.read_only {
        opts.push("READ_ONLY".into());
    }
    if let Some(e) = &a.endpoint {
        opts.push(format!("ENDPOINT '{}'", e.replace('\'', "''")));
    }
    let head = format!("ATTACH '{}' AS {}", a.url.replace('\'', "''"), quoted(name));
    if opts.is_empty() {
        head
    } else {
        format!("{head} ({})", opts.join(", "))
    }
}

/// What an apply makes: an object of the registry's (`objects::all_kinds`: its word and its order), or what
/// pondra.toml and GRANTs say, which aren't objects.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Kind {
    Object(&'static crate::objects::Kind),
    Attach,
    Grant,
}

impl PartialEq for Kind {
    fn eq(&self, other: &Kind) -> bool { self.word() == other.word() }
}

impl Eq for Kind {}

impl Kind {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Kind::Object(k) => k.name,
            Kind::Attach => "attach",
            Kind::Grant => "grant",
        }
    }

    /// The kind a word names, if a project may declare it.
    pub(crate) fn of(word: &str) -> Option<Kind> {
        match word {
            "attach" => Some(Kind::Attach),
            "grant" => Some(Kind::Grant),
            _ => crate::objects::kind(word).filter(|k| k.project.is_none()).map(Kind::Object),
        }
    }

    /// A kind by a word this file uses (the registry has it, and a project declares it).
    fn named(word: &str) -> Kind { Kind::of(word).expect("a kind a project declares") }

    pub(crate) fn is(self, word: &str) -> bool { self.word() == word }

    /// The order things are made in: what others name first.
    fn rank(self) -> u8 {
        match self {
            Kind::Object(k) => k.order,
            Kind::Attach => 3, // (with secrets: before the tables that may read a database)
            Kind::Grant => 10, // (last: a grant names what the others made)
        }
    }

    /// The statement that takes one away (`--prune`).
    fn drop(self, name: &str) -> String {
        match self {
            Kind::Grant => revoke(&format!("GRANT {name}")),
            Kind::Attach => format!("DETACH {}", quoted(name)),
            Kind::Object(_) => format!("DROP {} {}", self.word().to_uppercase(), quoted(name)),
        }
    }
}

/// An object a project declares: its statement as written, and its fingerprint.
#[derive(Clone)]
pub(crate) struct Declared {
    pub(crate) kind: Kind,
    pub(crate) name: String,
    pub(crate) sql: String,
    pub(crate) file: String,
    pub(crate) print: String,
}

impl Declared {
    pub(crate) fn key(&self) -> String { key(self.kind, &self.name) }
}

pub(crate) fn key(kind: Kind, name: &str) -> String { format!("{} {name}", kind.word()) }

/// What a project's files say, for one environment.
pub(crate) struct Project {
    pub(crate) name: String,
    pub(crate) objects: Vec<Declared>,
    pub(crate) migrations: Vec<(String, String)>, // (file, text), in name order
    seeds: Vec<(String, String)>, // (file, text): rows a new database starts with, in name order
    tests: Vec<(String, String)>,
    pub(crate) values: HashMap<String, Value>,
    protect: bool, // (the chosen environment's `protected`: the apply protects the database)
}

impl Project {
    /// Whether `k`, an object of the database, is in a schema the project's objects are in: what its
    /// migrations could have changed. Another schema's objects, an empty schema and roles aren't.
    pub(crate) fn holds(&self, k: &str) -> bool {
        let (word, name) = split_key(k);
        let schema = |kind: Kind, name: &str| match kind {
            Kind::Object(k) if matches!(k.family, "relation" | "routine" | "task" | "type") => Some(name.split_once('.').map_or(crate::text::PUBLIC, |(s, _)| s).to_string()),
            _ => None,
        };
        let Some(theirs) = Kind::of(word).and_then(|kind| schema(kind, name)) else { return false };
        self.objects.iter().any(|d| schema(d.kind, &d.name).as_ref() == Some(&theirs) || (d.kind.is("schema") && d.name == theirs))
    }
}

/// A file under `objects/` that comes in 1.1, which 0.80 refuses by name (`project`): YAML (a pipeline or a dashboard) and
/// Python (a pipeline). Its words, or None. The gatherers list one by its name with no text, so it is never skipped
/// silently, and a project that holds one doesn't change meaning when 1.1 reads it.
pub(crate) fn later_object(path: &str) -> Option<&'static str> {
    match path.strip_prefix("objects/")?.rsplit_once('.')?.1 {
        "yaml" | "yml" => Some("pipelines and dashboards in YAML come in 1.1"),
        "py" => Some("pipelines in Python come in 1.1"),
        _ => None,
    }
}

pub(crate) fn project(ask: &Ask) -> Result<Project> {
    if let Some((path, what)) = ask.files.keys().find_map(|p| Some((p, later_object(p)?))) {
        return Err(crate::codes::coded("0A000", format!("{path}: {what}; until then a project's objects are .sql files")));
    }
    let toml: Toml = match ask.files.get("pondra.toml") {
        Some(t) => toml::from_str(t).context("pondra.toml")?,
        None => Toml::default(),
    };
    ensure!(!toml.project.name.is_empty(), "pondra.toml says the project's name: [project] name = \"sales\" (pondra init writes one)");
    ensure!(toml.project.name.chars().all(|c| c.is_alphanumeric() || "_-".contains(c)), "a project's name is letters, digits, _ and -");
    if let Some(e) = ask.env.as_ref().filter(|e| !toml.env.contains_key(*e)) {
        // (the CLI sends only a declared name: `project::section`)
        let list = if toml.env.is_empty() { "none".to_string() } else { toml.env.keys().cloned().collect::<Vec<_>>().join(", ") };
        return Err(crate::codes::coded("22023", format!("env '{e}' isn't in pondra.toml, which declares {list}: name one of them, or add [env.{e}]")));
    }
    let env = match &ask.env {
        Some(e) => toml.env.get(e),
        None => None,
    };
    let values: HashMap<String, Value> = env.map(|e| e.values.iter().map(|(k, v)| Ok((k.clone(), serde_json::to_value(v)?))).collect::<Result<_>>()).transpose()?.unwrap_or_default();
    let mut objects = vec![];
    for (name, a) in env.map(|e| e.attach.clone()).unwrap_or_default() {
        let sql = attach_sql(&name, &a);
        objects.push(Declared { kind: Kind::Attach, name: name.clone(), print: fingerprint(&sql, &values, &ask.secrets), sql, file: "pondra.toml".into() });
    }
    let mut seen: HashMap<String, String> = HashMap::new();
    for (path, text) in &ask.files {
        if !path.starts_with("objects/") || !path.ends_with(".sql") {
            continue;
        }
        for sql in crate::routines::split(text) {
            let Some((kind, name)) = head(&sql).with_context(|| format!("{path}: {}", first_line(&sql)))? else { continue };
            // (an export made before M17b wrote a kept view's way as `refresh = …`, refused now since the way comes from its
            // query: read as its new form, as UNDROP reads one, so an old export still applies: 12-11 audit L3)
            let sql = if kind.is("materialized view") { crate::undrop::unasked(&sql) } else { sql };
            let d = Declared { kind, name, print: fingerprint(&sql, &values, &ask.secrets), sql: sql.trim().trim_end_matches(';').trim_end().to_string(), file: path.clone() };
            if let Some(other) = seen.insert(d.key(), path.clone()) {
                bail!("{} is declared twice: in {other} and in {path}", d.key());
            }
            objects.push(d);
        }
    }
    let of = |dir: &str| ask.files.iter().filter(|(p, _)| p.starts_with(dir) && p.ends_with(".sql") && !p[dir.len()..].contains('/')).map(|(p, t)| (p[dir.len()..].to_string(), t.clone())).collect::<Vec<_>>();
    let protect = env.is_some_and(|e| e.protected);
    Ok(Project { name: toml.project.name, objects: ordered(objects), migrations: of("migrations/"), seeds: of("seeds/"), tests: of("tests/"), values, protect })
}

fn first_line(sql: &str) -> String { sql.trim().lines().next().unwrap_or_default().chars().take(80).collect() }

/// The kinds a project declares, as the registry lists them (those it doesn't refuse).
fn declarable() -> String { crate::objects::all_kinds().filter(|k| k.project.is_none()).map(|k| k.name).collect::<Vec<_>>().join(", ") }

/// What a statement in `objects/` makes, and its name inside the database. None: nothing (a
/// comment alone).
pub(crate) fn head(sql: &str) -> Result<Option<(Kind, String)>> {
    let Some(tokens) = crate::text::tokens(sql) else { bail!("not SQL the plan can read") };
    let solid = tokens.solid_refs();
    if solid.is_empty() {
        return Ok(None);
    }
    let word = |i: usize| match solid.get(i) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_lowercase(),
        _ => String::new(),
    };
    let mut i = 0;
    match word(0).as_str() {
        "grant" => {
            ensure!(!(0..solid.len()).any(|i| matches!((word(i).as_str(), word(i + 1).as_str()), ("on", "share") | ("to", "recipient"))), "{}", crate::objects::kind("share").and_then(|k| k.project).unwrap_or_default());
            return Ok(Some((Kind::Grant, sql.trim().trim_end_matches(';')[5..].split_whitespace().collect::<Vec<_>>().join(" ")))); // (named by what it grants: `SELECT ON TABLE t TO analyst`)
        }
        "create" => i += 1,
        "attach" => bail!("an attached lake or catalog is each environment's: [env.prod] attach.events = {{ type = \"kafka\", url = \"…\" }} in pondra.toml"),
        _ => bail!("objects/ holds what objects are (CREATE …, GRANT …); the rows a new database starts with go in seeds/, one-off changes in migrations/"),
    }
    if word(i) == "or" && word(i + 1) == "replace" {
        i += 2;
    }
    ensure!(!matches!(word(i).as_str(), "temp" | "temporary"), "a temporary object is a session's, not a project's");
    // The registry says what a project can't declare, and why (`objects::Kind::project`). (By the
    // statement's word: a kind of two words, `materialized view`, is one a project declares.)
    if let Some(why) = crate::objects::kind(&word(i)).and_then(|k| k.project) {
        bail!("{why}");
    }
    let kind = match (word(i).as_str(), word(i + 1).as_str()) {
        ("materialized", "view") => {
            i += 1;
            Kind::named("materialized view")
        }
        ("external", "table") => {
            i += 1;
            Kind::named("view") // (a view of files: `CREATE EXTERNAL TABLE`)
        }
        ("unique", "index") => bail!("a UNIQUE goes in its table's statement (UNIQUE (a, b)), so a project keeps it with the table"),
        (w, _) => match Kind::of(w).filter(|k| matches!(k, Kind::Object(_))) {
            Some(kind) => kind,
            None => bail!("CREATE {}: a project declares {} and grants", w.to_uppercase(), declarable()),
        },
    };
    i += 1;
    if word(i) == "if" && word(i + 1) == "not" && word(i + 2) == "exists" {
        i += 3;
    }
    let (parts, last) = dotted(&solid, i)?;
    let name = if kind.is("index") {
        // (an index is in its table's schema: its name is the table's, and the table comes after ON)
        ensure!(parts.len() == 1, "an index is named without a schema: it is in its table's");
        ensure!(word(last + 1) == "on", "a project names an index as CREATE INDEX name ON table (column)");
        let table = dotted(&solid, last + 2)?.0;
        ensure!(table.len() <= 2, "{}: a project names objects without their database (sales.orders), as each environment is one", table.join("."));
        crate::text::join(if table.len() == 2 { table[0].as_str() } else { crate::text::PUBLIC }, &parts[0])
    } else {
        match &parts[..] {
            [t] => t.clone(),
            [s, t] if !kind.is("schema") => crate::text::join(s, t),
            _ => bail!("{}: a project names objects without their database (sales.orders), as each environment is one", parts.join(".")),
        }
    };
    Ok(Some((kind, name)))
}

/// A name's parts from token `at` (`sales.orders` is two), and the token its last part is at.
fn dotted(solid: &[&Token], at: usize) -> Result<(Vec<String>, usize)> {
    let (mut parts, mut i) = (vec![], at);
    loop {
        match solid.get(i) {
            Some(Token::Word(w)) => parts.push(if w.quote_style.is_some() { w.value.clone() } else { w.value.to_lowercase() }),
            _ => bail!("its name is missing"),
        }
        match solid.get(i + 1) {
            Some(Token::Period) => i += 2,
            _ => return Ok((parts, i)),
        }
    }
}

/// A statement's fingerprint: its tokens, comments, spacing, case, `OR REPLACE`, `IF NOT EXISTS` and
/// a last `;` aside, with each `$name` the value it will be given (a secret's as its hash, so the
/// fingerprint never holds it).
pub(crate) fn fingerprint(sql: &str, values: &HashMap<String, Value>, secrets: &BTreeMap<String, String>) -> String {
    let Some(tokens) = crate::text::tokens(sql) else {
        return crate::users::sha256(&sql.split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase());
    };
    let mut out: Vec<String> = vec![];
    for t in tokens.solid_refs() {
        out.push(match t {
            Token::Word(w) if w.quote_style.is_none() => w.value.to_lowercase(),
            Token::Placeholder(p) => {
                let name = p.trim_start_matches('$');
                match (secrets.get(name), values.get(name)) {
                    (Some(s), _) => format!("'secret:{}'", crate::users::sha256(s)),
                    (_, Some(v)) => v.to_string(),
                    _ => p.clone(),
                }
            }
            t => t.to_string(),
        });
    }
    while out.last().is_some_and(|t| t == ";") {
        out.pop();
    }
    let mut text = out.join(" ");
    for (from, to) in [("create or replace ", "create "), (" if not exists ", " ")] {
        text = text.replacen(from, to, 1);
    }
    crate::users::sha256(&text)
}

/// Each kind in its turn; tables after the tables they reference, and views and materialized views after those they read
/// (as written when they don't name each other).
fn ordered(mut all: Vec<Declared>) -> Vec<Declared> {
    all.sort_by_key(|d| d.kind.rank()); // (stable: as written within a kind)
    after_what_it_mentions(after_what_it_mentions(all, "table"), "view")
}

/// The objects of kind `word` in their turn, each after those of its kind that it mentions (as written when they don't name
/// each other), in the place that kind has among the others.
fn after_what_it_mentions(all: Vec<Declared>, word: &str) -> Vec<Declared> {
    let rank = Kind::named(word).rank();
    let (mut out, mut group): (Vec<Declared>, Vec<Declared>) = all.into_iter().partition(|d| d.kind.rank() != rank);
    let at = out.iter().position(|d| d.kind.rank() > rank).unwrap_or(out.len());
    let mut done: Vec<Declared> = vec![];
    while !group.is_empty() {
        let names: Vec<String> = group.iter().map(|v| v.name.clone()).collect();
        let ready = group.iter().position(|v| !names.iter().any(|n| *n != v.name && mentions(&v.sql, n))).unwrap_or(0); // (a loop: as written)
        done.push(group.remove(ready));
    }
    out.splice(at..at, done);
    out
}

/// Does `sql` name `name` (as a whole word, its schema too)?
pub(crate) fn mentions(sql: &str, name: &str) -> bool {
    let (s, t) = crate::text::split(name);
    let lower = sql.to_lowercase();
    let whole = |n: &str| lower.match_indices(n).any(|(i, _)| {
        let before = lower[..i].chars().next_back();
        let after = lower[i + n.len()..].chars().next();
        !before.is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '.') && !after.is_some_and(|c| c.is_alphanumeric() || c == '_')
    });
    if s == crate::text::PUBLIC { whole(t) } else { whole(&format!("{s}.{t}")) }
}

/// The tables and views a migration renames, as (from, to): `to` in `from`'s schema when written without
/// one, as `ALTER TABLE … RENAME TO` does (`ddl::rename`).
fn renames(sql: &str) -> Vec<(String, String)> {
    let mut out = vec![];
    for stmt in crate::routines::split(sql) {
        let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(&stmt) else { continue };
        for d in ds {
            let crate::ddl::Ddl::RenameTable { name, to, .. } = d else { continue };
            let (schema, table) = crate::text::split(&name);
            let to = match to.contains('.') {
                true => {
                    let (ts, tt) = crate::text::split(&to);
                    crate::text::join(ts, tt)
                }
                false => crate::text::join(schema, &to),
            };
            out.push((crate::text::join(schema, table), to));
        }
    }
    out
}

/// `GRANT … TO r` → `REVOKE … FROM r`.
fn revoke(sql: &str) -> String {
    let (sql, rows) = match crate::users::rows_of(sql) {
        Some((grant, rows)) => (grant.trim_end(), format!(" WHERE {rows}")), // (that grant's filter only: `REVOKE … WHERE`)
        None => (sql, String::new()),
    };
    let at = sql.to_lowercase().rfind(" to ").unwrap_or(sql.len());
    let body = sql.trim()[5..at.min(sql.trim().len())].trim();
    format!("REVOKE {body} FROM {}{rows}", sql[at..].trim()[2..].trim())
}

// ---------------------------------------------------------------- the database as files

/// A table as an apply left it: its folder, which a rename keeps, and each live column's stored name
/// with the name SQL gives it (a rename changes only the second). `status.rs` tells renames from
/// drops by them.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Shape {
    pub folder: String,
    pub columns: Vec<(String, String)>, // (stored, SQL's)
}

/// An object as the database has it: its statement as `export` writes it.
pub(crate) struct Current {
    pub(crate) sql: String,
    pub(crate) meta: Option<TableMeta>,
    pub(crate) shape: Option<Shape>, // (a table's only)
}

/// Every object of the lake a project could declare, by its key, as the statement that makes it. An own table (CREATE TABLE … USING iceberg,
/// I9e) is the project's too, as SHOW CREATE writes it (`USING iceberg`): nothing here reads its files.
pub(crate) async fn current(lake: &Lake) -> Result<BTreeMap<String, Current>> {
    let mut out = BTreeMap::new();
    let mut put = |kind: Kind, name: &str, sql: String, meta: Option<TableMeta>, shape: Option<Shape>| {
        out.insert(key(kind, name), Current { sql, meta, shape });
    };
    for s in crate::ddl::schemas(lake).await?.into_iter().filter(|s| s != crate::text::PUBLIC) {
        put(Kind::named("schema"), &s, format!("CREATE SCHEMA {}", ident(&s)), None, None);
    }
    let materialized: BTreeMap<String, crate::views::View> = lake.cat.scan::<crate::views::View>("v/", "v0").await?.into_iter().map(|(k, v)| (k[2..].to_string(), v)).collect();
    // (a materialized view kept by another record, a topic's feed: its table is that view's, not a table of its own)
    let kept = crate::objects::kept_views(lake).await?;
    for (k, meta) in lake.cat.scan::<TableMeta>("t/", "t0").await? {
        let name = &k[2..];
        // (a window view's _final is made with it, views::kept_table: a table named so beside any other view is the project's own)
        let made = |n: &str| materialized.contains_key(n) || kept.contains_key(n) || n.strip_suffix("_final").is_some_and(|v| materialized.get(v).and_then(|w| crate::views::kept_table(v, w)).as_deref() == Some(n));
        if crate::sys::hidden(name) || made(name) || meta.outside.is_some() {
            continue;
        }
        let m = meta.logical();
        let shape = Shape { folder: meta.folder(name).to_string(), columns: meta.live().map(|(s, n, _)| (s.to_string(), n.to_string())).collect() };
        put(Kind::named("table"), name, table_sql(&quoted(name), &m), Some(m), Some(shape));
    }
    for (k, s) in lake.cat.scan::<crate::seq::Sequence>("sq/", "sq0").await? {
        if s.owned.is_none() {
            // (an identity column's goes with its table, as its statement says)
            put(Kind::named("sequence"), &k[3..], crate::seq::create_sql(&quoted(&k[3..]), &s), None, None);
        }
    }
    for (k, i) in lake.cat.scan::<crate::index::Index>("ix/", "ix0").await? {
        let meta = lake.cat.get::<TableMeta>(&crate::store::table_key(&i.table)).await?;
        let sql = crate::index::create_sql(&ident(crate::text::split(&k[3..]).1), &quoted(&i.table), &i, meta.as_ref());
        put(Kind::named("index"), &k[3..], sql, None, None);
    }
    for (k, t) in lake.cat.scan::<crate::types::Type>("ty/", "ty0").await? {
        put(Kind::named("type"), &k[3..], crate::types::create_sql(&quoted(&k[3..]), &t), None, None);
    }
    for (name, v) in &materialized {
        let meta = lake.cat.get::<TableMeta>(&crate::store::table_key(name)).await?;
        put(Kind::named("materialized view"), name, materialized_sql(&quoted(name), v, meta.as_ref()), None, None);
    }
    for (name, k) in &kept {
        if let Some((sql, _)) = k.written(&quoted(name)) {
            put(Kind::named("materialized view"), name, sql, None, None);
        }
    }
    for (k, v) in lake.cat.scan::<crate::ddl::StoredView>("q/", "q0").await? {
        let name = &k[2..];
        put(Kind::named("view"), name, format!("CREATE VIEW {}{} AS\n{}", quoted(name), crate::facts::in_list(&v.facts), crate::views::shown(v.sql.trim())), None, None);
    }
    for (name, r) in crate::routines::listed(lake).await?.iter() {
        let kind = match r.what() {
            "procedure" => Kind::named("procedure"),
            "macro" => Kind::named("macro"),
            _ => Kind::named("function"),
        };
        put(kind, name, routine_sql(&quoted(name), r), None, None);
    }
    for (name, t) in crate::runs::tasks(lake).await?.iter() {
        put(Kind::named("task"), name, task_sql(&quoted(name), t), None, None);
    }
    for (k, u) in lake.cat.scan::<crate::users::User>("u/", "u0").await? {
        let name = &k[2..];
        if u.login {
            continue; // (a user is the environment's, not the project's)
        }
        put(Kind::named("role"), name, format!("CREATE ROLE {}", ident(name)), None, None);
    }
    Ok(out)
}

/// The grants each role has, as statements (never compared: a grant is the project's once a
/// apply made it, and making it again changes nothing).
async fn grants(lake: &Lake) -> Result<Vec<String>> {
    use crate::users::On;
    let mut out = vec![];
    for (k, u) in lake.cat.scan::<crate::users::User>("u/", "u0").await? {
        if u.login {
            continue;
        }
        for g in &u.grants {
            let columns = if g.columns.is_empty() { String::new() } else { format!(" ({})", g.columns.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ")) };
            let on = match &g.on {
                On::Table(t) => format!("TABLE {}", quoted(t)),
                On::Schema(s) => format!("ALL TABLES IN SCHEMA {}", ident(s)),
                On::Lake if g.of_database() => format!("DATABASE {}", ident(&crate::ddl::lake_name(lake))), // (CLONE and APPLY: ADR-058)
                On::Lake => "ALL TABLES".into(),
                On::Secret(s) => format!("SECRET {}", ident(s)),
                On::Database(d) => format!("DATABASE {}", ident(d)), // (CLONE on a database attached here: the project's attachments are exported too)
                On::Object { kind, name } => format!("{} {}", kind.to_uppercase(), ident(name)), // (an extension's kind: `GRANT READ ON CONNECTION shop`)
            };
            let rows = g.rows.as_ref().map_or(String::new(), |r| format!(" WHERE {r}")); // (its filter on rows, as kept)
            out.push(format!("GRANT {}{columns} ON {on} TO {}{rows}", g.privilege, ident(&k[2..])));
        }
    }
    Ok(out)
}

fn text(s: &str) -> String { format!("'{}'", s.replace('\'', "''")) }

/// The file under `objects/` an object's statement goes in: schemas and roles have one file each, every
/// other object its table name's file, in its schema's folder (`objects/sales/orders.sql`).
pub(crate) fn path_of(word: &str, name: &str) -> String {
    match word {
        "schema" => "objects/schemas.sql".to_string(),
        "role" => "objects/access.sql".to_string(),
        _ => {
            let (s, t) = crate::text::split(name);
            if s == crate::text::PUBLIC { format!("objects/{t}.sql") } else { format!("objects/{s}/{t}.sql") }
        }
    }
}

/// The lake's objects as a project's files (`pondra export`): `pondra.toml`, a file per schema's
/// object under `objects/`, roles and their grants in `objects/access.sql`. Secrets stay out (their
/// values are the environment's), and so do users.
pub async fn export(lake: &Lake) -> Result<BTreeMap<String, String>> {
    let now = current(lake).await?;
    let mut files: BTreeMap<String, String> = BTreeMap::new();
    let mut add = |path: String, sql: &str| {
        let f = files.entry(path).or_default();
        if !f.is_empty() {
            f.push('\n');
        }
        f.push_str(sql.trim_end());
        f.push_str(";\n");
    };
    for (k, c) in &now {
        let (word, name) = split_key(k);
        add(path_of(word, name), &c.sql);
    }
    for g in grants(lake).await? {
        add("objects/access.sql".into(), &g);
    }
    let name = crate::ddl::lake_name(lake);
    let mut toml = format!("[project]\nname = \"{name}\"\n# server = \"https://pondra.example.com\"   # where the databases are (pondra serve --lakes)\n\n[env.{name}]\n# values = {{ min_order = 10 }}             # $name values its statements are given\n");
    for (n, a) in lake.cat.scan::<crate::ddl::Attachment>("a/", "a0").await?.into_iter().filter(|(_, a)| a.at.is_none()) {
        // (a database at a moment, `attach_at.rs`, is a database of this one's as it was: not an environment's)
        toml.push_str(&format!("attach.{} = {{ url = {} }}\n", &n[2..], serde_json::to_string(&a.dir)?));
    }
    files.insert("pondra.toml".into(), toml);
    Ok(files)
}

/// `GET /export`: this database as a project's files. It holds every routine's code, task's statement and grant,
/// so only whoever is shown code gets it (S27: `pondra diff` and `pondra export` as an admin, APPLY or CLONE ON
/// DATABASE); an attached database is `export_attached`'s.
pub async fn export_here(lake: &Lake, scope: &crate::rights::Scope) -> Result<BTreeMap<String, String>> {
    ensure!(scope.shows_code(), "permission denied: this database's export (its routines' code, tasks and grants) is an admin's, or needs APPLY or CLONE on it");
    export(lake).await
}

/// `GET /export?database=prod`: a database attached here, as a project's files. `pondra diff` compares a branch
/// with its base this way when the base is on another server (ADR-058). Its objects are what a clone of it holds,
/// so CLONE on it is enough.
pub async fn export_attached(lake: &Lake, name: &str, scope: &crate::rights::Scope) -> Result<BTreeMap<String, String>> {
    ensure!(scope.clones_of(name), "permission denied: {name}'s objects are read here with CLONE on it (GRANT CLONE ON DATABASE {name} TO …)");
    let other = lake.attached.read().unwrap().iter().find(|(n, _)| n == name).map(|(_, l)| l.clone());
    let other = other.ok_or_else(|| crate::codes::coded("3D000", format!("database \"{name}\" isn't attached here")))?;
    export(&other).await
}

// ---------------------------------------------------------------- the plan

/// One line of a plan: what happens to an object, and the statements that do it.
#[derive(Serialize, Clone, Debug)]
pub struct Step {
    pub mark: &'static str, // + made, ~ changed, ↻ made again, ▶ a migration, - dropped, ! kept or refused
    pub change: &'static str, // the same as a word to filter by: create, alter, replace, rebuild, migrate, record, seed, drop, keep, refuse
    pub kind: String,
    pub name: String,
    pub what: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub drift: bool, // (the database changed outside an apply: `pondra status` lists it as drifted)
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sql: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced: Option<String>, // the statement the database had for an object changed outside an apply, which this step replaces (E15: the hand version is kept in the apply's record)
}

/// A step's mark as a word (`!` here: refused until the migrations have run).
fn change_of(mark: &str, kind: Kind) -> &'static str {
    match mark {
        "+" => "create",
        "~" if matches!(kind.word(), "table" | "sequence" | "type") => "alter",
        "~" => "replace",
        "↻" => "rebuild",
        "▶" => "migrate",
        "-" => "drop",
        _ => "refuse",
    }
}

#[derive(Serialize)]
pub struct Plan {
    pub id: String,
    pub after: u64, // the apply it follows (0: none)
    pub steps: Vec<Step>,
    pub refused: Vec<String>,
    pub tests: usize,
    #[serde(skip)]
    objects: BTreeMap<String, String>, // key → fingerprint, for the record
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub new: bool, // (a brand-new database: `new_database`)
}

/// An apply as it is kept (`dp/<n>`): who, which commit, the plan, each step, the tests.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Record {
    pub n: u64,
    pub project: String,
    #[serde(default)]
    pub env: Option<String>,
    #[serde(default)]
    pub commit: Option<String>,
    pub who: String,
    pub started_ms: u64,
    #[serde(default)]
    pub ended_ms: Option<u64>,
    pub status: String, // running, ok, failed, tests_failed (as pondra.runs': one word each)
    #[serde(default)]
    pub steps: Vec<Value>,
    #[serde(default)]
    pub tests: Vec<Value>,
    #[serde(default)]
    pub error: Option<String>,
    /// Each object it left declared: its fingerprint as written, and as the database has it after.
    #[serde(default)]
    pub objects: BTreeMap<String, (String, String)>,
    /// Each declared table's shape after it (`Shape`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub shapes: BTreeMap<String, Shape>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub new: bool, // (it made a brand-new database: `new_database`)
    /// The plan id the apply showed (`Ask.plan`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    /// What the apply is, as the caller says (`Ask.kind`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The release's tag (`Ask.tag`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// The CI run that sent the apply (`Ask.run`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    /// The change reference, a pull request or ticket (`Ask.change`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    /// Why, in the caller's words: an emergency apply's reason (`Ask.reason`, E10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Who approved the plan and when: set by the approval step, None until then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<Value>,
}

/// The apply entries, newest last.
pub(crate) async fn records(lake: &Lake) -> Result<Vec<Record>> { Ok(lake.cat.scan::<Record>("dp/", "dp0").await?.into_iter().map(|(_, r)| r).collect()) }

/// Each project's last finished apply (a record that ended `ok` or `tests_failed`): what it left declared.
pub(crate) fn last_finished(all: &[Record]) -> BTreeMap<String, &Record> {
    let mut last = BTreeMap::new();
    for r in all.iter().filter(|r| r.status == "ok" || r.status == "tests_failed") {
        last.insert(r.project.clone(), r);
    }
    last
}

/// Every object a project's last finished apply left declared, by its key (`table sales.orders`),
/// with the project's name. A protected database changes these only by an apply (`protect.rs`).
pub async fn declared(lake: &Lake) -> Result<BTreeMap<String, String>> {
    let all = records(lake).await?;
    Ok(last_finished(&all).into_iter().flat_map(|(project, r)| r.objects.keys().map(move |k| (k.clone(), project.clone()))).collect())
}

/// The plan for `p` here, as the database is now.
pub(crate) async fn plan(lake: &Lake, p: &Project, prune: bool, branch: bool, scope: &crate::rights::Scope) -> Result<Plan> {
    // (the secrets the database holds: its `e/` keys, not `ext::list`, which adds the session's own)
    let here: std::collections::BTreeSet<String> = lake.cat.scan_raw("e/", "e0").await?.into_keys().map(|k| k[2..].to_string()).collect();
    let all = records(lake).await?;
    let after = all.last().map_or(0, |r| r.n);
    // What each project's last finished apply left declared, and who owns what.
    let last = last_finished(&all);
    let mine: BTreeMap<String, (String, String)> = last.get(&p.name).map(|r| r.objects.clone()).unwrap_or_default();
    let owner: HashMap<&String, &String> = last.iter().filter(|(n, _)| **n != p.name).flat_map(|(n, r)| r.objects.keys().map(move |k| (k, n))).collect();
    let now = current(lake).await?;
    let done: Vec<String> = lake.cat.scan::<u64>(&format!("dm/{}/", p.name), &format!("dm/{}0", p.name)).await?.into_iter().map(|(k, _)| k[4 + p.name.len()..].to_string()).collect();
    let (mut steps, mut refused) = (vec![], vec![]);
    let pending: Vec<&(String, String)> = p.migrations.iter().filter(|(f, _)| !done.contains(f)).collect();
    let new = new_database(&all, &p.name, !now.keys().any(|k| p.holds(k)));
    let print = |sql: &str| fingerprint(sql, &HashMap::new(), &BTreeMap::new());
    let mut rebuilt: Vec<String> = vec![];
    for d in &p.objects {
        let k = d.key();
        if let Some(o) = owner.get(&k) {
            refused.push(format!("{k} is project {o}'s: an apply changes only its own project's objects"));
            continue;
        }
        let step = |mark, what: &str, sql: Vec<String>| Step { mark, change: change_of(mark, d.kind), kind: d.kind.word().into(), name: d.name.clone(), what: what.into(), drift: false, replaced: None, sql };
        let Some(cur) = now.get(&k) else {
            // (grants, secrets and attachments aren't read back: compared with what the last apply made)
            match (d.kind.word(), mine.get(&k)) {
                ("grant", Some(_)) => continue,
                ("attach", Some((was, _))) if *was == d.print => continue,
                ("secret", Some((was, _))) if *was == d.print && here.contains(&d.name) => continue,
                ("attach", Some(_)) => {
                    steps.push(step("~", "replaced", vec![d.kind.drop(&d.name), d.sql.clone()]));
                    continue;
                }
                _ => {}
            }
            let mut sql = vec![if d.kind.is("secret") { or_replace(&d.sql) } else { d.sql.clone() }];
            if d.kind.is("task") && branch {
                sql.push(format!("ALTER TASK {} SUSPEND", quoted(&d.name))); // (a branch's tasks start suspended)
            }
            // (a kind the database reads back, in what the last apply made, is gone: dropped outside an apply)
            if mine.contains_key(&k) && !matches!(d.kind.word(), "grant" | "attach" | "secret") {
                let mut s = step("+", "dropped outside an apply: made again as the project says", sql);
                s.drift = true;
                steps.push(s);
            } else {
                steps.push(step("+", "made", sql));
            }
            continue;
        };
        if d.kind.is("table") {
            match table_change(lake, d, cur.meta.as_ref().expect("a table's meta"), scope).await {
                Ok(sql) if sql.is_empty() => {}
                Ok(sql) => steps.push(step("~", &sql.iter().map(|s| s.splitn(4, ' ').nth(3).unwrap_or_default()).collect::<Vec<_>>().join("; "), sql)), // (ALTER TABLE t ADD COLUMN c: ADD COLUMN c)
                Err(e) if !pending.is_empty() => steps.push(step("!", &format!("{} (checked again after the migrations)", crate::codes::told(&e, scope.shows_code())), vec![])),
                Err(e) => refused.push(format!("table {} ({}): {}", d.name, d.file, crate::codes::told(&e, scope.shows_code()))),
            }
            continue;
        }
        let (was, then) = mine.get(&k).cloned().unwrap_or_default();
        // (as the files say now, or as the last apply left it and the files haven't changed)
        let same = print(&cur.sql) == d.print || mine.contains_key(&k) && was == d.print && then == print(&cur.sql);
        if same || matches!(d.kind.word(), "schema" | "role") {
            continue;
        }
        let drift = mine.contains_key(&k) && was == d.print;
        let what = if drift { "changed outside an apply: made as the project says" } else { "replaced" };
        let action = |a: &str| if drift { format!("changed outside an apply: {a}") } else { a.to_string() };
        let at = steps.len();
        match d.kind.word() {
            "materialized view" => {
                // Made again from the rows already there, with every view that follows it.
                let follow: Vec<&Declared> = followers(lake, &p.objects, &d.name).await?;
                let fresh: Vec<&Declared> = follow.iter().copied().filter(|f| !rebuilt.contains(&f.name)).collect();
                let mut sql: Vec<String> = fresh.iter().rev().map(|f| format!("DROP {} IF EXISTS {}", f.kind.word().to_uppercase(), quoted(&f.name))).collect();
                sql.push(format!("DROP MATERIALIZED VIEW IF EXISTS {}", quoted(&d.name)));
                sql.push(d.sql.clone());
                steps.push(step("↻", &format!("{what}, from the rows already there"), vec![]));
                for f in &fresh {
                    sql.push(f.sql.clone());
                    rebuilt.push(f.name.clone());
                    steps.push(Step { mark: "↻", change: "rebuild", kind: f.kind.word().into(), name: f.name.clone(), what: format!("made again with {}", d.name), drift: false, replaced: None, sql: vec![] });
                }
                rebuilt.push(d.name.clone());
                let at = steps.len() - fresh.len() - 1;
                steps[at].sql = sql; // (the view's step runs them all, in order)
            }
            _ if rebuilt.contains(&d.name) => {}
            "attach" => steps.push(step("~", what, vec![d.kind.drop(&d.name), d.sql.clone()])),
            "sequence" => {
                // ALTER SEQUENCE keeps its next value, and changes or adds options: one taken away would stay.
                let (had, want) = (crate::seq::declared(&cur.sql).unwrap_or_default(), crate::seq::declared(&d.sql).unwrap_or_default());
                if crate::seq::options_sql(&had) == crate::seq::options_sql(&want) {
                    continue; // (the same options, written in another order)
                }
                match had.iter().all(|o| want.iter().any(|w| w.rank() == o.rank())) {
                    true => steps.push(step("~", &action("ALTER SEQUENCE: its options, its next value kept"), vec![alter_sequence(&d.sql)])),
                    false => refused.push(format!("sequence {}: an apply changes a sequence's options or adds some, keeping its next value, but can't take one away: keep it, or make the sequence again in a migration", d.name)),
                }
            }
            "index" => steps.push(step("~", &action("made again (nothing is built for an index)"), vec![d.kind.drop(&d.name), d.sql.clone()])),
            "type" => {
                // A label can only be added at the end: a file keeps the labels it was written with.
                let (had, want) = (labels(&cur.sql), labels(&d.sql));
                if !want.starts_with(&had) {
                    refused.push(format!("type {}: a type's labels only grow at the end (ALTER TYPE … ADD VALUE): files are never rewritten", d.name));
                } else if want.len() > had.len() {
                    let added: Vec<String> = want[had.len()..].iter().map(|l| text(l)).collect();
                    let sql = added.iter().map(|l| format!("ALTER TYPE {} ADD VALUE {l}", quoted(&d.name))).collect();
                    steps.push(step("~", &action(&format!("ADD VALUE {}", added.join(", "))), sql));
                }
            }
            _ => {
                let mut sql = vec![or_replace(&d.sql)];
                if d.kind.is("task") && branch {
                    sql.push(format!("ALTER TASK {} SUSPEND", quoted(&d.name)));
                }
                steps.push(step("~", what, sql));
            }
        }
        if drift {
            // (its own steps: what follows a materialized view is made again, not changed)
            for s in steps[at..].iter_mut().filter(|s| s.name == d.name) {
                s.drift = true;
                s.replaced = Some(cur.sql.clone()); // (the hand version: kept in the record)
            }
        }
    }
    let declared: Vec<String> = p.objects.iter().map(Declared::key).collect();
    let mut gone: Vec<Step> = vec![];
    for k in mine.keys().filter(|k| !declared.contains(k)) {
        let (word, name) = split_key(k);
        let Some(kind) = Kind::of(word) else { continue };
        if !matches!(word, "grant" | "attach" | "secret") && !now.contains_key(k) {
            continue; // (dropped outside an apply already: a DROP of it would fail)
        }
        if word == "secret" && !here.contains(name) {
            continue; // (not in the database's secrets: a DROP SECRET of it would fail)
        }
        gone.push(match prune {
            true => Step { mark: "-", change: "drop", kind: word.into(), name: name.into(), what: "dropped: no longer in the project".into(), drift: false, replaced: None, sql: vec![kind.drop(name)] },
            false => Step { mark: "!", change: "keep", kind: word.into(), name: name.into(), what: "no longer in the project: kept (prune drops it)".into(), drift: false, replaced: None, sql: vec![] },
        });
    }
    gone.reverse(); // (what was made last goes first)
    if prune {
        gone = readers_first(lake, gone).await?;
    }
    steps.extend(gone);
    // In the order they run: what is added (objects made, tables' columns, enum labels), then the migrations
    // (a backfill finds its column, a first apply's rows their table), then what is replaced or
    // dropped (planned again after them: a rename makes a table match its declaration). A table a migration
    // renames to waits for the migrations too: made first, the rename would find it there already.
    // (and a view that reads a renamed table waits too: made first, it would name a table the rename has yet to make)
    let renamed: Vec<String> = pending.iter().flat_map(|(_, text)| renames(text)).map(|(_, to)| to).collect();
    let waits = |s: &Step| renamed.contains(&s.name) || renamed.iter().any(|to| s.sql.iter().any(|sql| mentions(sql, to)));
    let (mut first, rest): (Vec<Step>, Vec<Step>) = steps.into_iter().partition(|s| (s.mark == "+" && !waits(s)) || s.mark == "~" && (s.kind == "table" || s.kind == "type"));
    first.extend(pending.iter().map(|(f, text)| match new {
        true => Step { mark: "▶", change: "record", kind: "migration".into(), name: f.clone(), what: "recorded, not run: a new database is made as the files are now".into(), drift: false, replaced: None, sql: vec![] },
        false => Step { mark: "▶", change: "migrate", kind: "migration".into(), name: f.clone(), what: "runs once".into(), drift: false, replaced: None, sql: vec![text.clone()] },
    }));
    if new {
        first.extend(p.seeds.iter().map(|(f, text)| Step { mark: "▶", change: "seed", kind: "seed".into(), name: f.clone(), what: "loads once: a new database".into(), drift: false, replaced: None, sql: vec![text.clone()] }));
    }
    first.extend(rest);
    let steps = first;
    let objects: BTreeMap<String, String> = p.objects.iter().map(|d| (d.key(), d.print.clone())).collect();
    let shown = serde_json::to_string(&(&steps, &refused, after))?;
    Ok(Plan { id: crate::users::sha256(&shown)[..16].to_string(), after, steps, refused, tests: p.tests.len(), objects, new })
}

/// Whether an apply makes a brand-new database for `project`: nothing in its schemas (`Project::holds`)
/// and nothing of it applied, or only its first applies, which failed (run again, it finishes them). Such a
/// database is made as the files are now: its migrations changed what older files made, so they are
/// recorded as run, never run, and the project's seeds/ load into it once. Only the project's own applies
/// count: a second team's first apply to a database another team applies to is new to it. A clone carries
/// its base's rows and migrations: never new.
fn new_database(all: &[Record], project: &str, empty: bool) -> bool {
    let mut mine = all.iter().filter(|r| r.project == project).peekable();
    match mine.peek() {
        None => empty,
        Some(_) => mine.all(|r| r.new && r.status != "ok" && r.status != "tests_failed"),
    }
}

pub(crate) fn split_key(k: &str) -> (&str, &str) {
    match k.strip_prefix("materialized view ") {
        Some(n) => ("materialized view", n),
        None => k.split_once(' ').unwrap_or((k, "")),
    }
}

/// `CREATE OR REPLACE …` for a statement that may not say it.
fn or_replace(sql: &str) -> String {
    let t = sql.trim_start();
    if t.len() > 6 && t[..6].eq_ignore_ascii_case("create") && !t[6..].trim_start().to_lowercase().starts_with("or replace") {
        format!("CREATE OR REPLACE{}", &t[6..])
    } else {
        sql.to_string()
    }
}

/// A sequence's statement with its head (`CREATE [OR REPLACE] SEQUENCE [IF NOT EXISTS]`) made `ALTER
/// SEQUENCE`: its options change, and its next value stays. Comments before the head stay.
fn alter_sequence(sql: &str) -> String {
    static HEAD: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)^((?:\s|--[^\n]*|/\*.*?\*/)*)CREATE\s+(?:OR\s+REPLACE\s+)?SEQUENCE\s+(?:IF\s+NOT\s+EXISTS\s+)?").expect("a regex"));
    HEAD.replace(sql, "${1}ALTER SEQUENCE ").into_owned()
}

/// The labels of an enum type's statement, in order: `CREATE TYPE t AS ENUM ('a', 'it''s')` gives
/// `a` and `it's` (the tokenizer reads the doubled quote).
fn labels(sql: &str) -> Vec<String> {
    let Some(tokens) = crate::text::tokens(sql) else { return vec![] };
    let solid = tokens.solid_refs();
    let at = solid.iter().position(|t| matches!(t, Token::Word(w) if w.value.eq_ignore_ascii_case("enum"))).map_or(solid.len(), |i| i + 1);
    solid[at..].iter().take_while(|t| !matches!(t, Token::RParen)).filter_map(|t| match t {
        Token::SingleQuotedString(s) => Some(s.clone()),
        _ => None,
    }).collect()
}

/// The project's materialized views and views that follow `name` here, in the order they're made: a materialized view that
/// reads one of its tables, and every view that reads it (a plain view as `refusing_readers` names it, which a DROP refuses for).
async fn followers<'a>(lake: &Lake, objects: &'a [Declared], name: &str) -> Result<Vec<&'a Declared>> {
    let views: BTreeMap<String, crate::views::View> = lake.cat.scan::<crate::views::View>("v/", "v0").await?.into_iter().map(|(k, v)| (k[2..].to_string(), v)).collect();
    let mut set = vec![name.to_string()];
    loop {
        let mut more: Vec<String> = views.iter().filter(|(n, v)| !set.contains(n) && set.iter().any(|s| v.follows(s))).map(|(n, _)| n.clone()).collect();
        for s in &set {
            for r in crate::ddl::refusing_readers(lake, s).await? {
                if let Some(("VIEW", plain)) = crate::ddl::view_label(&r) {
                    if !set.iter().chain(&more).any(|n| n == plain) {
                        more.push(plain.to_string());
                    }
                }
            }
        }
        if more.is_empty() {
            break;
        }
        set.extend(more);
    }
    let mut out = vec![];
    for n in &set[1..] {
        match objects.iter().find(|d| d.name == *n && matches!(d.kind.word(), "materialized view" | "view")) {
            Some(d) => out.push(d),
            None => bail!("{n} follows {name} and isn't in the project: declare it, or drop it first"),
        }
    }
    out.sort_by_key(|d| objects.iter().position(|o| o.name == d.name));
    Ok(out)
}

/// The pruned steps in the order their drops go: each after every pruned object that reads it (a view before the table it reads,
/// a view before a view it reads), so no drop is refused for a reader still there. A cycle keeps the order it had.
async fn readers_first(lake: &Lake, gone: Vec<Step>) -> Result<Vec<Step>> {
    let mut left: Vec<(Step, Vec<String>)> = vec![];
    for s in gone {
        // (only what a DROP refuses for is read: a table or a view; a grant or an attachment reads nothing)
        let readers = match matches!(s.kind.as_str(), "table" | "view" | "materialized view") {
            true => crate::ddl::refusing_readers(lake, &s.name).await?.iter().map(|r| crate::ddl::reader_name(r).to_string()).collect(),
            false => vec![],
        };
        left.push((s, readers));
    }
    let mut out = vec![];
    while !left.is_empty() {
        let names: Vec<String> = left.iter().map(|(s, _)| s.name.clone()).collect();
        let at = left.iter().position(|(_, readers)| !readers.iter().any(|r| names.contains(r))).unwrap_or(0);
        out.push(left.remove(at).0);
    }
    Ok(out)
}

/// What makes the table as declared from the table as it is: columns added at the end, widened
/// types, options; or why not.
async fn table_change(lake: &Lake, d: &Declared, m: &TableMeta, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    let Some(crate::write::Stmt::Create(c)) = crate::write::parse(&d.sql) else { bail!("not a CREATE TABLE Pondra reads") };
    if c.query.is_some() {
        return Ok(vec![]); // (CREATE TABLE … AS: made once, from its query)
    }
    let spec: Value = serde_json::from_str(&crate::write::create_spec(&c, lake, false, scope).await?)?;
    let pairs = |v: &Value| -> Vec<(String, String)> { serde_json::from_value(v.clone()).unwrap_or_default() };
    let (columns, opts) = match spec.is_array() {
        true => (pairs(&spec), Value::Null),
        false => (pairs(&spec["columns"]), spec.clone()),
    };
    let declared: Vec<(String, String, String)> = columns.iter().filter(|(n, _)| n != "_deleted").map(|(n, t)| Ok((n.clone(), crate::answer::type_name(&crate::answer::dtype(t)?), sql_type(t)))).collect::<Result<_>>()?;
    // (in SQL's order, as SHOW CREATE and an export give the table: 11-03 audit M8)
    let mut have: Vec<(String, String)> = m.sql_columns().into_iter().filter(|(c, _)| !crate::text::NAMES.contains(&c.as_str()) && c != "_deleted").collect();
    // (the same columns in another order: moved into the project's, each after the one before it)
    let mut moves = vec![];
    if declared.len() >= have.len() {
        let (mut is, mut wanted): (Vec<&String>, Vec<&String>) = (have.iter().map(|(c, _)| c).collect(), declared[..have.len()].iter().map(|(c, ..)| c).collect());
        let order = wanted.clone();
        (is.sort(), wanted.sort());
        if is == wanted {
            let from = have.iter().zip(&order).position(|((a, _), b)| a != *b).unwrap_or(have.len());
            for i in from..have.len() {
                moves.push(match i {
                    0 => format!("ALTER TABLE {} ALTER COLUMN {} FIRST", quoted(&d.name), ident(order[0])),
                    _ => format!("ALTER TABLE {} ALTER COLUMN {} AFTER {}", quoted(&d.name), ident(order[i]), ident(order[i - 1])),
                });
            }
            let by: Vec<String> = order.iter().map(|c| c.to_string()).collect();
            have.sort_by_key(|(c, _)| by.iter().position(|o| o == c));
        }
    }
    let names = |v: &mut dyn Iterator<Item = &String>| v.cloned().collect::<Vec<_>>().join(", ");
    // (ALTER TABLE … RENAME, DROP and ALTER COLUMN are refused while views read the table: a
    // migration drops them first, and the apply makes them again after it; a widening only while a view names its column)
    let readers = crate::ddl::refusing_readers(lake, &d.name).await?;
    let first = if readers.is_empty() { String::new() } else { format!(", after dropping what reads it ({}): the apply makes them again", readers.join(", ")) };
    ensure!(declared.len() >= have.len() && have.iter().zip(&declared).all(|((a, _), (b, ..))| a == b),
        "its columns are ({}) here and ({}) in the project: a column renamed, dropped or moved is a migration's (ALTER TABLE {} RENAME COLUMN … TO …, DROP COLUMN …{first})",
        names(&mut have.iter().map(|(c, _)| c)), names(&mut declared.iter().map(|(c, ..)| c)), quoted(&d.name));
    let mut sql = moves;
    for ((c, old), (_, new, written)) in have.iter().zip(&declared) {
        if old != new {
            let widens = crate::ddl::widens(&crate::answer::dtype(old)?, &crate::answer::dtype(new)?);
            ensure!(widens, "{c} is {} here and {written} in the project: a type only widens in place; a migration can copy it into a new column", sql_type(old));
            let held = crate::ddl::column_readers(lake, &d.name, &[c.as_str()]).await?;
            let held_by = if held.is_empty() { String::new() } else { format!(", after dropping what reads it ({}): the apply makes them again", held.join(", ")) };
            ensure!(held.is_empty(), "{c} widens to {written}: a migration's (ALTER TABLE {} ALTER COLUMN {} TYPE {written}{held_by})", quoted(&d.name), ident(c));
            sql.push(format!("ALTER TABLE {} ALTER COLUMN {} TYPE {written}", quoted(&d.name), ident(c)));
        }
    }
    for (c, _, written) in &declared[have.len()..] {
        sql.push(format!("ALTER TABLE {} ADD COLUMN {} {written}", quoted(&d.name), ident(c)));
    }
    let list = |v: &Value| -> Vec<String> { serde_json::from_value(v.clone()).unwrap_or_default() };
    let key: Vec<String> = list(&opts["key"]);
    ensure!(key == m.key, "its key is ({}) here and ({}) in the project: another key is another table (make it, and move the rows in a migration)", m.key.join(", "), key.join(", "));
    let partition = opts["partition_by"].as_str().map(|p| crate::partition::renamed(p, |c| c.to_string())).filter(|p| !p.is_empty());
    let merge: BTreeMap<String, String> = serde_json::from_value(opts["merge"].clone()).unwrap_or_default();
    ensure!(merge == m.merge, "its merge functions can't change in place");
    let not_null: Vec<String> = list(&opts["not_null"]).into_iter().chain(key.iter().cloned()).collect();
    let mut nn_have: Vec<&str> = m.list().columns.iter().filter(|c| c.not_null).map(|c| c.stored_name()).collect();
    let mut nn_want: Vec<&str> = m.columns().map(|(c, _)| c).filter(|c| not_null.iter().any(|n| n == c)).collect();
    nn_have.sort();
    nn_want.sort();
    nn_want.dedup();
    let added: Vec<&str> = declared[have.len()..].iter().map(|(c, ..)| c.as_str()).collect();
    ensure!(nn_have == nn_want || nn_want.iter().all(|c| nn_have.contains(c) || added.contains(c)) && nn_have.iter().all(|c| nn_want.contains(c)), "its NOT NULL columns differ: a migration's (a new table, the rows moved)");
    ensure!(m.same_checks(&opts), "its CHECK and EXPECT constraints differ: ALTER TABLE … ADD | DROP CONSTRAINT in a migration");
    let defaults: BTreeMap<String, String> = serde_json::from_value(opts["defaults"].clone()).unwrap_or_default();
    let had = |c: &str| m.col(c).and_then(|c| c.default.as_ref());
    let kept = m.list().columns.iter().filter(|c| c.default.is_some()).all(|c| defaults.contains_key(c.stored_name()));
    ensure!(defaults.iter().filter(|(c, _)| !added.contains(&c.as_str())).all(|(c, v)| had(c.as_str()) == Some(v)) && kept, "its DEFAULTs differ: a migration's");
    let mut set = vec![];
    if partition != m.partition {
        set.push(format!("partition_by = {}", text(partition.as_deref().unwrap_or(""))));
    }
    let publish = opts.get("publish").filter(|v| !v.is_null()).map(list).unwrap_or_else(crate::store::default_publish);
    if m.kept_by().is_none() && publish != m.publish {
        set.push(format!("publish = {}", text(&publish.join(","))));
    }
    let cluster = list(&opts["cluster_by"]);
    if cluster != m.cluster {
        set.push(format!("cluster_by = {}", text(&cluster.join(", "))));
    }
    if let Some(t) = opts["ttl"].as_str().filter(|t| Some(t.to_string()) != m.ttl.as_ref().map(|(c, s)| format!("{c}:{s}"))) {
        set.push(format!("ttl = {}", text(t)));
    }
    if let Some(o) = opts["order_by"].as_str().filter(|o| Some(o.to_string()) != m.order) {
        set.push(format!("order_by = {}", text(o)));
    }
    if let Some(r) = opts["retention"].as_str().filter(|r| crate::ddl::retention(r).ok() != m.retention_secs) {
        set.push(format!("retention = {}", text(r)));
    }
    let file_format = opts["file_format"].as_str().map(|f| f.trim().to_lowercase()).filter(|f| f != "parquet").unwrap_or_default();
    if file_format != m.file_format {
        set.push(format!("file_format = {}", text(if file_format.is_empty() { "parquet" } else { &file_format })));
    }
    if !set.is_empty() {
        sql.push(format!("ALTER TABLE {} SET ({})", quoted(&d.name), set.join(", ")));
    }
    if let (Some(f), false) = (m.kept_by(), sql.is_empty()) {
        // (an own table's definition is its format's: ALTER and SET refuse it (`write::table_def_as`), so the plan says so first, I9e)
        return Err(TableMeta::kept_elsewhere(&d.name, f, &format!("an apply would change its definition ({}): change it in a migration once ALTER is taken on it", sql.join("; "))));
    }
    Ok(sql)
}

// ---------------------------------------------------------------- the apply

/// `POST /apply`: the plan, the apply, or the tests alone, of the project sent.
pub async fn ask(app: &App, verb: Verb, ask: Ask, who: Who) -> Result<Value> {
    let applier = applier(&who.scope);
    if verb == Verb::Apply {
        authorize(app, who.clone(), applier).await?;
    }
    // (checked, not bound: the apply that binds it is `keep`'s, under the lock)
    bind(&crate::ddl::lake_name(&app.lake), app.lake.cat.get::<Identity>(IDENTITY).await?.as_ref(), ask.env.as_deref(), "", 0)?;
    if verb == Verb::Status {
        return crate::status::status(app, &ask, who).await;
    }
    if verb == Verb::Capture {
        return crate::status::capture(app, &ask, who).await; // (it asks for its own authorization, as an apply does)
    }
    let p = project(&ask)?;
    if verb == Verb::Test {
        let tests = tests(app, &p, who).await?;
        let ok = tests.iter().all(|t| t["ok"] == true);
        return Ok(j!({"tests": tests, "ok": ok}));
    }
    let branch = crate::branch::is_clone(&app.lake).await?;
    let plan = plan(&app.lake, &p, ask.prune, branch, &who.scope).await?;
    if verb == Verb::Plan {
        return Ok(j!({"plan": plan, "project": p.name, "ok": plan.refused.is_empty()}));
    }
    if let Some(shown) = &ask.plan {
        ensure!(*shown == plan.id, "the database changed since that plan (someone applied, or changed what the project makes): plan again");
    }
    ensure!(plan.refused.is_empty(), "the plan refuses: {}", plan.refused.join("; "));
    apply(app, &p, &plan, &ask, who, applier).await
}

/// Whether the caller holds APPLY on this database (a user granted it: `rights::Scope::applies`).
pub(crate) fn applier(scope: &crate::rights::Scope) -> bool { scope.applies() }

/// Who may apply. On a database that isn't protected: an admin, or an APPLY holder. On a protected one
/// (`protect.rs`): an APPLY holder, whoever runs the nodes (their tokens, their key, the program that
/// started them), or an open lake; a superuser without APPLY is refused.
pub(crate) async fn authorize(app: &App, who: Who, applier: bool) -> Result<()> {
    let db = crate::ddl::lake_name(&app.lake);
    match crate::protect::protected(&app.lake).await? {
        true => ensure!(applier || crate::auth::operator() || app.open().await, "permission denied: {db} is protected: an apply needs APPLY (GRANT APPLY ON DATABASE {db} TO …), or an admin lifts the protection first (ALTER DATABASE {db} SET (protected = false))"),
        false if !(who.role >= crate::auth::Role::Admin || applier) =>
            return Err(crate::codes::coded("42501", "permission denied: an apply changes what the database is, so it needs an admin token or APPLY (a plan or a test runs as you are)")),
        false => {}
    }
    Ok(())
}

/// An apply that succeeded: its statements (`making`), then the database protected when the project's
/// environment says so and it isn't yet (`[env.prod] protected = true`). An apply that failed protects nothing.
async fn apply(app: &App, p: &Project, plan: &Plan, ask: &Ask, who: Who, applier: bool) -> Result<Value> {
    let record = making(app, p, plan, ask, who.clone(), applier).await?;
    let protects = p.protect && !crate::protect::protected(&app.lake).await?;
    if protects {
        let by = who.asker();
        let protect = crate::ddl::Ddl::Protect { database: crate::ddl::lake_name(&app.lake), on: true, by: caller(who) };
        crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![protect]), None, false, &by).await?;
    }
    let mut out = j!({"apply": record.n, "status": record.status, "steps": record.steps, "tests": record.tests, "ok": record.status == "ok"});
    if protects {
        out["protected"] = j!(true);
    }
    Ok(out)
}

/// The apply's statements from its claim to its final record, tests included, with `APPLYING` set so
/// a project's objects may change (`protect.rs`). An APPLY holder below admin runs them as an admin under
/// its own name: making the project true takes an admin's statements, and the record keeps who asked.
/// This span is also where that admin right ends: a procedure it starts would outlive it (`routines::start`).
async fn making(app: &App, p: &Project, plan: &Plan, ask: &Ask, who: Who, applier: bool) -> Result<Record> {
    let admin = admin_for(&who, applier);
    let as_who = match &admin {
        Some(me) => Who { role: crate::auth::Role::Admin, scope: me.scope.clone(), ..who }, // (its statements plan as the admin's: whole)
        None => who,
    };
    let span = crate::protect::APPLYING.scope((), claim_to_record(app, p, plan, ask, as_who));
    match admin {
        Some(me) => crate::auth::WHO.scope(me, span).await,
        None => span.await,
    }
}

/// The admin an APPLY holder below admin acts as for an apply's statements, and for the migrations `capture`
/// records as run: making the project true takes an admin's statements, and the record keeps who asked.
pub(crate) fn admin_for(who: &Who, applier: bool) -> Option<crate::auth::Principal> {
    who.by.clone().filter(|_| applier && who.role < crate::auth::Role::Admin).map(|me| crate::auth::Principal { role: crate::auth::Role::Admin, scope: crate::rights::Scope::everything(), operator: false, ..me }.asking()) // (asked again: its scope is a superuser's, as the WHO the apply runs in)
}

/// The claim, the apply's statements (`statements`), and its record's end (`making`'s span).
async fn claim_to_record(app: &App, p: &Project, plan: &Plan, ask: &Ask, who: Who) -> Result<Record> {
    let by = &who.asker();
    let mut record = Record { project: p.name.clone(), env: ask.env.clone(), commit: ask.commit.clone(), who: caller(who.clone()), started_ms: crate::log::now_ms(), status: "running".into(), new: plan.new, plan: ask.plan.clone(), kind: ask.kind.clone(), tag: ask.tag.clone(), run: ask.run.clone(), change: ask.change.clone(), reason: ask.reason.clone(), ..Default::default() };
    let claimed = crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Apply { claim: true, after: plan.after, record: json(&record) }]), None, false, by).await?;
    // (the leader's answer keeps `keep`'s old key, "deploy": see there)
    record.n = claimed["deploy"].as_u64().context("an apply number")?;
    keep_files(&app.lake, record.n, &ask.files).await?;
    let alive = app.lake.node.tasks.spawn_as(crate::auth::caller(), beat(app.clone(), record.n));
    let out = statements(app, p, plan, &mut record, who, ask.test, &ask.secrets).await;
    alive.abort();
    if let Err(e) = &out {
        record.status = "failed".into();
        record.error = Some(crate::codes::told(e, by.scope.shows_code()));
    }
    record.ended_ms = Some(crate::log::now_ms());
    crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Apply { claim: false, after: record.n, record: json(&record) }]), None, false, by).await?;
    out?;
    Ok(record)
}

/// Who an apply is recorded as: the caller's name (`Who::by`), else its role's.
fn caller(who: Who) -> String { Some(who.name()).filter(|n| !n.is_empty()).map_or_else(|| format!("{:?}", who.role).to_lowercase(), str::to_string) }

/// A step as the record keeps it: `drift` when the object changed by hand, and the hand version it replaces.
fn step_json(s: &Step) -> Value {
    let mut v = j!({"mark": s.mark, "kind": s.kind, "name": s.name, "what": s.what});
    if s.drift {
        v["drift"] = j!(true);
    }
    if let Some(r) = &s.replaced {
        v["replaced"] = j!(r);
    }
    v
}

/// The apply's statements, then its record of what it left declared, then the tests.
async fn statements(app: &App, p: &Project, plan: &Plan, record: &mut Record, who: Who, test: bool, secrets: &BTreeMap<String, String>) -> Result<()> {
    let mut values: HashMap<String, Value> = p.values.clone();
    values.extend(secrets.iter().map(|(k, v)| (k.clone(), Value::String(v.clone()))));
    // (the job id keeps the old word: a retried apply's marks are stored under it, so it writes once)
    let job = format!("deploy:{}:{}", p.name, record.n);
    // What is added, then the migrations (and a new database's seeds), then the rest: planned again
    // against what they left.
    let ran = plan.steps.iter().position(|s| s.mark == "▶");
    let added: Vec<&Step> = plan.steps.iter().take(ran.unwrap_or(0)).collect();
    for (i, s) in added.iter().enumerate() {
        for (j, sql) in s.sql.iter().enumerate() {
            script(app, sql, &values, who.clone(), Some(format!("{job}:a{i}.{j}"))).await.with_context(|| format!("{} {}: {}", s.kind, s.name, first_line(sql)))?;
        }
        record.steps.push(step_json(s));
    }
    let mut steps = plan.steps.clone();
    let once: Vec<Step> = steps.iter().filter(|s| s.mark == "▶").cloned().collect();
    for m in &once {
        // (each under a job of its own, so one run again writes once)
        if let Some(sql) = m.sql.first() {
            script(app, sql, &values, who.clone(), Some(format!("{}:{}:{}", m.kind, p.name, m.name))).await.with_context(|| format!("{} {}", m.kind, m.name))?;
        }
        let what = match (m.kind.as_str(), m.sql.is_empty()) {
            ("seed", _) => "loaded",
            (_, true) => "recorded",
            _ => "ran",
        };
        if m.kind == "migration" {
            crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Apply { claim: false, after: record.n, record: json(&j!({"migration": migration_key(&p.name, &m.name)})) }]), None, false, &who.asker()).await?;
        }
        record.steps.push(j!({"mark": m.mark, "kind": m.kind, "name": m.name, "what": what}));
    }
    if !once.is_empty() {
        let branch = crate::branch::is_clone(&app.lake).await?;
        let again = plan_again(&app.lake, p, plan, branch, &who.scope).await?;
        ensure!(again.refused.is_empty(), "after the migrations, the plan refuses: {}", again.refused.join("; "));
        steps = again.steps;
    }
    for (i, s) in steps.iter().filter(|s| s.mark != "▶" && s.mark != "!").enumerate() {
        for (j, sql) in s.sql.iter().enumerate() {
            script(app, sql, &values, who.clone(), Some(format!("{job}:b{i}.{j}"))).await.with_context(|| format!("{} {}: {}", s.kind, s.name, first_line(sql)))?;
        }
        record.steps.push(step_json(s));
    }
    let now = current(&app.lake).await?;
    let print = |sql: &str| fingerprint(sql, &HashMap::new(), &BTreeMap::new());
    record.objects = plan.objects.iter().map(|(k, f)| (k.clone(), (f.clone(), now.get(k).map(|c| print(&c.sql)).unwrap_or_default()))).collect();
    record.shapes = plan.objects.keys().filter_map(|k| now.get(k)?.shape.clone().map(|s| (k.clone(), s))).collect();
    record.status = "ok".into();
    if test {
        record.tests = tests(app, p, who).await?;
        if record.tests.iter().any(|t| t["ok"] != true) {
            record.status = "tests_failed".into();
        }
    }
    Ok(())
}

/// A project's SQL with its values, as every caller inside the node runs SQL (`statement::run_rows`): its answer whole.
async fn script(app: &App, sql: &str, values: &HashMap<String, Value>, who: Who, job: Option<String>) -> Result<crate::answer::Whole> {
    let req = crate::routines::Request { sql: sql.to_string(), params: values.clone(), ..Default::default() };
    Box::pin(crate::statement::run_rows(app, req, crate::statement::How { job: job.as_deref(), ..crate::statement::How::NONE }, who)).await
}

/// The plan after the migrations ran: what remains of the one shown.
async fn plan_again(lake: &Lake, p: &Project, shown: &Plan, branch: bool, scope: &crate::rights::Scope) -> Result<Plan> {
    let mut again = plan(lake, p, shown.steps.iter().any(|s| s.mark == "-"), branch, scope).await?;
    again.steps.retain(|s| s.mark != "▶");
    Ok(again)
}

/// Every test: its query's rows (none is a pass), as the caller.
async fn tests(app: &App, p: &Project, who: Who) -> Result<Vec<Value>> {
    let mut out = vec![];
    for (file, sql) in &p.tests {
        let got = script(app, sql, &p.values, who.clone(), None);
        out.push(match got.await {
            Ok(w) if w.is_rows() => {
                let rows = w.rows;
                let n: usize = rows.iter().map(|b| b.num_rows()).sum();
                let first = rows_json(&rows, 3).unwrap_or_default();
                match n {
                    0 => j!({"test": file, "ok": true}),
                    n => j!({"test": file, "ok": false, "rows": n, "first": first}),
                }
            }
            Ok(_) => j!({"test": file, "ok": false, "error": "a test is a query: its rows are the failures"}),
            Err(e) => j!({"test": file, "ok": false, "error": crate::codes::told(&e, who.scope.shows_code())}),
        });
    }
    Ok(out)
}

/// The project as applied, under `files/.deploys/<n>/`, so the database says which code it runs.
async fn keep_files(lake: &Lake, n: u64, files: &BTreeMap<String, String>) -> Result<()> {
    for (p, t) in files {
        match lake.put(&format!("{}{n}/{p}", crate::files::APPLIES), t.as_bytes().to_vec()).await {
            Err(e) if format!("{e:#}").contains("already exists") => {} // (a retried apply's)
            done => done?,
        }
    }
    Ok(())
}

/// While an apply runs, it says so every 30 s: an apply whose word is older than two minutes
/// stopped (its node went), and the next may start.
async fn beat(app: App, n: u64) {
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        let alive = Record { n, status: "alive".into(), started_ms: crate::log::now_ms(), ..Default::default() };
        let _ = crate::write::on_node_as(&app, crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Apply { claim: false, after: n, record: json(&alive) }]), None, false, &crate::auth::Principal::node()).await; // (its heartbeat: the node's own record)
    }
}

#[derive(Serialize, Deserialize)]
struct Held {
    n: u64,
    alive_ms: u64,
}

/// Leader, under the lake's lock: an apply's entry. A claim (`claim`) takes the next number when
/// the newest apply is still `after` and none is under way; else it writes the record, a
/// migration done, or that the apply under way is alive. Its answer names the number `deploy`: nodes send
/// it to one another, so the key keeps the old word.
pub async fn keep(lake: &Lake, claim: bool, after: u64, record: &[u8]) -> Result<Value> {
    let now = crate::log::now_ms();
    let v: Value = serde_json::from_slice(record)?;
    if let Some(k) = v["migration"].as_str() {
        ensure!(k.starts_with("dm/"), "not a migration's entry");
        lake.cat.commit(vec![(k.to_string(), json(&now))], &[]).await?;
        return Ok(j!({"migration": k}));
    }
    let mut r: Record = serde_json::from_value(v)?;
    if r.status == "alive" {
        lake.cat.commit(vec![(LOCK.into(), json(&Held { n: r.n, alive_ms: now }))], &[]).await?;
        return Ok(j!({"deploy": r.n}));
    }
    if !claim {
        let done = r.status != "running";
        let held: Option<Held> = lake.cat.get(LOCK).await?;
        let free: Vec<String> = if done && held.is_some_and(|h| h.n == r.n) { vec![LOCK.into()] } else { vec![] };
        lake.cat.commit(vec![(record_key(r.n), json(&r))], &free).await?;
        return Ok(j!({"deploy": r.n}));
    }
    let all = records(lake).await?;
    let newest = all.last().map_or(0, |r| r.n);
    if let Some(h) = lake.cat.get::<Held>(LOCK).await? {
        ensure!(now.saturating_sub(h.alive_ms) > STALE_MS, "apply {} is under way: wait for it to end", h.n);
    }
    ensure!(newest == after, "apply {newest} ran since that plan: plan again");
    let mut puts = vec![];
    if let Some(id) = bind(&crate::ddl::lake_name(lake), lake.cat.get::<Identity>(IDENTITY).await?.as_ref(), r.env.as_deref(), &r.who, now)? {
        puts.push((IDENTITY.into(), json(&id)));
    }
    for mut old in all.into_iter().filter(|r| r.status == "running") {
        old.status = "stopped".into(); // (its node went before it ended: what it did is done)
        puts.push((record_key(old.n), json(&old)));
    }
    r.n = newest + 1;
    puts.push((record_key(r.n), json(&r)));
    puts.push((LOCK.into(), json(&Held { n: r.n, alive_ms: now })));
    lake.cat.commit(puts, &[]).await?;
    Ok(j!({"deploy": r.n}))
}

/// `pondra.applies`: every apply, newest last.
pub async fn table(lake: &Lake) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
    use std::sync::Arc;
    let all = records(lake).await?;
    let s = |f: &dyn Fn(&Record) -> Option<String>| Arc::new(all.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let at = |f: &dyn Fn(&Record) -> Option<u64>| Arc::new(all.iter().map(|r| f(r).map(|ms| ms as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef;
    Ok(datafusion::arrow::array::RecordBatch::try_from_iter(vec![
        ("id", Arc::new(all.iter().map(|r| Some(r.n as i64)).collect::<Int64Array>()) as ArrayRef),
        ("project", s(&|r| Some(r.project.clone()))),
        ("env", s(&|r| r.env.clone())),
        ("commit", s(&|r| r.commit.clone())),
        ("caller", s(&|r| Some(r.who.clone()))),
        ("started", at(&|r| Some(r.started_ms))),
        ("ended", at(&|r| r.ended_ms)),
        ("status", s(&|r| Some(r.status.clone()))),
        ("steps", s(&|r| Some(serde_json::to_string(&r.steps).unwrap_or_default()))),
        ("tests", s(&|r| Some(serde_json::to_string(&r.tests).unwrap_or_default()))),
        ("error", s(&|r| r.error.clone())),
    ])?)
}

// ---------------------------------------------------------------- CALL plan(…), CALL apply(…)

/// The first `n` rows as JSON objects.
pub(crate) fn rows_json(rows: &[datafusion::arrow::array::RecordBatch], n: usize) -> Result<Vec<Value>> { crate::answer::json_values(rows, n) }

/// Pondra's own procedures for a project kept in the workspace (`capture` is one only to refuse it by name).
pub fn is_own(name: &str) -> bool { matches!(name.to_ascii_lowercase().as_str(), "plan" | "apply" | "status" | "capture" | "pondra.plan" | "pondra.apply" | "pondra.status" | "pondra.capture") }

/// `CALL plan('files/sales', env => 'prod')`, `CALL apply('files/sales', env => 'prod', test => true,
/// prune => false)`: the plan's lines, or the apply's steps, as rows.
pub async fn call(app: &App, name: &str, args: &[datafusion::sql::sqlparser::ast::FunctionArg], who: Who) -> Result<Answer> {
    let verb = match name.to_ascii_lowercase().rsplit('.').next().unwrap_or_default() {
        "apply" => Verb::Apply,
        "status" => Verb::Status,
        "capture" => bail!("capture writes the project's files: run pondra capture where they are (or POST /capture)"),
        _ => Verb::Plan,
    };
    let applying = verb == Verb::Apply;
    let a = crate::text::args(name, args)?;
    ensure!(!a.given.is_empty(), "{name}: the project's folder in the workspace ('files/sales')");
    if a.given.len() > 1 || a.named.iter().any(|(n, _)| !["env", "test", "prune", "commit"].contains(&n.as_str())) {
        bail!("{name}('files/sales', env => 'prod'{}): the project's folder in the workspace, then env (and test, prune) by name", if applying { ", test => true" } else { "" });
    }
    let mut select = vec![format!("CAST(({}) AS VARCHAR) AS folder", a.given[0])];
    select.extend(a.named.iter().map(|(n, e)| format!("({e}) AS {n}")));
    let rows = app.query(&format!("SELECT {}", select.join(", ")), None, &who.scope).await?;
    let v = rows_json(&rows, 1)?.into_iter().next().unwrap_or_default();
    let folder = crate::lake_files::under_files(v["folder"].as_str().unwrap_or_default())?;
    let folder = format!("{}/", folder.trim_end_matches('/'));
    let mut files = BTreeMap::new();
    use futures::TryStreamExt;
    let listed: Vec<object_store::ObjectMeta> = app.lake.store.list(Some(&object_store::path::Path::from(folder.as_str()))).try_collect().await?;
    for path in listed.into_iter().map(|o| o.location.to_string()) {
        let rel = path[folder.len()..].to_string();
        if rel.split('/').any(|p| p.starts_with('.')) {
            continue;
        }
        if later_object(&rel).is_some() {
            files.insert(rel, String::new()); // (listed, not read: `project` refuses it by name)
            continue;
        }
        if !(rel == "pondra.toml" || rel.ends_with(".sql")) {
            continue;
        }
        files.insert(rel, String::from_utf8(app.lake.object(&path).await?.to_vec()).with_context(|| format!("{path} isn't text"))?);
    }
    ensure!(files.contains_key("pondra.toml"), "{folder} holds no pondra.toml: a project's folder (pondra export, or pondra init)");
    let a = Ask { files, env: v["env"].as_str().map(String::from), commit: v["commit"].as_str().map(String::from), test: v["test"] == true, prune: v["prune"] == true, ..Default::default() };
    let out = ask(app, verb, a, who).await?;
    // (what a refusal is, as a row: the refused lines of a plan or a status)
    let refusals = |k: &str| out[k]["refused"].as_array().into_iter().flatten().map(|r| j!({"mark": "!", "change": "refuse", "state": "refused", "kind": "refused", "name": "", "what": r})).collect::<Vec<Value>>();
    let steps: Vec<Value> = match verb {
        Verb::Apply => out["steps"].as_array().cloned().unwrap_or_default(),
        Verb::Status => out["status"]["lines"].as_array().into_iter().flatten().cloned().chain(refusals("status")).collect(),
        _ => out["plan"]["steps"].as_array().into_iter().flatten().cloned().chain(refusals("plan")).collect(),
    };
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use std::sync::Arc;
    let col = |k: &str| Arc::new(steps.iter().map(|s| s[k].as_str().map(String::from)).collect::<StringArray>()) as ArrayRef;
    let cols: &[&str] = match verb {
        Verb::Status => &["state", "mark", "kind", "name", "what", "who", "at"],
        _ => &["mark", "change", "kind", "name", "what"],
    };
    let batch = datafusion::arrow::array::RecordBatch::try_from_iter(cols.iter().map(|c| (*c, col(c))))?;
    Ok(Answer::rows(vec![batch]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_database_is_one_nothing_made() {
        let r = |status: &str, new: bool| Record { project: "sales".into(), status: status.into(), new, ..Default::default() };
        let n = |all: &[Record], empty: bool| new_database(all, "sales", empty);
        assert!(n(&[], true));
        assert!(!n(&[], false)); // (objects made by hand: its migrations run)
        assert!(n(&[r("failed", true)], false)); // (a first apply that failed, run again)
        assert!(!n(&[r("failed", true), r("ok", true)], false));
        assert!(!n(&[r("tests_failed", true)], false)); // (applied: only its tests failed)
        assert!(!n(&[r("failed", false)], false));
        // (another team's applies to the database: this project's first apply is still new to it)
        let core = Record { project: "core".into(), ..r("ok", true) };
        assert!(new_database(&[core.clone()], "sales", true));
        assert!(!new_database(&[core.clone(), r("ok", true)], "sales", true));
        assert!(!new_database(&[core], "core", false));
    }

    #[test]
    fn heads() {
        let h = |s: &str| head(s).unwrap().unwrap();
        assert_eq!(h("CREATE TABLE Sales.Orders (id BIGINT)"), (Kind::named("table"), "sales.orders".into()));
        assert_eq!(h("create or replace materialized view public.big as select 1"), (Kind::named("materialized view"), "big".into()));
        assert_eq!(h("-- the rate\nCREATE MACRO IF NOT EXISTS \"Rate\"(x) AS x * 2"), (Kind::named("macro"), "Rate".into()));
        assert_eq!(h("CREATE EXTERNAL TABLE logs STORED AS PARQUET LOCATION 'x/'"), (Kind::named("view"), "logs".into()));
        assert_eq!(h("CREATE INDEX by_day ON sales.orders (day)"), (Kind::named("index"), "sales.by_day".into()));
        assert_eq!(h("CREATE INDEX IF NOT EXISTS by_id ON orders (id)"), (Kind::named("index"), "by_id".into()));
        assert_eq!(h("CREATE SEQUENCE sales.n"), (Kind::named("sequence"), "sales.n".into()));
        assert_eq!(h("CREATE TYPE mood AS ENUM ('a')"), (Kind::named("type"), "mood".into()));
        assert_eq!(h("GRANT SELECT ON TABLE t TO analyst").0, Kind::Grant);
        assert!(head("CREATE UNIQUE INDEX u ON t (a)").unwrap_err().to_string().contains("UNIQUE (a, b)"));
        assert!(head("CREATE INDEX sales.idx ON sales.orders (day)").unwrap_err().to_string().contains("without a schema"));
        assert!(head("INSERT INTO t VALUES (1)").unwrap_err().to_string().contains("migrations/"));
        assert!(head("CREATE USER ann").unwrap_err().to_string().contains("environment's"));
        assert!(head("CREATE SHARE acme").unwrap_err().to_string().contains("shares and recipients"));
        assert!(head("CREATE RECIPIENT acme_corp").unwrap_err().to_string().contains("shares and recipients"));
        assert!(head("GRANT SELECT ON SHARE acme TO RECIPIENT acme_corp").unwrap_err().to_string().contains("shares and recipients"));
        assert!(head("CREATE TABLE prod.sales.orders (id INT)").unwrap_err().to_string().contains("without their database"));
        assert!(matches!(head("CREATE TABLE function (id INT)"), Ok(Some((k, _))) if k.is("table")));
        assert!(head("-- only a comment").unwrap().is_none());
    }

    #[test]
    fn an_attach_takes_read_only_and_endpoint() {
        let plain = Attach { url: "s3://b/erp".into(), kind: None, read_only: false, endpoint: None };
        assert_eq!(attach_sql("erp", &plain), "ATTACH 's3://b/erp' AS erp"); // (unchanged form)
        let ro = Attach { kind: Some("delta".into()), read_only: true, ..plain.clone() };
        assert_eq!(attach_sql("erp", &ro), "ATTACH 's3://b/erp' AS erp (TYPE delta, READ_ONLY)");
        let ice = Attach { url: "s3://b/erp".into(), kind: Some("iceberg".into()), read_only: false, endpoint: Some("https://c/it's".into()) };
        assert_eq!(attach_sql("erp", &ice), "ATTACH 's3://b/erp' AS erp (TYPE iceberg, ENDPOINT 'https://c/it''s')");
        // (a project's pondra.toml sets them: the attach it declares ends with the option)
        let files = BTreeMap::from([("pondra.toml".to_string(), "[project]\nname = \"s\"\n[env.prod.attach.erp]\nurl = \"s3://b/erp\"\nread_only = true\n".to_string())]);
        let p = project(&Ask { files, env: Some("prod".into()), ..Default::default() }).unwrap();
        let attaches: Vec<&Declared> = p.objects.iter().filter(|d| matches!(d.kind, Kind::Attach)).collect();
        assert_eq!(attaches.len(), 1);
        assert!(attaches[0].sql.ends_with("(READ_ONLY)"), "{}", attaches[0].sql);
    }

    #[test]
    fn fingerprints() {
        let none = (HashMap::new(), BTreeMap::new());
        let f = |s: &str| fingerprint(s, &none.0, &none.1);
        assert_eq!(f("CREATE TABLE t (a INT)"), f("create table T(\n  a int -- the a\n);"));
        assert_eq!(f("CREATE OR REPLACE VIEW v AS SELECT 1"), f("CREATE VIEW v AS SELECT 1"));
        assert_ne!(f("CREATE VIEW v AS SELECT 1"), f("CREATE VIEW v AS SELECT 2"));
        assert_ne!(f("CREATE VIEW v AS SELECT 'a'"), f("CREATE VIEW v AS SELECT 'A'"));
        let values = HashMap::from([("min".to_string(), j!(10))]);
        assert_ne!(fingerprint("CREATE VIEW v AS SELECT * FROM t WHERE a > $min", &values, &none.1), fingerprint("CREATE VIEW v AS SELECT * FROM t WHERE a > $min", &HashMap::from([("min".to_string(), j!(20))]), &none.1));
    }

    #[test]
    fn order() {
        let d = |word: &str, name: &str, sql: &str| Declared { kind: Kind::named(word), name: name.into(), sql: sql.into(), file: String::new(), print: String::new() };
        let all = ordered(vec![d("task", "t", ""), d("materialized view", "b", "SELECT * FROM a"), d("materialized view", "a", "SELECT * FROM orders"), d("table", "orders", ""), d("schema", "s", "")]);
        assert_eq!(all.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), ["s", "orders", "a", "b", "t"]);
        let all = ordered(vec![d("index", "by_day", ""), d("sequence", "n", ""), d("table", "orders", ""), d("type", "mood", "")]);
        assert_eq!(all.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), ["n", "mood", "orders", "by_day"]); // (a sequence or type before the tables that use it; an index after its table)
        // (a table after the table its FOREIGN KEY references, written before it or not)
        let all = ordered(vec![d("table", "orders", "CREATE TABLE orders (c INT REFERENCES customers NOT ENFORCED)"), d("table", "customers", "CREATE TABLE customers (id INT PRIMARY KEY)")]);
        assert_eq!(all.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), ["customers", "orders"]);
        assert_eq!(revoke("GRANT SELECT ON TABLE t TO analyst"), "REVOKE SELECT ON TABLE t FROM analyst");
        assert_eq!(revoke("GRANT SELECT ON TABLE t TO analyst WHERE note = 'to do'"), "REVOKE SELECT ON TABLE t FROM analyst WHERE note = 'to do'", "that filter's grant only");
        assert_eq!(or_replace("CREATE VIEW v AS SELECT 1"), "CREATE OR REPLACE VIEW v AS SELECT 1");
        assert_eq!(quoted("sales.order"), "sales.\"order\"");
    }

    #[test]
    fn a_sequence_is_altered_and_keeps_its_next_value() {
        assert_eq!(alter_sequence("CREATE SEQUENCE n"), "ALTER SEQUENCE n");
        assert_eq!(alter_sequence("create or replace sequence if not exists sales.n increment by 2"), "ALTER SEQUENCE sales.n increment by 2");
        assert_eq!(alter_sequence("-- the ids: one per order\nCREATE SEQUENCE sales.n START WITH 5"), "-- the ids: one per order\nALTER SEQUENCE sales.n START WITH 5");
    }

    #[test]
    fn enum_labels_are_read_as_written() {
        assert_eq!(labels("CREATE TYPE mood AS ENUM ('sad', 'it''s', 'ok')"), ["sad", "it's", "ok"]);
        assert_eq!(labels("-- an enum (not a label)\nCREATE TYPE enum AS ENUM ()"), Vec::<String>::new());
        assert_eq!(text("it's"), "'it''s'");
    }

    #[test]
    fn later_objects_are_refused_by_name() {
        let later = |p: &str| later_object(p).is_some();
        assert!(later("objects/sales/overview.dashboard.yaml") && later("objects/p.yml") && later("objects/sales/load.py"));
        assert!(!later("objects/a.sql") && !later("seeds/a.yaml") && !later("tests/a.py") && !later("pondra.toml") && !later("objects/py"));
        for (file, words) in [("objects/a.dashboard.yaml", "pipelines and dashboards in YAML come in 1.1"), ("objects/sales/load.py", "pipelines in Python come in 1.1")] {
            let mut files = BTreeMap::new();
            files.insert("pondra.toml".to_string(), "[project]\nname = \"sales\"\n".to_string());
            files.insert(file.to_string(), String::new());
            let err = project(&Ask { files, ..Default::default() }).err().unwrap();
            assert!(err.to_string().contains(&format!("{file}: {words}")), "{err}");
        }
    }

    #[test]
    fn renames_are_read() {
        let r = |from: &str, to: &str| (from.to_string(), to.to_string());
        assert_eq!(renames("ALTER TABLE sales.orders RENAME TO orders2;\nSELECT 1;"), [r("sales.orders", "sales.orders2")]);
        assert_eq!(renames("alter table public.t rename to u"), [r("t", "u")]);
        assert_eq!(renames("ALTER TABLE a.t RENAME TO b.u"), [r("a.t", "b.u")]);
        assert_eq!(renames("ALTER TABLE t ADD COLUMN c INT"), Vec::<(String, String)>::new());
    }

    /// A materialized view over a topic is one, as an apply sees the database: not a table of that name, and its
    /// statement the one written, so a second apply has nothing to do (it made it again, and was refused, before).
    #[tokio::test]
    async fn a_topic_fed_view_is_a_materialized_view() {
        crate::auth::as_node(topic_fed()).await
    }

    /// A plain view over a materialized view follows it: an apply that makes the view again drops the plain view first (and makes
    /// it again after), and a prune drops each object after the objects that read it (`readers_first`): no drop meets a reader
    /// still there, as `DROP VIEW` and `DROP MATERIALIZED VIEW` now refuse.
    #[tokio::test]
    async fn a_plain_view_over_a_materialized_view_follows_it() {
        crate::auth::as_node(async {
            let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
            let node = crate::auth::Principal::node();
            crate::write::create_table(&lake, "t", r#"{"columns": [["x", "Int64"]]}"#).await.unwrap();
            for sql in ["CREATE MATERIALIZED VIEW mv AS SELECT x FROM t", "CREATE VIEW pv AS SELECT * FROM mv", "CREATE VIEW w AS SELECT * FROM pv"] {
                let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(sql) else { panic!("{sql}") };
                for d in ds {
                    crate::ddl::apply(&lake, d, &node).await.unwrap();
                }
            }
            let declared = |word: &str, name: &str| Declared { kind: Kind::named(word), name: name.into(), sql: String::new(), file: String::new(), print: String::new() };
            let objects = [declared("table", "t"), declared("materialized view", "mv"), declared("view", "pv"), declared("view", "w")];
            let names = |v: Vec<&Declared>| v.iter().map(|d| d.name.clone()).collect::<Vec<_>>();
            assert_eq!(names(followers(&lake, &objects, "mv").await.unwrap()), ["pv", "w"], "a view over it, and the view over that");
            let step = |word: &str, name: &str| Step { mark: "-", change: "drop", kind: word.into(), name: name.into(), what: String::new(), drift: false, replaced: None, sql: vec![] };
            let gone = vec![step("table", "t"), step("view", "pv"), step("materialized view", "mv"), step("view", "w")];
            let order: Vec<String> = readers_first(&lake, gone).await.unwrap().into_iter().map(|s| s.name).collect();
            assert_eq!(order, ["w", "pv", "mv", "t"], "each after what reads it");
        })
        .await
    }

    /// An apply keeps the hand version a step replaces: a view changed by hand is a `~` step with `drift` and `replaced`.
    #[test]
    fn an_old_exports_kept_way_is_read_as_its_new_form() {
        // (exported before M17b: SHOW CREATE wrote `refresh = …`, which a CREATE now refuses, 0A000)
        let mut files = BTreeMap::new();
        files.insert("pondra.toml".to_string(), "[project]\nname = \"sales\"\n".to_string());
        files.insert("objects/m.sql".to_string(), "CREATE MATERIALIZED VIEW m WITH (refresh = 'by key') AS\nSELECT a, count(*) AS n FROM t GROUP BY a;\n".to_string());
        let p = project(&Ask { files, ..Default::default() }).unwrap();
        let new = "CREATE MATERIALIZED VIEW m AS\nSELECT a, count(*) AS n FROM t GROUP BY a";
        assert_eq!(p.objects[0].sql, new);
        assert_eq!(p.objects[0].print, fingerprint(new, &HashMap::new(), &BTreeMap::new()), "it plans as the view the database now has");
    }

    #[tokio::test]
    async fn an_apply_keeps_the_hand_version_it_replaces() {
        crate::auth::as_node(async {
            let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
            let node = crate::auth::Principal::node();
            let mut files = BTreeMap::new();
            files.insert("pondra.toml".to_string(), "[project]\nname = \"sales\"\n".to_string());
            files.insert("objects/v.sql".to_string(), "CREATE VIEW v AS SELECT 1 AS x".to_string());
            let p = project(&Ask { files, ..Default::default() }).unwrap();
            // (the apply made the view, and its record keeps what the database had after)
            let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse("CREATE VIEW v AS SELECT 1 AS x") else { panic!("the view") };
            for d in ds {
                crate::ddl::apply(&lake, d, &node).await.unwrap();
            }
            let now = current(&lake).await.unwrap();
            let then = fingerprint(&now["view v"].sql, &HashMap::new(), &BTreeMap::new());
            let objects: BTreeMap<String, (String, String)> = p.objects.iter().map(|d| (d.key(), (d.print.clone(), then.clone()))).collect();
            let record = Record { n: 1, project: "sales".into(), who: "test".into(), started_ms: 0, status: "ok".into(), objects, ..Default::default() };
            keep(&lake, false, 0, &serde_json::to_vec(&record).unwrap()).await.unwrap();
            // (changed by hand: the next plan replaces it)
            let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse("CREATE OR REPLACE VIEW v AS SELECT 2 AS x") else { panic!("the hand change") };
            for d in ds {
                crate::ddl::apply(&lake, d, &node).await.unwrap();
            }
            let planned = plan(&lake, &p, false, false, &crate::rights::Scope::everything()).await.unwrap();
            let s = planned.steps.iter().find(|s| s.name == "v").unwrap();
            assert!(s.drift && s.mark == "~", "{s:?}");
            let j = step_json(s);
            assert_eq!(j["drift"], true);
            assert!(j["replaced"].as_str().is_some_and(|r| r.contains('2')), "{j}");
        })
        .await
    }

    #[test]
    fn what_a_database_is_binds_once() {
        let bound = bind("sales", None, Some("prod"), "ann", 1).unwrap().unwrap();
        assert!(bind("sales", Some(&bound), Some("prod"), "", 0).unwrap().is_none());
        assert!(bind("sales", Some(&bound), Some("PROD"), "", 0).unwrap().is_none());
        assert_eq!(crate::codes::of(&bind("sales", Some(&bound), Some("dev"), "", 0).err().expect("refused")), "42501");
        assert!(bind("sales", Some(&bound), None, "", 0).unwrap().is_none());
        // a clone never takes its base's environment, and is never its base's name; `dev` is a branch's own
        let clone = Identity::of_clone(Some(bound.clone()), "prod", "", 0);
        assert!(clone.not.iter().any(|n| n == "prod") && clone.env.is_none() && clone.id != bound.id);
        assert_eq!(crate::codes::of(&bind("sales_copy", Some(&clone), Some("prod"), "", 0).err().expect("refused")), "42501");
        let dev = bind("sales_copy", Some(&clone), Some("dev"), "", 0).unwrap().unwrap();
        // a branch of that one still binds dev
        let inner = Identity::of_clone(Some(dev), "add_discounts", "", 0);
        assert!(bind("sales_copy", Some(&inner), Some("dev"), "", 0).unwrap().is_some());
        assert_eq!(Identity::of_clone(None, "dev", "", 0).not, Vec::<String>::new(), "a base named dev adds nothing");
    }

    #[tokio::test]
    async fn a_missing_secret_is_made_though_the_record_has_it() {
        crate::auth::as_node(async {
            let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
            let scope = crate::rights::Scope::everything();
            let toml = ("pondra.toml".to_string(), "[project]\nname = \"sales\"\n".to_string());
            let secret = ("objects/s.sql".to_string(), "CREATE SECRET shop_login (TYPE s3, KEY_ID 'i', SECRET 's')".to_string());
            let p = project(&Ask { files: [toml.clone(), secret].into(), ..Default::default() }).unwrap();
            let empty = project(&Ask { files: [toml].into(), ..Default::default() }).unwrap();
            let print = p.objects[0].print.clone();
            let record = Record { project: "sales".into(), status: "ok".into(), objects: BTreeMap::from([("secret shop_login".to_string(), (print.clone(), print))]), ..Default::default() };
            lake.cat.commit(vec![(record_key(1), json(&record))], &[]).await.unwrap();
            let made = |pl: &Plan| pl.steps.iter().any(|s| s.name == "shop_login" && s.mark == "+");
            let dropped = |pl: &Plan| pl.steps.iter().any(|s| s.name == "shop_login" && s.mark == "-");
            // the record has it, the database doesn't: made again; and a prune has nothing to drop (no DROP SECRET of it)
            assert!(made(&plan(&lake, &p, false, false, &scope).await.unwrap()), "a declared secret the database lacks is made");
            assert!(!dropped(&plan(&lake, &empty, true, false, &scope).await.unwrap()));
            // the database has it: no step, and a prune drops it
            lake.cat.commit(vec![(crate::ext::secret_key("shop_login"), json(&j!({})))], &[]).await.unwrap();
            let there = plan(&lake, &p, false, false, &scope).await.unwrap();
            assert!(!made(&there) && !dropped(&there));
            assert!(dropped(&plan(&lake, &empty, true, false, &scope).await.unwrap()));
        })
        .await
    }

    /// An old record (no apply fields) still parses; a record with them keeps them and writes only what is set.
    #[test]
    fn a_record_keeps_the_apply_fields() {
        let old: Record = serde_json::from_value(j!({"n": 1, "project": "sales", "who": "ann", "started_ms": 0, "status": "ok"})).unwrap();
        assert!(old.plan.is_none() && old.change.is_none() && old.approval.is_none());
        assert!(serde_json::to_value(&old).unwrap().get("plan").is_none(), "an unset field is not written");
        let r = Record { plan: Some("p1".into()), kind: Some("hotfix".into()), tag: Some("v1.2".into()), run: Some("https://ci.example/1".into()), change: Some("PR 7".into()), reason: Some("prod is down".into()), ..old.clone() };
        let back: Record = serde_json::from_value(serde_json::to_value(&r).unwrap()).unwrap();
        assert_eq!((back.plan.as_deref(), back.kind.as_deref(), back.tag.as_deref()), (Some("p1"), Some("hotfix"), Some("v1.2")));
        assert_eq!((back.run.as_deref(), back.change.as_deref()), (Some("https://ci.example/1"), Some("PR 7")));
        assert_eq!(back.reason.as_deref(), Some("prod is down"), "an emergency's reason (E10)");
    }

    async fn topic_fed() {
        let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let none = (HashMap::new(), BTreeMap::new());
        // (the topic by its table's name, as the front names it before the catalog sees the statement)
        let topic = crate::ext_names::name(&crate::ext_names::Spec { urls: vec!["kafka://127.0.0.1:9/clicks".into()], format: "kafka".into(), options: BTreeMap::new() });
        for (name, sql) in [
            ("clicks", "CREATE MATERIALIZED VIEW clicks AS SELECT key, value FROM 'kafka://127.0.0.1:9/clicks'"),
            ("late", "CREATE MATERIALIZED VIEW late WITH (start = 'latest') AS SELECT upper(value) AS v FROM 'kafka://127.0.0.1:9/clicks' WHERE key IS NOT NULL"),
        ] {
            let named = sql.replace("'kafka://127.0.0.1:9/clicks'", &format!("\"{topic}\""));
            let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(&named) else { panic!("{sql}") };
            for d in ds {
                crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await.unwrap();
            }
            let now = current(&lake).await.unwrap();
            assert!(!now.contains_key(&format!("table {name}")), "{:?}", now.keys().collect::<Vec<_>>());
            let shown = &now[&format!("materialized view {name}")].sql;
            assert_eq!(fingerprint(shown, &none.0, &none.1), fingerprint(sql, &none.0, &none.1), "{shown}");
        }
    }
}
