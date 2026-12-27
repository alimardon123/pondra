//! Plan and apply (ADR-047 §4): a project, files that say what every object is, made true in a
//! database; and a database written out as such files (`export`).
//!
//! - **A project** is files: `pondra.toml` (its name, and each environment's values and attached
//!   catalogs), `objects/**/*.sql` (definitions in any layout, several to a file), `migrations/*.sql`
//!   (one-off steps, each run once in each database, in name order (`order_key`: by number, then name), after what is added and before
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
//!   migration once `dm/<project>/<file>` (its print `df/…` beside it: `migrations_due` says which are due), and its files are kept under `files/.deploys/<n>/`. Run
//!   again, an apply finds nothing to do: that is also how one that stopped half way is finished.
//!   The stored keys and folder keep the old word, deploy (`dl`, `dp/`, `dm/`, `files/.deploys/`, the
//!   job ids): they are the lake's format, so a rename must not move them.
//! - **One owner per object**: an apply refuses to change an object another project's apply made.
//!   In a branch, the tasks an apply makes start suspended, as the branch's own did (ADR-047 §3).

use pondra_base::sorts::Sorts;
use crate::objects::{ident, name_sql as quoted, sql_type}; // (`SHOW CREATE`'s statements: an export reads as it does)
use crate::answer::Answer;
use crate::routines::Who;
use crate::app::App;
use crate::branch::{Identity, IDENTITY}; // (what a database is: `branch` keeps it, as a clone makes it)
use crate::envs::{Toml, BRANCH};
use crate::applies::{bind, kept_key, last_finished, migration_key, plan_file, ran, records, spent, split_key, Kept, Passed, Ran, Record, Shape, LOCK}; // (an apply's record, as the lake keeps it)
use crate::store::{json, Lake, TableMeta};
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::tokenizer::Token;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::{BTreeMap, HashMap};

/// The `project` extension (a project's plans, applies and migrations; the workspace's files run; its Git folders), as
/// the registry knows it: its catalog records, its own procedures and its table calls.
pub static PROJECT: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "project",
    requires: &[],
    register: |r| {
        r.section_mut::<crate::records::Prefixes>().add(PREFIXES);
        let p = r.section_mut::<crate::routines::OwnProcedures>();
        p.add(&crate::workspace::RUN);
        p.add(&PROCEDURES);
        p.add(&crate::git::PROCEDURES);
        let t = r.section_mut::<crate::host::TableCalls>();
        t.add(|lake, sql| Box::pin(crate::workspace::parameters_in(lake, sql)));
        t.add(|lake, sql| Box::pin(crate::git::status_in(lake, sql)));
    },
};

/// A project's records in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: "dp/", owner: "apply", holds: "each apply of a project, by number (record_key)" },
    crate::records::Prefix { prefix: "dm/", owner: "apply", holds: "the migrations a project has run, when (migration_key)" },
    crate::records::Prefix { prefix: "pa/", owner: "apply", holds: "a plan that waits for an approval, kept whole (applies::kept_key)" },
    crate::records::Prefix { prefix: "df/", owner: "apply", holds: "each migration's print as it ran, and whether capture recorded it (migration_print_key)" },
    crate::records::Prefix { prefix: LOCK, owner: "apply", holds: "the apply under way, and when it last said it was alive" },
    crate::records::Prefix { prefix: IDENTITY, owner: "apply", holds: "which environment the database is, and the ones it may never be" },
];

/// What is asked of a project: `POST /plan`, `/apply`, `/test`, `/status` and `/capture` (`CALL plan`, `CALL
/// apply`, `CALL status`; capture writes files, so only the command line and `POST /capture` ask it).
#[derive(Clone, Copy, PartialEq)]
pub enum Verb {
    Plan,
    Apply,
    Test,
    Status,
    Capture,
    Approve, // (`POST /approve {"plan": id, "note": …}`: an approver accepts a plan that waits, E3)
}

/// An apply, plan or test asked for: the project's files, as the command line sends them.
#[derive(Deserialize, Default)]
pub struct Ask {
    #[serde(default)]
    pub files: BTreeMap<String, String>, // its path in the project → its text (none: a kept plan, asked by its `plan`)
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
    #[serde(default)]
    pub note: Option<String>, // an approval's: why it is accepted, in the approver's words (`Verb::Approve`)
    #[serde(default)]
    pub force: bool, // replace what someone else changed by hand outside an apply (ADR-207); a plan's too, never part of its id
}

/// The ATTACH that makes an environment's attachment: its url, then the options it sets (as ATTACH takes them).
fn attach_sql(name: &str, a: &crate::envs::Attach) -> String {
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

    /// What takes one away (`--prune`): a statement, or none.
    fn drop(self, name: &str) -> Vec<String> {
        match self {
            Kind::Grant => {
                let grant = format!("GRANT {name}");
                if crate::pg_roles::keeps_nothing(&grant) { vec![] } else { vec![revoke(&grant)] } // (`GRANT CONNECT ON DATABASE d`: nothing to take back)
            }
            Kind::Attach => vec![format!("DETACH {}", quoted(name))],
            Kind::Object(_) => vec![format!("DROP {} {}", self.word().to_uppercase(), quoted(name))],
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

/// Whether `k` is the backup task a clone carries from its base (ADR-220): the copy of the base's `backup` task, which is
/// suspended, and which this database's pondra.toml doesn't declare. Its base keeps it; the clone neither drops it nor lists it.
pub(crate) fn clones_backup(now: &BTreeMap<String, Current>, k: &str) -> bool {
    k == key(Kind::named("task"), crate::envs::BACKUP_TASK) && now.get(k).is_some_and(|c| crate::backup::creates_backup(&c.sql))
}

/// What a project's files say, for one environment.
pub(crate) struct Project {
    pub(crate) name: String,
    pub(crate) objects: Vec<Declared>,
    pub(crate) migrations: Vec<(String, String)>, // (file, text), in name order
    seeds: Vec<(String, String)>, // (file, text): rows a new database starts with, in name order
    tests: Vec<(String, String)>,
    pub(crate) values: HashMap<String, Value>,
    protect: bool, // (the chosen environment's `protected`: the apply protects the database)
    approval: bool, // (the chosen environment's `approval`: the apply turns the approval on, as `protected` is)
    pub(crate) asked: String, // (what was asked, in full: `asked`, the plan's id is made of it)
    pub(crate) files: String, // (the files' hash: `files_hash`, what a release path compares)
    pub(crate) release: Option<Vec<String>>, // (the stages `[project] release` names, in order)
    pub(crate) databases: BTreeMap<String, String>, // (each declared environment's database, by its name: `envs::database_of`)
    pub(crate) schemas: Option<Vec<String>>, // (the only schemas it may change, `[project] schemas`; None: any)
    pub(crate) unset: Vec<String>, // (the chosen section's secrets the ask doesn't carry: a plan goes on without them, `all_values` refuses the rest)
}

impl Project {
    /// What its apply may change, with `steps` to make (ADR-163): its schemas, and the roles, secrets and attachments it
    /// declares or takes away. None: `[project]` names no schemas, and nothing holds it.
    fn fence(&self, steps: &[Step]) -> Option<crate::protect::Fence> {
        let schemas = self.schemas.clone()?;
        let keys = self.objects.iter().map(|d| (d.kind.word(), &d.name)).chain(steps.iter().map(|s| (s.kind.as_str(), &s.name)));
        let own = keys.filter(|(kind, _)| matches!(*kind, "role" | "secret" | "attach")).map(|(kind, name)| format!("{kind} {name}")).collect();
        Some(crate::protect::Fence { project: self.name.clone(), schemas, own })
    }

    /// Whether `k`, an object of the database, is in a schema the project's objects are in: what its
    /// migrations could have changed. Another schema's objects, an empty schema and roles aren't.
    pub(crate) fn holds(&self, k: &str) -> bool {
        let (word, name) = split_key(k);
        let schema = |kind: Kind, name: &str| match kind {
            Kind::Object(k) if matches!(k.family, "relation" | "routine" | "task" | "type") => Some(name.split_once('.').map_or(crate::text::PUBLIC, |(s, _)| s).to_string()),
            _ => None,
        };
        let Some(theirs) = Kind::of(word).and_then(|kind| schema(kind, name)) else { return false };
        // (what pondra.toml declares is no object of the files: a backup task in `public` holds no schema of its own)
        self.objects.iter().filter(|d| d.file != "pondra.toml").any(|d| schema(d.kind, &d.name).as_ref() == Some(&theirs) || (d.kind.is("schema") && d.name == theirs))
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

/// What an apply is asked, in full (the plan's `asked`): the files, the environment, prune, and each secret's name and
/// sha256, never its value. A changed `$value`, test or secret that a migration uses changes it, so the plan shown is the
/// plan applied. The commit, the tag and the run aren't in it: they say where the project came from, not what it makes.
pub(crate) fn asked(ask: &Ask) -> Result<String> {
    let secrets: BTreeMap<&String, String> = ask.secrets.iter().map(|(n, v)| (n, crate::users::sha256(v))).collect();
    Ok(crate::users::sha256(&serde_json::to_string(&(&ask.files, &ask.env, ask.prune, secrets))?))
}

/// The hash of the files a project is made of (ADR-136): sha256 over each file `project` reads, sorted by path, each as the line
/// `path<TAB>sha256` with its text's `\r\n` read as `\n`. Those files: pondra.toml, objects/*.sql, and the .sql files directly in
/// migrations/, seeds/ and tests/. Another file (a query beside them that `CALL apply` finds) is not in it. A secret's value
/// is not seen here: a `$name`'s value that changes is not a change of the files.
pub(crate) fn files_hash(files: &BTreeMap<String, String>) -> String {
    let mut lines = String::new();
    for (path, text) in files.iter().filter(|(p, _)| reads(p)) {
        lines.push_str(&format!("{path}\t{}\n", crate::users::sha256(&text.replace("\r\n", "\n"))));
    }
    crate::users::sha256(&lines)
}

/// Whether `project` reads the file at `path` (the rule `files_hash` takes its files by).
fn reads(path: &str) -> bool {
    path == "pondra.toml" || (path.starts_with("objects/") && path.ends_with(".sql")) || ["migrations/", "seeds/", "tests/"].iter().any(|dir| directly(dir, path).is_some())
}

/// The name of the .sql file at `path` in `dir`, when it is directly in it: a migration, a seed or a test.
fn directly<'a>(dir: &str, path: &'a str) -> Option<&'a str> { path.strip_prefix(dir).filter(|f| f.ends_with(".sql") && !f.contains('/')) }

pub(crate) fn project(ask: &Ask) -> Result<Project> {
    let asked = asked(ask)?;
    if let Some((path, what)) = ask.files.keys().find_map(|p| Some((p, later_object(p)?))) {
        return Err(crate::codes::coded("0A000", format!("{path}: {what}; until then a project's objects are .sql files")));
    }
    let toml = match ask.files.get("pondra.toml") {
        Some(t) => crate::envs::read(t)?,
        None => Toml::default(),
    };
    ensure!(!toml.project.name.is_empty(), crate::codes::coded("22023", "pondra.toml says the project's name: [project] name = \"sales\" (pondra init writes one)"));
    ensure!(toml.project.name.chars().all(|c| c.is_alphanumeric() || "_-".contains(c)), crate::codes::coded("22023", "a project's name is letters, digits, _ and -"));
    // (a branch's values are `[branch]`'s: the CLI sends the name `branch` for every branch, and only where [branch] is)
    let declared = |e: &str| toml.env.contains_key(e) || (e == BRANCH && toml.branch.is_some());
    if let Some(e) = ask.env.as_ref().filter(|e| !declared(e)) {
        // (the CLI sends only a declared name: `project::section`)
        let mut names: Vec<String> = toml.env.keys().cloned().collect();
        names.extend(toml.branch.as_ref().map(|_| BRANCH.to_string()));
        let list = if names.is_empty() { "none".to_string() } else { names.join(", ") };
        return Err(crate::codes::coded("22023", format!("env '{e}' isn't in pondra.toml, which declares {list}: name one of them, or add [env.{e}]")));
    }
    let env = match ask.env.as_deref() {
        Some(BRANCH) => toml.branch.as_ref(),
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
    // (an environment's `backup` is the task pondra.toml declares, as an objects/ file would: an object of that name in an
    // objects/ file is then declared twice, and refused as such)
    if let Some(b) = env.and_then(|e| e.backup.as_ref()) {
        let sql = crate::envs::backup_task(b);
        let d = Declared { kind: Kind::named("task"), name: crate::envs::BACKUP_TASK.into(), print: fingerprint(&sql, &values, &ask.secrets), sql, file: "pondra.toml".into() };
        seen.insert(d.key(), d.file.clone());
        objects.push(d);
    }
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
                bail!(crate::codes::coded("42710", format!("{} is declared twice: in {other} and in {path}", d.key())));
            }
            objects.push(d);
        }
    }
    let of = |dir: &str| ask.files.iter().filter_map(|(p, t)| Some((directly(dir, p)?.to_string(), t.clone()))).collect::<Vec<_>>();
    let protect = env.is_some_and(|e| e.protected);
    let approval = env.is_some_and(|e| e.approval);
    let mut migrations = of("migrations/");
    migrations.sort_by_cached_key(|(f, _)| order_key(f)); // (the order they run in, and "sorts before" is judged by: `order_key`)
    let databases = toml.env.keys().map(|e| (e.clone(), crate::envs::database_of(&toml, e))).collect();
    let unset: Vec<String> = env.map(|e| e.secrets.keys().filter(|n| !ask.secrets.contains_key(*n)).cloned().collect()).unwrap_or_default();
    Ok(Project { name: toml.project.name, objects: ordered(objects), migrations, seeds: of("seeds/"), tests: of("tests/"), values, protect, approval, asked, files: files_hash(&ask.files), release: toml.project.release, databases, schemas: toml.project.schemas, unset })
}

fn first_line(sql: &str) -> String { sql.trim().lines().next().unwrap_or_default().chars().take(80).collect() }

/// The kinds a project declares, as the registry lists them (those it doesn't refuse).
fn declarable() -> String { crate::objects::all_kinds().filter(|k| k.project.is_none()).map(|k| k.name).collect::<Vec<_>>().join(", ") }

/// What a statement in `objects/` makes, and its name inside the database. None: nothing (a
/// comment alone).
pub(crate) fn head(sql: &str) -> Result<Option<(Kind, String)>> {
    let Some(tokens) = crate::text::tokens(sql) else { bail!(crate::codes::coded("42601", "not SQL the plan can read")) };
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
        "attach" => bail!(crate::codes::coded("22023", "an attached lake or catalog is each environment's: [env.prod] attach.events = { type = \"kafka\", url = \"…\" } in pondra.toml")),
        _ => bail!(crate::codes::coded("0A000", "objects/ holds what objects are (CREATE …, GRANT …); the rows a new database starts with go in seeds/, one-off changes in migrations/")),
    }
    if word(i) == "or" && word(i + 1) == "replace" {
        i += 2;
    }
    ensure!(!matches!(word(i).as_str(), "temp" | "temporary"), crate::codes::coded("0A000", "a temporary object is a session's, not a project's: leave TEMPORARY out"));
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
        ("unique", "index") => bail!(crate::codes::coded("0A000", "write a UNIQUE in its table's statement (UNIQUE (a, b)): a project keeps it with the table")),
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
        ensure!(parts.len() == 1, crate::codes::coded("42602", "an index is named without a schema: it is in its table's"));
        ensure!(word(last + 1) == "on", "a project names an index as CREATE INDEX name ON table (column)");
        let table = dotted(&solid, last + 2)?.0;
        ensure!(table.len() <= 2, crate::codes::coded("42602", format!("{}: a project names objects without their database (sales.orders), as each environment is one", table.join("."))));
        crate::text::join(if table.len() == 2 { table[0].as_str() } else { crate::text::PUBLIC }, &parts[0])
    } else {
        match &parts[..] {
            [t] => t.clone(),
            [s, t] if !kind.is("schema") => crate::text::join(s, t),
            _ => bail!(crate::codes::coded("42602", format!("{}: a project names objects without their database (sales.orders), as each environment is one", parts.join(".")))),
        }
    };
    Ok(Some((kind, name)))
}

/// A name's parts from token `at` (`sales.orders` is two), and the token its last part is at.
fn dotted(solid: &[&Token], at: usize) -> Result<(Vec<String>, usize)> {
    let (mut parts, mut i) = (vec![], at);
    loop {
        match solid.get(i) {
            Some(Token::Word(w)) => parts.push(if w.quote_style.is_some() { w.value.clone() } else { w.value.to_ascii_lowercase() }),
            _ => bail!(crate::codes::coded("42602", "its name is missing")),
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

/// The `$name`s of `unset` that a statement uses, in its order: `$crm` is `crm`. Its tokens, so a value in a string or a comment isn't one.
pub(crate) fn unset_uses(sql: &str, unset: &[String]) -> Vec<String> {
    let Some(tokens) = crate::text::tokens(sql) else { return vec![] };
    let mut used = vec![];
    for t in tokens.solid_refs() {
        if let Token::Placeholder(p) = t {
            let name = p.trim_start_matches('$');
            if unset.iter().any(|u| u == name) {
                used.push(name.to_string());
            }
        }
    }
    used
}

/// How an object whose statement uses a `$name` this machine doesn't set compares with the one the project's last finished apply
/// kept (`keep_files`), without values (ADR-209): the same, changed, or unknown, when the kept files can't say.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Verdict {
    Same,
    Changed,
    Unknown,
}

/// The objects of the files the project's last finished apply kept, each as its statement without values, by key. Read here, once
/// a plan has one to compare. Empty when the files can't be read or don't make a project: then none is known to be the one kept.
async fn kept_prints(lake: &Lake, last: &Record, paths: Vec<String>) -> BTreeMap<String, String> {
    let mut files = BTreeMap::new();
    for path in std::iter::once("pondra.toml".to_string()).chain(paths) {
        if let Ok(text) = lake.object(&format!("{}{}/{path}", crate::files::APPLIES, last.n)).await {
            files.insert(path, String::from_utf8_lossy(&text).into_owned());
        }
    }
    let Ok(kept) = project(&Ask { files, ..Default::default() }) else { return BTreeMap::new() };
    kept.objects.iter().map(|d| (d.key(), fingerprint(&d.sql, &HashMap::new(), &BTreeMap::new()))).collect()
}

/// The verdicts (ADR-209) of the objects whose statements use a `$name` nobody here sets, and the notes that say so. An object the
/// last apply left and the database has is compared with what that apply kept, by its statement alone, since its value can't be
/// seen here; any other such object is noted as one that comes from the machine that applies.
async fn unset_checks(lake: &Lake, p: &Project, last: Option<&Record>, now: &BTreeMap<String, Current>, here: &std::collections::BTreeSet<String>) -> (BTreeMap<String, Verdict>, Vec<String>) {
    let there = |d: &Declared| now.contains_key(&d.key()) || (d.kind.is("secret") && here.contains(&d.name));
    let mine = |d: &Declared| last.is_some_and(|r| r.objects.contains_key(&d.key()));
    let uses: Vec<(&Declared, String)> = p.objects.iter().filter_map(|d| Some((d, unset_uses(&d.sql, &p.unset).into_iter().next()?))).collect();
    let checked: Vec<&Declared> = uses.iter().map(|(d, _)| *d).filter(|d| mine(d) && there(d)).collect();
    let files: std::collections::BTreeSet<String> = checked.iter().map(|d| d.file.clone()).collect();
    let kept = match last {
        Some(r) if !files.is_empty() => kept_prints(lake, r, files.into_iter().collect()).await,
        _ => BTreeMap::new(),
    };
    let (mut verdicts, mut notes) = (BTreeMap::new(), vec![]);
    for (d, name) in &uses {
        let owner = format!("{} {}: ", d.kind.word(), d.name);
        if !checked.iter().any(|c| c.key() == d.key()) {
            notes.push(format!("{owner}${name} isn't set here: it comes from the machine that applies"));
            continue;
        }
        let verdict = match kept.get(&d.key()) {
            Some(was) if *was == fingerprint(&d.sql, &HashMap::new(), &BTreeMap::new()) => Verdict::Same,
            Some(_) => Verdict::Changed,
            None => Verdict::Unknown,
        };
        notes.push(match verdict {
            Verdict::Unknown => format!("{owner}${name} isn't set here, so whether its value or its statement changed isn't known"),
            _ => format!("{owner}${name} isn't set here, so whether its value changed isn't known"),
        });
        verdicts.insert(d.key(), verdict);
    }
    (verdicts, notes)
}

/// An apply, a test or a capture needs every secret its environment names: a plan or a status may go on without some, which the
/// node says (`Project.unset`, ADR-209). Refused by name, at every door.
pub(crate) fn all_values(p: &Project) -> Result<()> {
    ensure!(p.unset.is_empty(), crate::codes::coded("22023", format!("secret {} isn't set here: an apply, a test or a capture needs every secret its environment names, so run it where they are set", p.unset.join(", "))));
    Ok(())
}

/// The order migrations run in, and what "sorts before" means. A leading number compares as a number, then the name, so `9-x`
/// runs before `10-x`; a name without one compares as text, and sits before the numbered names when it starts before a digit
/// and after them when it starts after one (so the order is one order: no two names sort both ways).
pub(crate) fn order_key(name: &str) -> (u8, u64, String) {
    let digits: String = name.chars().take_while(|c| c.is_ascii_digit()).collect();
    match digits.parse::<u64>() {
        Ok(n) => (1, n, name.to_string()),
        Err(_) => (if name.chars().next().is_some_and(|c| c < '0') { 0 } else { 2 }, 0, name.to_string()),
    }
}

/// A migration a plan runs: its file, its text, and `was`, the name it ran under when the file is a rename of it (recorded, never run).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Due {
    pub(crate) file: String,
    pub(crate) text: String,
    pub(crate) was: Option<String>,
}

/// What a project's migrations make due, and what refuses them: `plan`'s rules as one pure function, so its tests need no lake.
/// - A file that ran with a known print, whose text prints differently now, is refused: a migration runs once, so its text goes
///   back and the change is a new migration. On a clone, one that ran in the branch after its base was made is told to be made
///   again (`--fresh`) instead, since that is what makes the branch run it as it is now.
/// - A file that hasn't run, whose print is that of one that ran under a name no longer among the files, is that one, renamed:
///   due with `was`, recorded and never run. Each old name goes to the first file that has its print, so two alike take one.
/// - Any other pending file that sorts before one that ran here is refused: it would run late. On a clone only a file that ran
///   at or before the base was made counts (the base ran it: a branch may take a colleague's earlier migration after its own
///   ran); a file `capture` recorded doesn't count, it is numbered after the others and recorded at once.
pub(crate) fn migrations_due(files: &[(String, String)], ran: &BTreeMap<String, Ran>, base_until: Option<u64>) -> (Vec<Due>, Vec<String>) {
    let print = |text: &str| fingerprint(text, &HashMap::new(), &BTreeMap::new());
    let named = |f: &str| files.iter().any(|(g, _)| g == f);
    let mut renamable: BTreeMap<String, String> = ran.iter().filter(|(f, _)| !named(f)).filter_map(|(f, r)| Some((f.clone(), r.print.clone()?))).collect();
    let (mut due, mut refused) = (vec![], vec![]);
    for (file, text) in files {
        if let Some(r) = ran.get(file) {
            if r.print.as_deref().is_some_and(|was| was != print(text)) {
                refused.push(match base_until.is_some_and(|b| r.at_ms > b) {
                    true => format!("migrations/{file} changed after it ran in this branch: pondra apply --fresh makes the branch again and runs it as it is now"),
                    false => format!("migrations/{file} was changed after it ran here: a migration runs once, so put its text back and write the change as a new migration"),
                });
            }
            continue;
        }
        let here = print(text);
        if let Some(old) = renamable.iter().find(|(_, was)| **was == here).map(|(old, _)| old.clone()) {
            renamable.remove(&old);
            due.push(Due { file: file.clone(), text: text.clone(), was: Some(old) });
            continue;
        }
        let late = ran.iter().find(|(g, r)| named(g) && !r.captured && base_until.map_or(true, |b| r.at_ms <= b) && order_key(file) < order_key(g));
        if let Some((g, _)) = late {
            refused.push(format!("migrations/{file} sorts before migrations/{g}, which ran here already: give it a later name"));
        }
        due.push(Due { file: file.clone(), text: text.clone(), was: None });
    }
    (due, refused)
}

/// Each kind in its turn; tables after the tables they reference, and views and materialized views after those they read
/// (as written when they don't name each other).
fn ordered(mut all: Vec<Declared>) -> Vec<Declared> {
    all.order_by_key(|d| d.kind.rank()); // (stable: as written within a kind)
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
    let name = name.to_lowercase();
    let (s, t) = crate::text::split(&name);
    let lower = sql.to_lowercase().replace('"', "").replace("public.", ""); // (`public.t` is `t`, quoted or not)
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

/// Who a grant is to, each on its own: bi and ann of `SELECT ON t TO bi, ann WHERE …` (its name: the words after GRANT).
fn grantees(name: &str) -> Vec<String> {
    let whole = format!("GRANT {name}");
    let grant = crate::users::rows_of(&whole).map_or(whole.as_str(), |(grant, _)| grant);
    let at = grant.to_lowercase().rfind(" to ").map_or(grant.len(), |at| at + 4);
    grant[at..].trim().trim_end_matches(';').split(',').map(|g| g.trim().to_lowercase()).collect()
}

/// What takes a pruned grant away: its REVOKE, then again each grant the project still gives the same user. Two grants may share a
/// right (`GRANT SELECT ON t`, edited to `GRANT SELECT, INSERT ON t`), and the REVOKE of one takes the other's share with it.
fn ungranted(name: &str, objects: &[Declared]) -> Vec<String> {
    let taken = Kind::Grant.drop(name);
    if taken.is_empty() {
        return taken; // (one that keeps nothing here: nobody loses a share with it)
    }
    let whose = grantees(name);
    let kept = objects.iter().filter(|d| d.kind.is("grant") && grantees(&d.name).iter().any(|g| whose.contains(g)));
    taken.into_iter().chain(kept.map(|d| d.sql.clone())).collect()
}

// ---------------------------------------------------------------- the database as files

/// An object as the database has it: its statement as `export` writes it.
pub(crate) struct Current {
    pub(crate) sql: String,
    pub(crate) meta: Option<TableMeta>,
    pub(crate) shape: Option<Shape>, // (a table's only)
}

/// The database as held, whoever asks: an apply's plan, export and run read and act on every definition; the asker's
/// right is checked before (`applier`, `shows_code`, `clones_of`).
fn held() -> crate::rights::Scope { crate::rights::Scope::everything() }

/// Every object of the lake a project could declare, by its key, as the statement that makes it. An own table (CREATE TABLE … USING iceberg,
/// I9e) is the project's too, as SHOW CREATE writes it (`USING iceberg`): nothing here reads its files.
pub(crate) async fn current(lake: &Lake) -> Result<BTreeMap<String, Current>> {
    let mut out = BTreeMap::new();
    for mut o in crate::objects::made(lake, &held()).await? {
        let Some(sql) = o.definition.take() else { continue }; // (a secret; a window view's `_final`)
        let word = match o.kind {
            "table function" => "function",
            "external table" => "view",
            k => k,
        };
        let Some(kind) = Kind::of(word) else { continue }; // (users, databases, shares…: not a project's)
        let name = o.local();
        let (meta, shape) = match (o.kind, o.entry.as_deref()) {
            ("table", Some(entry)) if entry.outside.is_none() && (entry.ext.is_none() || entry.kept_by().is_some()) => {
                let shape = Shape { folder: entry.folder(&name).to_string(), columns: entry.live().map(|(s, n, _)| (s.to_string(), n.to_string())).collect() };
                (Some(entry.logical()), Some(shape))
            }
            ("table", _) => continue, // (an external or outside table is the files', not the project's; an own one is: I9e)
            _ => (None, None),
        };
        out.insert(key(kind, &name), Current { sql, meta, shape });
    }
    Ok(out)
}

/// The grants each role has, as statements (never compared: a grant is the project's once a
/// apply made it, and making it again changes nothing).
pub(crate) async fn grants(lake: &Lake) -> Result<Vec<String>> {
    use crate::users::On;
    let mut out = vec![];
    for (k, u) in lake.cat.scan::<crate::users::User>("u/", "u0").await? {
        // (an installed extension's job role is INSTALL's: its grants are not a project's file either)
        if u.login || crate::users::of_extension(lake, &k[2..]).await? {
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
                On::Object { kind, name } if kind == crate::pg_roles::SEQUENCE => crate::pg_roles::sequence_said(name),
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

/// The pondra.toml `pondra export` writes for a lake named `name`, with its attachments (name, url as TOML takes it). The
/// lake is its environment, `[env.NAME]`; a lake named `branch` is prod's database, `[env.prod]` with `database = "branch"`,
/// since `[env.branch]` is refused (`[branch]` is every branch's section). An empty `[branch]` closes the file, so that
/// attachments stay under the environment that holds them.
pub(crate) fn export_toml(name: &str, attached: &[(String, String)]) -> String {
    let (env, database) = match name {
        BRANCH => ("prod".to_string(), format!("database = \"{name}\"\n")),
        _ => (name.to_string(), String::new()),
    };
    let mut toml = format!("[project]\nname = \"{name}\"\n# server = \"https://pondra.example.com\"   # where the databases are (pondra serve --lakes)\n\n[env.{env}]\n{database}# values = {{ min_order = 10 }}             # $name values its statements are given\n");
    for (alias, url) in attached {
        toml.push_str(&format!("attach.{alias} = {{ url = {url} }}\n"));
    }
    toml.push_str("\n[branch]                             # what every branch takes: none of its own here\n");
    toml
}

#[cfg(test)]
mod export_tests {
    use super::*;

    #[test]
    fn an_export_names_its_environment_and_closes_with_branch() {
        let t = export_toml("sales", &[("erp".into(), "\"s3://b/erp\"".into())]);
        let read = crate::envs::read(&t).unwrap_or_else(|e| panic!("{e:#}\n{t}"));
        assert!(read.env.contains_key("sales") && read.branch.is_some());
        assert_eq!(read.env["sales"].attach["erp"].url, "s3://b/erp", "the attachment stays under its environment");
        // a lake named dev is a stage of its own, which the file reads with its [branch] beside it
        let dev = crate::envs::read(&export_toml("dev", &[])).unwrap_or_else(|e| panic!("{e:#}"));
        assert!(dev.env.contains_key("dev") && dev.branch.is_some());
        // a lake named branch is prod's database, under its own name
        let named = crate::envs::read(&export_toml(BRANCH, &[])).unwrap_or_else(|e| panic!("{e:#}"));
        assert!(named.env.contains_key("prod") && !named.env.contains_key(BRANCH));
        assert_eq!(named.env["prod"].database.as_deref(), Some("branch"));
    }
}

/// The lake's objects as a project's files (`pondra export`): `pondra.toml`, a file per schema's
/// object under `objects/`, roles and their grants in `objects/access.sql`. Secrets stay out (their
/// values are the environment's), and so do users.
pub async fn export(lake: &Lake) -> Result<BTreeMap<String, String>> { export_with(lake, None).await }

/// `export`, of the objects of `schemas` only when it is given (a user granted CLONE on some schemas reads those, and nothing
/// of a grant, a role or an attachment: `export_here`, `export_attached`). `public` is one of `schemas` when it is named.
async fn export_with(lake: &Lake, schemas: Option<&[String]>) -> Result<BTreeMap<String, String>> {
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
        if schemas.is_some_and(|s| !in_schemas(word, name, s)) {
            continue;
        }
        add(path_of(word, name), &c.sql);
    }
    let whole = schemas.is_none();
    if whole {
        for g in grants(lake).await? {
            add("objects/access.sql".into(), &g);
        }
    }
    let name = crate::ddl::lake_name(lake);
    let mut attached = vec![];
    for (n, a) in lake.cat.scan::<crate::ddl::Attachment>("a/", "a0").await?.into_iter().filter(|(_, a)| a.at.is_none() && whole) {
        // (a database at a moment, `attach_at.rs`, is a database of this one's as it was: not an environment's)
        attached.push((n[2..].to_string(), serde_json::to_string(&a.dir)?));
    }
    let toml = export_toml(&name, &attached);
    files.insert("pondra.toml".into(), toml);
    Ok(files)
}

/// `GET /export`: this database as a project's files. It holds every routine's code, task's statement and grant,
/// so only whoever is shown code gets it (S27: `pondra diff` and `pondra export` as an admin, APPLY or CLONE ON
/// DATABASE); an attached database is `export_attached`'s.
pub async fn export_here(lake: &Lake, scope: &crate::rights::Scope) -> Result<BTreeMap<String, String>> {
    if scope.shows_code() {
        return export(lake).await;
    }
    // (a user granted CLONE on some schemas reads those schemas' objects, which its clone holds: no grant, role or attachment)
    let schemas = scope.clones().filter(|s| !s.is_empty());
    ensure!(schemas.is_some(), "permission denied: this database's export (its routines' code, tasks and grants) is an admin's, or needs APPLY or CLONE on it");
    export_with(lake, schemas.as_deref()).await
}

/// Whether an object of kind `word` named `name` is in `schemas`: a schema by its name, any other by its schema (`public`
/// when it names none).
fn in_schemas(word: &str, name: &str, schemas: &[String]) -> bool {
    match word {
        "schema" => schemas.iter().any(|s| s == name),
        _ => schemas.iter().any(|s| s == name.split_once('.').map_or(crate::text::PUBLIC, |(s, _)| s)),
    }
}

/// `GET /export?database=prod`: a database attached here, as a project's files. `pondra diff` compares a branch
/// with its base this way when the base is on another server (ADR-058). Its objects are what a clone of it holds,
/// so CLONE on it is enough.
pub async fn export_attached(lake: &Lake, name: &str, scope: &crate::rights::Scope) -> Result<BTreeMap<String, String>> {
    ensure!(scope.clones_of(name), "permission denied: {name}'s objects are read here with CLONE on it (GRANT CLONE ON DATABASE {name} TO …)");
    let other = lake.attached.read().unwrap().iter().find(|(n, _)| n == name).map(|(_, l)| l.clone());
    let other = other.ok_or_else(|| crate::codes::coded("3D000", format!("database \"{name}\" isn't attached here")))?;
    // (what this branch took of it, the schemas its link let it clone when it was made (`Bases.schemas`): a branch of some schemas
    // shows those only, as the link may clone them, and no grant, role or attachment; a branch of all of it shows all)
    let taken = lake.cat.get::<crate::branch::Bases>(crate::branch::BASES).await?.map(|b| b.schemas).filter(|s| !s.is_empty());
    export_with(&other, taken.as_deref()).await
}

// ---------------------------------------------------------------- the schemas a project names

/// The schemas of `there` that the project's files name (`named_in`): what a clone limited to some schemas must take for them
/// to run (`branch::limited`). `public` is named only where a file says it: `ci init` grants it always.
pub(crate) fn schemas_named(files: &[(String, String)], there: &[String]) -> Result<Vec<String>> {
    Ok(named_in(files)?.into_iter().filter(|n| there.contains(n)).collect())
}

/// Every schema name the files use, as SQL reads it (`names_in`): each one a name is before a `.` (`db.schema.t` names its
/// schema too), after SCHEMA or USE, or in a search_path's list. An unquoted name is lower case, as SQL reads it. An alias spelled as
/// a schema counts as one too, so that one more schema is granted than the files need: safe, and said where CI grants them.
pub(crate) fn named_in(files: &[(String, String)]) -> Result<std::collections::BTreeSet<String>> {
    let mut named = std::collections::BTreeSet::new();
    for (path, sql) in files {
        names_in(path, sql, &mut named)?;
    }
    Ok(named)
}

/// The names one text (and each of its `$$ … $$` bodies) uses, into `named` (`named_in`). A text that doesn't tokenize fails by
/// its file's name: its schemas can't be told.
fn names_in(path: &str, sql: &str, named: &mut std::collections::BTreeSet<String>) -> Result<()> {
    let Some(toks) = crate::text::tokens(sql) else { bail!("{path} doesn't tokenize, so the schemas it names can't be told: fix the statement there") };
    let solid = toks.solid_tokens();
    for (i, t) in solid.iter().enumerate() {
        match t {
            Token::DollarQuotedString(body) => names_in(path, &body.value, named)?,
            Token::Word(w) => {
                let name = match w.quote_style {
                    Some(_) => w.value.clone(),
                    None => w.value.to_lowercase(),
                };
                let before_dot = matches!(solid.get(i + 1), Some(Token::Period));
                let after_keyword = solid[i.saturating_sub(5)..i].iter().any(|p| matches!(p, Token::Word(k) if k.quote_style.is_none() && (k.value.eq_ignore_ascii_case("schema") || k.value.eq_ignore_ascii_case("use"))));
                if before_dot || after_keyword {
                    named.insert(name);
                }
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("search_path") {
                    search_path_names(&solid[i + 1..], named);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The schemas a `search_path` names after it: a string of comma-separated names, or unquoted names, up to the statement's end.
fn search_path_names(after: &[Token], named: &mut std::collections::BTreeSet<String>) {
    for t in after.iter().take(8) {
        match t {
            Token::SingleQuotedString(list) => {
                for part in list.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                    named.insert(match part.starts_with('"') {
                        true => crate::text::unquoted(part),
                        false => part.to_lowercase(),
                    });
                }
            }
            Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("to") => {}
            Token::Word(w) => {
                named.insert(match w.quote_style {
                    Some(_) => w.value.clone(),
                    None => w.value.to_lowercase(),
                });
            }
            Token::Comma | Token::Eq => {}
            _ => break,
        }
    }
}

/// The project's SQL texts, as an apply reads them: its objects, migrations, seeds and tests (`named_in`).
fn texts(p: &Project) -> Vec<(String, String)> {
    p.objects.iter().map(|d| (d.file.clone(), d.sql.clone())).chain(p.migrations.iter().cloned()).chain(p.seeds.iter().cloned()).chain(p.tests.iter().cloned()).collect()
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub was: Option<String>, // a migration recorded under a new name: the name it ran under (a rename, `migrations_due`)
    #[serde(skip)]
    pub hand: bool, // (the object was changed by hand since the last apply, and this step replaces that: `mark_by_hand`, ADR-207)
}

/// Marks each step that replaces an object someone changed by hand since the project's last apply (ADR-207): `hand`, and
/// `replaced`, the statement the database has there now, so the apply's record keeps it. An object the project's last apply
/// didn't leave (`mine`) counts as changed by hand when the database has one there already. A table is changed by hand when its
/// shape moved (`status`'s columns) or its statement did, its options with it. A step that only keeps or migrates changes nothing.
fn mark_by_hand(steps: &mut [Step], now: &BTreeMap<String, Current>, mine: &BTreeMap<String, (String, String)>, shapes: &BTreeMap<String, Shape>) {
    for s in steps.iter_mut().filter(|s| has_effect(s)) {
        let key = format!("{} {}", s.kind, s.name);
        let Some(cur) = now.get(&key).or_else(|| now.get(&other_view(&key)?)) else {
            // (dropped outside an apply: there is no statement left to keep, but the drop still replaces the hand's work)
            s.hand |= s.drift && s.what.starts_with("dropped outside an apply");
            continue;
        };
        let moved = match mine.get(&key) {
            None => true,
            Some((_, then)) => *then != fingerprint(&cur.sql, &HashMap::new(), &BTreeMap::new()) || shape_moved(shapes.get(&key), cur.shape.as_ref()),
        };
        if moved {
            s.hand = true;
            if s.replaced.is_none() {
                s.replaced = Some(cur.sql.clone());
            }
        }
    }
}

/// Whether a table's columns moved since the last apply, as `status` reads them (`changes`): a renamed, dropped or added column.
fn shape_moved(was: Option<&Shape>, here: Option<&Shape>) -> bool {
    match (was, here) {
        (Some(was), Some(here)) => !crate::status::changes(was, here).is_empty(),
        _ => false,
    }
}

/// Whether a step changes the database: not a mark `!` (kept or refused), nor a migration, seed or record.
fn has_effect(s: &Step) -> bool { s.mark != "!" && !matches!(s.kind.as_str(), "migration" | "seed") && s.change != "record" }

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
    pub id: String, // (16 hex, for people: `plan_id`)
    pub asked: String, // (the full sha256 of what was asked: `asked`, kept with a plan that waits)
    pub after: u64, // the apply it follows (0: none)
    pub steps: Vec<Step>,
    pub refused: Vec<String>,
    pub tests: usize,
    #[serde(skip)]
    objects: BTreeMap<String, String>, // key → fingerprint, for the record
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub new: bool, // (a brand-new database: `new_database`)
    #[serde(skip)]
    pub(crate) passed: Option<Passed>, // (the stage's apply that let this one through a release path: `released`)
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>, // (what the plan says besides its steps: a release path that changes after this apply)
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
    let (verdicts, mut notes) = unset_checks(lake, p, last.get(&p.name).copied(), &now, &here).await;
    let (mut steps, mut refused) = (vec![], vec![]);
    for (other, r) in last.iter().filter(|(n, _)| **n != p.name) {
        for s in p.schemas.iter().flatten().filter(|s| r.schemas.contains(s)) {
            refused.push(format!("schema {s} is project {other}'s ([project] schemas): one schema is one project's to change"));
        }
    }
    let new = new_database(&all, &p.name, !now.keys().any(|k| p.holds(k)));
    // What is due: the migrations that haven't run, and what refuses them (`migrations_due`). A new database records each one it
    // hasn't, as it always has: no refusal, no rename.
    let ran_before = ran(lake, &p.name).await?;
    let base_until = lake.cat.get::<crate::branch::Bases>(crate::branch::BASES).await?.map(|b| b.at_ms); // (a clone's base was made then)
    let (due, unrun) = match new {
        true => (p.migrations.iter().filter(|(f, _)| !ran_before.contains_key(f)).map(|(f, t)| Due { file: f.clone(), text: t.clone(), was: None }).collect(), vec![]),
        false => migrations_due(&p.migrations, &ran_before, base_until),
    };
    refused.extend(unrun);
    // (a clone limited to some schemas: a file that names one it didn't take is refused by name, for every door)
    if let Some(b) = lake.cat.get::<crate::branch::Bases>(crate::branch::BASES).await?.filter(|b| !b.left_out.is_empty()) {
        let named = schemas_named(&texts(p), &b.left_out)?;
        if !named.is_empty() {
            refused.push(format!("this database was cloned without {}, which these files use: pondra ci init (by an admin) lets CI clone it, then run this job again", named.join(", ")));
        }
    }
    // (each attachment here by name: true while it waits, a branch's copy not yet bound. One a limited clone left out is absent:
    // its print is the last apply's still, and it is attached again)
    let mut attachments: HashMap<String, bool> = HashMap::new();
    for (n, a) in crate::ddl::ATTACHMENTS.all(&lake.cat).await? {
        attachments.insert(n, a.waiting);
    }
    for (n, a) in crate::ext::ATTACHED.all(&lake.cat).await? {
        attachments.insert(n, a.waiting);
    }
    let pending: Vec<&Due> = due.iter().filter(|d| d.was.is_none()).collect(); // (a rename is recorded, not run: not pending)
    let print = |sql: &str| fingerprint(sql, &HashMap::new(), &BTreeMap::new());
    let mut together: Vec<&Declared> = vec![]; // (views that change while others keep rows made from them, and all that follow them)
    for d in &p.objects {
        let k = d.key();
        if let Some(o) = owner.get(&k) {
            refused.push(format!("{k} is project {o}'s: an apply changes only its own project's objects"));
            continue;
        }
        let step = |mark, what: &str, sql: Vec<String>| Step { mark, change: change_of(mark, d.kind), kind: d.kind.word().into(), name: d.name.clone(), what: what.into(), drift: false, replaced: None, was: None, hand: false, sql };
        // (an unset value is compared by its statement alone: the verdict decides, `unset_checks`)
        if let Some(verdict) = verdicts.get(&k) {
            if *verdict == Verdict::Changed {
                steps.push(step("~", "its statement changed", vec![or_replace(&d.sql)]));
            }
            continue;
        }
        // (a view that was the other kind is there, and is replaced)
        let Some(cur) = now.get(&k).or_else(|| now.get(&other_view(&k)?)) else {
            // (grants, secrets and attachments aren't read back: compared with what the last apply made)
            match (d.kind.word(), mine.get(&k)) {
                ("grant", Some(_)) => continue,
                ("attach", Some((was, _))) if *was == d.print && attachments.get(&d.name) == Some(&false) => continue,
                ("secret", Some((was, _))) if *was == d.print && here.contains(&d.name) => continue,
                // (a secret the database has, whose value or statement differs: replaced in place, first of what is made, `shaped`)
                ("secret", Some(_)) if here.contains(&d.name) => {
                    steps.push(step("~", "its value or its statement changed", vec![or_replace(&d.sql)]));
                    continue;
                }
                ("attach", Some(_)) if attachments.contains_key(&d.name) => {
                    steps.push(step("~", "replaced", [d.kind.drop(&d.name), vec![d.sql.clone()]].concat())); // (changed, or waiting to be bound)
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
        // (a task made before `[project] schemas` said what it does now runs as it was made: it is made again)
        let task = match d.kind.is("task") {
            true => lake.cat.get::<crate::runs::Task>(&crate::runs::task_key(&d.name)).await?,
            false => None,
        };
        let refenced = same && task.as_ref().is_some_and(|t| t.fence != p.fence(&[]).map(|f| f.for_a_task()));
        if same && !refenced || matches!(d.kind.word(), "schema" | "role") {
            continue;
        }
        let drift = !refenced && mine.contains_key(&k) && was == d.print;
        let what = if refenced { "made again: the schemas it may change ([project] schemas) are others now" } else if drift { "changed outside an apply: made as the project says" } else { "replaced" };
        let action = |a: &str| if drift { format!("changed outside an apply: {a}") } else { a.to_string() };
        match d.kind.word() {
            "view" | "materialized view" if together.iter().any(|t| t.key() == k) => {} // (it follows one that changes: made again with it)
            "view" | "materialized view" if !of_files(&d.sql) => {
                let (mark, what) = match d.kind.is("view") {
                    true => ("~", what.to_string()),
                    false => ("↻", format!("{what}, from the rows already there")),
                };
                let (follow, other) = followers(lake, &p.objects, &d.name).await?;
                refused.extend(other.iter().map(|n| format!("{n} follows {} and isn't in the project: declare it, or drop it first", d.name)));
                if follow.is_empty() {
                    steps.push(step(mark, &what, vec![or_replace(&d.sql)])); // (it stands until the new one is filled: `replace::view_staged`)
                } else {
                    together.push(d);
                    steps.push(step(mark, &format!("{what}, and the views that follow it with it"), vec![]));
                    for f in follow {
                        if !together.iter().any(|t| t.key() == f.key()) {
                            together.push(f);
                            steps.push(Step { mark: "↻", change: "rebuild", kind: f.kind.word().into(), name: f.name.clone(), what: format!("made again with {}", d.name), drift: false, replaced: None, was: None, hand: false, sql: vec![] });
                        }
                    }
                }
            }
            "attach" => steps.push(step("~", what, [d.kind.drop(&d.name), vec![d.sql.clone()]].concat())),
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
            "index" => steps.push(step("~", &action("made again (each file written from then on carries what it builds)"), [d.kind.drop(&d.name), vec![d.sql.clone()]].concat())),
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
                if d.kind.is("task") && (branch || refenced && task.is_some_and(|t| t.suspended)) {
                    sql.push(format!("ALTER TASK {} SUSPEND", quoted(&d.name)));
                }
                steps.push(step("~", what, sql));
            }
        }
        if drift {
            // (its own steps: what follows a view is made again, not changed)
            for s in steps.iter_mut().filter(|s| s.name == d.name && s.kind == d.kind.word()) {
                s.drift = true;
                s.replaced = Some(cur.sql.clone()); // (the hand version: kept in the record)
            }
        }
    }
    if !together.is_empty() {
        // (a view this plan makes or changes that now reads one of them too: one of them may read it. In the project's order, what is
        // read first, and all at the last one's step, once what else they read is there)
        let mut last = 0;
        for d in p.objects.iter().filter(|d| matches!(d.kind.word(), "view" | "materialized view") && !of_files(&d.sql)) {
            let Some(at) = steps.iter().position(|s| s.name == d.name && s.kind == d.kind.word()) else { continue };
            let known = together.iter().any(|t| t.key() == d.key());
            if known || together.iter().any(|t| mentions(&d.sql, &t.name)) {
                steps[at].sql.clear();
                last = last.max(at);
                together.extend((!known).then_some(d));
            }
        }
        let read = |s: &Step| matches!(s.kind.as_str(), "view" | "materialized view" | "function") && !s.sql.is_empty() && together.iter().any(|t| mentions(&t.sql, &s.name));
        if let Some(after) = steps.iter().rposition(read).filter(|at| *at > last) {
            let step = steps.remove(last);
            steps.insert(after, step); // (right after it)
            last = after;
        }
        let set: Vec<&Declared> = p.objects.iter().filter(|d| together.iter().any(|t| t.key() == d.key())).collect();
        steps[last].sql = set.iter().map(|d| or_replace(&d.sql)).collect();
        if let Some(how) = how_together(lake, &set, &steps[last].sql, scope).await? {
            let what = &mut steps[last].what;
            *what = format!("{what}; {how}");
        }
    }
    let declared: Vec<String> = p.objects.iter().map(Declared::key).collect();
    let mut gone: Vec<Step> = vec![];
    for k in mine.keys().filter(|k| !declared.contains(k)) {
        let (word, name) = split_key(k);
        let Some(kind) = Kind::of(word) else { continue };
        if !matches!(word, "grant" | "attach" | "secret") && !now.contains_key(k) || other_view(k).is_some_and(|o| declared.contains(&o)) {
            continue; // (dropped outside an apply already: a DROP of it would fail. Or a view of the other kind now, replaced above)
        }
        if base_until.is_some() && clones_backup(&now, k) {
            continue; // (a clone's copy of its base's backup: the base's pondra.toml declares it, not this one's)
        }
        if word == "secret" && !here.contains(name) {
            continue; // (not in the database's secrets: a DROP SECRET of it would fail)
        }
        gone.push(match prune {
            true => Step { mark: "-", change: "drop", kind: word.into(), name: name.into(), what: "dropped: no longer in the project".into(), drift: false, replaced: None, was: None, hand: false, sql: if word == "grant" { ungranted(name, &p.objects) } else { kind.drop(name) } },
            false => Step { mark: "!", change: "keep", kind: word.into(), name: name.into(), what: "no longer in the project: kept (prune drops it)".into(), drift: false, replaced: None, was: None, hand: false, sql: vec![] },
        });
    }
    gone.reverse(); // (what was made last goes first)
    if prune {
        gone = readers_first(lake, gone).await?;
        gone.sort_by_key(|s| s.kind != "grant"); // (a grant before the table or the role it names: gone first, its REVOKE finds nothing)
    }
    steps.extend(gone);
    let shapes = last.get(&p.name).map(|r| r.shapes.clone()).unwrap_or_default();
    mark_by_hand(&mut steps, &now, &mine, &shapes); // (before the plan's id: `replaced` is in it)
    // In the order they run: what is added (objects made, tables' columns, enum labels), then the migrations
    // (a backfill finds its column, a first apply's rows their table), then what is replaced or
    // dropped (planned again after them: a rename makes a table match its declaration). A table a migration
    // renames to waits for the migrations too: made first, the rename would find it there already.
    // (and what reads one that waits waits too, as what reads a view or a function this plan replaces does: made first, it would
    // name a table the rename has yet to make, or a column the new view has and the old one hasn't)
    let shaped = |s: &Step| s.mark == "~" && matches!(s.kind.as_str(), "table" | "type" | "secret"); // (a secret's replacement runs first, as a table's does)
    let renamed: Vec<String> = pending.iter().flat_map(|d| renames(&d.text)).map(|(_, to)| to).collect();
    let mut late = renamed.clone();
    late.extend(steps.iter().filter(|s| matches!(s.mark, "~" | "↻") && matches!(s.kind.as_str(), "view" | "materialized view" | "function")).map(|s| s.name.clone()));
    for s in steps.iter().filter(|s| s.mark == "+") {
        let before = if s.kind == "table" { &renamed } else { &late }; // (a table is there for the migrations that fill it)
        if s.sql.is_empty() || before.iter().any(|n| s.sql.iter().any(|sql| mentions(sql, n))) {
            late.push(s.name.clone()); // (no statement of its own: made together with others)
        }
    }
    let (mut first, rest): (Vec<Step>, Vec<Step>) = steps.into_iter().partition(|s| s.mark == "+" && !late.contains(&s.name) || shaped(s));
    first.sort_by_key(|s| !(s.mark == "~" && s.kind == "secret")); // (a secret replaced in place runs before what is made, a stable sort: the rest keep their order)
    first.extend(due.iter().map(|d| match (&d.was, new) {
        (Some(was), _) => Step { mark: "▶", change: "record", kind: "migration".into(), name: d.file.clone(), what: format!("ran already as {was}: recorded under its new name"), drift: false, replaced: None, was: Some(was.clone()), hand: false, sql: vec![] },
        (None, true) => Step { mark: "▶", change: "record", kind: "migration".into(), name: d.file.clone(), what: "recorded, not run: a new database is made as the files are now".into(), drift: false, replaced: None, was: None, hand: false, sql: vec![] },
        (None, false) => Step { mark: "▶", change: "migrate", kind: "migration".into(), name: d.file.clone(), what: "runs once".into(), drift: false, replaced: None, was: None, hand: false, sql: vec![d.text.clone()] },
    }));
    if new {
        first.extend(p.seeds.iter().map(|(f, text)| Step { mark: "▶", change: "seed", kind: "seed".into(), name: f.clone(), what: "loads once: a new database".into(), drift: false, replaced: None, was: None, hand: false, sql: vec![text.clone()] }));
    }
    first.extend(rest);
    let steps = first;
    // (a migration or a seed that uses a value this machine lacks says so, as an object does; one that ran already has no statement here)
    for s in steps.iter().filter(|s| matches!(s.change, "migrate" | "seed")) {
        if let Some(name) = s.sql.iter().flat_map(|sql| unset_uses(sql, &p.unset)).next() {
            notes.push(format!("{} {}: ${name} isn't set here: it comes from the machine that applies", s.kind, s.name));
        }
    }
    // (what a migration or a seed changes is known as it runs: `making`'s fence)
    if let Some(fence) = p.fence(&steps) {
        for s in steps.iter().filter(|s| !matches!(s.kind.as_str(), "migration" | "seed")) {
            for stmt in s.sql.iter().filter_map(|sql| crate::write::parse(sql)) {
                if let Err(e) = crate::protect::outside(lake, &stmt, &fence).await {
                    refused.push(format!("{} {}: {}", s.kind, s.name, crate::codes::words(&e)));
                }
            }
        }
    }
    let objects: BTreeMap<String, String> = p.objects.iter().map(|d| (d.key(), d.print.clone())).collect();
    let id = plan_id(&steps, &refused, after, &p.asked)?;
    Ok(Plan { id, asked: p.asked.clone(), after, steps, refused, tests: p.tests.len(), objects, new, passed: None, notes })
}

/// A plan's id: what it does (its steps and refusals), the apply it follows, and what was asked (`asked`). Two plans that do
/// the same here but came from a changed value, test or secret have different ids, so an approval of one is not another's.
pub(crate) fn plan_id(steps: &[Step], refused: &[String], after: u64, asked: &str) -> Result<String> {
    let shown = serde_json::to_string(&(steps, refused, after, asked))?;
    Ok(crate::users::sha256(&shown)[..16].to_string())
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

/// A definition's head: the comments before it, and what it makes.
static HEAD: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?is)^((?:\s|--[^\n]*|/\*.*?\*/)*)CREATE\s+(?:OR\s+REPLACE\s+)?((?:MATERIALIZED\s+)?\w+)(?:\s+IF\s+NOT\s+EXISTS\b)?").expect("a regex"));

/// `CREATE OR REPLACE …` for a statement that may not say it, or says IF NOT EXISTS. Comments before the head stay.
fn or_replace(sql: &str) -> String { HEAD.replace(sql, "${1}CREATE OR REPLACE ${2}").into_owned() }

/// Is this view one of files (`CREATE EXTERNAL TABLE`)?
fn of_files(sql: &str) -> bool { HEAD.captures(sql).is_some_and(|c| c[2].eq_ignore_ascii_case("external")) }

/// The key a view would have were it the other kind, plain or materialized; None for another object's.
fn other_view(key: &str) -> Option<String> {
    let plain = key.strip_prefix("materialized view ").map(|n| format!("view {n}"));
    plain.or_else(|| key.strip_prefix("view ").map(|n| format!("materialized view {n}")))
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

/// What the project makes again with view `name`, in the order it's made, and what else would have to be, which it doesn't declare.
/// Nothing unless a materialized view follows it (reads a table it keeps, or was made from its query), which a replace of `name`
/// alone refuses for; then all that follow it, the plain views that read it too (`refusing_readers`).
async fn followers<'a>(lake: &Lake, objects: &'a [Declared], name: &str) -> Result<(Vec<&'a Declared>, Vec<String>)> {
    // (each by its own name, an EMIT FINAL view's too, whose entry is `{name}$open`, with the tables it keeps)
    let views: BTreeMap<String, Vec<String>> = lake.cat.scan::<crate::views::View>("v/", "v0").await?.into_iter()
        .map(|(k, v)| (k[2..].trim_end_matches("$open").to_string(), crate::ddl::view_tables(&k[2..], &v))).collect();
    let mut set = vec![name.to_string()];
    loop {
        let mut more: Vec<String> = vec![];
        for s in &set {
            let mut kept: Vec<&String> = views.get(s).map(|tables| tables.iter().collect()).unwrap_or_default();
            kept.extend((!kept.contains(&s)).then_some(s));
            let mut found: Vec<String> = vec![];
            for t in kept {
                // (every reader a replace refuses for, however it reads: by a plain view, or run whole over all its tables)
                let said: Vec<String> = crate::ddl::refusing_readers(lake, t).await?.into_iter().chain(crate::views::made_from(lake, t).await?).collect();
                found.extend(said.iter().filter_map(|r| Some(crate::ddl::view_label(r)?.1.trim_end_matches("$open").to_string())));
            }
            more.extend(found.into_iter().filter(|n| !set.contains(n)));
        }
        more.sort();
        more.dedup();
        if more.is_empty() {
            break;
        }
        set.extend(more);
    }
    if !set[1..].iter().any(|n| views.contains_key(n)) {
        return Ok(Default::default());
    }
    let (mut out, mut other) = (vec![], vec![]);
    for n in &set[1..] {
        match objects.iter().find(|d| d.name == *n && matches!(d.kind.word(), "materialized view" | "view")) {
            Some(d) => out.push(d),
            None if !views.contains_key(n) => {} // (a plain one reads what is there, by name)
            None => other.push(n.clone()),
        }
    }
    out.order_by_key(|d| objects.iter().position(|o| std::ptr::eq(o, *d)));
    Ok((out, other))
}

/// What a plan, or the apply where the plan couldn't tell, says of views that aren't swapped in together.
const DROPPED_FIRST: &str = "are dropped first";

/// How the views of `set`, made again together by `sqls`, take the old ones' place (`ddl::remake`), as the plan says it: made beside
/// them, whose rows are kept twice until then, or dropped first. None for one view, or where a statement can't be told yet.
async fn how_together(lake: &Lake, set: &[&Declared], sqls: &[String], scope: &crate::rights::Scope) -> Result<Option<String>> {
    let views: Option<Vec<crate::ddl::Ddl>> = sqls.iter().map(|sql| match crate::write::parse(sql) {
        Some(crate::write::Stmt::Ddl(mut ds)) if ds.len() == 1 => ds.pop(),
        _ => None,
    }).collect();
    let Some(views) = views.filter(|v| v.len() > 1) else { return Ok(None) };
    let names: Vec<String> = set.iter().map(|d| d.name.clone()).collect();
    let all = names.join(", ");
    if !crate::ddl::fits_beside(lake, &views, &names, scope).await? {
        return Ok(Some(format!("{all} {DROPPED_FIRST}, and missing while they are made again")));
    }
    let mut rows = 0;
    for name in &names {
        if lake.cat.meta(&crate::store::table_key(name)).await?.is_some() {
            // (counted as a query does: the records count what a run replaced too, which the new view starts without)
            rows += crate::constraints::counted(lake, &format!("SELECT count(*) FROM {}", crate::objects::name_sql(name)), lake.visible()).await?;
        }
    }
    Ok(Some(format!("{all} are made beside the old ones, then swapped in together: their rows are kept twice until then ({rows} {})", if rows == 1 { "row" } else { "rows" })))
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
    let owing = |n: &str| c.columns.iter().find(|x| crate::text::ident(&x.name) == n && crate::rules::alter::fills_existing(x));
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
            have.order_by_key(|(c, _)| by.iter().position(|o| o == c));
        }
    }
    let names = |v: &mut dyn Iterator<Item = &String>| v.cloned().collect::<Vec<_>>().join(", ");
    // (ALTER TABLE … RENAME, DROP and ALTER COLUMN are refused while views read the table: a
    // migration drops them first, and the apply makes them again after it; a widening only while a view names its column)
    let readers: Vec<String> = crate::ddl::refusing_readers(lake, &d.name).await?.into_iter().filter(|r| !crate::ddl::file_label(r)).collect(); // (a file is never made again)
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
        // (one that is NOT NULL, has a DEFAULT or counts, as the project says it: the rows there get its value, ADR-090)
        let said = owing(c).map_or_else(|| format!("{} {written}", ident(c)), |x| x.to_string());
        sql.push(format!("ALTER TABLE {} ADD COLUMN {said}", quoted(&d.name)));
    }
    let list = |v: &Value| -> Vec<String> { serde_json::from_value(v.clone()).unwrap_or_default() };
    let key: Vec<String> = list(&opts["key"]);
    ensure!(key == m.key, "its key is ({}) here and ({}) in the project: another key is another table (make it, and move the rows in a migration)", m.key.join(", "), key.join(", "));
    // (by what it is called: `t_pkey` written out, as pg_dump and Prisma do, is the name a key given none has)
    let called = m.key_called(&d.name);
    if let Some(named) = opts["key_name"].as_str().filter(|n| *n != called) {
        sql.push(format!("ALTER TABLE {} RENAME CONSTRAINT {} TO {}", quoted(&d.name), ident(&called), ident(named)));
    }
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
    if partition != m.sql_partition() { // (both under SQL's names, as `renamed` writes them: write.rs's respec)
        set.push(format!("partition_by = {}", text(partition.as_deref().unwrap_or(""))));
    }
    let publish = opts.get("publish").filter(|v| !v.is_null()).map(list).unwrap_or_else(crate::store::default_publish);
    if m.kept_by().is_none() && publish != m.publish {
        set.push(format!("publish = {}", text(&publish.join(","))));
    }
    let cluster = list(&opts["cluster_by"]);
    if cluster != m.cluster {
        set.push(format!("cluster_by = {}", text(&crate::text::list_of(&cluster))));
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
pub async fn ask(app: &App, verb: Verb, mut ask: Ask, who: Who) -> Result<Value> {
    // (another project's apply would have that one's fence in place of this one's)
    if let Some(f) = who.scope.fence().filter(|_| !matches!(verb, Verb::Plan | Verb::Status)) {
        return Err(f.refused("what another apply, approval or test does"));
    }
    if verb == Verb::Approve {
        let id = ask.plan.clone().unwrap_or_default();
        return approve(app, &id, ask.note, who).await;
    }
    let applier = applier(&who.scope);
    if verb == Verb::Apply {
        authorize(app, who.clone(), applier).await?;
    }
    let may = may_apply(app, &who, applier).await?;
    left_to_appliers(verb, may, &mut ask);
    // (checked, not bound: the apply that binds it is `keep`'s, under the lock)
    bind(&crate::ddl::lake_name(&app.lake), app.lake.cat.get::<Identity>(IDENTITY).await?.as_ref(), ask.env.as_deref(), None, "", 0)?; // (the project is recorded by `keep`, not checked here)
    if verb == Verb::Status {
        return crate::status::status(app, &ask, who).await;
    }
    if verb == Verb::Capture {
        return crate::status::capture(app, &ask, who).await; // (it asks for its own rights: a reader's, and APPLY's only for a migration)
    }
    // (an apply asked by its plan's id alone applies the plan kept waiting or approved: its files, env and the rest as it kept them)
    let kept_id = match verb {
        Verb::Apply if ask.files.is_empty() => ask.plan.clone(),
        _ => None,
    };
    // (an approved plan was let through when it was kept: it isn't checked again, its claim copies what it kept: `claim_approval`)
    let approved = match &kept_id {
        Some(id) => app.lake.cat.get::<Kept>(&kept_key(id)).await?.is_some_and(|k| k.approval.is_some()),
        None => false,
    };
    let by_id = kept_id.is_some();
    let ask = match kept_id {
        Some(id) => kept_ask(app, &id, ask).await?,
        None => ask,
    };
    let p = project(&ask)?;
    if matches!(verb, Verb::Apply | Verb::Test) {
        all_values(&p)?;
    }
    if verb == Verb::Test {
        let tests = tests(app, &p, fenced(who, p.fence(&[]))).await?;
        let ok = tests.iter().all(|t| t["ok"] == true);
        return Ok(j!({"tests": tests, "ok": ok}));
    }
    let branch = crate::branch::is_clone(&app.lake).await?;
    let mut plan = plan(&app.lake, &p, ask.prune, branch, &who.scope).await?;
    if matches!(verb, Verb::Plan | Verb::Apply) && !approved {
        // (after the plan's id is made: a refusal here says in the plan's `refused` and never changes its id, `plan_again`)
        match released(app, &ask, &p).await {
            Ok(passed) => plan.passed = passed,
            Err(e) if verb == Verb::Plan && crate::codes::of(&e) == "55000" => plan.refused.push(crate::codes::words(&e)),
            Err(e) => return Err(e),
        }
        // (a tree's own apply, and a plan of one, refuse what someone else changed by hand: a commit's, a run's, an emergency's
        // and `force` go past it. Its lines are refusals and notes, never part of the plan's id: `plan_id` is made before)
        let from_tree = !by_id && !ask.force && ask.run.is_none() && ask.kind.as_deref() != Some("emergency") && ask.commit.as_deref().is_none_or(|c| c.ends_with("-dirty"));
        if from_tree {
            let keys: Vec<String> = plan.steps.iter().filter(|s| s.hand).map(|s| format!("{} {}", s.kind, s.name)).collect();
            let (refused, notes) = crate::status::others(app, &p.name, &keys, &who, applier).await?;
            plan.refused.extend(refused);
            plan.notes.extend(notes);
        }
    }
    if verb == Verb::Plan {
        if let Some(note) = path_note(&app.lake, &p).await? {
            plan.notes.push(note);
        }
        return Ok(j!({"plan": plan, "project": p.name, "ok": plan.refused.is_empty()}));
    }
    if let Some(shown) = &ask.plan {
        ensure!(*shown == plan.id, crate::codes::coded("55000", "the database changed since that plan (someone applied, or changed what the project makes): plan again"));
    }
    ensure!(plan.refused.is_empty(), crate::codes::coded("55000", format!("the plan refuses: {}", plan.refused.join("; "))));
    if verb == Verb::Apply {
        guard(app, &ask, &who).await?;
        if let Some(waiting) = gate(app, &p, &plan, &ask, &who, applier).await? {
            return Ok(waiting);
        }
    }
    apply(app, &p, &plan, &ask, who, applier).await
}

/// The release path the project goes by now (ADR-136): the `release` of this database's last finished record of the project, else
/// (no record yet: the first apply trusts the file) the file's. A record with none means none: the file's list governs from the
/// apply after the one that changed it, so removing `release` never ends a check in one step. Empty: no path.
async fn governing(lake: &Lake, p: &Project) -> Result<Vec<String>> {
    let all = records(lake).await?;
    Ok(match last_finished(&all).get(&p.name) {
        Some(r) => r.release.clone().unwrap_or_default(),
        None => p.release.clone().unwrap_or_default(),
    })
}

/// The words a plan says when the release path changes after this apply (ADR-136): the one that governs now, and the file's.
async fn path_note(lake: &Lake, p: &Project) -> Result<Option<String>> {
    let now = governing(lake, p).await?;
    let file = p.release.clone().unwrap_or_default();
    if now == file {
        return Ok(None);
    }
    let words = |list: &[String]| if list.is_empty() { "none".to_string() } else { list.join(", ") };
    Ok(Some(format!("the release path changes after this apply: {} becomes {}", words(&now), words(&file))))
}

/// What a stage takes from its release path (ADR-136, `[project] release`): an apply of a stage passes only what the stage before
/// it passed, these files, with its tests. The stage is the database's own environment (its `Identity`), else the one asked. None:
/// no path, the first stage, a stage not on the path (a branch, `local`), or an emergency (which goes past it, `guard` still says who
/// may make one). Else the stage before's apply that passed, by `Passed`. Refused (55000) with words that name no other stage's
/// apply but that one, and say which record is newest.
async fn released(app: &App, ask: &Ask, p: &Project) -> Result<Option<Passed>> {
    if ask.kind.as_deref() == Some("emergency") {
        return Ok(None);
    }
    let path = governing(&app.lake, p).await?;
    if path.is_empty() {
        return Ok(None);
    }
    let bound = app.lake.cat.get::<Identity>(IDENTITY).await?.and_then(|i| i.env);
    let Some(stage) = bound.or_else(|| ask.env.clone()) else {
        return Err(crate::codes::coded("55000", "name the stage: env => 'prod'"));
    };
    let Some(at) = path.iter().position(|e| *e == stage).filter(|at| *at > 0) else {
        return Ok(None);
    };
    let before = &path[at - 1];
    let not_here = || crate::codes::coded("55000", format!("{before} isn't a stage of this project here"));
    let db = p.databases.get(before).cloned().unwrap_or_else(|| before.clone());
    let there = match crate::ddl::database(&app.lake, &db).await? {
        Some(there) => {
            there.refresh().await?; // (an attached database follows a moment after its catalog changes)
            there
        }
        None => {
            // (one made after this node started may not be attached yet: it is read from the folder beside this one, and let go)
            let (dir, reaches) = (crate::ddl::beside(&app.lake.url, &db), Some(&app.lake.node.reaches));
            if !crate::ddl::has_catalog(&dir, reaches).await? || crate::undrop::lake_kept(&dir, reaches).await?.is_some() {
                return Err(not_here());
            }
            Lake::open(&dir, false, false, app.lake.node.clone()).await?
        }
    };
    if there.cat.get::<Identity>(IDENTITY).await?.and_then(|i| i.env).as_deref() != Some(before.as_str()) {
        return Err(not_here());
    }
    let git = ask.commit.as_deref().map(|c| format!(" (git {})", c.trim_end_matches("-dirty").chars().take(7).collect::<String>())).unwrap_or_default();
    let newest = records(&there).await?.into_iter().rev().find(|r| r.project == p.name && r.files == p.files && r.env.as_deref() == Some(before.as_str()) && r.status != "running");
    match newest {
        Some(r) if r.status == "ok" && r.tested => Ok(Some(Passed { env: before.clone(), id: r.n })),
        Some(r) if r.status == "ok" => Err(crate::codes::coded("55000", format!("{before} applied these files without its tests (apply {})", r.n))),
        Some(r) => Err(crate::codes::coded("55000", format!("{before} failed on these files (apply {})", r.n))),
        None => Err(crate::codes::coded("55000", format!("{stage} takes what passed {before}, and these files{git} didn't: pondra apply {before}"))),
    }
}

/// What an apply is refused before it is planned to make (A7, E10). An emergency (`kind => 'emergency'`) needs its reason, and
/// whoever runs the nodes (or an open lake) makes it, on any database: it skips an approval, so only the operator may. On a
/// protected database an apply needs a commit: a tree with changes that aren't in one (`-dirty`) is refused.
async fn guard(app: &App, ask: &Ask, who: &Who) -> Result<()> {
    if ask.kind.as_deref() == Some("emergency") {
        ensure!(ask.reason.as_deref().is_some_and(|r| !r.trim().is_empty()), crate::codes::coded("22023", "an emergency apply says why: reason => '…'"));
        ensure!(who.scope.operator() || app.open().await, crate::codes::coded("42501", "permission denied: an emergency apply (kind => 'emergency') is made by whoever runs the nodes: it skips the approval"));
        return Ok(());
    }
    if ask.commit.as_deref().is_some_and(|c| c.ends_with("-dirty")) && crate::protect::protected(&app.lake).await? {
        return Err(crate::codes::coded("55000", "commit first: a protected database applies a commit, not a tree with changes that aren't in one (git commit, then apply)"));
    }
    Ok(())
}

/// A plan kept waiting or approved, asked by its id alone (`CALL apply(plan => '…')`, `POST /apply {"plan": …}`): its files, env,
/// prune, test, commit and what it was for, as it kept them. A plan that uses secrets is refused by name: they come from the
/// machine that applies (`pondra apply prod` there), and this one has none to give.
async fn kept_ask(app: &App, id: &str, ask: Ask) -> Result<Ask> {
    let k: Kept = app.lake.cat.get(&kept_key(id)).await?.ok_or_else(|| crate::codes::coded("42704", format!("no plan {id} waits for an approval here: plan again")))?;
    ensure!(k.secrets.is_empty(), crate::codes::coded("0A000", format!("plan {id} uses secrets: they come from the machine that applies, so run pondra apply {} there", k.env.as_deref().unwrap_or("prod"))));
    let files: BTreeMap<String, String> = serde_json::from_slice(&app.lake.object(&plan_file(id)).await?)?;
    Ok(Ask { files, env: k.env, commit: k.commit, prune: k.prune, test: k.test, plan: ask.plan, kind: k.kind, tag: k.tag, run: k.run, change: k.change, reason: k.reason, ..Default::default() })
}

/// An apply on an `approval` database waits for an approval (E3, A3): its plan is kept, with its files, and the answer says so.
/// An approved plan (its kept one) applies as today, and the claim checks the approval at the leader. An emergency, and an apply
/// with nothing to change, don't wait. None: go on and apply.
async fn gate(app: &App, p: &Project, plan: &Plan, ask: &Ask, who: &Who, applier: bool) -> Result<Option<Value>> {
    if !crate::protect::approval(&app.lake).await? || ask.kind.as_deref() == Some("emergency") || plan.steps.iter().all(|s| s.change == "keep") {
        return Ok(None);
    }
    match app.lake.cat.get::<Kept>(&kept_key(&plan.id)).await? {
        Some(k) if k.approval.is_some() => return Ok(None),
        Some(_) => {}
        None => keep_plan(app, p, plan, ask, who, applier).await?,
    }
    let all = records(&app.lake).await?;
    Ok(Some(j!({"waiting": plan.id, "ok": false, "steps": plan.steps, "message": format!("waiting for approval: plan {}{}", plan.id, spent(&all, &plan.id))})))
}

/// A plan that waits is kept: its files first, as one object (`plan_file`), then the leader keeps `pa/<id>` with what was asked.
/// A plan already kept (a retried ask) keeps as it is. A keep that fails leaves its files: the leader may have kept the plan and
/// only its answer been lost, or another ask of the same plan may have kept it, and then they are that plan's.
async fn keep_plan(app: &App, p: &Project, plan: &Plan, ask: &Ask, who: &Who, applier: bool) -> Result<()> {
    let file = plan_file(&plan.id);
    match app.lake.put(&file, serde_json::to_vec(&ask.files)?).await {
        Err(e) if format!("{e:#}").contains("already exists") => {} // (a retried ask's: the same files, the same id)
        done => done?,
    }
    let kept = Kept {
        id: plan.id.clone(),
        asked: plan.asked.clone(),
        project: p.name.clone(),
        after: plan.after,
        env: ask.env.clone(),
        commit: ask.commit.clone(),
        kind: ask.kind.clone(),
        tag: ask.tag.clone(),
        run: ask.run.clone(),
        change: ask.change.clone(),
        reason: ask.reason.clone(),
        prune: ask.prune,
        test: ask.test,
        steps: plan.steps.iter().map(serde_json::to_value).collect::<serde_json::Result<_>>()?,
        secrets: ask.secrets.keys().cloned().collect(),
        who: caller(who.clone()),
        at_ms: crate::log::now_ms(),
        approval: None,
        files: p.files.clone(),
        passed: plan.passed.clone(),
        release: p.release.clone(),
    };
    let by = raised(who.clone(), applier).asker();
    let body = crate::ddl::Ddl::Apply { claim: false, after: 0, record: json(&j!({"kept": kept})) };
    crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![body]), None, false, &by).await.map(|_| ())
}

/// Whether the caller holds APPLY on this database (a user granted it: `rights::Scope::applies`).
pub(crate) fn applier(scope: &crate::rights::Scope) -> bool { scope.applies() }

/// Who may apply. On a database that isn't protected: an admin, or an APPLY holder. On a protected one
/// (`protect.rs`): an APPLY holder, whoever runs the nodes (their tokens, their key, the program that
/// started them), or an open lake; a superuser without APPLY is refused.
pub(crate) async fn authorize(app: &App, who: Who, applier: bool) -> Result<()> {
    if may_apply(app, &who, applier).await? {
        return Ok(());
    }
    let db = crate::ddl::lake_name(&app.lake);
    if crate::protect::protected(&app.lake).await? {
        bail!("permission denied: {db} is protected: an apply needs APPLY (GRANT APPLY ON DATABASE {db} TO …), or an admin lifts the protection first (ALTER DATABASE {db} SET (protected = false))");
    }
    Err(crate::codes::coded("42501", "permission denied: an apply changes what the database is, so it needs an admin token or APPLY (a plan or a test runs as you are)"))
}

/// A plan or a status is a read, and its caller sends the values: one who may not apply has them left out, so a guessed value changes
/// nothing and every reader gets the same plan (ADR-209). An apply, a test or a capture keeps what it sent.
fn left_to_appliers(verb: Verb, may: bool, ask: &mut Ask) {
    if matches!(verb, Verb::Plan | Verb::Status) && !may {
        ask.secrets.clear();
    }
}

/// `authorize`'s rule as a yes or no: whether the caller may apply here. A plan or a status asks it too, to leave the values of a
/// caller who may not out (`ask`).
pub(crate) async fn may_apply(app: &App, who: &Who, applier: bool) -> Result<bool> {
    Ok(match crate::protect::protected(&app.lake).await? {
        true => crate::protect::protected_right(applier, who.scope.operator(), app.open().await),
        false => who.role >= crate::auth::Role::Admin || applier,
    })
}

/// An apply that succeeded: its statements (`making`), then the database protected when the project's
/// environment says so and it isn't yet (`[env.prod] protected = true`). An apply that failed protects nothing.
async fn apply(app: &App, p: &Project, plan: &Plan, ask: &Ask, who: Who, applier: bool) -> Result<Value> {
    let record = making(app, p, plan, ask, who.clone(), applier).await?;
    let (database, by) = (crate::ddl::lake_name(&app.lake), who.asker());
    let protects = p.protect && !crate::protect::protected(&app.lake).await?;
    if protects {
        let protect = crate::ddl::Ddl::Protect { database: database.clone(), on: true, by: caller(who.clone()) };
        crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![protect]), None, false, &by).await?;
    }
    // (an environment's `approval` turns on once its apply has worked, as `protected` does; removing the key never turns it off)
    let approves = p.approval && !crate::protect::approval(&app.lake).await?;
    if approves {
        let approval = crate::ddl::Ddl::Approval { database, set: Some(true), own: None, by: caller(who) };
        crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![approval]), None, false, &by).await?;
    }
    let mut out = j!({"apply": record.n, "plan": plan.id, "status": record.status, "steps": record.steps, "tests": record.tests, "ok": record.status == "ok"});
    if protects {
        out["protected"] = j!(true);
    }
    if approves {
        out["approval"] = j!(true);
    }
    Ok(out)
}

/// The apply's statements from its claim to its final record, tests included, with `APPLYING` set so
/// a project's objects may change (`protect.rs`). An APPLY holder below admin runs them as an admin under
/// its own name: making the project true takes an admin's statements, and the record keeps who asked.
/// This span is also where that admin right ends: a procedure it starts would outlive it (`routines::start`).
async fn making(app: &App, p: &Project, plan: &Plan, ask: &Ask, who: Who, applier: bool) -> Result<Record> {
    crate::protect::APPLYING.scope((), claim_to_record(app, p, plan, ask, fenced(raised(who, applier), p.fence(&plan.steps)))).await
}

/// `who`, held to what the project may change (`Project::fence`).
fn fenced(who: Who, fence: Option<crate::protect::Fence>) -> Who {
    match fence {
        Some(f) => Who { scope: who.scope.clone().fenced(f), ..who },
        None => who,
    }
}

/// Who an apply's statements run for: an APPLY holder below admin with an admin's role and scope (`admin_for`: they plan as
/// the admin's, whole), its sign-in kept (`Who::by`); anyone else as they came.
fn raised(who: Who, applier: bool) -> Who {
    match admin_for(&who, applier) {
        Some(me) => Who { role: me.role, scope: me.scope, ..who },
        None => who,
    }
}

/// The admin an APPLY holder below admin acts as for an apply's statements, and for the migrations `capture`
/// records as run: making the project true takes an admin's statements, and the record keeps who asked.
pub(crate) fn admin_for(who: &Who, applier: bool) -> Option<crate::auth::Principal> {
    who.by.clone().filter(|_| applier && who.role < crate::auth::Role::Admin).map(|me| crate::auth::Principal { role: crate::auth::Role::Admin, scope: held(), operator: false, ..me }.asking()) // (asked again: its scope is a superuser's)
}

/// The claim, the apply's statements (`statements`), and its record's end (`making`'s span).
async fn claim_to_record(app: &App, p: &Project, plan: &Plan, ask: &Ask, who: Who) -> Result<Record> {
    let by = &who.asker();
    // (the plan the claim runs is the one made here, never the caller's word: `asked` and `nothing` let the leader judge it, E3)
    let nothing = plan.steps.iter().all(|s| s.change == "keep");
    let mut record = Record { project: p.name.clone(), env: ask.env.clone(), commit: ask.commit.clone(), who: caller(who.clone()), started_ms: crate::log::now_ms(), status: "running".into(), new: plan.new, plan: Some(plan.id.clone()), asked: Some(plan.asked.clone()), nothing, kind: ask.kind.clone(), tag: ask.tag.clone(), run: ask.run.clone(), change: ask.change.clone(), reason: ask.reason.clone(), files: p.files.clone(), release: p.release.clone(), passed: plan.passed.clone(), schemas: p.schemas.clone().unwrap_or_default(), ..Default::default() };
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

/// A step as an apply's record has it once it ran: with the milliseconds it took.
fn step_ran(s: &Step, began: crate::clock::Instant) -> Value {
    let mut step = step_json(s);
    step["ms"] = j!(began.elapsed().as_millis() as u64);
    step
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
        let began = crate::clock::Instant::now();
        for (j, sql) in s.sql.iter().enumerate() {
            script(app, sql, &values, who.clone(), Some(format!("{job}:a{i}.{j}"))).await.with_context(|| format!("{} {}: {}", s.kind, s.name, first_line(sql)))?;
        }
        record.steps.push(step_ran(s, began));
    }
    let mut steps = plan.steps.clone();
    let once: Vec<Step> = steps.iter().filter(|s| s.mark == "▶").cloned().collect();
    for m in &once {
        let began = crate::clock::Instant::now();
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
            // (its print is the file's text as the project has it: a rename's file is the new name's, and its old name goes with it)
            let print = p.migrations.iter().find(|(f, _)| *f == m.name).map(|(_, t)| fingerprint(t, &HashMap::new(), &BTreeMap::new()));
            let entry = j!({"migration": migration_key(&p.name, &m.name), "print": print, "was": m.was});
            crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Apply { claim: false, after: record.n, record: json(&entry) }]), None, false, &who.asker()).await?;
        }
        record.steps.push(j!({"mark": m.mark, "kind": m.kind, "name": m.name, "what": what, "ms": began.elapsed().as_millis() as u64}));
    }
    if !once.is_empty() {
        let branch = crate::branch::is_clone(&app.lake).await?;
        let again = plan_again(&app.lake, p, plan, branch, &who.scope).await?;
        ensure!(again.refused.is_empty(), crate::codes::coded("55000", format!("after the migrations, the plan refuses: {}", again.refused.join("; "))));
        steps = again.steps;
    }
    for (i, s) in steps.iter().filter(|s| s.mark != "▶" && s.mark != "!").enumerate() {
        let (mut what, began) = (None, crate::clock::Instant::now());
        if s.sql.len() > 1 && matches!(s.kind.as_str(), "view" | "materialized view") {
            let made = together(app, &s.sql, &values, &who, format!("{job}:b{i}")).await.with_context(|| format!("{} {}", s.kind, s.name))?;
            // (told only once the first of them was made, where the plan couldn't)
            if made["dropped_first"] == true && !s.what.contains(DROPPED_FIRST) {
                what = Some(format!("{}; one can't be made beside the old one after all: they {DROPPED_FIRST}, and missing while they are made again", s.what));
            }
        } else {
            for (j, sql) in s.sql.iter().enumerate() {
                match script(app, sql, &values, who.clone(), Some(format!("{job}:b{i}.{j}"))).await {
                    // (an apply before this one took the grant away and failed at a later step, or what it was on or to was dropped
                    // outside an apply: said, with the grants that stand, never refused for good)
                    Err(e) if s.kind == "grant" && s.change == "drop" && matches!(crate::codes::of(&e), "42704" | "42P01" | "3F000" | "42883") => {
                        what = Some(format!("gone already: {}", crate::codes::words(&e)));
                    }
                    ran => drop(ran.with_context(|| format!("{} {}: {}", s.kind, s.name, first_line(sql)))?),
                }
            }
        }
        record.steps.push(step_ran(&what.map_or_else(|| s.clone(), |what| Step { what, ..s.clone() }), began));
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
    record.tested = test && record.status == "ok"; // (what the next stage of a release path takes: ADR-136)
    Ok(())
}

/// A project's SQL with its values, as every caller inside the node runs SQL (`statement::run_rows`): its answer whole.
async fn script(app: &App, sql: &str, values: &HashMap<String, Value>, who: Who, job: Option<String>) -> Result<crate::answer::Whole> {
    let req = crate::routines::Request { sql: sql.to_string(), params: values.clone(), ..Default::default() };
    Box::pin(crate::statement::run_rows(app, req, crate::statement::How { job: job.as_deref(), ..crate::statement::How::NONE }, who)).await
}

/// Views made again together, each by its CREATE OR REPLACE, all of them or none (`Ddl::Remade`): swapped in in one commit, or, where
/// they don't fit that, dropped first and put back as they were when one can't be made, or its first run fails on the rows there.
async fn together(app: &App, sqls: &[String], values: &HashMap<String, Value>, who: &Who, job: String) -> Result<Value> {
    let mut views = vec![];
    for sql in sqls {
        let view = crate::authored::sent(sql, crate::routines::defined(&app.lake, sql, values, &who.scope)); // (kept as it is written)
        views.push(view.await.with_context(|| first_line(sql))?);
    }
    let remade = crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Remade { views }]);
    crate::routines::guarded(app, who.by.as_ref(), who.scope.shows_code(), &sqls.join(";\n"), crate::write::on_node_as(app, remade, Some(job), false, &who.asker())).await
}

/// The plan after the migrations ran: what remains of the one shown.
async fn plan_again(lake: &Lake, p: &Project, shown: &Plan, branch: bool, scope: &crate::rights::Scope) -> Result<Plan> {
    let mut again = plan(lake, p, shown.steps.iter().any(|s| s.mark == "-"), branch, scope).await?;
    again.steps.retain(|s| s.mark != "▶");
    Ok(again)
}

/// Every test: its query's rows (none is a pass), as the caller at a door that reads only (`Principal::reading`): a test runs on
/// the live database, after every apply, so a file that writes in any of its statements is refused before the first runs, as MCP's
/// query tool refuses it.
async fn tests(app: &App, p: &Project, who: Who) -> Result<Vec<Value>> {
    let who = Who::signed(who.asker().reading(), who.role, who.files);
    let mut out = vec![];
    for (file, sql) in &p.tests {
        let got = match crate::statement::writes(sql) {
            true => Err(crate::statement::refused(sql).unwrap_or_else(|| {
                crate::codes::coded("25006", "a test only reads, and this file changes data, the lake or a transaction, or CALLs a procedure, which may: put its rows in seeds/, or write them in the query (WITH … AS (VALUES …))")
            })),
            false => script(app, sql, &p.values, who.clone(), None).await,
        };
        out.push(match got {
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

// ---------------------------------------------------------------- CALL plan(…), CALL apply(…)

/// The first `n` rows as JSON objects.
pub(crate) fn rows_json(rows: &[datafusion::arrow::array::RecordBatch], n: usize) -> Result<Vec<Value>> { crate::answer::json_values(rows, n) }

/// Pondra's own procedures for a project kept in the workspace (`routines::OwnProcedures`; `capture` is one only to refuse it by name).
pub const PROCEDURES: crate::routines::OwnProcedure = crate::routines::OwnProcedure {
    names: crate::routines::PROJECT_NAMES,
    reserved: "plan, apply, status, capture and approve are Pondra's own procedures (CALL apply('files/sales', env => 'prod'))",
    call: |app, name, args, who, _, _| Box::pin(call(app, name, args, who)),
    start: None,
};

/// `CALL plan('files/sales', env => 'prod')`, `CALL apply('files/sales', env => 'prod', test => true,
/// prune => false, force => false)`: the plan's lines, or the apply's steps, as rows. `force => true` replaces what someone
/// else changed by hand (ADR-207). `CALL apply(plan => 'id')` applies a plan kept waiting or
/// approved, and `CALL approve('id', note => '…')` approves one (E3).
pub async fn call(app: &App, name: &str, args: &[datafusion::sql::sqlparser::ast::FunctionArg], who: Who) -> Result<Answer> {
    let word = name.to_ascii_lowercase().rsplit('.').next().unwrap_or_default().to_string();
    if word == "approve" {
        return call_approve(app, args, who).await;
    }
    let verb = match word.as_str() {
        "apply" => Verb::Apply,
        "status" => Verb::Status,
        "capture" => bail!(crate::codes::coded("0A000", "capture writes the project's files: run pondra capture where they are (or POST /capture)")),
        _ => Verb::Plan,
    };
    let applying = verb == Verb::Apply;
    let a = crate::text::own_args(name, args)?;
    if let Some((_, plan)) = a.named.iter().find(|(n, _)| n == "plan") {
        ensure!(applying && a.given.is_empty() && a.named.len() == 1, crate::codes::coded("22023", format!("{name}(plan => 'id'): a plan kept waiting or approved, named alone (a folder's apply takes env, test, prune and commit)")));
        let id = text_of(app, plan, &who).await?;
        let out = ask(app, verb, Ask { plan: Some(id), ..Default::default() }, who).await?;
        return answer(verb, &out);
    }
    ensure!(!a.given.is_empty(), crate::codes::coded("22023", format!("{name}: the project's folder in the workspace ('files/sales')")));
    if a.given.len() > 1 || a.named.iter().any(|(n, _)| !["env", "test", "prune", "commit", "force"].contains(&n.as_str())) {
        bail!(crate::codes::coded("22023", format!("{name}('files/sales', env => 'prod'{}): the project's folder in the workspace, then env (and test, prune, force) by name", if applying { ", test => true" } else { "" })));
    }
    let mut select = vec![format!("CAST(({}) AS VARCHAR) AS folder", crate::text::print(a.given[0]))];
    select.extend(a.named.iter().map(|(n, e)| format!("({}) AS {n}", crate::text::print(*e))));
    let rows = app.query(&format!("SELECT {}", select.join(", ")), None, &who.scope).await?;
    let v = rows_json(&rows, 1)?.into_iter().next().unwrap_or_default();
    let folder = crate::lake_files::under_files(v["folder"].as_str().unwrap_or_default())?;
    crate::files::shown(&folder, &who.scope)?;
    let commit = commit_for(app, folder.trim_end_matches('/'), v["commit"].as_str()).await?;
    let folder = format!("{}/", folder.trim_end_matches('/'));
    let mut files = BTreeMap::new();
    use futures::TryStreamExt;
    let listed: Vec<object_store::ObjectMeta> = app.lake.store.list(Some(&crate::store::file_place(&folder))).try_collect().await?;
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
    ensure!(files.contains_key("pondra.toml"), crate::codes::coded("22023", format!("{folder} holds no pondra.toml: a project's folder (pondra export, or pondra init)")));
    let a = Ask { files, env: v["env"].as_str().map(String::from), commit, test: v["test"] == true, prune: v["prune"] == true, force: v["force"] == true, ..Default::default() };
    let out = ask(app, verb, a, who).await?;
    answer(verb, &out)
}

/// The commit a CALL apply is of: a Git folder's own (`git::commit_of`), and a `commit` the caller gives must be it (a prefix
/// of 7 or more characters will do). A folder that isn't a Git folder has none to give.
async fn commit_for(app: &App, folder: &str, asked: Option<&str>) -> Result<Option<String>> {
    match (crate::git::commit_of(&app.lake, folder).await?, asked) {
        (Some(own), Some(asked)) => {
            ensure!(same_commit(&own, asked), crate::codes::coded("22023", format!("commit {asked} isn't {folder}'s commit, {own}: leave commit out, or give that one")));
            Ok(Some(own))
        }
        (Some(own), None) => Ok(Some(own)),
        (None, Some(_)) => bail!(crate::codes::coded("22023", format!("commit is the Git folder's own (git_checkout makes one): {folder} isn't one"))),
        (None, None) => Ok(None),
    }
}

/// Whether the caller's commit is the folder's, without either's `-dirty` end: a prefix of 7 or more characters will do.
fn same_commit(own: &str, asked: &str) -> bool {
    let id = |c: &str| c.strip_suffix("-dirty").unwrap_or(c).to_string();
    let (own, asked) = (id(own), id(asked));
    asked.len() >= 7 && own.starts_with(&asked)
}

/// What an expression of a CALL is, as text (`plan => 'id'`, `'id'`): evaluated here, as the caller.
async fn text_of(app: &App, e: &datafusion::sql::sqlparser::ast::Expr, who: &Who) -> Result<String> {
    let rows = app.query(&format!("SELECT CAST(({}) AS VARCHAR) AS v", crate::text::print(e)), None, &who.scope).await?;
    Ok(rows_json(&rows, 1)?.into_iter().next().and_then(|v| v["v"].as_str().map(String::from)).unwrap_or_default())
}

/// The rows a CALL answers: the plan's lines, or the apply's steps. An apply's rows say whether it `applied` or is `waiting`, and
/// which plan they are (`plan`), so a waiting answer and an applied one read alike.
fn answer(verb: Verb, out: &Value) -> Result<Answer> {
    let steps = answer_rows(verb, out);
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use std::sync::Arc;
    let col = |k: &str| Arc::new(steps.iter().map(|s| s[k].as_str().map(String::from)).collect::<StringArray>()) as ArrayRef;
    let cols: &[&str] = match verb {
        Verb::Status => &["state", "mark", "kind", "name", "what", "who", "at"],
        Verb::Apply => &["mark", "change", "kind", "name", "what", "state", "plan"],
        _ => &["mark", "change", "kind", "name", "what"],
    };
    let batch = datafusion::arrow::array::RecordBatch::try_from_iter(cols.iter().map(|c| (*c, col(c))))?;
    Ok(Answer::rows(vec![batch]))
}

/// The rows a CALL answers, as JSON: a plan's steps with its refusals and notes, a status's lines with its refusals and notes, or an
/// apply's steps, each with the state an apply gives it. A note is a row too (ADR-209), so a reader of the rows sees it.
fn answer_rows(verb: Verb, out: &Value) -> Vec<Value> {
    // (what a refusal is, as a row: the refused lines of a plan or a status)
    let refusals = |k: &str| out[k]["refused"].as_array().into_iter().flatten().map(|r| j!({"mark": "!", "change": "refuse", "state": "refused", "kind": "refused", "name": "", "what": r})).collect::<Vec<Value>>();
    // (what a plan or a status can't tell, as a row: a secret this machine lacks, ADR-209)
    let notes = |k: &str| out[k]["notes"].as_array().into_iter().flatten().map(|n| j!({"mark": "?", "change": "note", "state": "noted", "kind": "note", "name": "", "what": n})).collect::<Vec<Value>>();
    let mut steps: Vec<Value> = match verb {
        Verb::Apply => out["steps"].as_array().cloned().unwrap_or_default(),
        Verb::Status => out["status"]["lines"].as_array().into_iter().flatten().cloned().chain(refusals("status")).chain(notes("status")).collect(),
        _ => out["plan"]["steps"].as_array().into_iter().flatten().cloned().chain(refusals("plan")).chain(notes("plan")).collect(),
    };
    let state = if out.get("waiting").is_some() { "waiting" } else { "applied" };
    let plan = out["waiting"].as_str().or(out["plan"].as_str()).unwrap_or_default().to_string();
    if verb == Verb::Apply {
        for s in steps.iter_mut() {
            s["state"] = j!(state);
            s["plan"] = j!(plan);
        }
    }
    steps
}

/// `CALL approve('id', note => '…')`: an approver accepts a plan that waits (E3, A5). Its row: the plan, and whether it was
/// approved now (`approved`) or was approved already (`unchanged`).
async fn call_approve(app: &App, args: &[datafusion::sql::sqlparser::ast::FunctionArg], who: Who) -> Result<Answer> {
    let a = crate::text::args("approve", args)?;
    ensure!(a.given.len() == 1 && a.named.iter().all(|(n, _)| n == "note"), crate::codes::coded("22023", "approve('<plan>', note => '…'): the plan's id, as an apply that waits names it"));
    let id = text_of(app, a.given[0], &who).await?;
    let note = match a.named.iter().find(|(n, _)| n == "note") {
        Some((_, e)) => Some(text_of(app, e, &who).await?),
        None => None,
    };
    let out = approve(app, &id, note, who).await?;
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use std::sync::Arc;
    let state = if out["unchanged"] == true { "unchanged" } else { "approved" };
    let cols = [("plan", id), ("state", state.to_string()), ("by", out["by"].as_str().unwrap_or_default().to_string())];
    let batch = datafusion::arrow::array::RecordBatch::try_from_iter(cols.into_iter().map(|(c, v)| (c, Arc::new(StringArray::from(vec![v])) as ArrayRef)))?;
    Ok(Answer::rows(vec![batch]))
}

/// Approves a plan kept waiting (E3, A5), for `CALL approve` and `POST /approve`. The approver needs APPROVE on this database
/// (`GRANT APPROVE ON DATABASE prod TO leads`), or runs the nodes, or the lake is open: a superuser without it is refused, as
/// `authorize` refuses one on a protected database. The leader decides (`applies::keep`); the line it leaves is class `role`.
pub async fn approve(app: &App, id: &str, note: Option<String>, who: Who) -> Result<Value> {
    if let Some(f) = who.scope.fence() {
        return Err(f.refused("a plan's approval")); // (`CALL approve` in a project's own statements)
    }
    let db = crate::ddl::lake_name(&app.lake);
    ensure!(crate::protect::protected_right(who.scope.approves(), who.scope.operator(), app.open().await), crate::codes::coded("42501", format!("permission denied: approving a plan needs APPROVE (GRANT APPROVE ON DATABASE {db} TO …)")));
    let by = crate::auth::Principal { role: crate::auth::Role::Admin, scope: held(), ..who.asker() }.asking();
    let body = crate::ddl::Ddl::Apply { claim: false, after: 0, record: json(&j!({"approve": {"id": id, "note": note}})) };
    let out = crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![body]), None, false, &by).await;
    let (outcome, message) = match &out {
        Ok(_) => ("ok", None),
        Err(e) => ("failed", Some(format!("{e:#}"))),
    };
    crate::audit::approved(app, &by, id, outcome, message);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envs::Attach;
    use crate::applies::{keep, migration_key, migration_print_key, record_key};

    /// The token lent to a Python procedure that a migration calls signs in whoever applies (`Who::lend`), here a user
    /// with APPLY who may only read: under its own name, with the apply's admin's rights (`raised`), its requests the
    /// apply's. Called outside an apply, the procedure has its caller's role and grants, and a call with less than its
    /// sign-in's role lends that.
    #[tokio::test]
    async fn an_applys_python_code_calls_back_as_whoever_applies() {
        use crate::auth::{Auth, Credential, Lease, Principal, Role};
        // (whom the token signs in, as HTTP's guard asks it: `server::guard`)
        async fn back(lake: &Lake, lease: &Lease) -> Principal {
            crate::users::who_or_why(lake, &Auth::default(), &Credential::Token(lease.0.clone()), false).await.ok().expect("signed in while its call runs").at("http", None)
        }
        let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let grant = crate::users::Grant { privilege: "apply".into(), on: crate::users::On::Lake, columns: vec![], rows: None };
        let scope = crate::rights::Scope::granted(std::sync::Arc::new(crate::users::Access::granted(vec![grant])));
        let ann = Who::signed(Principal { name: "ann".into(), door: "http", scope, ..Principal::of(Role::Read) }.asking(), Role::Read, false);
        assert!(applier(&ann.scope));

        let lease = crate::protect::APPLYING.sync_scope((), || raised(ann.clone(), true).lend(&lake));
        let by = back(&lake, &lease).await;
        assert_eq!((by.user(), by.role), ("ann".to_string(), Role::Admin), "whoever applies, never the node");
        assert!(by.superuser() && !by.operator, "the apply's admin's rights, not those of whoever runs the nodes");
        assert!(crate::auth::lent_applying(&lake, Some(lease.0.as_str())), "its requests are the apply's");
        assert!(by.role >= Auth::needed("/sql", "POST") && by.role >= Auth::needed("/append/t", "POST"), "its client's routes let it in");

        let lease = ann.lend(&lake);
        let by = back(&lake, &lease).await;
        assert_eq!((by.user(), by.role, by.scope.whole()), ("ann".to_string(), Role::Read, false), "outside an apply: its caller's own");
        assert!(!crate::auth::lent_applying(&lake, Some(lease.0.as_str())));

        let boss = Principal { name: "boss".into(), door: "http", ..Principal::of(Role::Admin) }.asking();
        let lease = Who::signed(boss, Role::Read, false).lend(&lake);
        let by = back(&lake, &lease).await;
        assert_eq!((by.user(), by.role), ("boss".to_string(), Role::Read), "a call that may only read lends no more");
    }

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

    /// The plan's id covers all that was asked (A1): a changed value, test, secret, prune or environment is another plan,
    /// so an approval of the one shown never applies another. A plan's id is made of `asked`, so this is what the id is.
    #[test]
    fn the_plan_id_covers_all_that_was_asked() {
        let base = || Ask {
            files: files(&[("pondra.toml", "[project]\nname = \"sales\"\n"), ("objects/t.sql", "CREATE TABLE t (a INT)"), ("tests/t.sql", "SELECT 1 WHERE false")]).into_iter().collect(),
            secrets: BTreeMap::from([("crm".to_string(), "one".to_string())]),
            ..Default::default()
        };
        let asked_of = |change: &dyn Fn(&mut Ask)| {
            let mut ask = base();
            change(&mut ask);
            asked(&ask).unwrap()
        };
        let same = asked_of(&|_| {});
        assert_eq!(same, asked_of(&|_| {}), "the same ask is the same");
        let moved = [
            asked_of(&|a| { a.files.insert("pondra.toml".into(), "[project]\nname = \"sales\"\n[env.prod]\nvalues = { min = 2 }\n".into()); }),
            asked_of(&|a| { a.files.insert("tests/t.sql".into(), "SELECT 2 WHERE false".into()); }),
            asked_of(&|a| { a.secrets.insert("crm".into(), "two".into()); }),
            asked_of(&|a| a.prune = true),
            asked_of(&|a| a.env = Some("prod".into())),
        ];
        for (i, m) in moved.iter().enumerate() {
            assert_ne!(*m, same, "change {i} moves what was asked");
        }
        // the id is made of it: the same steps and refusals, another ask, another id
        assert_ne!(plan_id(&[], &[], 0, &same).unwrap(), plan_id(&[], &[], 0, &moved[0]).unwrap());
        assert_eq!(plan_id(&[], &[], 0, &same).unwrap().len(), 16, "a short id for people");
        assert_eq!(same.len(), 64, "the full sha256 is kept with a plan that waits");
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
    fn the_files_hash_is_the_files_a_project_reads_and_no_other() {
        let files = |list: &[(&str, &str)]| -> BTreeMap<String, String> { list.iter().map(|(f, t)| (f.to_string(), t.to_string())).collect() };
        let base = files(&[("pondra.toml", "[project]\nname = \"s\"\n"), ("objects/t.sql", "CREATE TABLE t (a int)"), ("migrations/001.sql", "SELECT 1"), ("seeds/a.sql", "INSERT INTO t VALUES (1)"), ("tests/x.sql", "SELECT 1")]);
        let hash = files_hash(&base);
        assert_eq!(hash, files_hash(&base.clone()), "the same files, the same hash");
        // (a file's order in the map is none of it: the map is sorted by path, the print is that order)
        let shuffled = files(&[("tests/x.sql", "SELECT 1"), ("seeds/a.sql", "INSERT INTO t VALUES (1)"), ("migrations/001.sql", "SELECT 1"), ("objects/t.sql", "CREATE TABLE t (a int)"), ("pondra.toml", "[project]\nname = \"s\"\n")]);
        assert_eq!(hash, files_hash(&shuffled));
        // one byte of a read file changes it
        let mut one = base.clone();
        one.insert("objects/t.sql".into(), "CREATE TABLE t (a int) ".into());
        assert_ne!(hash, files_hash(&one), "a byte");
        // a path is in it: the same text under another name
        let mut moved = base.clone();
        let text = moved.remove("seeds/a.sql").unwrap();
        moved.insert("seeds/b.sql".into(), text);
        assert_ne!(hash, files_hash(&moved), "a rename");
        // CRLF is LF: a checkout on Windows is the same files
        let mut crlf = base.clone();
        crlf.insert("pondra.toml".into(), "[project]\r\nname = \"s\"\r\n".into());
        assert_eq!(hash, files_hash(&crlf), "\\r\\n reads as \\n");
        // a query beside the folders, or a file in a sub-folder of migrations/, is not read: not in the hash
        let mut stray = base.clone();
        stray.insert("reports/q.sql".into(), "SELECT 2".into());
        stray.insert("migrations/old/002.sql".into(), "SELECT 3".into());
        stray.insert("README.md".into(), "text".into());
        assert_eq!(hash, files_hash(&stray), "a stray query file is not in it");
        assert_eq!(files_hash(&BTreeMap::new()), crate::users::sha256(""), "no files: the hash of nothing");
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
        let declared = |sql: &str| Declared { kind: Kind::Grant, name: sql[6..].into(), sql: sql.into(), file: String::new(), print: String::new() };
        let now = ["GRANT SELECT, INSERT ON t TO bi", "GRANT SELECT ON t TO ann", "GRANT SELECT ON o TO Ann, bi WHERE to_whom = 'x to y'"].map(declared);
        assert_eq!(ungranted("SELECT ON t TO bi", &now), ["REVOKE SELECT ON t FROM bi", now[0].sql.as_str(), now[2].sql.as_str()], "what bi is still given is given again");
        assert_eq!(revoke("GRANT SELECT ON TABLE t TO analyst"), "REVOKE SELECT ON TABLE t FROM analyst");
        assert_eq!(revoke("GRANT SELECT ON TABLE t TO analyst WHERE note = 'to do'"), "REVOKE SELECT ON TABLE t FROM analyst WHERE note = 'to do'", "that filter's grant only");
        assert_eq!(or_replace("CREATE VIEW v AS SELECT 1"), "CREATE OR REPLACE VIEW v AS SELECT 1");
        assert_eq!(or_replace("-- what\ncreate materialized view if not exists v AS SELECT 1"), "-- what\nCREATE OR REPLACE materialized view v AS SELECT 1");
        assert_eq!(or_replace("CREATE OR REPLACE VIEW v AS SELECT 'CREATE VIEW'"), "CREATE OR REPLACE VIEW v AS SELECT 'CREATE VIEW'");
        assert_eq!(quoted("sales.order"), "sales.\"order\"");
        assert!(mentions("SELECT * FROM public.t", "t") && mentions("SELECT * FROM \"sales\".\"Order\"", "sales.Order") && !mentions("SELECT * FROM sales.t", "t"));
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
        topic_fed().await
    }

    /// Plain views over a materialized view don't follow it, since they read it by name, till a materialized view is made from
    /// one: then an apply that changes the first makes them all again. A prune drops each object after the objects that read it
    /// (`readers_first`): no drop meets a reader still there, as `DROP VIEW` and `DROP MATERIALIZED VIEW` now refuse.
    #[tokio::test]
    async fn a_plain_view_over_a_materialized_view_follows_it() {
        async {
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
            let objects = [declared("table", "t"), declared("materialized view", "mv"), declared("view", "pv"), declared("view", "w"), declared("materialized view", "mw")];
            let names = |v: Vec<&Declared>| v.iter().map(|d| d.name.clone()).collect::<Vec<_>>();
            assert_eq!(names(followers(&lake, &objects, "mv").await.unwrap().0), Vec::<String>::new(), "replaced alone");
            let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse("CREATE MATERIALIZED VIEW mw AS SELECT x, count(*) AS n FROM w GROUP BY x") else { panic!() };
            for d in ds {
                crate::ddl::apply(&lake, d, &node).await.unwrap();
            }
            assert_eq!(names(followers(&lake, &objects, "mv").await.unwrap().0), ["pv", "w", "mw"], "a view over it, the view over that, and what is made from it");
            let step = |word: &str, name: &str| Step { mark: "-", change: "drop", kind: word.into(), name: name.into(), what: String::new(), drift: false, replaced: None, was: None, hand: false, sql: vec![] };
            let gone = vec![step("table", "t"), step("view", "pv"), step("materialized view", "mv"), step("view", "w"), step("materialized view", "mw")];
            let order: Vec<String> = readers_first(&lake, gone).await.unwrap().into_iter().map(|s| s.name).collect();
            assert_eq!(order.iter().map(|n| n.as_str()).filter(|n| *n != "mw").collect::<Vec<_>>(), ["w", "pv", "mv", "t"], "each after what reads it");
            assert!(order.iter().position(|n| n == "mw") < order.iter().position(|n| n == "mv"), "{order:?}");
        }
        .await
    }

    /// A table partitioned by names SQL quotes keeps its spec in one form, raw names (as ALTER does): an apply of the
    /// statement that made it has nothing to change.
    #[tokio::test]
    async fn a_partition_of_quoted_names_is_kept_raw_and_applies_as_no_change() {
        async {
            let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
            let scope = crate::rights::Scope::everything();
            let sql = r#"CREATE TABLE p ("Region" text, "order" date, id bigint) PARTITION BY ("Region", month("order"), bucket(2, ID))"#;
            let Some(crate::write::Stmt::Create(c)) = crate::write::parse(sql) else { panic!("{sql}") };
            crate::write::create_table(&lake, "p", &crate::write::create_spec(&c, &lake, false, &scope).await.unwrap()).await.unwrap();
            let m: TableMeta = lake.cat.get(&crate::store::table_key("p")).await.unwrap().expect("its entry");
            assert_eq!(m.partition.as_deref(), Some("Region, month(order), bucket(2, id)"));
            let d = Declared { kind: Kind::named("table"), name: "p".into(), sql: sql.into(), file: String::new(), print: String::new() };
            assert_eq!(table_change(&lake, &d, &m, &scope).await.unwrap(), Vec::<String>::new());
        }
        .await
    }

    /// A key's name is compared as it is called: `k_pkey` written out changes nothing of a key that was given no name (a
    /// rename to its own name is refused, on every apply), and another name is one RENAME CONSTRAINT.
    #[tokio::test]
    async fn a_keys_default_name_written_out_applies_as_no_change() {
        async {
            let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
            let scope = crate::rights::Scope::everything();
            let made = "CREATE TABLE k (id bigint PRIMARY KEY, v text)";
            let Some(crate::write::Stmt::Create(c)) = crate::write::parse(made) else { panic!("{made}") };
            crate::write::create_table(&lake, "k", &crate::write::create_spec(&c, &lake, false, &scope).await.unwrap()).await.unwrap();
            let m: TableMeta = lake.cat.get(&crate::store::table_key("k")).await.unwrap().expect("its entry");
            for (name, changes) in [("k_pkey", vec![]), ("mine", vec!["ALTER TABLE k RENAME CONSTRAINT k_pkey TO mine".to_string()])] {
                let sql = format!("CREATE TABLE k (id bigint, v text, CONSTRAINT {name} PRIMARY KEY (id))");
                let d = Declared { kind: Kind::named("table"), name: "k".into(), sql, file: String::new(), print: String::new() };
                assert_eq!(table_change(&lake, &d, &m, &scope).await.unwrap(), changes, "{name}");
            }
        }
        .await
    }

    /// A column a project adds keeps what it says of it, its NOT NULL, its DEFAULT and its identity (they were left out, and the
    /// next apply was refused, its DEFAULTs differing); and once added so, an apply has nothing to change.
    #[tokio::test]
    async fn an_added_column_keeps_what_the_project_says_of_it() {
        async {
            let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
            let scope = crate::rights::Scope::everything();
            let sql = "CREATE TABLE t (a INT)";
            let Some(crate::write::Stmt::Create(c)) = crate::write::parse(sql) else { panic!("{sql}") };
            crate::write::create_table(&lake, "t", &crate::write::create_spec(&c, &lake, false, &scope).await.unwrap()).await.unwrap();
            let mut m: TableMeta = lake.cat.get(&crate::store::table_key("t")).await.unwrap().expect("its entry");
            let declared = |sql: &str| Declared { kind: Kind::named("table"), name: "t".into(), sql: sql.into(), file: String::new(), print: String::new() };
            let steps = table_change(&lake, &declared("CREATE TABLE t (a INT, b BIGINT, c INT NOT NULL DEFAULT 0, d SERIAL)"), &m, &scope).await.unwrap();
            let added: Vec<&str> = steps.iter().map(|s| s.split_once(" ADD COLUMN ").expect("a column added").1).collect();
            assert_eq!(added, ["b bigint", "c INT NOT NULL DEFAULT 0", "d SERIAL"]);
            let c = crate::ddl::Filled { column: "c".into(), sql_type: "INT".into(), not_null: true, default: Some("0".into()), place: None, id: "c1".into(), read: None };
            crate::defaults::column_filled(&lake, "t", &mut m, &c).await.unwrap();
            assert_eq!(table_change(&lake, &declared("CREATE TABLE t (a INT, c INT NOT NULL DEFAULT 0)"), &m, &scope).await.unwrap(), Vec::<String>::new());
        }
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

    /// `[env.X] backup` is a task the project declares (ADR-220): made with the files, refused twice when an objects/ file
    /// declares one too, and holding no schema of its own, so a project of `sales` alone holds nothing in `public`.
    #[test]
    fn a_backup_is_a_declared_task_that_holds_no_schema() {
        let toml = "[project]\nname = \"sales\"\n[env.prod]\nbackup = \"s3://acme-backups/prod\"\n[env.test]\n";
        let mut files = BTreeMap::new();
        files.insert("pondra.toml".to_string(), toml.to_string());
        files.insert("objects/t.sql".to_string(), "CREATE TABLE sales.t (a INT)".to_string());
        let p = project(&Ask { files: files.clone(), env: Some("prod".into()), ..Default::default() }).unwrap();
        let task = p.objects.iter().find(|d| d.key() == "task backup").expect("the declared backup task");
        assert_eq!((task.file.as_str(), task.sql.as_str()), ("pondra.toml", "CREATE TASK backup SCHEDULE 'cron 0 3 * * * UTC' AS\nBACKUP DATABASE TO 's3://acme-backups/prod'"));
        assert!(!p.holds("task backup"), "a backup task in public holds nothing: the project changes sales alone");
        assert!(p.holds("table sales.t"), "its own objects still hold their schema");
        let none = project(&Ask { files: files.clone(), env: Some("test".into()), ..Default::default() }).unwrap();
        assert!(none.objects.iter().all(|d| d.key() != "task backup"), "an environment with no backup declares none");
        files.insert("objects/b.sql".to_string(), "CREATE TASK backup SCHEDULE '5 minutes' AS CALL p()".to_string());
        let err = project(&Ask { files, env: Some("prod".into()), ..Default::default() }).err().unwrap();
        assert!(err.to_string().contains("task backup is declared twice: in pondra.toml and in objects/b.sql"), "{err}");
    }

    /// A clone's copy of its base's backup is recognised by its name and its statement alone (`clones_backup`).
    #[test]
    fn a_clones_copy_of_its_bases_backup_is_the_bases_not_its_own() {
        let copy = |sql: &str| Current { sql: sql.into(), meta: None, shape: None };
        let now = BTreeMap::from([
            ("task backup".to_string(), copy("CREATE TASK backup SCHEDULE 'cron 0 3 * * * UTC' AS\nBACKUP DATABASE TO 's3://b/prod'")),
            ("task nightly".to_string(), copy("CREATE TASK nightly SCHEDULE '1 day' AS\nBACKUP DATABASE TO 's3://b/prod'")),
            ("task other".to_string(), copy("CREATE TASK other SCHEDULE '1 day' AS\nCALL p()")),
        ]);
        assert!(clones_backup(&now, "task backup"));
        assert!(!clones_backup(&now, "task nightly"), "its name is the declared one's, not its statement's alone");
        assert!(!clones_backup(&now, "task other"));
        assert!(!clones_backup(&now, "table backup"), "a table of the name is no task");
    }

    #[tokio::test]
    async fn an_apply_keeps_the_hand_version_it_replaces() {
        async {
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
            keep(&lake, false, 0, &serde_json::to_vec(&record).unwrap(), "").await.unwrap();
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
        }
        .await
    }

    /// An apply keeps what someone changed by hand since the last one (ADR-207): a view changed, a table altered, and a view dropped
    /// are each a step marked `hand`, with the statement there now as `replaced`; a view nobody changed, and a migration, are not.
    #[test]
    fn a_step_is_by_hand_when_the_database_moved_since_the_last_apply() {
        let print = |sql: &str| fingerprint(sql, &HashMap::new(), &BTreeMap::new());
        let cur = |sql: &str, columns: &[(&str, &str)]| Current { sql: sql.into(), meta: None, shape: Some(Shape { folder: "t".into(), columns: columns.iter().map(|(s, n)| (s.to_string(), n.to_string())).collect() }) };
        let now = BTreeMap::from([
            ("view v".to_string(), cur("CREATE VIEW v AS SELECT 2 AS x", &[])),
            ("view u".to_string(), cur("CREATE VIEW u AS SELECT 5 AS x", &[])),
            ("table t".to_string(), cur("CREATE TABLE t (a INT, b INT)", &[("a", "a"), ("b", "b")])),
        ]);
        let mine = BTreeMap::from([
            ("view v".to_string(), (print("CREATE VIEW v AS SELECT 1 AS x"), print("CREATE VIEW v AS SELECT 1 AS x"))),
            ("view u".to_string(), (print("CREATE VIEW u AS SELECT 5 AS x"), print("CREATE VIEW u AS SELECT 5 AS x"))),
            ("table t".to_string(), (print("CREATE TABLE t (a INT)"), print("CREATE TABLE t (a INT)"))),
            ("view x".to_string(), (print("CREATE VIEW x AS SELECT 7 AS x"), print("CREATE VIEW x AS SELECT 7 AS x"))),
        ]);
        let shapes = BTreeMap::from([("table t".to_string(), Shape { folder: "t".into(), columns: vec![("a".into(), "a".into())] })]);
        let step = |mark: &'static str, kind: &str, name: &str, drift: bool| Step { mark, change: "replace", kind: kind.into(), name: name.into(), what: String::new(), drift, replaced: None, was: None, hand: false, sql: vec![] };
        let mut steps = vec![
            step("~", "view", "v", false),
            step("~", "view", "u", false),
            step("~", "table", "t", false),
            Step { what: "dropped outside an apply: made again as the project says".into(), ..step("+", "view", "x", true) },
            Step { mark: "▶", change: "migrate", ..step("▶", "migration", "001-a.sql", false) },
        ];
        mark_by_hand(&mut steps, &now, &mine, &shapes);
        let by = |name: &str| steps.iter().find(|s| s.name == name).unwrap();
        assert!(by("v").hand && by("v").replaced.as_deref().is_some_and(|r| r.contains('2')), "a view changed by hand is kept as it is now");
        assert!(!by("u").hand && by("u").replaced.is_none(), "a view nobody changed is not");
        assert!(by("t").hand && by("t").replaced.as_deref() == Some("CREATE TABLE t (a INT, b INT)"), "a table altered by hand is kept too");
        assert!(by("x").hand && by("x").replaced.is_none(), "a view dropped by hand is replaced, and has nothing left to keep");
        assert!(!by("001-a.sql").hand, "a migration changes nothing by hand");
        assert!(!has_effect(&Step { mark: "!", ..step("!", "view", "k", false) }), "a kept object is not an effect");
    }

    /// `Ask.force` is off unless asked, and never part of what a plan is asked (`asked`): a plan with it has the same id.
    #[test]
    fn force_is_an_ask_flag_off_unless_asked_and_not_part_of_the_plan() {
        let asked_with: Ask = serde_json::from_str(r#"{"force": true}"#).unwrap();
        assert!(asked_with.force && !Ask::default().force && !serde_json::from_str::<Ask>("{}").unwrap().force);
        assert_eq!(asked(&Ask::default()).unwrap(), asked(&asked_with).unwrap(), "the plan's id doesn't change with force");
    }

    #[tokio::test]
    async fn a_missing_secret_is_made_though_the_record_has_it() {
        async {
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
        }
        .await
    }

    /// A project with one secret, `crm`, that this machine doesn't set, for the tests below (`files_of`, `ask_of`).
    const SECRET_TOML: &str = "[project]\nname = \"sales\"\n[env.prod.secrets]\ncrm = \"env:PONDRA_TEST_CRM_UNSET\"\n";

    /// The files of that project, with one object, `objects/s.sql`, as `statement`.
    fn files_of(statement: &str) -> BTreeMap<String, String> {
        BTreeMap::from([("pondra.toml".to_string(), SECRET_TOML.to_string()), ("objects/s.sql".to_string(), statement.to_string())])
    }

    /// `files` as the environment `prod` asks for them, with the secrets `secrets` gives.
    fn ask_of(files: BTreeMap<String, String>, secrets: &[(&str, &str)]) -> Ask {
        Ask { files, env: Some("prod".into()), secrets: secrets.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect(), ..Default::default() }
    }

    /// A lake whose project last applied `statement` (its secret `shop_login`, with `crm` given as "one"): its record, the database's
    /// secret when `here`, and the files that apply kept when `kept`.
    async fn applied_lake(statement: &str, kept: bool, here: bool) -> std::sync::Arc<Lake> {
        let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let print = project(&ask_of(files_of(statement), &[("crm", "one")])).unwrap().objects[0].print.clone();
        let record = Record { n: 1, project: "sales".into(), status: "ok".into(), objects: BTreeMap::from([("secret shop_login".to_string(), (print.clone(), print))]), ..Default::default() };
        lake.cat.commit(vec![(record_key(1), json(&record))], &[]).await.unwrap();
        if here {
            lake.cat.commit(vec![(crate::ext::secret_key("shop_login"), json(&j!({})))], &[]).await.unwrap();
        }
        if kept {
            for (path, text) in files_of(statement) {
                lake.put(&format!("{}1/{path}", crate::files::APPLIES), text.into_bytes()).await.unwrap();
            }
        }
        lake
    }

    /// A value this machine lacks is no reason to refuse a plan, and no edit of it: `Project.unset` names it, and an apply, a test or a
    /// capture needs it (`all_values`); the values it has are still the ones bound (ADR-209).
    #[test]
    fn a_plan_goes_on_without_an_unset_secret_and_an_apply_names_it() {
        let statement = "CREATE SECRET shop_login (TYPE s3, KEY_ID 'i', SECRET $crm)";
        let lacking = project(&ask_of(files_of(statement), &[])).unwrap();
        assert_eq!(lacking.unset, ["crm"]);
        assert!(all_values(&lacking).unwrap_err().to_string().contains("secret crm"));
        let given = project(&ask_of(files_of(statement), &[("crm", "x")])).unwrap();
        assert!(given.unset.is_empty() && all_values(&given).is_ok());
    }

    /// A declared object whose statement uses a value this machine lacks is compared without the value, with the files the last apply
    /// kept: the same is no step; a changed statement is a `~`; files that can't be read are said so. One the database doesn't have is
    /// noted as one the machine that applies makes (ADR-209).
    #[tokio::test]
    async fn an_unset_value_is_compared_by_its_statement_and_noted_otherwise() {
        async {
            let scope = crate::rights::Scope::everything();
            let statement = "CREATE SECRET shop_login (TYPE s3, KEY_ID 'i', SECRET $crm)";
            let lake = applied_lake(statement, true, true).await;
            let same = plan(&lake, &project(&ask_of(files_of(statement), &[])).unwrap(), false, false, &scope).await.unwrap();
            assert!(same.steps.iter().all(|s| s.name != "shop_login"), "the same statement is no step: {:?}", same.steps);
            assert!(same.notes.contains(&"secret shop_login: $crm isn't set here, so whether its value changed isn't known".to_string()), "{:?}", same.notes);
            let edited = "CREATE SECRET shop_login (TYPE s3, KEY_ID 'j', SECRET $crm)";
            let changed = plan(&lake, &project(&ask_of(files_of(edited), &[])).unwrap(), false, false, &scope).await.unwrap();
            assert!(changed.steps.iter().any(|s| s.name == "shop_login" && s.mark == "~" && s.what == "its statement changed"), "{:?}", changed.steps);
            let unread = applied_lake(statement, false, true).await;
            let unknown = plan(&unread, &project(&ask_of(files_of(statement), &[])).unwrap(), false, false, &scope).await.unwrap();
            assert!(unknown.steps.iter().all(|s| s.name != "shop_login"), "{:?}", unknown.steps);
            assert!(unknown.notes.contains(&"secret shop_login: $crm isn't set here, so whether its value or its statement changed isn't known".to_string()), "{:?}", unknown.notes);
            let absent = applied_lake(statement, true, false).await;
            let not_there = plan(&absent, &project(&ask_of(files_of(statement), &[])).unwrap(), false, false, &scope).await.unwrap();
            assert!(not_there.notes.contains(&"secret shop_login: $crm isn't set here: it comes from the machine that applies".to_string()), "{:?}", not_there.notes);
        }
        .await
    }

    /// A secret the database has, whose value changed, is replaced in place as `~` (its value or its statement changed), and runs first
    /// of what is made: before a pending migration and a new view (ADR-209).
    #[tokio::test]
    async fn a_changed_secret_is_replaced_first_of_what_is_made() {
        async {
            let scope = crate::rights::Scope::everything();
            let statement = "CREATE SECRET shop_login (TYPE s3, KEY_ID 'i', SECRET $crm)";
            let lake = applied_lake(statement, true, true).await;
            let mut files = files_of(statement);
            files.insert("objects/v.sql".to_string(), "CREATE VIEW v AS SELECT 1 AS x".to_string());
            files.insert("migrations/001-m.sql".to_string(), "CREATE TABLE m (x INT)".to_string());
            let pl = plan(&lake, &project(&ask_of(files, &[("crm", "two")])).unwrap(), false, false, &scope).await.unwrap();
            let first = pl.steps.first().expect("a plan with steps");
            assert_eq!((first.name.as_str(), first.mark, first.what.as_str()), ("shop_login", "~", "its value or its statement changed"), "{:?}", pl.steps);
            assert!(pl.steps.iter().any(|s| s.name == "v" && s.mark == "+"), "the new view is made too: {:?}", pl.steps);
        }
        .await
    }

    /// A reader's plan is left without the values it sent, so a guessed value gives the same plan (same asked, so the same id), while an
    /// applier's plan keeps them (ADR-209).
    #[test]
    fn a_reader_of_a_plan_sends_no_values_so_a_guess_changes_nothing() {
        let sent = || Ask { secrets: BTreeMap::from([("crm".to_string(), "right".to_string())]), ..Default::default() };
        let mut reader = sent();
        left_to_appliers(Verb::Plan, false, &mut reader);
        assert!(reader.secrets.is_empty());
        assert_eq!(asked(&reader).unwrap(), asked(&Ask::default()).unwrap(), "a wrong value and a right one are the same plan");
        let mut applier = sent();
        left_to_appliers(Verb::Plan, true, &mut applier);
        let mut apply = sent();
        left_to_appliers(Verb::Apply, false, &mut apply);
        assert!(applier.secrets.len() == 1 && apply.secrets.len() == 1, "an applier's plan, and an apply, keep their values");
    }

    /// A plan and a status answer each note as a row, so `CALL plan` and `CALL status` say what a plan can't tell (ADR-209).
    #[test]
    fn a_plan_and_a_status_answer_each_note_as_a_row() {
        let plan_rows = answer_rows(Verb::Plan, &j!({"plan": {"steps": [], "notes": ["secret crm: $crm isn't set here"]}}));
        assert!(plan_rows.iter().any(|r| r["change"] == "note" && r["mark"] == "?" && r["what"] == "secret crm: $crm isn't set here"), "{plan_rows:?}");
        let status_rows = answer_rows(Verb::Status, &j!({"status": {"lines": [], "refused": [], "notes": ["n"]}}));
        assert!(status_rows.iter().any(|r| r["change"] == "note" && r["what"] == "n"), "{status_rows:?}");
    }

    /// The migrations' rules, as `migrations_due` says them: a file is (name, text), a run is (name, text, when, captured).
    fn files(list: &[(&str, &str)]) -> Vec<(String, String)> { list.iter().map(|(f, t)| (f.to_string(), t.to_string())).collect() }

    fn ran_as(list: &[(&str, &str, u64)]) -> BTreeMap<String, Ran> {
        list.iter().map(|(f, t, at)| (f.to_string(), Ran { at_ms: *at, print: Some(fingerprint(t, &HashMap::new(), &BTreeMap::new())), captured: false })).collect()
    }

    fn due_names(due: &[Due]) -> Vec<(String, Option<String>)> { due.iter().map(|d| (d.file.clone(), d.was.clone())).collect() }

    #[test]
    fn an_edited_migration_is_refused_by_name() {
        let ran = ran_as(&[("1-a.sql", "CREATE TABLE a (x INT)", 5)]);
        let (due, refused) = migrations_due(&files(&[("1-a.sql", "CREATE TABLE a (x BIGINT)")]), &ran, None);
        assert!(due.is_empty());
        assert_eq!(refused, ["migrations/1-a.sql was changed after it ran here: a migration runs once, so put its text back and write the change as a new migration"]);
        // (a comment, spacing and case aside, is no change: it is accepted, and nothing is due)
        let (due, refused) = migrations_due(&files(&[("1-a.sql", "-- why\ncreate   TABLE a (x INT);")]), &ran, None);
        assert!(due.is_empty() && refused.is_empty(), "{refused:?}");
        // (one that ran with no print known, before prints were kept: never found edited)
        let old = BTreeMap::from([("1-a.sql".to_string(), Ran { at_ms: 5, print: None, captured: false })]);
        assert!(migrations_due(&files(&[("1-a.sql", "CREATE TABLE a (x BIGINT)")]), &old, None).1.is_empty());
        let (due, _) = migrations_due(&files(&[("2-b.sql", "CREATE TABLE a (x INT)")]), &old, None);
        assert_eq!(due_names(&due), [("2-b.sql".to_string(), None)], "nor renamed: which it was isn't known");
    }

    #[test]
    fn a_renamed_migration_is_recorded_under_its_new_name_and_not_run() {
        let ran = ran_as(&[("1-a.sql", "CREATE TABLE a (x INT)", 5)]);
        let (due, refused) = migrations_due(&files(&[("2-b.sql", "CREATE TABLE a (x INT)")]), &ran, None);
        assert_eq!(due_names(&due), [("2-b.sql".to_string(), Some("1-a.sql".to_string()))]);
        assert!(refused.is_empty());
        // renamed AND edited: it is a new migration, and runs (the old name is no longer there to be the same one)
        let (due, refused) = migrations_due(&files(&[("2-b.sql", "CREATE TABLE a (x BIGINT)")]), &ran, None);
        assert_eq!(due_names(&due), [("2-b.sql".to_string(), None)]);
        assert!(refused.is_empty(), "{refused:?}");
    }

    #[test]
    fn two_alike_files_take_one_old_name_each_and_a_copy_beside_the_old_one_runs() {
        let t = "CREATE TABLE a (x INT)";
        // the old one is still there: its copy is a new migration, and runs
        let ran = ran_as(&[("1-a.sql", t, 5)]);
        let (due, refused) = migrations_due(&files(&[("1-a.sql", t), ("2-b.sql", t)]), &ran, None);
        assert_eq!(due_names(&due), [("2-b.sql".to_string(), None)]);
        assert!(refused.is_empty());
        // the old one is gone: the first of the two (in order) is it, and the other runs
        let (due, _) = migrations_due(&files(&[("2-b.sql", t), ("3-c.sql", t)]), &ran, None);
        assert_eq!(due_names(&due), [("2-b.sql".to_string(), Some("1-a.sql".to_string())), ("3-c.sql".to_string(), None)]);
    }

    #[test]
    fn a_rename_from_a_higher_name_is_exempt_and_a_new_file_between_runs() {
        let ran = ran_as(&[("1-a.sql", "CREATE TABLE a (x INT)", 1), ("9-x.sql", "CREATE TABLE x (y INT)", 2)]);
        let (due, refused) = migrations_due(&files(&[("1-a.sql", "CREATE TABLE a (x INT)"), ("4-x.sql", "CREATE TABLE x (y INT)"), ("6-y.sql", "CREATE TABLE z (y INT)")]), &ran, None);
        assert_eq!(due_names(&due), [("4-x.sql".to_string(), Some("9-x.sql".to_string())), ("6-y.sql".to_string(), None)]);
        assert!(refused.is_empty(), "{refused:?}");
    }

    #[test]
    fn a_migration_sorting_before_one_that_ran_is_refused_unless_a_clone_never_ran_it() {
        let ran = ran_as(&[("3-c.sql", "CREATE TABLE c (x INT)", 9)]);
        let two = files(&[("2-b.sql", "CREATE TABLE b (x INT)"), ("3-c.sql", "CREATE TABLE c (x INT)")]);
        let (_, refused) = migrations_due(&two, &ran, None);
        assert_eq!(refused, ["migrations/2-b.sql sorts before migrations/3-c.sql, which ran here already: give it a later name"]);
        // on a clone made at 20: 3-c ran at 9, so the base ran it too: refused
        assert_eq!(migrations_due(&two, &ran, Some(20)).1.len(), 1);
        // a clone made at 5: 3-c ran in the branch after its base was made, so the base never ran it: allowed
        assert!(migrations_due(&two, &ran, Some(5)).1.is_empty());
        // a file `capture` recorded is numbered after the others and doesn't count
        let captured = BTreeMap::from([("3-c.sql".to_string(), Ran { captured: true, ..ran["3-c.sql"].clone() })]);
        assert!(migrations_due(&two, &captured, None).1.is_empty());
    }

    #[test]
    fn the_order_is_by_number_then_name_and_names_without_one_are_text() {
        let mut names = vec!["10-b", "9-a", "a", "_z", "-q", "9-a.sql"];
        names.sort_by_key(|n| order_key(n));
        assert_eq!(names, ["-q", "9-a", "9-a.sql", "10-b", "_z", "a"]);
        assert!(order_key("9-x") < order_key("10-x") && order_key("009-x") < order_key("010-x"));
    }

    /// Two pending migrations of a project that has been applied before: both are due, each runs and is recorded as it does
    /// (`keep`), and the plan after them has nothing due and refuses nothing (`plan_again` plans with them recorded).
    #[tokio::test]
    async fn two_pending_migrations_apply_in_one_go() {
        let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let scope = crate::rights::Scope::everything();
        let record = Record { n: 1, project: "sales".into(), status: "ok".into(), ..Default::default() };
        lake.cat.commit(vec![(record_key(1), json(&record))], &[]).await.unwrap();
        let mut f = BTreeMap::new();
        f.insert("pondra.toml".to_string(), "[project]\nname = \"sales\"\n".to_string());
        f.insert("migrations/1-first.sql".to_string(), "CREATE TABLE a (x INT)".to_string());
        f.insert("migrations/2-second.sql".to_string(), "CREATE TABLE b (x INT)".to_string());
        let p = project(&Ask { files: f, ..Default::default() }).unwrap();
        let first = plan(&lake, &p, false, false, &scope).await.unwrap();
        assert!(first.refused.is_empty());
        assert_eq!(first.steps.iter().filter(|s| s.mark == "▶" && s.change == "migrate").count(), 2);
        for (file, text) in &p.migrations {
            let entry = j!({"migration": migration_key("sales", file), "print": fingerprint(text, &HashMap::new(), &BTreeMap::new())});
            keep(&lake, false, 0, &serde_json::to_vec(&entry).unwrap(), "").await.unwrap();
        }
        let again = plan(&lake, &p, false, false, &scope).await.unwrap();
        assert!(again.refused.is_empty(), "{:?}", again.refused);
        assert!(!again.steps.iter().any(|s| s.mark == "▶"), "{:?}", again.steps);
    }

    /// A rename is kept as a run under its new name: the old name's time moves with it, the old keys go in the same commit, and
    /// `ran` reads the file with its print and whether `capture` recorded it.
    #[tokio::test]
    async fn a_rename_moves_its_run_and_keeps_its_time() {
        let lake = Lake::open(&format!("memory://apply-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        lake.cat.commit(vec![(migration_key("sales", "1-first.sql"), json(&42u64)), (migration_print_key("sales", "1-first.sql"), json(&j!({"print": "P"})))], &[]).await.unwrap();
        let entry = j!({"migration": migration_key("sales", "2-renamed.sql"), "print": "P", "was": "1-first.sql"});
        keep(&lake, false, 0, &serde_json::to_vec(&entry).unwrap(), "").await.unwrap();
        assert!(lake.cat.get_raw(&migration_key("sales", "1-first.sql")).await.unwrap().is_none());
        assert!(lake.cat.get_raw(&migration_print_key("sales", "1-first.sql")).await.unwrap().is_none());
        let ran = crate::applies::ran(&lake, "sales").await.unwrap();
        assert_eq!(ran.get("2-renamed.sql"), Some(&Ran { at_ms: 42, print: Some("P".into()), captured: false }));
        assert_eq!(ran.len(), 1);
        let captured = j!({"migration": migration_key("sales", "3-cap.sql"), "print": "Q", "captured": true});
        keep(&lake, false, 0, &serde_json::to_vec(&captured).unwrap(), "").await.unwrap();
        assert!(crate::applies::ran(&lake, "sales").await.unwrap()["3-cap.sql"].captured);
        // (renamed, a captured one stays captured)
        let moved = j!({"migration": migration_key("sales", "4-cap.sql"), "print": "Q", "was": "3-cap.sql"});
        keep(&lake, false, 0, &serde_json::to_vec(&moved).unwrap(), "").await.unwrap();
        assert!(crate::applies::ran(&lake, "sales").await.unwrap()["4-cap.sql"].captured);
        // An older leader writes the time alone: read as a run whose print isn't known, so neither edited nor renamed; a
        // rename of it that a caller names still moves its time, and there is no print to delete.
        lake.cat.commit(vec![(migration_key("sales", "5-old.sql"), json(&7u64))], &[]).await.unwrap();
        assert_eq!(crate::applies::ran(&lake, "sales").await.unwrap()["5-old.sql"], Ran { at_ms: 7, print: None, captured: false });
        let moved = j!({"migration": migration_key("sales", "6-old.sql"), "print": "R", "was": "5-old.sql"});
        keep(&lake, false, 0, &serde_json::to_vec(&moved).unwrap(), "").await.unwrap();
        let ran = crate::applies::ran(&lake, "sales").await.unwrap();
        assert!(!ran.contains_key("5-old.sql") && ran["6-old.sql"].at_ms == 7);
        // (a key outside the project's migrations is refused)
        assert!(keep(&lake, false, 0, &serde_json::to_vec(&j!({"migration": "dp/1"})).unwrap(), "").await.is_err());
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

#[cfg(test)]
mod named_tests {
    use super::*;

    fn named(sql: &str, there: &[&str]) -> Vec<String> {
        let there: Vec<String> = there.iter().map(|s| s.to_string()).collect();
        schemas_named(&[("objects/x.sql".to_string(), sql.to_string())], &there).expect("it tokenizes")
    }

    #[test]
    fn a_name_before_a_dot_is_a_schema_named() {
        assert_eq!(named("SELECT * FROM sales.orders JOIN \"core\".ids ON true", &["sales", "core", "hr"]), ["core", "sales"]);
    }

    #[test]
    fn a_schema_not_in_the_base_or_not_named_is_not_listed() {
        assert_eq!(named("SELECT * FROM sales.orders", &["sales"]), ["sales"]);
        assert!(named("SELECT 1 FROM sales.orders", &["hr"]).is_empty(), "a schema the base lacks is not in the base's list");
    }

    #[test]
    fn schema_and_use_name_one_and_a_search_path_names_each_in_its_list() {
        assert_eq!(named("CREATE SCHEMA IF NOT EXISTS raw;", &["raw", "core"]), ["raw"]);
        assert_eq!(named("USE core", &["raw", "core"]), ["core"]);
        assert_eq!(named("SET search_path = 'core, raw'", &["raw", "core"]), ["core", "raw"]);
    }

    #[test]
    fn a_dollar_quoted_body_is_read_too() {
        assert_eq!(named("CREATE FUNCTION f() RETURNS int AS $$ SELECT count(*) FROM hr.pay $$ LANGUAGE sql", &["hr"]), ["hr"]);
    }

    #[test]
    fn an_unquoted_name_is_lower_case_and_a_string_is_no_name() {
        assert_eq!(named("SELECT * FROM SALES.orders", &["sales"]), ["sales"]);
        assert!(named("SELECT 'sales.orders'", &["sales"]).is_empty());
    }

    #[test]
    fn a_file_that_doesnt_tokenize_fails_by_its_name() {
        let files = [("objects/broken.sql".to_string(), "SELECT 'unterminated".to_string())];
        match schemas_named(&files, &["sales".to_string()]) {
            Err(e) => assert!(format!("{e:#}").contains("objects/broken.sql"), "{e:#}"),
            Ok(v) => assert!(v.is_empty(), "either it fails by name or it names nothing it can't read"),
        }
    }
}
