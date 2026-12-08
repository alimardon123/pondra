//! Every kind of object a lake holds, in one registry (ADR-049), with the same verbs for each.
//! `pondra.objects` lists them all, with their comments and the statements that make them;
//! `SHOW CREATE <kind> <name>` gives those statements; `COMMENT ON <kind> <name> IS '…'` describes
//! one; `CREATE OR ALTER TABLE` makes a table, or brings the one there to its definition (what a
//! project's files run again and again). `GET /kinds` and `pondra.kinds` say what kinds there are:
//! parts (`PARTS`), patterns (`PATTERNS`) and the formats `SHOW CREATE … WITH (format = …)` writes (`Publishers`) are
//! listed beside the kinds, and `pondra.kinds` lists all four.
//!
//! A new kind is an entry in the registry's kinds section (`Kinds`: ours are `CORE_KINDS`, added by the `catalog`
//! extension), and its family's lister in `FAMILIES`: nothing else needs
//! editing for it to be listed, described and shown. Comments are kept apart (`cm/{family}/{name}`,
//! `cm/column/{table}/{stored column}`, a view's column by its name), and follow a rename or go with a drop (`follow`, from
//! `ddl::apply`).
use crate::branch::{Bases, BASES};
/// The catalog's one listing (step 13-1): every table and view of a lake and those attached to it, as a scope may see them,
/// with the lake each is in and what each holds. A door serves it from here (step 13-10's gate, `tools/layers.py`).
pub use crate::ddl::{column_sql_type, listed_for, schemas as schema_names, schemas_about};
pub use crate::naming::lake_name;
pub use crate::store::{About, TableMeta};
/// A lake's own file as a door reads it (`files::get`: HTTP's `GET /files/<path>`, its bytes and version, the versions it
/// keeps, or one of them), and what each `/files` request answers (`lake_files::Filed`). A door changes the files through
/// the writer (`writer::put_file`, `restore_file`, `remove_file`).
#[cfg(feature = "doors")]
pub use crate::{files::get as file, lake_files::Filed};
use crate::ddl::Ddl;
use crate::rights::Scope;
use crate::text::{join, split, PUBLIC};
use crate::store::{json, table_key, Lake};
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::{dialect::GenericDialect, keywords::Keyword, parser::Parser, tokenizer::Token};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock};

/// A kind of object, as SQL names it; `family` is the kinds whose names are one namespace (a table
/// and a view can't share a name), and what it is listed and described by. The rest is what code
/// used to keep in lists of its own: its catalog prefix, what GRANT gives on it, what CREATE DATABASE
/// … CLONE does with it, whether a project may declare it, and its line for the glossary.
#[derive(Debug)]
pub struct Kind {
    pub name: &'static str,
    pub family: &'static str,
    pub verbs: &'static [&'static str],
    /// Its catalog prefix, which its entries are keyed by (`t/` for a table).
    pub prefix: &'static str,
    /// What GRANT gives on it: none is an admin's alone.
    pub privileges: &'static [&'static str],
    pub on_clone: OnClone,
    /// None: a project's `objects/` may declare it. Some: refused, saying why.
    pub project: Option<&'static str>,
    /// When an apply makes it, among the kinds a project declares: what others name comes first (0: a
    /// project can't declare it).
    pub order: u8,
    /// Has parts never shown (a secret's values, a user's password).
    pub secret: bool,
    /// One line: what it is.
    pub about: &'static str,
    /// Other products' names for it.
    pub also: &'static [&'static str],
    /// How an extension's kind is shown: the statement that makes one again, from its name and the definition the
    /// catalog keeps for it as JSON under its prefix. Such a kind is listed, shown, described and granted with no edit
    /// outside its extension (redesign.md §6). None: one of the core's, listed by its family's lister in `FAMILIES`.
    pub shown: Option<fn(&str, &Value) -> String>,
}

/// What CREATE DATABASE … CLONE does with an object: its entries are copied; its files are pinned
/// where they are (the base's files are listed, not copied); or it is left out, since it is the base's
/// own and a branch never takes it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OnClone {
    Copy,
    Pin,
    Leave,
}

impl OnClone {
    pub fn word(self) -> &'static str {
        match self {
            OnClone::Copy => "copy",
            OnClone::Pin => "pin",
            OnClone::Leave => "leave",
        }
    }
}

/// Something stored inside one object, living and dying with it (AGENTS.md: every new concept is an
/// object, a part or a pattern).
pub struct Part {
    pub name: &'static str,
    pub inside: &'static [&'static str],
    pub about: &'static str,
    pub also: &'static [&'static str],
}

/// A way of using objects and parts together: nothing stored, read from what exists; `lists` names
/// what lists it.
pub struct Pattern {
    pub name: &'static str,
    pub lists: &'static str,
    pub about: &'static str,
    pub also: &'static [&'static str],
}

const RELATION: &[&str] = &["CREATE", "CREATE OR ALTER", "CREATE OR REPLACE", "ALTER", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"];
const ROUTINE: &[&str] = &["CREATE", "CREATE OR REPLACE", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"];
const READ: &[&str] = &["SELECT"];
const ROWS: &[&str] = &["SELECT", "INSERT", "UPDATE", "DELETE"];
/// A project's refusal for shares and recipients (apply.rs says it): each environment's, so a
/// partner's token never reaches dev.
const SHARES_PROJECT: &str = "shares and recipients are each environment's: prod's never reach its branches, so a partner's token never reaches dev; make and grant them in the database (CREATE SHARE …)";
/// The kinds of the core, which the `catalog` extension adds to the registry (`CATALOG`).
static CORE_KINDS: &[Kind] = &[
    Kind { name: "schema", family: "schema", verbs: &["CREATE", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "ns/", privileges: &["SELECT", "INSERT", "UPDATE", "DELETE", "CLONE"], on_clone: OnClone::Copy, project: None, order: 1, secret: false, about: "a namespace for a database's objects, named `schema.name`", also: &["namespace", "dataset"], shown: None },
    Kind { name: "table", family: "relation", verbs: &["CREATE", "CREATE OR ALTER", "CREATE OR REPLACE", "ALTER", "DROP", "UNDROP", "CLONE", "COMMENT ON", "SHOW CREATE"], prefix: "t/", privileges: ROWS, on_clone: OnClone::Pin, project: None, order: 5, secret: false, about: "rows in the lake's files and log, queried and changed with SQL", also: &["relation"], shown: None },
    Kind { name: "view", family: "relation", verbs: RELATION, prefix: "q/", privileges: READ, on_clone: OnClone::Copy, project: None, order: 7, secret: false, about: "a stored query with a name, run where it is used", also: &["virtual table"], shown: None },
    Kind { name: "materialized view", family: "relation", verbs: &["CREATE", "CREATE OR REPLACE", "ALTER", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "v/", privileges: READ, on_clone: OnClone::Copy, project: None, order: 7, secret: false, about: "a query's result kept current as its tables change, read like a table", also: &["dynamic table", "live table", "continuous query"], shown: None },
    Kind { name: "external table", family: "relation", verbs: &["CREATE", "CREATE OR REPLACE", "DROP", "UNDROP", "COMMENT ON"], prefix: "q/", privileges: READ, on_clone: OnClone::Copy, project: None, order: 7, secret: false, about: "a view of files outside the lake, read in place where they are", also: &["foreign table"], shown: None },
    Kind { name: "sequence", family: "relation", verbs: &["CREATE", "CREATE OR REPLACE", "ALTER", "DROP", "COMMENT ON", "SHOW CREATE"], prefix: "sq/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 4, secret: false, about: "numbers handed out one at a time, never twice (`nextval`)", also: &["serial", "auto increment"], shown: None },
    Kind { name: "index", family: "relation", verbs: &["CREATE", "ALTER", "DROP", "COMMENT ON", "SHOW CREATE"], prefix: "ix/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 6, secret: false, about: "a named set of a table's columns, kept as a definition: nothing is built", also: &[], shown: None },
    Kind { name: "type", family: "type", verbs: &["CREATE", "ALTER", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "ty/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 4, secret: false, about: "a named set of labels a column may hold", also: &["enum"], shown: None },
    Kind { name: "function", family: "routine", verbs: ROUTINE, prefix: "r/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 6, secret: false, about: "a named computation, in SQL or Python, run per row, per batch or in a query", also: &["UDF", "user-defined function"], shown: None },
    Kind { name: "macro", family: "routine", verbs: ROUTINE, prefix: "r/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 6, secret: false, about: "a named SQL expression or query, expanded where it is written", also: &["SQL macro"], shown: None },
    Kind { name: "table function", family: "routine", verbs: ROUTINE, prefix: "r/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 6, secret: false, about: "a function that returns the rows of a table, used where a table is named", also: &["UDTF"], shown: None },
    Kind { name: "procedure", family: "routine", verbs: &["CREATE", "CREATE OR REPLACE", "CALL", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "r/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 8, secret: false, about: "a named piece of work, run with CALL as its caller", also: &["stored procedure"], shown: None },
    Kind { name: "task", family: "task", verbs: &["CREATE", "CREATE OR REPLACE", "ALTER", "EXECUTE", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "j/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 9, secret: false, about: "a statement run on a schedule, or after other tasks (AFTER)", also: &["job", "schedule", "cron"], shown: None },
    Kind { name: "secret", family: "secret", verbs: &["CREATE", "CREATE OR REPLACE", "DROP", "UNDROP", "COMMENT ON"], prefix: "e/", privileges: &["USAGE"], on_clone: OnClone::Leave, project: None, order: 3, secret: true, about: "credentials sealed in the lake, handed to a procedure and never shown", also: &["credential"], shown: None },
    Kind { name: "user", family: "user", verbs: &["CREATE", "ALTER", "DROP", "GRANT", "REVOKE", "COMMENT ON"], prefix: "u/", privileges: &[], on_clone: OnClone::Copy, project: Some("users are each environment's: a project makes roles (CREATE ROLE analyst), and an environment's admin grants them (GRANT analyst TO ann)"), order: 0, secret: true, about: "a person who signs in, with a password or token, and grants", also: &["login"], shown: None },
    Kind { name: "role", family: "user", verbs: &["CREATE", "DROP", "GRANT", "REVOKE", "COMMENT ON", "SHOW CREATE"], prefix: "u/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 2, secret: false, about: "a group of grants, given to users", also: &["group"], shown: None },
    Kind { name: "database", family: "database", verbs: &["CREATE", "CLONE", "ATTACH", "DETACH", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "a/", privileges: &["CLONE"], on_clone: OnClone::Copy, project: Some("a database is each environment's: an attached lake or catalog goes in pondra.toml ([env.prod] attach.events = { type = \"kafka\", url = \"…\" })"), order: 0, secret: false, about: "another lake this one reads, attached by name, or a branch cloned from one", also: &["catalog", "lake", "workspace"], shown: None },
    Kind { name: "share", family: "share", verbs: &["CREATE", "ALTER", "DROP", "GRANT", "REVOKE", "COMMENT ON", "SHOW CREATE"], prefix: "sh/", privileges: READ, on_clone: OnClone::Leave, project: Some(SHARES_PROJECT), order: 0, secret: false, about: "tables handed to other companies at published versions, through links that end", also: &["Delta Share", "data share"], shown: None },
    Kind { name: "recipient", family: "recipient", verbs: &["CREATE", "ALTER", "DROP", "COMMENT ON"], prefix: "sr/", privileges: &[], on_clone: OnClone::Leave, project: Some(SHARES_PROJECT), order: 0, secret: false, about: "a company that a share is granted to, with the token it reads with", also: &["data consumer"], shown: None },
    Kind { name: "identity provider", family: "identity provider", verbs: &["CREATE", "CREATE OR REPLACE", "DROP", "COMMENT ON", "SHOW CREATE"], prefix: "ip/", privileges: &[], on_clone: OnClone::Copy, project: Some("an identity provider is each environment's, as its users are: CREATE IDENTITY PROVIDER in each database"), order: 0, secret: false, about: "the company's sign-in (Okta, Entra ID, Google, Keycloak), whose tokens sign people in at every door", also: &["single sign-on", "SSO", "OpenID Connect", "OIDC", "security integration"], shown: None },
    Kind { name: "extension", family: "extension", verbs: &["INSTALL", "UNINSTALL", "LOAD"], prefix: "xt/", privileges: &[], on_clone: OnClone::Copy, project: Some("an extension is an admin's: INSTALL name FROM 'file or URL'; a project pins them after 1.0"), order: 0, secret: false, about: "functions in a WebAssembly file, installed once and kept in the lake", also: &["plugin"], shown: None },
];

/// The parts: stored inside one object, and listed beside the kinds.
pub static PARTS: &[Part] = &[
    Part { name: "column", inside: &["table", "view", "materialized view", "external table"], about: "a named, typed field of every row", also: &["field", "attribute"] },
    Part { name: "key", inside: &["table", "view", "materialized view"], about: "PRIMARY KEY or UNIQUE: the columns that name a row", also: &["primary key", "identifier"] },
    Part { name: "link", inside: &["table", "view", "materialized view"], about: "FOREIGN KEY … NOT ENFORCED: a fact that one table's rows name another's", also: &["foreign key", "relationship", "reference"] },
    Part { name: "check", inside: &["table", "materialized view"], about: "CHECK: a condition every row must hold (its write fails, or with ON VIOLATION DROP ROW the row is left out, kept in pondra.rejects); EXPECT: one its rows should hold (kept and counted in pondra.checks)", also: &["constraint", "expectation", "data quality check", "assertion"] },
    Part { name: "parameter", inside: &["function", "macro", "table function", "procedure"], about: "an argument a routine takes, with its type and default", also: &["argument"] },
    Part { name: "label", inside: &["type"], about: "one value an enum type allows", also: &["enum value"] },
    Part { name: "measure", inside: &["view"], about: "an aggregate a view keeps, worked out at each query's own grain: MEASURE(m)", also: &["metric", "KPI", "semantic model", "calculated measure"] },
    Part { name: "question", inside: &["schema", "view"], about: "a question in words and the query that answers it, naming its numbers with MEASURE(…): what agents learn from", also: &["verified query", "sample question", "example query"] },
];

/// The patterns: ways of using objects and parts together, nothing stored, listed beside the kinds.
pub static PATTERNS: &[Pattern] = &[
    Pattern { name: "flow", lists: "pondra.flows", about: "materialized views of views, moved in one commit", also: &["DAG"] },
    Pattern { name: "branch", lists: "pondra.databases", about: "a database cloned from another with no data copied, and refreshed from it", also: &["zero-copy clone", "fork", "dev environment"] },
    Pattern { name: "task graph", lists: "pondra.tasks", about: "tasks that run after others (AFTER), once per tick of the first", also: &["pipeline", "workflow", "job"] },
    Pattern { name: "history view", lists: "pondra.tables", about: "a materialized view keeping every version of each row", also: &["SCD type 2", "slowly changing dimension"] },
];

/// The registry's section of kinds (designs/redesign/redesign.md §6): every kind of object, whichever extension adds it.
#[derive(Default)]
pub struct Kinds(pub Vec<&'static Kind>);
impl crate::registry::Section for Kinds {
    const NAME: &'static str = "kinds";
}
impl Kinds {
    /// One more kind: its name is its own, and a prefix is shared only within a family (a table and an external table
    /// are both `relation`s; a view and an external table are both `q/`).
    pub fn add(&mut self, k: &'static Kind) {
        assert!(self.0.iter().all(|o| o.name != k.name), "two kinds are named {}", k.name);
        self.0.push(k);
    }
}

/// A materialized view kept by a record other than a view's (`v/`), as a topic's is by its feed (`feeds.rs`). The
/// extension that keeps it says where those records are and how each is written, so the listings, SHOW CREATE, an apply
/// and `pondra export` show it as the materialized view it is, not as a table of its name.
pub struct KeptView {
    /// Where its records are; the view's name follows.
    pub prefix: &'static str,
    /// From its record: the statement that makes it, with `name` as given, and its query as SQL wrote it.
    pub written: fn(name: &str, record: &Value) -> Option<(String, String)>,
}

/// The registry's section of `KeptView`s.
#[derive(Default)]
pub struct KeptViews(pub Vec<&'static KeptView>);
impl crate::registry::Section for KeptViews {
    const NAME: &'static str = "kept views";
}

/// A materialized view `kept_views` found: its record, and how it is written.
pub struct Kept {
    by: &'static KeptView,
    record: Value,
}

impl Kept {
    /// The statement that makes it, with `name` as given, and its query as SQL wrote it.
    pub fn written(&self, name: &str) -> Option<(String, String)> { (self.by.written)(name, &self.record) }
}

/// The materialized views of `lake` kept by records other than a view's (`KeptViews`), by name.
pub async fn kept_views(lake: &Lake) -> Result<BTreeMap<String, Kept>> {
    let mut all = BTreeMap::new();
    let kinds: Vec<&'static KeptView> = crate::registry::get().find::<KeptViews>().map(|s| s.0.clone()).unwrap_or_default(); // (none in a build without one)
    for by in kinds {
        for (key, record) in lake.cat.scan::<Value>(by.prefix, &format!("{}0", by.prefix.trim_end_matches('/'))).await? {
            all.insert(key[by.prefix.len()..].to_string(), Kept { by, record });
        }
    }
    Ok(all)
}

/// The objects' own records beside their kinds' (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "cm/", owner: "objects", holds: "comments: on an object (cm/kind/name) or a column (cm/column/table/column)" }];

/// The kinds' prefixes whose records say who may do what: users and roles (with their grants, passwords and tokens) and
/// identity providers. A commit writing one moves the catalog's rights version (`records::Rights`).
pub const RIGHTS: &[&str] = &["u/", "ip/"];

/// The extension that adds the core's kinds.
pub static CATALOG: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "catalog",
    requires: &[],
    register: |r| {
        let kinds = r.section_mut::<Kinds>();
        for k in CORE_KINDS {
            kinds.add(k);
        }
        let prefixes = r.section_mut::<crate::records::Prefixes>(); // (the catalog floor's; each floor's extension adds its own)
        for p in [crate::records::PREFIXES, crate::store::PREFIXES, crate::log::PREFIXES, crate::format::PREFIXES, crate::replica::PREFIXES, PREFIXES] {
            prefixes.add(p);
        }
        r.section_mut::<crate::records::Rights>().add(RIGHTS);
        r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "kinds", columns: COLUMNS, rows: crate::lists::Rows::Built(rows) });
        r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "prefixes", columns: crate::records::COLUMNS, rows: crate::lists::Rows::Built(crate::records::rows) });
    },
};

/// Every kind of object this build knows, in the order they were added.
pub fn all_kinds() -> impl Iterator<Item = &'static Kind> + Clone {
    crate::registry::get().section::<Kinds>().0.iter().copied()
}

pub fn kind(name: &str) -> Option<&'static Kind> { all_kinds().find(|k| k.name == name) }

/// The catalog's own prefixes a page's reader reads, beside the kinds': the segments that name each commit's files and
/// log (`store::seg_key`), and the inline data of the small ones (`store::data_key`), which every query reads.
#[cfg(feature = "doors")]
const READER_PREFIXES: &[&str] = &["s/", "d/", "f/"]; // (`f/` is `udf::key`: a Flight function's address, which the planner registers by name)

/// The catalog's own keys a page's reader reads: the commit number (`c`, `Catalog::version`), the next segment's (`n`),
/// the block of row ids a log hands out (`b`, `log::commit`) and the lake's format stamp (`format`, `format::KEY`).
#[cfg(feature = "doors")]
const READER_KEYS: &[&str] = &["c", "n", "b", "format"];

/// The kinds' prefixes a page leaves to its node though they hold no secret: the other lakes this one attaches (`a/`). A
/// page reads the lake it joined, and opening the others from a page (`ddl::sync`, every second) would only fail.
#[cfg(feature = "doors")]
const NODE_ONLY: &[&str] = &["a/"];

/// What a page may hold, and so what `/cluster/log` and `/cluster/kv` answer to a caller that isn't an operator: the
/// prefixes of the kinds a reader's catalog reads, derived from the kinds (`all_kinds`), and the catalog's own keys above. A prefix that
/// several kinds share is readable only when none of them is secret or left behind by a clone: `u/` holds users (secret)
/// and roles (not), so it is out. Comments follow their family. Everything else is refused: the lake's keys (`z/`), the
/// secrets (`e/`), a branch's pins and bases (`pn/`, `bs`) and the rest of the catalog's own bookkeeping.
#[cfg(feature = "doors")] // (the node's `/cluster/log` and `/cluster/kv` read it)
pub fn readable(key: &str) -> bool {
    let may = |k: &Kind| all_kinds().filter(|o| o.prefix == k.prefix).all(|o| !o.secret && o.on_clone != OnClone::Leave);
    if let Some(family) = key.strip_prefix("cm/") {
        let family = family.split('/').next().unwrap_or_default();
        return all_kinds().any(|k| k.family == family) && all_kinds().filter(|k| k.family == family).all(may);
    }
    let kind = all_kinds().any(|k| key.starts_with(k.prefix) && may(k) && !NODE_ONLY.contains(&k.prefix));
    kind || READER_PREFIXES.iter().any(|p| key.starts_with(p)) || READER_KEYS.contains(&key)
}

/// One object: of a lake (this one or an attached one), in a schema if its kind has them.
pub struct Object {
    pub kind: &'static str,
    pub lake: String,
    pub schema: Option<String>,
    pub name: String,
    pub comment: Option<String>,
    pub definition: Option<String>,
    /// What it means (`about.rs`): a table's, a view's or a schema's label, synonyms, instructions and hierarchy.
    pub about: Option<About>,
}

impl Object {
    fn new(kind: &'static str, lake: &str, name: &str, definition: Option<String>) -> Object {
        let (schema, name) = match self::kind(kind).map(|k| k.family) {
            Some("relation" | "routine" | "task" | "type") => split(name),
            _ => ("", name),
        };
        Object { kind, lake: lake.into(), schema: Some(schema.to_string()).filter(|s| !s.is_empty()), name: name.into(), comment: None, definition, about: None }
    }
    /// Its name in its lake's catalog: `schema.name`, or `name` in public.
    pub(crate) fn local(&self) -> String { self.schema.as_deref().map_or_else(|| self.name.clone(), |s| join(s, &self.name)) }
    fn family(&self) -> &'static str { kind(self.kind).map_or("", |k| k.family) }
}

type Lister = for<'a> fn(&'a Lake, &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>>;

/// Each family's objects, read from the catalog alone (no query run).
static FAMILIES: &[(&str, Lister)] = &[("schema", schemas), ("relation", relations), ("relation", sequences), ("relation", indexes), ("type", types), ("routine", routines), ("task", tasks), ("secret", secrets), ("user", users), ("database", databases),
    ("share", shares), ("recipient", recipients), ("identity provider", providers), ("extension", extensions)];

/// Every object of this lake and the lakes attached to it, with its comment, as the caller may see
/// them (a user limited by grants: the tables it may read, and no secrets, users or roles).
pub async fn list(lake: &Lake, scope: &Scope) -> Result<Vec<Object>> {
    let mut all = vec![];
    for (_, lister) in FAMILIES {
        all.extend(lister(lake, scope).await?);
    }
    // (a user limited by grants sees no secret, and none of an extension's objects until step 6's `may` says which)
    if scope.whole() {
        all.extend(defined(lake, scope).await?);
    } else {
        all.retain(|o| o.kind != "secret");
    }
    // (nor what an agent's branch holds: a superuser reads it from here to review it, `users::across`, but it is the node's,
    // made again at the agent's next sign-in, as `databases` leaves the branch itself out. Its agent's own is listed to it,
    // where its sessions start and its writes land: 12-06 audit L9)
    let (attached, mut agents): (Vec<(String, Arc<Lake>)>, Vec<String>) = (lake.attached.read().unwrap().clone(), vec![]);
    for (name, _) in attached {
        if scope.branch() != Some(name.as_str()) && agent_branch(bases_of(lake, &name).await.as_ref()) {
            agents.push(name);
        }
    }
    all.retain(|o| !agents.contains(&o.lake));
    let mut notes = HashMap::new();
    for (name, l) in lakes(lake, scope).await {
        let cm: BTreeMap<String, String> = l.cat.scan::<String>("cm/", "cm0").await?.into_iter().map(|(k, v)| (k[3..].to_string(), v)).collect();
        notes.insert(name, cm);
    }
    for o in &mut all {
        o.comment = notes.get(&o.lake).and_then(|n| n.get(&format!("{}/{}", o.family(), o.local()))).cloned();
    }
    // (what an object of another kind means, on its own record: `about::of_kind`)
    let mut meant: HashMap<String, BTreeMap<String, About>> = HashMap::new();
    for (name, l) in lakes(lake, scope).await {
        meant.insert(name, l.cat.scan::<About>("ab/", "ab0").await?.into_iter().map(|(k, v)| (k[3..].to_string(), v)).collect());
    }
    for o in all.iter_mut().filter(|o| o.about.is_none()) {
        o.about = meant.get(&o.lake).and_then(|m| m.get(&format!("{}/{}", o.family(), o.local()))).cloned();
    }
    Ok(all)
}

/// This lake and the lakes attached to it that `scope` may use, by name: one that signs in on
/// its own is listed only for whoever runs the nodes (invariant 240), as its tables are read.
pub(crate) async fn lakes(lake: &Lake, scope: &Scope) -> Vec<(String, Arc<Lake>)> {
    let mut all = vec![(crate::naming::lake_name(lake), lake.arc())];
    let attached: Vec<(String, Arc<Lake>)> = lake.attached.read().unwrap().clone();
    for (name, l) in attached {
        if crate::users::across(lake, &l, &name, scope).await.is_ok() {
            all.push((name, l));
        }
    }
    all
}

/// Schemas of this lake and those attached. (An attached lake's schemas, routines and tasks are made
/// by a node of that lake: their statements are shown there.)
fn schemas<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let here = crate::naming::lake_name(lake);
        let mut all = vec![];
        let prefix = kind("schema").map_or("ns/", |k| k.prefix);
        for (name, l) in lakes(lake, scope).await {
            // (what each means, on its entry: `about.rs`)
            let mut meant: HashMap<String, About> = HashMap::new();
            for (k, e) in l.cat.scan::<Value>(prefix, &format!("{}0", prefix.trim_end_matches('/'))).await? {
                if let Some(a) = serde_json::from_value::<About>(e["about"].clone()).ok().filter(|a| !a.is_empty()) {
                    meant.insert(k[prefix.len()..].to_string(), a);
                }
            }
            for s in schema_names(&l).await? {
                let def = (s != PUBLIC && name == here).then(|| format!("CREATE SCHEMA {}", ident(&s)));
                all.push(Object { about: meant.remove(&s), ..Object::new("schema", &name, &s, def) });
            }
        }
        Ok(all)
    })
}

fn relations<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let mut views = HashMap::new();
        let mut kept = HashMap::new(); // (one kept by another record: a topic's feed)
        let mut facts = HashMap::new(); // (a stored view's key facts, shown in its definition: ADR-065 §2, and its query as written)
        for (name, l) in lakes(lake, scope).await {
            for (k, v) in l.cat.scan::<crate::views::View>("v/", "v0").await? {
                views.insert((name.clone(), k[2..].to_string()), v);
            }
            kept.extend(kept_views(&l).await?.into_iter().map(|(k, v)| ((name.clone(), k), v)));
            for (k, v) in l.cat.scan::<crate::ddl::StoredView>("q/", "q0").await? {
                facts.insert((name.clone(), k[2..].to_string()), (v.facts, v.authored));
            }
        }
        let here = crate::naming::lake_name(lake);
        let all = listed_for(lake, scope).await?;
        Ok(all.into_iter().map(|o| {
            let local = join(&o.schema, &o.name);
            let named = if o.lake == here { name_sql(&local) } else { format!("{}.{}.{}", ident(&o.lake), ident(&o.schema), ident(&o.name)) };
            // (a column a user may not read is not shown by name either: a definition names every column, so a
            // user granted only some of them gets none)
            let catalog = if o.lake == here { local.clone() } else { format!("{}.{local}", o.lake) };
            let partial = (if o.lake == here { scope.columns(&catalog) } else { scope.columns_named(&catalog) }) != Some(None); // (another lake's: the grants naming it)
            let def = match o.kind {
                "table" => o.meta.as_ref().map(|m| table_sql(&named, m)),
                "view" => o.sql.as_ref().map(|s| {
                    let (kept, authored) = facts.get(&(o.lake.clone(), local.clone())).map_or((&[][..], None), |(f, a)| (f.as_slice(), crate::authored::Authored::of(a, s)));
                    format!("CREATE VIEW {named}{} AS\n{}", crate::facts::in_list(kept), authored.unwrap_or(s))
                }),
                "materialized view" => scope.shows_code().then(|| views.get(&(o.lake.clone(), local.clone())).or_else(|| views.get(&(o.lake.clone(), crate::once::open(&local)))).map(|v| materialized_sql(&named, v, o.meta.as_ref()))
                    .or_else(|| kept.get(&(o.lake.clone(), local.clone())).and_then(|k| k.written(&named)).map(|(sql, _)| sql))).flatten(),
                _ => None, // (an external table's statement isn't kept as written; a window view's `_final` table is made with it)
            };
            let def = def.filter(|_| !partial);
            let kind = all_kinds().find(|k| k.name == o.kind).map_or("table", |k| k.name);
            Object { about: Some(o.own).filter(|a| !a.is_empty()), ..Object::new(kind, &o.lake, &local, def) }
        }).collect())
    })
}

/// Sequences of this lake and those attached; an identity column's is its table's, not listed.
fn sequences<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let here = crate::naming::lake_name(lake);
        let mut all = vec![];
        for (name, l) in lakes(lake, scope).await {
            for (k, s) in l.cat.scan::<crate::seq::Sequence>("sq/", "sq0").await?.into_iter().filter(|(_, s)| s.owned.is_none()) {
                let named = if name == here { name_sql(&k[3..]) } else { format!("{}.{}", ident(&name), name_sql(&k[3..])) };
                all.push(Object::new("sequence", &name, &k[3..], Some(crate::seq::create_sql(&named, &s))));
            }
        }
        Ok(all)
    })
}

/// Indexes of this lake and those attached, each in its table's schema.
fn indexes<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let here = crate::naming::lake_name(lake);
        let mut all = vec![];
        for (name, l) in lakes(lake, scope).await {
            for (k, i) in l.cat.scan::<crate::index::Index>("ix/", "ix0").await? {
                if !(if name == here { scope.sees(crate::rights::Object::Table(&i.table)) } else { scope.sees_named(&format!("{name}.{}", i.table)) }) {
                    continue;
                }
                let meta = l.cat.meta(&table_key(&i.table)).await?;
                let lake_part = if name == here { String::new() } else { format!("{}.", ident(&name)) };
                let def = crate::index::create_sql(&ident(crate::text::split(&k[3..]).1), &format!("{lake_part}{}", name_sql(&i.table)), &i, meta.as_deref());
                all.push(Object::new("index", &name, &k[3..], Some(def)));
            }
        }
        Ok(all)
    })
}

/// Types of this lake and those attached (`types.rs`: enums), each in its schema.
fn types<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let here = crate::naming::lake_name(lake);
        let mut all = vec![];
        for (name, l) in lakes(lake, scope).await {
            for (k, t) in l.cat.scan::<crate::types::Type>("ty/", "ty0").await? {
                let named = if name == here { name_sql(&k[3..]) } else { format!("{}.{}", ident(&name), name_sql(&k[3..])) };
                all.push(Object::new("type", &name, &k[3..], Some(crate::types::create_sql(&named, &t))));
            }
        }
        Ok(all)
    })
}

fn routines<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let here = crate::naming::lake_name(lake);
        let mut out = vec![];
        for (name, l) in lakes(lake, scope).await {
            let all = crate::routines::listed(&l).await?;
            let mut names: Vec<&String> = all.keys().collect();
            names.sort();
            out.extend(names.into_iter().map(|n| {
                let r = &all[n];
                Object::new(r.kind_name(), &name, n, (name == here && scope.shows_code()).then(|| routine_sql(&name_sql(n), r)))
            }));
        }
        Ok(out)
    })
}

fn tasks<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let here = crate::naming::lake_name(lake);
        let mut out = vec![];
        for (name, l) in lakes(lake, scope).await {
            for (k, t) in l.cat.scan::<crate::runs::Task>("j/", "j0").await? {
                out.push(Object::new("task", &name, &k[2..], (name == here && scope.shows_code()).then(|| task_sql(&name_sql(&k[2..]), &t))));
            }
        }
        Ok(out)
    })
}

fn secrets<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let mut out = vec![]; // (their names and scopes are an admin's to see: `list` keeps them from a limited user)
        for (name, l) in lakes(lake, scope).await {
            out.extend(crate::ext::list(&l).await?.into_iter().map(|(n, _)| Object::new("secret", &name, &n, None))); // (values are never shown)
        }
        Ok(out)
    })
}

/// The objects of every kind an extension adds (`Kind::shown`), from the definitions kept under its prefix: this lake's
/// with the statement that makes each again, an attached lake's by name (a node of that lake shows its statements).
async fn defined(lake: &Lake, scope: &Scope) -> Result<Vec<Object>> {
    let all = lakes(lake, scope).await; // (this lake first)
    let mut out = vec![];
    for k in all_kinds().filter(|k| k.shown.is_some()) {
        let end = format!("{}0", k.prefix.trim_end_matches('/')); // (`cn/` to `cn0`: every key under the prefix)
        for (i, (name, l)) in all.iter().enumerate() {
            let here = i == 0;
            for (key, def) in l.cat.scan::<Value>(k.prefix, &end).await? {
                let n = &key[k.prefix.len()..];
                let shown = k.shown.filter(|_| here).map(|show| show(n, &def));
                out.push(Object::new(k.name, name, n, shown));
            }
        }
    }
    Ok(out)
}

/// Installed extensions of this lake and those attached (`extension.rs`): by name, their records are read with `SHOW EXTENSIONS`.
fn extensions<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let mut out = vec![];
        for (name, l) in lakes(lake, scope).await {
            out.extend(crate::extension::listed(&l).await?.into_iter().map(|(n, _)| Object::new("extension", &name, &n, None)));
        }
        Ok(out)
    })
}

fn providers<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        if !scope.sees(crate::rights::Object::Lake) {
            return Ok(vec![]); // (an admin's to list, as users are)
        }
        let here = crate::naming::lake_name(lake);
        Ok(crate::sso::all(lake).await?.iter().map(|(n, p)| Object::new("identity provider", &here, n, Some(p.sql(n)))).collect())
    })
}

fn users<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let here = crate::naming::lake_name(lake);
        if !scope.sees(crate::rights::Object::Lake) {
            return Ok(vec![]); // (an admin's to list: a user sees itself in pondra.users)
        }
        let all = lake.cat.scan::<crate::users::User>("u/", "u0").await?;
        Ok(all.into_iter().filter(|(k, _)| &k[2..] != "public").map(|(k, u)| match u.login {
            true => Object::new("user", &here, &k[2..], None), // (a password or token can't be shown)
            false => Object::new("role", &here, &k[2..], Some(format!("CREATE ROLE {}", ident(&k[2..])))),
        }).collect())
    })
}

fn databases<'a>(lake: &'a Lake, _scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        let here = crate::naming::lake_name(lake);
        let mut all = vec![];
        for (k, a) in lake.cat.scan::<crate::ddl::Attachment>("a/", "a0").await? {
            let bases = bases_of(lake, &k[2..]).await;
            if agent_branch(bases.as_ref()) {
                continue; // (an agent's branch is the node's, made at its sign-in, `agent::ready`: replayed, its CLONE is refused, 42710)
            }
            let made = match &a.at {
                Some(m) => format!("ATTACH {} AS {} AT ({})", ident(&m.of), ident(&k[2..]), m.said()), // (`attach_at.rs`)
                None => bases.and_then(|b| branched(lake, &k[2..], &a.dir, b)).unwrap_or_else(|| format!("ATTACH {} AS {}", literal(&a.dir), ident(&k[2..]))),
            };
            let made = match attached_protected(lake, &k[2..]).await {
                true => format!("{made};\nALTER DATABASE {} SET (protected = true)", ident(&k[2..])), // (its protection is its own: `protect.rs`)
                false => made,
            };
            all.push(Object::new("database", &here, &k[2..], Some(made)));
        }
        for (n, a) in crate::ext::attached(lake).await? {
            if let Some(c) = &a.connection {
                // (over a connection: by its name, as it was attached; its url and options are the connection's)
                all.push(Object::new("database", &here, &n, Some(format!("ATTACH {} AS {}", ident(c), ident(&n)))));
                continue;
            }
            let options: String = a.options.iter().map(|(k, v)| format!(", {} {}", k.to_uppercase(), literal(v))).collect();
            all.push(Object::new("database", &here, &n, Some(format!("ATTACH {} AS {} (TYPE {}{options})", literal(&a.url), ident(&n), a.kind))));
        }
        Ok(all)
    })
}

/// Whether an attached database is protected, read from its own catalog (`protect.rs`).
async fn attached_protected(lake: &Lake, name: &str) -> bool {
    match attached_db(lake, name) {
        Some(db) => crate::protect::protected(&db).await.unwrap_or(false),
        None => false,
    }
}

/// The database attached here as `name`.
fn attached_db(lake: &Lake, name: &str) -> Option<std::sync::Arc<Lake>> { lake.attached.read().unwrap().iter().find(|(n, _)| n == name).map(|(_, l)| l.clone()) }

/// The record of the branch attached as `name` (None: not a branch, or not attached).
async fn bases_of(lake: &Lake, name: &str) -> Option<Bases> {
    attached_db(lake, name)?.cat.get::<Bases>(BASES).await.ok()?
}

/// Is the branch whose record this is an agent's (`agent::ready` made it at a sign-in, under WRITES TO BRANCH)?
fn agent_branch(bases: Option<&Bases>) -> bool { bases.is_some_and(|b| b.agent.is_some()) }

/// A branch is made by the clone that made it (ADR-047), never by its `ATTACH`: `DROP DATABASE`
/// deletes a branch, so there would be nothing left to attach.
fn branched(lake: &Lake, name: &str, dir: &str, branch: Bases) -> Option<String> {
    let lakes = lake.attached.read().unwrap().clone();
    let base = match branch.base == lake.url {
        true => crate::naming::lake_name(lake),
        false => lakes.iter().find(|(_, l)| l.url == branch.base)?.0.clone(), // (a base not attached here can't be named)
    };
    let beside = crate::ddl::full(&crate::ddl::beside(&lake.url, name)).ok();
    let location = if beside.as_deref() == Some(dir) { String::new() } else { format!(" LOCATION {}", literal(dir)) };
    let schemas = match branch.schemas.is_empty() {
        true => String::new(),
        false => format!(" WITH (schemas = ({}))", branch.schemas.iter().map(|s| ident(s)).collect::<Vec<_>>().join(", ")),
    };
    let data = if branch.data { "" } else { " WITH NO DATA" };
    Some(format!("CREATE DATABASE {}{location} CLONE {}{schemas}{data}", ident(name), ident(&base)))
}

fn shares<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        if !scope.sees(crate::rights::Object::Lake) {
            return Ok(vec![]); // (an admin's, as pondra.shares is)
        }
        let here = crate::naming::lake_name(lake);
        let mut all = vec![];
        for (n, s) in crate::shares::shares(lake).await? {
            all.push(Object::new("share", &here, &n, Some(share_sql(lake, &n, &s).await?)));
        }
        Ok(all)
    })
}

fn recipients<'a>(lake: &'a Lake, scope: &'a Scope) -> BoxFuture<'a, Result<Vec<Object>>> {
    Box::pin(async move {
        if !scope.sees(crate::rights::Object::Lake) {
            return Ok(vec![]);
        }
        let here = crate::naming::lake_name(lake);
        Ok(crate::shares::recipients(lake).await?.into_iter().map(|(n, _)| Object::new("recipient", &here, &n, None)).collect()) // (its token was shown once)
    })
}

// ---------------------------------------------------------------- definitions

/// A name in SQL: each part bare if it can be, quoted if not.
pub fn name_sql(local: &str) -> String { local.split('.').map(ident).collect::<Vec<_>>().join(".") }

/// One part of a name as SQL reads it back: bare when lower case and not a word SQL reserves.
pub fn ident(n: &str) -> String {
    // (Postgres's reserved words, and the words a table's layout clauses start with)
    const RESERVED: &[&str] = &["all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric", "both", "case", "cast", "check", "cluster", "collate", "column",
        "constraint", "create", "current_date", "current_role", "current_time", "current_timestamp", "current_user", "default", "deferrable", "desc", "distinct", "do", "else",
        "end", "except", "false", "fetch", "for", "foreign", "from", "grant", "group", "having", "in", "initially", "intersect", "interval", "into", "is", "lateral", "leading", "limit",
        "localtime", "localtimestamp", "merge", "not", "null", "offset", "on", "only", "or", "order", "partition", "partitioned", "placing", "primary", "references", "returning",
        "select", "sequence", "session_user", "some", "symmetric", "table", "then", "to", "trailing", "true", "ttl", "union", "unique", "user", "using", "variadic", "when", "where",
        "window", "with"];
    let bare = crate::text::plain(n) && !RESERVED.contains(&n);
    if bare { n.to_string() } else { format!("\"{}\"", n.replace('"', "\"\"")) }
}

pub(crate) fn list_sql(names: &[String]) -> String { names.iter().map(|n| ident(n)).collect::<Vec<_>>().join(", ") }

/// A string literal.
fn literal(s: &str) -> String { format!("'{}'", s.replace('\'', "''")) }

/// A body between dollar quotes that it doesn't hold itself.
fn dollar(body: &str) -> String {
    let tag = (0..).map(|i| if i == 0 { String::new() } else { format!("body{i}") }).find(|t| !body.contains(&format!("${t}$"))).expect("a free tag");
    format!("${tag}$\n{}\n${tag}$", body.trim_matches('\n'))
}

/// Seconds as SQL's interval text: `2 hours`, `7 days`, `90 seconds`.
pub(crate) fn span(s: u64) -> String {
    let (n, unit) = [(86400, "day"), (3600, "hour"), (60, "minute"), (1, "second")].into_iter().find(|(u, _)| s >= *u && s % u == 0).map_or((s, "second"), |(u, w)| (s / u, w));
    format!("{n} {unit}{}", if n == 1 { "" } else { "s" })
}

/// An Arrow type, as the lake records it, in SQL (`answer::sql_name`); a text that isn't one stays as it is.
pub(crate) fn sql_type(t: &str) -> String { crate::answer::sql_named(t) }


/// The NOT NULL columns, by the names the entry keeps them under, in field-id order: as a table's spec and its listing
/// write them.
pub(crate) fn not_null_columns(m: &TableMeta) -> Vec<&str> { m.list().columns.iter().filter(|c| c.not_null).map(|c| c.stored_name()).collect() }

/// Each column's DEFAULT, by the name the entry keeps it under: as a table's spec and its listing write them.
pub(crate) fn column_defaults(m: &TableMeta) -> BTreeMap<&str, &str> { m.list().columns.iter().filter_map(|c| Some((c.stored_name(), c.default.as_deref()?))).collect() }

/// `CREATE TABLE`, its layout as clauses (`layout.rs`): what makes the table again, without rows. Under SQL's names, for
/// an entry as stored too (`ddl::alike` compares two).
pub(crate) fn table_sql(name: &str, m: &TableMeta) -> String {
    let m = &*m.logical_ref();
    let mut parts: Vec<String> = m.star_cols().map(|col| { // (SQL's order; a keyed table's `_deleted` is its own)
        let c = &col.name;
        let merge = m.merge.get(c).map(|f| format!(" MERGE {f}")).unwrap_or_default();
        let null = if col.not_null && !m.key.contains(c) && col.identity.is_none() { " NOT NULL" } else { "" };
        let default = match &col.identity {
            Some(i) => format!(" {}", i.sql()), // (its sequence is the table's: made with it)
            None => col.default.as_ref().map(|d| format!(" DEFAULT {d}")).unwrap_or_default(),
        };
        let ty = crate::types::shown(col); // (an enum or a uuid column: its type, not the text it holds)
        format!("{} {ty}{merge}{null}{default}", ident(c))
    }).collect();
    if !m.key.is_empty() {
        parts.push(format!("PRIMARY KEY ({})", list_sql(&m.key)));
    }
    parts.extend(m.checks.iter().map(|(n, c)| format!("CONSTRAINT {} CHECK ({c})", ident(n))));
    parts.extend(m.expect.iter().map(|e| format!("CONSTRAINT {} {}", ident(&e.name), expect_sql(e)))); // (EXPECT (…), CHECK (…) ON VIOLATION DROP ROW)
    parts.extend(m.constraints.iter().map(|c| c.sql(&ident)));
    let mut s = format!("CREATE TABLE {name} (\n  {}\n)", parts.join(",\n  "));
    if let Some(p) = &m.partition {
        match crate::partition::Spec::parse(p).is_ok_and(|s| s.fields.len() > 1) {
            true => s += &format!("\nPARTITION BY ({p})"),
            false => s += &format!("\nPARTITION BY {p}"),
        }
    }
    if !m.cluster.is_empty() {
        s += &format!("\nCLUSTER BY ({})", list_sql(&m.cluster));
    }
    if let Some(o) = &m.order {
        s += &format!("\nSEQUENCE BY {}", ident(o));
    }
    if let Some((c, secs)) = &m.ttl {
        s += &format!("\nTTL {} + INTERVAL '{}'", ident(c), span(*secs));
    }
    let mut with = vec![];
    if !m.publish.is_empty() {
        with.push(format!("publish = ({})", m.publish.join(", ")));
    }
    if let Some(r) = m.retention_secs {
        with.push(format!("retention = '{}'", span(r)));
    }
    if !m.file_format.is_empty() {
        with.push(format!("file_format = '{}'", m.file_format));
    }
    if !with.is_empty() {
        s += &format!("\nWITH ({})", with.join(", "));
    }
    s
}

/// A check as a view's `CREATE` writes it, after its name: `CHECK` must hold (its write fails, or with `ON VIOLATION DROP
/// ROW` its row is left out), `EXPECT` should hold (its row is kept and counted). A view stored with `EXPECT … ON
/// VIOLATION DROP ROW` is written in the CHECK form, which means the same (M19).
pub(crate) fn expect_sql(e: &crate::views::Expect) -> String {
    use crate::views::OnViolation;
    match e.on {
        OnViolation::Fail => format!("CHECK ({})", e.check),
        OnViolation::Keep => format!("EXPECT ({})", e.check),
        OnViolation::Drop => format!("CHECK ({}) ON VIOLATION DROP ROW", e.check),
    }
}

// A history view's deletes (M10): a column of its rows saying which versions end their key, around its query as written.
// Here, beside SHOW CREATE, which takes it apart again; `views.rs` puts it around the query.
const HISTORY_HEAD: &str = "SELECT *, coalesce((";
const HISTORY_MID: &str = "), false) AS \"__delete\" FROM (";
const HISTORY_TAIL: &str = ") AS __history";

/// A history view's query with its deletes' condition `gone` around it, as it is stored.
pub(crate) fn history_wrapped(gone: &str, sql: &str) -> String { format!("{HISTORY_HEAD}{gone}{HISTORY_MID}{sql}{HISTORY_TAIL}") }

/// A history view's stored query, apart: its `delete_when` condition and its query as written (`SHOW CREATE`). None: no
/// deletes column around it.
pub(crate) fn history_written(sql: &str) -> Option<(&str, &str)> {
    let rest = sql.strip_prefix(HISTORY_HEAD)?.strip_suffix(HISTORY_TAIL)?;
    let at = rest.find(HISTORY_MID)?;
    Some((&rest[..at], &rest[at + HISTORY_MID.len()..]))
}

/// `CREATE MATERIALIZED VIEW`: its expectations, its options and its query.
pub(crate) fn materialized_sql(name: &str, v: &crate::views::View, meta: Option<&TableMeta>) -> String {
    // (its expectations, then its key facts (ADR-065 §2): one list, which `facts::parse` reads back)
    let newest = v.rerun.as_ref().and_then(|r| r.newest.as_ref()); // (each key's newest row, M10a)
    let key = meta.and_then(|m| m.history.as_ref()).map(|h| &h.key).or(newest.map(|n| &n.key));
    let mut expect: Vec<String> = key.map(|k| format!("PRIMARY KEY ({})", k.iter().map(|k| ident(k)).collect::<Vec<_>>().join(", "))).into_iter().collect();
    expect.extend(v.expect.iter().map(|e| format!("CONSTRAINT {} {}", ident(&e.name), expect_sql(e))));
    expect.extend(meta.map(|m| m.described().constraints).unwrap_or_default().iter().filter(|c| !c.enforced).map(|c| c.sql(&ident)));
    let list = if expect.is_empty() { String::new() } else { format!(" (\n  {}\n)", expect.join(",\n  ")) };
    if let Some((sql, with)) = crate::once::written(v) {
        // (EMIT FINAL's, a session view's too: the window in the GROUP BY)
        let with = if with.is_empty() { String::new() } else { format!(" WITH ({})", with.join(", ")) };
        return format!("CREATE MATERIALIZED VIEW {name}{list}{with} AS\n{sql}");
    }
    let mut with: Vec<String> = vec![];
    let mut after = String::new();
    if let Some(e) = &v.emit {
        // (a window's options are retired, M16: the view is its query's rows, kept as they come, and its `_final` table, each
        // window once, is now a view of its own, the query ending EMIT FINAL; a sliding window's with its HOP in the GROUP BY)
        let hop = e.slide_secs.map_or_else(String::new, |slide| format!(", its window HOP({}, INTERVAL '{}', INTERVAL '{}') in the GROUP BY", ident(e.time.as_deref().unwrap_or("ts")), span(slide), span(e.size_secs)));
        after = format!("\n-- each window once, when it's over (as {name}_final has it): a view of its own, this query ending EMIT FINAL{hop}");
    }
    if let Some(jn) = &v.join {
        with.push("join = 'streams'".into());
        with.extend((!jn.time.is_empty()).then(|| format!("time = {}", literal(&jn.time.join(", ")))));
        with.extend(jn.within_secs.map(|w| format!("within_secs = {w}")));
    }
    // (a history view: its key in its list and SCD type 2 (M10), its deletes' condition taken back out of its query)
    let mut query = v.definition();
    if let Some(h) = meta.and_then(|m| m.history.as_ref()) {
        with.push(format!("scd = 2, sequence_by = {}", ident(&h.sequence_by)));
        if let Some((gone, inner)) = history_written(query).filter(|_| h.deletes) {
            with.push(format!("delete_when = {}", literal(gone)));
            query = inner;
        }
    }
    with.extend(v.rerun.as_ref().and_then(|r| r.versions.as_ref()).map(|vs| vs.with()).unwrap_or_default()); // (scd = 2 or 0 from commits, M10b)
    with.extend(newest.map(|n| n.with()).unwrap_or_default());
    if let Some(b) = v.rerun.as_ref().filter(|b| b.asked) {
        // (chosen, it is chosen again from the query; asked for, it is asked for again)
        with.push(format!("refresh = '{}'", if b.full.is_some() { "full" } else { "by key" }));
    }
    let with = if with.is_empty() { String::new() } else { format!(" WITH ({})", with.join(", ")) };
    let moves = v.rerun.as_ref().and_then(|b| b.moves.words(b.lag_secs)).map(|w| format!(" {w}")).unwrap_or_default(); // (SCHEDULE or AFTER: M17; an older lag as its schedule)
    let query = crate::authored::Authored::of(&v.authored, query).map_or_else(|| crate::views::shown(query), str::to_string); // (as written: `authored.rs`)
    format!("CREATE MATERIALIZED VIEW {name}{list}{with}{moves} AS\n{query}{after}")
}

/// `CREATE FUNCTION`, `CREATE MACRO` or `CREATE PROCEDURE`, in the form it was made in.
pub(crate) fn routine_sql(name: &str, r: &crate::expander::Routine) -> String {
    use crate::expander::Kind as R;
    let macro_ = r.what() == "macro";
    let params = r.params.iter().map(|p| {
        let named = Some(p.name.as_str()).filter(|n| !n.chars().all(|c| c.is_ascii_digit())).map(ident);
        let default = p.default.as_ref().map(|d| if macro_ { format!(":= {d}") } else { format!("DEFAULT {d}") });
        [named, p.ty.clone(), default].into_iter().flatten().collect::<Vec<_>>().join(" ")
    }).collect::<Vec<_>>().join(", ");
    if macro_ {
        return format!("CREATE MACRO {name}({params}) AS {}{}", if r.kind == R::Table { "TABLE " } else { "" }, r.body);
    }
    let what = if r.kind == R::Procedure { "PROCEDURE" } else { "FUNCTION" };
    let mut s = format!("CREATE {what} {name}({params})");
    if let Some(t) = &r.returns {
        s += &format!(" RETURNS {t}");
    }
    let o = &r.with;
    if let Some(v) = &o.volatility {
        s += &format!(" {}", v.to_uppercase());
    }
    if o.strict {
        s += " STRICT";
    }
    let mut with = vec![];
    if o.vectorized {
        with.push("vectorized = true".to_string());
    }
    if !o.packages.is_empty() {
        with.push(format!("packages = {}", literal(&o.packages)));
    }
    if !o.entry.is_empty() {
        with.push(format!("entry = {}", literal(&o.entry)));
    }
    with.extend(o.timeout.map(|t| format!("timeout = {t}")));
    with.extend(o.cache.map(|c| format!("cache = '{}'", span(c))));
    if !with.is_empty() {
        s += &format!(" WITH ({})", with.join(", "));
    }
    // (a SQL function of an expression: RETURN it; anything else is a body in dollar quotes)
    let expression = r.language == "sql" && r.kind == R::Macro && Parser::new(&GenericDialect {}).try_with_sql(&r.body).and_then(|mut p| p.parse_expr().map(|_| p.peek_token().token == Token::EOF)).unwrap_or(false);
    match expression {
        true => format!("{s} RETURN {}", r.body),
        false => format!("{s} LANGUAGE {} AS {}", r.language, dollar(&r.body)),
    }
}

/// `CREATE SHARE`, the tables it hands out (their partitions, the names they are shared as, their
/// history) and the recipients it is granted to.
async fn share_sql(lake: &Lake, name: &str, s: &crate::shares::Share) -> Result<String> {
    let mut script = vec![format!("CREATE SHARE {}", ident(name))];
    for t in &s.tables {
        let mut add = format!("ALTER SHARE {} ADD TABLE {}", ident(name), name_sql(&t.table));
        if !t.partitions.is_empty() {
            let column = lake.cat.meta(&table_key(&t.table)).await?.and_then(|m| m.sql_partition()).unwrap_or_default();
            add += &format!(" PARTITION {}", t.partitions.iter().map(|v| format!("({} = {})", ident(&column), literal(v))).collect::<Vec<_>>().join(", "));
        }
        if (t.schema.as_str(), t.name.as_str()) != split(&t.table) {
            add += &format!(" AS {}.{}", ident(&t.schema), ident(&t.name));
        }
        if t.history {
            add += " WITH HISTORY";
        }
        script.push(add);
    }
    if !s.recipients.is_empty() {
        script.push(format!("GRANT SELECT ON SHARE {} TO RECIPIENT {}", ident(name), list_sql(&s.recipients)));
    }
    Ok(script.join(";\n"))
}

/// `CREATE TASK`: when, after what, on what condition and with what options it runs.
pub(crate) fn task_sql(name: &str, t: &crate::runs::Task) -> String {
    let mut s = format!("CREATE TASK {name}");
    if t.after.is_empty() {
        s += &format!(" SCHEDULE {}", literal(&t.schedule));
    } else {
        s += &format!(" AFTER {}", t.after.iter().map(|a| name_sql(a)).collect::<Vec<_>>().join(", "));
    }
    if let Some(w) = &t.when {
        s += &format!(" WHEN {w}");
    }
    let o = &t.with;
    let mut with = vec![];
    if o.retries > 0 {
        with.push(format!("retries = {}", o.retries));
    }
    with.extend(o.retry_delay.map(|d| format!("retry_delay = '{}'", span(d))));
    with.extend(o.timeout.map(|d| format!("timeout = '{}'", span(d))));
    with.extend(o.on_failure.as_ref().map(|p| format!("on_failure = {}", name_sql(p))));
    if !with.is_empty() {
        s += &format!(" WITH ({})", with.join(", "));
    }
    format!("{s} AS\n{}", t.sql)
}

// ---------------------------------------------------------------- statements

/// What the registry's statements ask the leader to do (`Ddl::Object`).
#[derive(Serialize, Deserialize, Clone)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Op {
    /// `COMMENT ON <kind> name IS '…' | NULL` (`kind` as written: `table`, `column`, …).
    Comment { kind: String, name: String, text: Option<String>, if_exists: bool },
    /// `CREATE OR ALTER TABLE`: `sql` is the statement as `CREATE TABLE`.
    OrAlterTable { name: String, sql: String },
}

/// The kind words a statement names (`materialized view`, `column`, …), longest first.
static KIND_WORDS: LazyLock<String> = LazyLock::new(|| {
    let mut words: Vec<&str> = all_kinds().map(|k| k.name).chain(["column"]).collect();
    words.sort_by_key(|w| std::cmp::Reverse(w.len()));
    words.iter().map(|w| w.replace(' ', r"\s+")).collect::<Vec<_>>().join("|")
});

/// `name IS 'text' | NULL`: the name as SQL resolves it, and the text (None: no comment).
pub(crate) fn comment_of(rest: &str) -> Result<(String, Option<String>)> {
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(rest)?;
    let name = crate::text::object(&p.parse_object_name(false)?);
    Ok((name, said(p)?))
}

/// `IS 'text' | NULL` alone, where the name was read before (a database's, written with `-` as a lake's folder names it).
pub(crate) fn comment_text(rest: &str) -> Result<Option<String>> { said(Parser::new(&GenericDialect {}).try_with_sql(rest)?) }

fn said(mut p: Parser<'_>) -> Result<Option<String>> {
    p.expect_keyword_is(Keyword::IS)?;
    let text = match p.next_token().token {
        Token::Word(w) if w.keyword == Keyword::NULL => None,
        Token::SingleQuotedString(s) => Some(s),
        Token::DollarQuotedString(s) => Some(s.value),
        t => bail!("a string or NULL, not {t}"),
    };
    let _ = p.consume_token(&Token::SemiColon);
    ensure!(p.peek_token().token == Token::EOF, "one name, then IS 'text' or IS NULL");
    Ok(text.filter(|t| !t.is_empty()))
}

/// How `or_alter` changes a column's type: `ddl::apply`, as the statement's asker (`ddl::carry_out` hands it in).
pub type Alter<'a> = dyn Fn(Ddl) -> futures::future::BoxFuture<'a, Result<Value>> + Sync + 'a;

/// Leader: carry one out (under the lake's lock). `scope`: its asker's.
pub async fn apply(lake: &Lake, op: Op, scope: &Scope, alter: &Alter<'_>) -> Result<Value> {
    match op {
        Op::Comment { kind, name, text, if_exists } => comment(lake, &kind, &name, text, if_exists, scope).await,
        Op::OrAlterTable { name, sql } => or_alter(lake, &name, &sql, scope, alter).await,
    }
}

/// A name of this lake, as the catalog keys it; another lake's objects are described from there.
async fn local(lake: &Lake, name: &str, family: &str) -> Result<String> {
    if !matches!(family, "relation" | "routine" | "task") {
        return Ok(name.to_string());
    }
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    ensure!(other.is_none(), "{name} is an attached lake's: describe it from a node of that lake");
    Ok(local)
}

/// The kinds whose meaning is kept on their own entries, `about.rs` reading their statements by entries of their own:
/// every other kind's is kept apart, `ab/{family}/{name}`, by one rule over the kinds (`about::of_kind`).
pub(crate) const MEANT_ON_ENTRY: &[&str] = &["table", "view", "materialized view", "schema"];

/// The key a `kind`'s object `name` is noted by (`family/name`, as its comment is), if it is there: what `ALTER <kind> name
/// SET (…)` of a kind with no entry of its own for it keeps what it means by (`about::of_kind`).
pub(crate) async fn noted_as(lake: &Lake, kind: &str, name: &str) -> Result<Option<String>> {
    let family = self::kind(kind).with_context(|| format!("{kind}: a kind of object"))?.family;
    let key = format!("{family}/{}", local(lake, name, family).await?);
    Ok(there(lake, &key).await?.then_some(key))
}

/// Is the object a comment key names (`family/name`, `column/table/stored`) there?
async fn there(lake: &Lake, key: &str) -> Result<bool> {
    let (family, name) = key.split_once('/').unwrap_or((key, ""));
    let has = |k: String| async move { lake.cat.get::<Value>(&k).await.map(|v| v.is_some()) };
    Ok(match family {
        "relation" => !crate::sys::hidden(name) && (has(table_key(name)).await? || has(crate::ddl::query_key(name)).await? || has(crate::seq::key(name)).await? || has(crate::index::key(name)).await?),
        "column" => match name.rsplit_once('/') {
            Some((t, c)) => match lake.cat.get::<TableMeta>(&table_key(t)).await? {
                Some(m) => m.live().any(|(s, _, _)| s == c),
                None => has(crate::ddl::query_key(t)).await?, // (a view's: SHOW CREATE shows those of the columns it has)
            },
            None => false,
        },
        "routine" => has(crate::routines::key(name)).await?,
        "type" => has(crate::types::key(name)).await?,
        "task" => has(crate::runs::task_key(name)).await?,
        "schema" => name == PUBLIC || has(crate::ddl::schema_key(name)).await?,
        "secret" => has(format!("e/{name}")).await?,
        "user" => has(format!("u/{name}")).await?,
        // (this lake's own too: its COMMENT is what MCP's opening words end with, `own_comment`, A2)
        "database" => name == crate::naming::lake_name(lake) || has(crate::ddl::attachment_key(name)).await? || has(format!("o/{name}")).await?,
        "share" => has(crate::shares::share_key(name)).await?,
        "recipient" => has(crate::shares::recipient_key(name)).await?,
        "identity provider" => has(crate::sso::key(name)).await?,
        family => match all_kinds().find(|k| k.family == family && k.shown.is_some()) {
            Some(k) => has(format!("{}{name}", k.prefix)).await?, // (an extension's kind: its definitions under its prefix)
            None => false,
        },
    })
}

/// Where a comment is kept: `cm/{family}/{name}`, a column's `cm/column/{table}/{column}` (a table's column by its stored
/// name). `COMMENT ON` writes it, and `SET (comment = …)` (`about.rs`).
pub(crate) fn comment_key(family: &str, name: &str) -> String { format!("cm/{family}/{name}") }

async fn comment(lake: &Lake, word: &str, name: &str, text: Option<String>, if_exists: bool, scope: &Scope) -> Result<Value> {
    let key = match word {
        "column" => {
            let (table, column) = name.rsplit_once('.').context("COMMENT ON COLUMN table.column")?;
            let table = local(lake, table, "relation").await?;
            let meta = lake.cat.get::<TableMeta>(&table_key(&table)).await?.filter(|_| !crate::sys::hidden(&table));
            let stored = match &meta {
                Some(m) => m.stored(column).map(str::to_string),
                None => view_columns(lake, &table, scope).await?.and_then(|c| c.into_iter().find(|c| c == column)),
            };
            match stored {
                Some(s) => format!("column/{table}/{s}"),
                None if if_exists => return Ok(j!({"column": name, "exists": false})),
                None => bail!("no column {column} in {table}"),
            }
        }
        w => {
            let family = kind(w).context("a kind of object")?.family;
            let key = format!("{family}/{}", local(lake, name, family).await?);
            if !there(lake, &key).await? {
                ensure!(if_exists, "no {w} {name}");
                return Ok(j!({word: name, "exists": false}));
            }
            key
        }
    };
    let (family, rest) = key.split_once('/').context("a comment's key")?;
    match &text {
        Some(t) => lake.cat.commit(vec![(comment_key(family, rest), json(t))], &[]).await?,
        None => lake.cat.commit(vec![], &[comment_key(family, rest)]).await?,
    };
    Ok(j!({word: name, "comment": text}))
}

/// What this lake's owners wrote of it (`COMMENT ON DATABASE name IS '…'`, its own name): a domain's words for whoever
/// reads it, which MCP's `initialize` gives an agent after its fixed text (A2). None where none was written.
pub async fn own_comment(lake: &Lake) -> Result<Option<String>> {
    lake.cat.get::<String>(&format!("cm/database/{}", crate::naming::lake_name(lake))).await
}

/// What COMMENT ON says of each object of `family` in `lake` (`comment_key`'s `cm/{family}/{name}`), by the object's name:
/// MCP's procedure tools describe their procedures with theirs (`routine`).
#[cfg(feature = "doors")]
pub async fn comments(lake: &Lake, family: &str) -> Result<HashMap<String, String>> {
    let (from, to) = (format!("cm/{family}/"), format!("cm/{family}0"));
    Ok(lake.cat.scan::<String>(&from, &to).await?.into_iter().map(|(k, v)| (k[from.len()..].to_string(), v)).collect())
}

/// Table `name`'s entry as the catalog holds it now, parsed (`Catalog::meta`), or None: read at once, as a request reads
/// one (`Lake::table_meta_if` waits for a follower to catch up first). The Delta Sharing door reads a shared table's, and
/// Flight a table's it streams, describes or ingests into.
#[cfg(feature = "doors")]
pub async fn table_entry(lake: &Lake, name: &str) -> Result<Option<Arc<TableMeta>>> { lake.cat.meta(&table_key(name)).await }

/// A shared table's version as Delta, as the sharing door hands it out (`shared_version`): what the extension that
/// reads Delta read it as (its `read_delta::Log`, as it keeps it: a request copies none of it). The door is another
/// extension's, which names none of that one's code (`tools/layers.py`), so it reads the version through this.
#[cfg(feature = "doors")]
pub trait SharedVersion: Send + Sync {
    /// Its number, as Delta's readers know it.
    fn version(&self) -> i64;
    /// Its `protocol` and `metaData` actions.
    fn protocol(&self) -> &Value;
    fn metadata(&self) -> &Value;
    /// Its files, as their add actions, in no order.
    fn live(&self) -> Vec<&Value>;
    /// A file's key in the lake's store: its add action's `path`, unescaped, in the table's folder.
    fn key(&self, add: &Value) -> String;
}

/// Why a shared table's version isn't handed out (`shared_version`): the door says each in its protocol's words.
#[cfg(feature = "doors")]
pub enum Unshared {
    /// Its entry couldn't be read.
    Failed(anyhow::Error),
    /// No table of its name now.
    Gone,
    /// No version `v` of it to read, and why.
    NoVersion(i64, anyhow::Error),
    /// Its newest version can't be read now, and why: made from its record (true), or from the Delta log it publishes,
    /// which may not have its newest rows yet (false).
    Unavailable(bool, anyhow::Error),
    /// Version `v` is of the table this one was made in place of (CREATE OR REPLACE), another table, which a share of
    /// the one there now doesn't serve.
    Replaced(i64),
}

/// The registry's section that says how a shared table's version is read (`shared_version`): the extension that reads
/// Delta fills it (`read_delta::DELTA`), as an extension fills `Publishers`.
#[cfg(feature = "doors")]
#[derive(Default)]
pub struct SharedReader(Option<for<'a> fn(&'a Lake, &'a str, Option<i64>) -> BoxFuture<'a, Result<Arc<dyn SharedVersion>, Unshared>>>);

#[cfg(feature = "doors")]
impl crate::registry::Section for SharedReader {
    const NAME: &'static str = "shared versions";
}

#[cfg(feature = "doors")]
impl SharedReader {
    pub fn set(&mut self, read: for<'a> fn(&'a Lake, &'a str, Option<i64>) -> BoxFuture<'a, Result<Arc<dyn SharedVersion>, Unshared>>) { self.0 = Some(read) }
}

/// Shared `table` at `version` (its newest if none), as the sharing door hands it out: read by the extension that reads
/// Delta (`read_delta::shared_version`), from the Delta log the table publishes, or made from its record.
#[cfg(feature = "doors")]
pub async fn shared_version(lake: &Lake, table: &str, version: Option<i64>) -> Result<Arc<dyn SharedVersion>, Unshared> {
    match crate::registry::get().find::<SharedReader>().and_then(|r| r.0) {
        Some(read) => read(lake, table, version).await,
        None => Err(Unshared::Failed(anyhow::anyhow!("this build reads no Delta tables"))),
    }
}

/// A (stored) view's columns as its query names them now, or None for no such view, planned for `scope` (the statement's
/// asker). (Boxed: planning
/// it expands SQL, which may show a SHOW CREATE, which comes back here.)
fn view_columns<'a>(lake: &'a Lake, view: &'a str, scope: &'a Scope) -> BoxFuture<'a, Result<Option<Vec<String>>>> {
    Box::pin(async move {
        if lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(view)).await?.is_none() {
            return Ok(None);
        }
        let sql = format!("SELECT * FROM {} LIMIT 0", name_sql(view));
        let df = crate::engine::sql(&crate::query::session_for(lake, &sql, "", None, scope).await?, &sql).await?;
        Ok(Some(df.schema().fields().iter().map(|f| f.name().clone()).collect()))
    })
}

/// Does carrying out `d` drop or rename something a comment may be on?
pub fn moves(d: &Ddl) -> bool {
    matches!(d, Ddl::Sequence(_) | Ddl::Index(_) | Ddl::Type(_) | Ddl::DropTable { .. } | Ddl::ReplaceTable { .. } | Ddl::DropView { .. } | Ddl::Replacing { .. } | Ddl::CreateView { replace: true, .. } | Ddl::DropSchema { .. } | Ddl::DropRoutine { .. } | Ddl::DropTask { .. } | Ddl::DropSecret { .. }
        | Ddl::Detach { .. } | Ddl::DropDatabase { .. } | Ddl::RenameTable { .. } | Ddl::AlterColumn { .. } | Ddl::Users(_)
        | Ddl::Shares(crate::shares::Change::DropShare { .. } | crate::shares::Change::DropRecipient { .. }) | Ddl::Entry { .. })
}

/// The key a comment at `{prefix}{rest}` moves to when `family`'s `from` is renamed `to`: `{family}/{from}` as it is, and for a
/// relation its columns (`column/{from}/{c}`). None where the comment is not about `from`.
fn moved_key(prefix: &str, rest: &str, family: &str, from: &str, to: &str) -> Option<String> {
    if rest == format!("{family}/{from}") {
        Some(format!("{prefix}{family}/{to}"))
    } else {
        rest.strip_prefix(&format!("column/{from}/")).filter(|_| family == "relation").map(|c| format!("{prefix}column/{to}/{c}"))
    }
}

/// After a drop or a rename (`out`: what it answered): comments follow a renamed table or view, and
/// go with what is gone. (One commit after the statement's own; until then a comment on what
/// went is only left over, never shown: `list` reads comments by what is there.)
pub async fn follow(lake: &Lake, out: &Value) -> Result<()> {
    let relation = out["table"].as_str().or(out["view"].as_str()).or(out["sequence"].as_str()).or(out["index"].as_str()).map(|n| ("relation", n));
    let added = all_kinds().filter(|k| k.shown.is_some()).find_map(|k| out[k.name].as_str().map(|n| (k.family, n))); // (an extension's kind answers by its name)
    let renamed = match (relation.or(out["type"].as_str().map(|n| ("type", n))).or(added), out["renamed"].as_str()) {
        (Some((family, from)), Some(to)) => Some((family, from.to_string(), to.to_string())),
        _ => None,
    };
    let (mut put, mut gone) = (vec![], vec![]);
    // (comments, and what an object of another kind means: `about::of_kind`)
    for prefix in ["cm/", "ab/"] {
        let end = format!("{}0", prefix.trim_end_matches('/'));
        for (k, v) in lake.cat.scan::<Value>(prefix, &end).await? {
            let moved = renamed.as_ref().and_then(|(family, from, to)| moved_key(prefix, k.strip_prefix(prefix)?, family, from, to));
            match moved {
                Some(to) => {
                    put.push((to, json(&v)));
                    gone.push(k);
                }
                None if !there(lake, &k[prefix.len()..]).await? => gone.push(k),
                None => {}
            }
        }
    }
    if !put.is_empty() || !gone.is_empty() {
        lake.cat.commit(put, &gone).await?;
    }
    Ok(())
}

/// Does `table`'s new entry in `entries` (a transaction's COMMIT's, `followers`) lack the stored column `column`? What names a
/// column it dropped goes with it: an index on it (`index::followed`), a comment or meaning of it (`followed`).
pub(crate) fn lacks(entries: &[(String, Arc<TableMeta>)], table: &str, column: &str) -> bool {
    entries.iter().find(|(n, _)| n == table).is_some_and(|(_, m)| !m.live().any(|(s, _, _)| s == column))
}

/// Comments (and `ab/`'s meanings) as a commit that drops and renames relations, and writes tables' new entries, leaves them
/// (a transaction's COMMIT, from `ddl::followers`): on a relation `moves` renames, under its new name, its columns' too; on
/// one it drops (`None`), gone, its columns' too; on a column the table's new entry in `entries` doesn't have (by stored
/// name, as `there` reads it), gone. Read before the commit, whose puts and deletes these are.
pub(crate) async fn followed(lake: &Lake, moves: &[(&str, Option<&str>)], entries: &[(String, Arc<TableMeta>)]) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let (mut put, mut gone) = (vec![], vec![]);
    for prefix in ["cm/", "ab/"] {
        let end = format!("{}0", prefix.trim_end_matches('/'));
        for (k, v) in lake.cat.scan::<Value>(prefix, &end).await? {
            let rest = &k[prefix.len()..];
            let moved = moves.iter().find_map(|&(from, to)| moved_key(prefix, rest, "relation", from, to.unwrap_or(from)).map(|new| (new, to)));
            match moved {
                Some((_, None)) => gone.push(k),
                Some((new, Some(_))) => {
                    put.push((new, json(&v)));
                    gone.push(k);
                }
                None => {
                    let dropped = rest.strip_prefix("column/").and_then(|tc| tc.rsplit_once('/')).is_some_and(|(t, c)| lacks(entries, t, c));
                    if dropped {
                        gone.push(k);
                    }
                }
            }
        }
    }
    Ok((put, gone))
}

/// `CREATE OR ALTER TABLE`: the table made, or the one there brought to this definition — columns
/// added at the end, types widened, its layout and options as written (one left out is taken
/// away). What would lose rows or change what they mean is refused, with the statement that does
/// it on purpose.
async fn or_alter(lake: &Lake, name: &str, sql: &str, scope: &Scope, alter: &Alter<'_>) -> Result<Value> {
    use crate::write::{parse, Stmt};
    let Some(Stmt::Create(create)) = parse(sql) else { bail!("CREATE OR ALTER TABLE: a table's columns") };
    let table = local(lake, name, "relation").await?;
    let spec = crate::write::create_spec(&create, lake, false, scope).await?;
    let Some(old) = lake.cat.get::<TableMeta>(&table_key(&table)).await? else {
        let out = crate::write::create_table(lake, &table, &spec).await?;
        return Ok(j!({"table": out["table"], "created": true}));
    };
    let old = old.logical();
    let mut s: Value = serde_json::from_str(&spec)?;
    let pairs = |v: &Value| -> Vec<(String, String)> { serde_json::from_value(v.clone()).unwrap_or_default() };
    let strings = |v: &Value| -> Vec<String> { serde_json::from_value(v.clone()).unwrap_or_default() };
    // (a keyed table's `_deleted` is its own, wherever it is: never in a definition)
    let columns: Vec<(String, String)> = pairs(&s["columns"]).into_iter().filter(|(c, _)| !old.marker(c)).collect();
    let was = old.star(); // (SQL's order, as SHOW CREATE gives it)
    // What can't be brought along: a column taken away, moved or renamed; another key or merge.
    for (i, (c, _)) in was.iter().enumerate() {
        match columns.iter().position(|(n, _)| n == c) {
            None => bail!("{table}.{c} isn't in the definition: CREATE OR ALTER adds columns, it doesn't take them away (ALTER TABLE {table} DROP COLUMN {c}, or RENAME COLUMN {c} TO …)"),
            Some(j) => ensure!(i == j, "{table}.{c} moved: CREATE OR ALTER adds columns at the end, after {}; ALTER TABLE {table} ALTER COLUMN {c} AFTER … | FIRST moves one", was.last().map_or("", |l| l.0.as_str())),
        }
    }
    let key = strings(&s["key"]);
    ensure!(key == old.key, "{table}'s PRIMARY KEY can't change ({} now): CREATE OR REPLACE TABLE makes it anew", if old.key.is_empty() { "none".to_string() } else { old.key.join(", ") });
    let merge: BTreeMap<String, String> = serde_json::from_value(s["merge"].clone()).unwrap_or_default();
    ensure!(was.iter().all(|(c, _)| merge.get(c) == old.merge.get(c)), "{table}'s MERGE functions can't change: CREATE OR REPLACE TABLE makes it anew");
    // (another PARTITION BY, or none, splits the files written from now on: the ones before keep their spec, `create_table`)
    if s["partition_by"].is_null() && old.partition.is_some() {
        s["partition_by"] = j!("");
    }
    if s["file_format"].is_null() && !old.file_format.is_empty() {
        s["file_format"] = j!("parquet"); // (and the files written from now on are Parquet: the ones before keep theirs)
    }
    ensure!(old.order.is_none() || s["order_by"].as_str().is_some(), "{table}'s SEQUENCE BY can't be taken away: CREATE OR REPLACE TABLE makes it anew");
    let not_null: Vec<String> = strings(&s["not_null"]).into_iter().chain(key.iter().cloned()).collect();
    let defaults: BTreeMap<String, String> = serde_json::from_value(s["defaults"].clone()).unwrap_or_default();
    for (c, _) in &was {
        let had = old.col(c);
        ensure!(not_null.contains(c) == had.is_some_and(|h| h.not_null) && defaults.get(c) == had.and_then(|h| h.default.as_ref()), "{table}.{c}: NOT NULL and DEFAULT of a column there can't change yet");
    }
    ensure!(old.same_checks(&s), "{table}'s CHECK and EXPECT constraints change with ALTER TABLE {table} ADD | DROP CONSTRAINT");
    use crate::constraints::{link_to, Constraint, OnViolation};
    let mut constraints: Vec<Constraint> = serde_json::from_value(s["constraints"].clone()).unwrap_or_default();
    for c in constraints.iter_mut() {
        // (an FK made before links, said again, stays the fact it was: Q1, drop and add it again to check it; said with
        // ON VIOLATION it is refused, as it would change what the table does)
        if old.constraints.iter().any(|o| o.name == c.name && o.on.is_none()) {
            match c.on {
                Some(OnViolation::Keep) => c.on = None,
                Some(_) => return Err(crate::codes::coded("0A000", format!("{0} was made before FOREIGN KEYs were checked: ALTER TABLE {table} DROP CONSTRAINT {0}, then ADD it again with ON VIOLATION …", c.name))),
                None => {}
            }
        }
        link_to(lake, &table, &old, c).await?;
    }
    // (a link's id is the leader's: said again, it is the same link)
    let blank = |k: &[Constraint]| k.iter().map(|c| Constraint { id: String::new(), ..c.clone() }).collect::<Vec<_>>();
    ensure!(blank(&constraints) == blank(&old.constraints), "{table}'s UNIQUE, PRIMARY KEY and FOREIGN KEY constraints change with ALTER TABLE {table} ADD | DROP CONSTRAINT");
    let enums: BTreeMap<String, crate::table_record::Enum> = serde_json::from_value(s["enums"].clone()).unwrap_or_default();
    if let Some((c, _)) = was.iter().find(|(c, _)| enums.get(c) != old.col(c).and_then(|h| h.labels.as_ref())) {
        bail!("{table}.{c}: a column's enum can't change here (a type takes a new label with ALTER TYPE … ADD VALUE)");
    }
    let sql_types: BTreeMap<String, String> = serde_json::from_value(s["sql_types"].clone()).unwrap_or_default();
    // (refused before anything changes: a uuid or a length the rows there were never checked against)
    if let Some((c, t)) = was.iter().find_map(|(c, _)| sql_types.get(c).filter(|t| !crate::types::grows(old.col(c).and_then(|h| h.held.as_deref()), t)).map(|t| (c, t))) {
        let why = match t.as_str() {
            "uuid" => "a uuid: a column is a uuid only from when it is made, since the rows there were never checked as uuids".to_string(),
            "json" | "jsonb" => format!("{0}: a column is {0} only from when it is made, since the rows there were never checked as {0}", t.to_uppercase()),
            _ => format!("{}: a column's length holds only from when it is made, and only grows, since the rows there were never checked against it", t.to_uppercase()),
        };
        return Err(crate::codes::coded("42804", format!("{table}.{c} can't become {why}")));
    }
    // Types widened, as ALTER COLUMN … TYPE does, which refuses by name one that would narrow, or
    // check rows that were never checked (a uuid, a length); a uuid made text, a length grown.
    let mut changed = vec![];
    for ((c, t), (_, new)) in was.iter().zip(&columns) {
        if crate::answer::dtype(t).ok() != crate::answer::dtype(new).ok() || sql_types.get(c) != old.col(c).and_then(|h| h.held.as_ref()) {
            let written = create.columns.iter().find(|d| d.name.value == *c || d.name.value.to_lowercase() == *c).map_or_else(|| sql_type(new), |d| d.data_type.to_string());
            alter(Ddl::AlterColumn { table: table.clone(), column: c.clone(), change: crate::ddl::Change::Type(written) }).await?;
            changed.push(format!("{c} {}", sql_type(new)));
        }
    }
    // The table's columns as they are now, then the new ones (as `ALTER TABLE … ADD COLUMN` adds them).
    let now = lake.cat.get::<TableMeta>(&table_key(&table)).await?.context("the table")?.logical();
    s["columns"] = j!(now.to_columns().into_iter().chain(columns[was.len()..].iter().cloned()).collect::<Vec<_>>());
    // Layout and options as written: one left out is taken away.
    s["cluster_by"] = s["cluster_by"].take().as_array().map_or(j!([]), |a| j!(a));
    s["publish"] = if s["publish"].is_null() { j!(crate::store::default_publish()) } else { s["publish"].take() };
    crate::write::create_table(lake, &table, &s.to_string()).await?;
    let mut meta = lake.cat.get::<TableMeta>(&table_key(&table)).await?.context("the table")?;
    let (ttl, retention) = (s["ttl"].is_null() && meta.ttl.is_some(), s["retention"].is_null() && meta.retention_secs.is_some());
    if ttl || retention {
        meta.ttl = meta.ttl.filter(|_| !ttl);
        meta.retention_secs = meta.retention_secs.filter(|_| !retention);
        lake.cat.commit(vec![(table_key(&table), json(&meta))], &[]).await?;
    }
    let new = meta.logical();
    changed.extend(new.columns().skip(old.columns().len()).map(|(c, _)| format!("+ {c}")));
    for (what, was, now) in [
        ("CLUSTER BY", old.cluster.join(", "), new.cluster.join(", ")),
        ("SEQUENCE BY", old.order.clone().unwrap_or_default(), new.order.clone().unwrap_or_default()),
        ("TTL", old.ttl.as_ref().map(|t| span(t.1)).unwrap_or_default(), new.ttl.as_ref().map(|t| span(t.1)).unwrap_or_default()),
        ("publish", old.publish.join(", "), new.publish.join(", ")),
        ("retention", old.retention_secs.map(span).unwrap_or_default(), new.retention_secs.map(span).unwrap_or_default()),
    ] {
        if was != now {
            changed.push(format!("{what}: {} → {}", if was.is_empty() { "none" } else { &was }, if now.is_empty() { "none" } else { &now }));
        }
    }
    Ok(match changed.is_empty() {
        true => j!({"table": table, "unchanged": true}),
        false => j!({"table": table, "altered": changed}),
    })
}

// ---------------------------------------------------------------- reading them

/// `SHOW CREATE <kind> name`: the statements that make it again (its comments too), as one row.
/// None for any other statement.
pub async fn show_create(lake: &Lake, sql: &str, scope: &Scope) -> Result<Option<String>> {
    static SHOW: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(&format!(r"(?is)^\s*show\s+create\s+({})\s+(.+?)\s*;?\s*$", *KIND_WORDS)).expect("a regex"));
    if !sql.trim_start().get(..4).is_some_and(|w| w.eq_ignore_ascii_case("show")) {
        return Ok(None);
    }
    let Some(c) = SHOW.captures(sql) else { return Ok(None) };
    let word = c[1].split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase();
    let (name, options) = {
        let mut p = Parser::new(&GenericDialect {}).try_with_sql(&c[2])?;
        let n = crate::text::object(&p.parse_object_name(false)?);
        let options = p.parse_options(Keyword::WITH)?;
        ensure!(p.peek_token().token == Token::EOF, "SHOW CREATE {} name [WITH (format = '…')]", word.to_uppercase());
        (n, options)
    };
    let wanted = kind(&word).context("SHOW CREATE TABLE | VIEW | MATERIALIZED VIEW | FUNCTION | PROCEDURE | TASK | SCHEMA | ROLE | DATABASE | SHARE name")?;
    let written = written_as(&options, wanted.name)?;
    let here = crate::naming::lake_name(lake);
    let parts: Vec<&str> = name.split('.').collect();
    if let ([n], "relation") = (&parts[..], wanted.family) {
        if let Some((_, made)) = crate::temp::made(n).filter(|(k, _)| *k == wanted.name || wanted.name == "table") {
            return Ok(Some(format!("SELECT {} AS definition", literal(&format!("{made};"))))); // (the session's own)
        }
    }
    let all = list(lake, scope).await?;
    let schema = |o: &Object, s: &str| o.schema.as_deref().unwrap_or(PUBLIC) == s;
    let found = all.iter().filter(|o| {
        o.family() == wanted.family && (o.kind == wanted.name || matches!(wanted.name, "table" | "function")) && match parts[..] {
            [n] => o.name == n && o.lake == here && schema(o, PUBLIC),
            [s, n] => o.name == n && ((o.lake == here && schema(o, s)) || (o.lake == s && schema(o, PUBLIC))),
            [l, s, n] => o.name == n && o.lake == l && schema(o, s),
            _ => false,
        }
    }).min_by_key(|o| o.lake != here); // (this lake's schema before an attached lake's name)
    let o = found.with_context(|| format!("no {word} {name}"))?;
    if let Some((publisher, level)) = written {
        let text = (publisher.write)(lake, o, level, scope).await?;
        return Ok(Some(format!("SELECT {} AS definition", literal(&text))));
    }
    Ok(Some(format!("SELECT {} AS definition", literal(&script(lake, o, &name, scope).await?))))
}

/// The statements that make `o` again, its comments and what it means included, as `SHOW CREATE` gives them (`name`:
/// as it was asked for, for what is said when they aren't shown).
pub async fn script(lake: &Lake, o: &Object, name: &str, scope: &Scope) -> Result<String> {
    let here = crate::naming::lake_name(lake);
    let def = o.definition.as_ref().with_context(|| format!("{} {name}: {}", o.kind, match o.kind {
        _ if o.lake != here && o.family() != "relation" => "it is made by a node of its own lake: SHOW CREATE it there",
        "secret" => "a secret's values are never shown",
        "user" => "a user's password and tokens are never shown (CREATE USER … PASSWORD '…')",
        "recipient" => "a recipient's token is shown once, when it is made (ALTER RECIPIENT … ROTATE TOKEN gives it another)",
        "external table" => "its statement isn't kept as written yet (its query is in pondra.tables)",
        _ if !scope.shows_code() && (matches!(o.family(), "routine" | "task") || matches!(o.kind, "view" | "materialized view")) => "its code is shown to an admin, a token, a superuser, or a user with APPLY or CLONE on this database",
        _ if !scope.whole() => "its statement names every column, and you may read only some of them",
        _ => "made with its materialized view",
    }))?;
    let mut script = vec![def.clone()];
    let word = match o.family() {
        "routine" if o.kind == "procedure" => "PROCEDURE".to_string(),
        "routine" => "FUNCTION".into(),
        "relation" if o.kind == "external table" => "TABLE".into(),
        _ => o.kind.to_uppercase(),
    };
    let named = if o.lake == here { name_sql(&o.local()) } else { format!("{}.{}", ident(&o.lake), name_sql(&join(o.schema.as_deref().unwrap_or(PUBLIC), &o.name))) };
    if let Some(c) = &o.comment {
        script.push(format!("COMMENT ON {word} {named} IS {}", literal(c)));
    }
    if o.family() == "schema" && o.lake == here && o.name != PUBLIC {
        let entry = match kind("schema") {
            Some(k) => lake.cat.get::<Value>(&format!("{}{}", k.prefix, o.name)).await?, // (its entry, under its kind's prefix)
            None => None,
        };
        let own: About = entry.as_ref().and_then(|e| serde_json::from_value(e["about"].clone()).ok()).unwrap_or_default();
        let head = format!("ALTER SCHEMA {}", ident(&o.name));
        script.extend(said_as(&head, &own)); // (what it means: `about.rs`)
        script.extend(questions_sql(&head, entry.as_ref())); // (and its questions: `questions.rs`)
    }
    if o.family() == "relation" && o.lake == here {
        let meta = lake.cat.meta(&table_key(&o.local())).await?;
        let view = match meta {
            None => view_columns(lake, &o.local(), scope).await?,
            Some(_) => None,
        };
        for (k, text) in lake.cat.scan::<String>(&format!("cm/column/{}/", o.local()), &format!("cm/column/{}0", o.local())).await? {
            let stored = k.rsplit('/').next().unwrap_or_default();
            let column = match (&meta, &view) {
                (Some(m), _) => m.name_of(stored),
                (None, Some(columns)) if columns.iter().any(|c| c == stored) => stored, // (a view's columns go by their names)
                _ => continue,
            };
            script.push(format!("COMMENT ON COLUMN {named}.{} IS {}", ident(column), literal(&text)));
        }
        // (what it and its columns mean: a table's on its entry and its column records, a view's in its entry; `about.rs`)
        let entry = match &meta {
            Some(_) => None,
            None => lake.cat.get::<Value>(&crate::ddl::query_key(&o.local())).await?, // (a view's: what it and its columns mean)
        };
        let own: About = match (&meta, &entry) {
            (Some(m), _) => m.about.clone(),
            (None, e) => e.as_ref().and_then(|v| serde_json::from_value(v["own"].clone()).ok()).unwrap_or_default(),
        };
        script.extend(said_as(&format!("ALTER {word} {named}"), &own));
        let about: Vec<(String, About)> = match &meta {
            Some(m) => {
                let d = m.described();
                d.live().filter_map(|(s, n, _)| Some((n.to_string(), d.col(s)?.about.as_deref()?.clone()))).collect()
            }
            None => entry.as_ref().and_then(|v| serde_json::from_value(v["about"].clone()).ok()).map(|m: BTreeMap<String, About>| m.into_iter().collect()).unwrap_or_default(),
        };
        for (column, about) in about {
            script.extend(said_as(&format!("ALTER {word} {named} ALTER COLUMN {}", ident(&column)), &about));
        }
        script.extend(questions_sql(&format!("ALTER {word} {named}"), entry.as_ref())); // (a view's questions: `questions.rs`)
    }
    if let Some(about) = o.about.as_ref().filter(|_| !MEANT_ON_ENTRY.contains(&o.kind)) {
        script.extend(said_as(&format!("ALTER {} {named}", o.kind.to_uppercase()), about)); // (another kind's: `about::of_kind`)
    }
    Ok(format!("{};", script.join(";\n")))
}

/// One more way `SHOW CREATE <kind> name WITH (format = '…')` writes a thing than as the SQL that makes it again: a
/// diagram (`mermaid`), a model file (`ossie`). An extension registers each (`semantic`: `publish.rs`); `sql` is the
/// core's own.
pub struct Publisher {
    pub format: &'static str,
    /// The kinds it writes (`schema`).
    pub kinds: &'static [&'static str],
    /// Its levels, its default first; none when it takes no `level`.
    pub levels: &'static [&'static str],
    /// What it writes, in a line, and what other products call it: `pondra.kinds` lists each format beside the kinds.
    pub about: &'static str,
    pub also: &'static [&'static str],
    /// The text, of the object as the caller may see it, at a level of `levels` ("" when it has none).
    pub write: for<'a> fn(&'a Lake, &'a Object, &'a str, &'a Scope) -> BoxFuture<'a, Result<String>>,
}

/// The registry's publishers section: each format once.
#[derive(Default)]
pub struct Publishers(Vec<&'static Publisher>);

impl crate::registry::Section for Publishers {
    const NAME: &'static str = "publishers";
}

impl Publishers {
    pub fn add(&mut self, p: &'static Publisher) {
        assert!(p.format != "sql" && self.0.iter().all(|o| o.format != p.format), "two publishers write format = '{}'", p.format);
        self.0.push(p);
    }
}

/// Every format but `sql`, in the order the extensions added them.
pub fn publishers() -> &'static [&'static Publisher] { crate::registry::get().find::<Publishers>().map_or(&[], |p| &p.0) }

/// `SHOW CREATE`'s `WITH (format = '…', level = '…')`: None for SQL (the default), else the publisher that writes the
/// format and the level it is asked for. Each refusal names what is taken.
pub(crate) fn written_as(options: &[datafusion::sql::sqlparser::ast::SqlOption], kind: &str) -> Result<Option<(&'static Publisher, &'static str)>> {
    use datafusion::sql::sqlparser::ast::{Expr, SqlOption, Value as V};
    let mut said: BTreeMap<String, String> = BTreeMap::new();
    for o in options {
        let SqlOption::KeyValue { key, value } = o else { return Err(crate::codes::coded("42601", format!("SHOW CREATE … WITH ({o}): its options are format = '…' and level = '…'"))) };
        let k = key.value.to_lowercase();
        let v = match value {
            Expr::Value(v) => match &v.value {
                V::SingleQuotedString(s) => s.to_lowercase(),
                _ => return Err(crate::codes::coded("42601", format!("SHOW CREATE … WITH ({k} = {value}): a {k} is a string ({k} = '…')"))),
            },
            _ => return Err(crate::codes::coded("42601", format!("SHOW CREATE … WITH ({k} = {value}): a {k} is a string ({k} = '…')"))),
        };
        if !matches!(k.as_str(), "format" | "level") {
            return Err(crate::codes::coded("42601", format!("SHOW CREATE … WITH ({k} = …): its options are format = '…' and level = '…'")));
        }
        if said.insert(k.clone(), v).is_some() {
            return Err(crate::codes::coded("42601", format!("SHOW CREATE … WITH (…): {k} is said twice")));
        }
    }
    let all = publishers();
    let formats = || std::iter::once("sql").chain(all.iter().map(|p| p.format)).map(|f| format!("'{f}'")).collect::<Vec<_>>().join(", ");
    let format = said.get("format").map_or("sql", String::as_str);
    if format == "sql" {
        return match said.get("level") {
            Some(_) => Err(crate::codes::coded("42601", "SHOW CREATE … WITH (level = …): a level is a diagram's or a model's, and SQL has none (format = 'mermaid', level = 'logical')")),
            None => Ok(None),
        };
    }
    let p = all.iter().find(|p| p.format == format).ok_or_else(|| crate::codes::coded("22023", format!("SHOW CREATE … WITH (format = '{format}'): the formats are {}", formats())))?;
    if !p.kinds.contains(&kind) {
        let kinds = p.kinds.iter().map(|k| k.to_uppercase()).collect::<Vec<_>>().join(" or ");
        return Err(crate::codes::coded("0A000", format!("SHOW CREATE {} … WITH (format = '{format}'): format = '{format}' writes a {kinds}", kind.to_uppercase())));
    }
    let level = match (said.get("level"), p.levels) {
        (None, levels) => levels.first().copied().unwrap_or(""),
        (Some(l), []) => return Err(crate::codes::coded("42601", format!("SHOW CREATE … WITH (format = '{format}', level = '{l}'): format = '{format}' takes no level"))),
        (Some(l), levels) => levels.iter().copied().find(|x| x == l).ok_or_else(|| {
            crate::codes::coded("22023", format!("SHOW CREATE … WITH (level = '{l}'): format = '{format}''s levels are {}", levels.iter().map(|x| format!("'{x}'")).collect::<Vec<_>>().join(", ")))
        })?,
    };
    Ok(Some((p, level)))
}

/// An entry's questions (`questions.rs`), each as the statement that adds it after `head`: read from the entry's JSON
/// (name, text, sql), as this floor has no type for them.
fn questions_sql(head: &str, entry: Option<&Value>) -> Vec<String> {
    let each = |q: &Value| Some(format!("{head} ADD QUESTION {} {} AS {}", ident(q["name"].as_str()?), literal(q["text"].as_str()?), q["sql"].as_str()?));
    entry.and_then(|e| e["questions"].as_array()).into_iter().flatten().filter_map(each).collect()
}

/// What a column or an object means, as the statements that say it after `head` (`ALTER TABLE t ALTER COLUMN c`): `SET
/// (…)` for its keys and `SET TAG …` for its tags (`store::tags`), each where it has one.
fn said_as(head: &str, about: &About) -> Vec<String> {
    let keys = about_sql(about);
    let tags: Vec<String> = crate::store::tags(about).map(|(t, v)| v.map_or(ident(t), |v| format!("{} = {}", ident(t), literal(v)))).collect();
    [(!keys.is_empty()).then(|| format!("{head} SET ({keys})")), (!tags.is_empty()).then(|| format!("{head} SET TAG {}", tags.join(", ")))].into_iter().flatten().collect()
}

/// What a column or an object means as `SET (…)`'s options, written back: `label = 'Net revenue', synonyms = ['sales',
/// 'turnover']`. Its tags are `SET TAG`'s (`said_as`).
pub fn about_sql(about: &About) -> String {
    fn value(v: &Value) -> String {
        match v {
            Value::String(s) => literal(s),
            Value::Array(a) => format!("[{}]", a.iter().map(value).collect::<Vec<_>>().join(", ")),
            Value::Null => "NULL".into(),
            v => v.to_string(), // (a number or a boolean, bare, so it reads back as itself)
        }
    }
    about.iter().filter(|(k, _)| *k != crate::store::TAGS).map(|(k, v)| format!("{k} = {}", value(v))).collect::<Vec<_>>().join(", ")
}

/// Does `sql` read `pondra.objects`, `pondra.parts` or `pondra.tags`?
pub fn mentioned(sql: &str) -> bool {
    let s = sql.to_lowercase();
    s.contains("pondra.objects") || s.contains("pondra.parts") || s.contains("pondra.tags")
}

/// `pondra.objects`, as it is now (when `text` reads it). `pondra.parts` is listed only when a query names it: its views
/// are planned to find their columns. (`pondra.kinds` is a list: `crate::lists`.)
pub async fn tables(lake: &Lake, text: &str, scope: &Scope) -> Result<Vec<(&'static str, Arc<dyn datafusion::catalog::TableProvider>)>> {
    use datafusion::arrow::array::RecordBatch;
    use datafusion::datasource::MemTable;
    if !mentioned(text) {
        return Ok(vec![]);
    }
    let mem = |b: RecordBatch| -> Result<Arc<dyn datafusion::catalog::TableProvider>> { Ok(Arc::new(MemTable::try_new(b.schema(), vec![vec![b]])?)) };
    let all = list(lake, scope).await?;
    // (each object's row, what it means beside it, `about.rs`; its parts' and the tags when a query names them)
    let s = text.to_lowercase();
    crate::find::batches(lake, &all, (s.contains("pondra.parts"), s.contains("pondra.tags")), scope).await?.into_iter().map(|(name, b)| Ok((name, mem(b)?))).collect()
}

/// `pondra.kinds`' columns: a list's cell is its words joined with ", ".
const COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::{Flag, Text};
    &[("kind", Text), ("is", Text), ("family", Text), ("inside", Text), ("statements", Text), ("privileges", Text), ("on_clone", Text),
      ("in_project", Flag), ("undrop", Flag), ("secret", Flag), ("lists", Text), ("about", Text), ("also", Text)]
};

/// One row per kind, then per part, per pattern and per format of `SHOW CREATE … WITH (format = …)`: what `pondra.kinds`
/// and `GET /kinds` list. A column that doesn't apply to a row is null (a part has no statements; a pattern no family).
fn rows(r: &crate::registry::Registry) -> Vec<Value> {
    let objects = r.section::<Kinds>().0.iter().map(|k| j!({"kind": k.name, "is": "object", "family": k.family, "inside": null, "statements": k.verbs, "privileges": k.privileges,
        "on_clone": k.on_clone.word(), "in_project": k.project.is_none(), "undrop": k.verbs.contains(&"UNDROP"), "secret": k.secret, "lists": null, "about": k.about, "also": k.also}));
    let parts = PARTS.iter().map(|p| j!({"kind": p.name, "is": "part", "family": null, "inside": p.inside, "statements": null, "privileges": null, "on_clone": null,
        "in_project": null, "undrop": null, "secret": null, "lists": null, "about": p.about, "also": p.also}));
    let patterns = PATTERNS.iter().map(|p| j!({"kind": p.name, "is": "pattern", "family": null, "inside": null, "statements": null, "privileges": null, "on_clone": null,
        "in_project": null, "undrop": null, "secret": null, "lists": p.lists, "about": p.about, "also": p.also}));
    let formats = r.find::<Publishers>().map_or(&[][..], |p| &p.0).iter().map(|p| j!({"kind": p.format, "is": "format", "family": null, "inside": null,
        "statements": p.kinds.iter().map(|k| format!("SHOW CREATE {}", k.to_uppercase())).collect::<Vec<_>>(), "privileges": null, "on_clone": null,
        "in_project": null, "undrop": null, "secret": null, "lists": null, "about": p.about, "also": p.also}));
    objects.chain(parts).chain(patterns).chain(formats).collect()
}

/// `GET /kinds`: every kind, part, pattern and format, as `pondra.kinds` lists them.
pub fn kinds() -> Value { Value::Array(rows(crate::registry::get())) }

/// `GET /objects`'s answer, at every door (the HTTP door, a page): what the console's catalog and its details panel show of
/// each table and view of this lake and the lakes attached to it — its kind, key, layout, formats and size, and a view's
/// definition — read from the catalog alone, no query run (ADR-032); and where the lake's own files are, for
/// `read_csv('…/files/x.csv')`. Columns come from `information_schema`, as every client reads them.
pub async fn listed(lake: &crate::store::Lake, scope: &Scope) -> anyhow::Result<serde_json::Value> {
    let mut all = vec![];
    for o in listed_for(lake, scope).await? {
        let (catalog, schema, name) = (&o.lake, &o.schema, &o.name);
        let Some(m) = o.meta.as_ref() else {
            all.push(serde_json::json!({"catalog": catalog, "schema": schema, "name": name, "kind": if o.kind == "external table" { "files" } else { o.kind }, "sql": o.sql}));
            continue;
        };
        let sealed = m.sealed.clone().unwrap_or_default();
        // (a table a grant's filter on its rows reads in part: its count, size and files are its hidden rows' too, so none
        // is told, as `pg_class` tells none: 11-30 audit M11)
        let (rows, bytes) = m.files.iter().fold((sealed.rows, sealed.bytes), |(r, b), f| (r + f.rows, b + f.bytes));
        let (rows, bytes, files) = match o.filtered {
            true => (None, None, None),
            false => (Some(rows), Some(bytes), Some(m.files.len() as u64 + sealed.files)),
        };
        // (of a table granted in part, only the facts of the columns granted, as MCP and Flight list it: no fact names a
        // column it may not read; a partition's expression is shown only to one that reads every column)
        let (key, reads) = (o.key(), |c: &str| o.reads(c));
        let (ttl, merge) = (m.ttl.as_ref().filter(|(c, _)| reads(c)), o.merge()); // (merge rules: of a key read whole, `Listed::keyed`)
        all.push(serde_json::json!({"catalog": catalog, "schema": schema, "name": name, "kind": o.kind, "rows": rows, "bytes": bytes,
            "files": files, "key": key, "partition": m.partition.as_ref().filter(|_| o.shown.is_none()),
            "cluster": m.cluster.iter().filter(|c| reads(c)).collect::<Vec<_>>(), "publish": m.publish,
            "not_null": not_null_columns(m).into_iter().filter(|c| reads(c)).collect::<Vec<_>>(),
            "defaults": column_defaults(m).into_iter().filter(|(c, _)| reads(c)).collect::<BTreeMap<_, _>>(),
            "ttl": ttl.map(|(c, s)| format!("{c}: {s} s")), "ttl_secs": ttl,
            "merge": merge, "order_by": m.order.as_ref().filter(|c| reads(c)), "sql": &o.sql})); // (a materialized view's SQL: what the console scripts it as)
    }
    Ok(serde_json::json!({"objects": all, "files": format!("{}/files/", lake.url.trim_end_matches('/'))}))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A view made with the retired window options (M16) is shown without them: its query, kept as rows come, and a note
    /// that each window once is now EMIT FINAL's, a sliding one's with its HOP.
    #[test]
    fn a_view_made_with_retired_options_is_shown_in_the_new_form() {
        // (the view as its catalog entry holds it, read back)
        let shown = |name: &str, emit: serde_json::Value| materialized_sql(name, &serde_json::from_value(serde_json::json!({
            "source": "clicks", "sql": "SELECT date_bin(INTERVAL '1 minute', ts) AS w, count(*) AS n FROM clicks GROUP BY 1", "emit": emit})).unwrap(), None);
        let tumbling = shown("per_minute", serde_json::json!({"window": "w", "size_secs": 60, "lateness_secs": 10}));
        assert!(tumbling.starts_with("CREATE MATERIALIZED VIEW per_minute AS\nSELECT date_bin") && tumbling.ends_with("(as per_minute_final has it): a view of its own, this query ending EMIT FINAL"), "{tumbling}");
        assert!(!tumbling.contains("size_secs") && !tumbling.contains("window ="), "{tumbling}");
        let sliding = shown("per5", serde_json::json!({"window": "w", "size_secs": 300, "slide_secs": 60, "lateness_secs": 10}));
        assert!(sliding.starts_with("CREATE MATERIALIZED VIEW per5 AS\nSELECT") && sliding.ends_with("this query ending EMIT FINAL, its window HOP(ts, INTERVAL '1 minute', INTERVAL '5 minutes') in the GROUP BY"), "{sliding}");
        assert!(!sliding.contains("slide_secs"), "{sliding}");
    }

    /// `COMMENT ON DATABASE` takes this lake's own name, and `own_comment` reads what it says (MCP's opening words end
    /// with it, A2); another name is no database here, and `IS NULL` takes it away.
    #[tokio::test]
    async fn a_lakes_own_name_takes_its_comment() -> Result<()> {
        let lake = Lake::open(&format!("memory://own-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let (here, scope) = (crate::naming::lake_name(&lake), Scope::everything());
        assert_eq!(own_comment(&lake).await?, None);
        comment(&lake, "database", &here, Some("a shop".into()), false, &scope).await?;
        assert_eq!(own_comment(&lake).await?.as_deref(), Some("a shop"));
        assert!(comment(&lake, "database", "elsewhere", Some("x".into()), false, &scope).await.is_err(), "no database elsewhere");
        comment(&lake, "database", &here, None, false, &scope).await?;
        assert_eq!(own_comment(&lake).await?, None);
        Ok(())
    }

    /// (COMMENT ON's and CREATE OR ALTER's statements: `core_statements.rs`'s tests)
    #[test]
    fn names() {
        assert_eq!((ident("orders"), ident("Orders"), ident("order"), ident("2nd")), ("orders".into(), "\"Orders\"".into(), "\"order\"".into(), "\"2nd\"".into()));
        assert_eq!((span(7200), span(86400 * 7), span(90), sql_type("Timestamp(Microsecond, None)"), sql_type("Float32[]")), ("2 hours".into(), "7 days".into(), "90 seconds".into(), "TIMESTAMP".into(), "REAL[]".into()));
    }

    #[test]
    fn one_word_one_meaning() {
        let names: Vec<String> = all_kinds().map(|k| k.name).chain(PARTS.iter().map(|p| p.name)).chain(PATTERNS.iter().map(|p| p.name))
            .chain(publishers().iter().map(|p| p.format)).map(|n| n.to_lowercase()).collect();
        let mut unique = names.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), names.len(), "a name is used twice: {names:?}");
        assert!(PARTS.iter().all(|p| p.inside.iter().all(|i| kind(i).is_some())), "a part sits inside a name that isn't a kind");
        assert!(all_kinds().all(|k| !k.prefix.is_empty() && k.prefix.ends_with('/') && !k.about.is_empty()), "a kind lacks its prefix or its line");
        let mut leave: Vec<&str> = all_kinds().filter(|k| k.on_clone == OnClone::Leave).map(|k| k.name).collect();
        leave.sort();
        assert_eq!(leave, ["recipient", "secret", "share"]);
        assert!(publishers().iter().all(|p| !p.about.is_empty() && !p.kinds.is_empty() && p.kinds.iter().all(|k| kind(k).is_some())), "a format lacks its line, or writes a name that isn't a kind");
        assert_eq!(kinds().as_array().map(Vec::len), Some(all_kinds().count() + PARTS.len() + PATTERNS.len() + publishers().len()));
    }

    /// What a page may hold (`readable`): the tables, segments, inline data and catalog keys a reader reads, and the
    /// kinds a page may read; never the lake's keys, secrets, users, a clone's left-behind kinds or the branch's keys.
    #[test]
    #[cfg(feature = "doors")]
    fn readable_is_what_a_reader_reads_and_nothing_secret() {
        use crate::store::{data_key, seg_key};
        assert!(readable("t/x"), "a table");
        assert!(readable(&seg_key(0)) && readable(&seg_key(1)), "segments 0 and 1");
        assert!(readable(&data_key(0)) && readable(&data_key(1)), "inline data 0 and 1");
        assert!(readable("c") && readable("n") && readable("b") && readable("format"), "the catalog's own keys a reader reads");
        for k in ["ns/s", "q/v", "v/m", "sq/s", "ix/i", "ty/t", "r/f", "j/nightly", "ip/okta", "f/fn", "cm/relation/t", "cm/database/d"] {
            assert!(readable(k), "{k} is read by a page");
        }
        for k in ["a/lake", "z/auth", "u/ali", "e/key", "sh/share", "sr/recipient", "bs", "pn/x", "cm/user/ali", "cm/secret/k", "cm/share/s", "cm/recipient/r", "cm/column/t/c", "x/t/1", "dt/t/1", "dk/relation/v/1", "dk/secret/k/1", "dl", "m", "k/job", "quiet", ""] {
            assert!(!readable(k), "{k} is never a page's");
        }
    }
}
