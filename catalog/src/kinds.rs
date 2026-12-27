//! The catalog's kinds table: every kind of object (the registry's `kinds` section), the parts and the patterns, and SQL's
//! way of writing a name (`ident`). Listing objects, SHOW CREATE, its formats (`objects::Publishers`) and COMMENT ON are
//! objects.rs's, on the engine floor, as they read a user's scope and the engine's kinds (redesign step 16).
use serde_json::Value;

/// A kind of object, as SQL names it; `family` is the kinds whose names are one namespace (a table
/// and a view can't share a name), and what it is listed and described by. The rest is what code
/// used to keep in lists of its own: its catalog prefix, what GRANT gives on it, what CREATE DATABASE
/// … CLONE does with it, whether a project may declare it, and its line for the glossary.
#[derive(Debug)]
pub struct Kind {
    pub name: &'static str,
    pub family: &'static str,
    pub verbs: &'static [&'static str],
    /// Its catalog prefix, which its entries are keyed by (`t/` for a table). Each entry carries its object's lasting id
    /// (`store::ObjectId`), which the catalog's write gives it: a kind needs no code for it.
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
    /// outside its extension (redesign.md §6). None: one of the core's, listed by the lister its extension registers in `Listers`.
    pub shown: Option<fn(&str, &Value) -> String>,
    /// What an extension's kind reads and writes, from the definition the catalog keeps for it as JSON: its objects are
    /// lineage's nodes (`pondra.depends`, `pondra.lineage`, a DROP's readers), with no edit outside its extension (the
    /// governance design's registry seam). None: it reads nothing, or it is one of the core's, whose definitions the
    /// depends hook reads itself (`ddl::read_by`).
    pub lineage: Option<fn(&Value) -> Vec<Uses>>,
}

/// One thing an object's definition reads or writes (`Kind::lineage`): a name, or SQL whose names the core reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Uses {
    /// An object it reads, by its name as written (`orders`, `sales.orders`).
    Reads(String),
    /// A table it writes, by its name as written.
    Writes(String),
    /// A query: it reads what the query names.
    Query(String),
    /// A statement it runs: it writes the table the statement writes, and reads what the statement names.
    Runs(String),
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
    Kind { name: "schema", family: "schema", verbs: &["CREATE", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "ns/", privileges: &["SELECT", "INSERT", "UPDATE", "DELETE", "CLONE"], on_clone: OnClone::Copy, project: None, order: 1, secret: false, about: "a namespace for a database's objects, named `schema.name`", also: &["namespace", "dataset"], shown: None, lineage: None },
    Kind { name: "table", family: "relation", verbs: &["CREATE", "CREATE OR ALTER", "CREATE OR REPLACE", "ALTER", "DROP", "UNDROP", "CLONE", "COMMENT ON", "SHOW CREATE"], prefix: "t/", privileges: ROWS, on_clone: OnClone::Pin, project: None, order: 5, secret: false, about: "rows in the lake's files and log, queried and changed with SQL", also: &["relation"], shown: None, lineage: None },
    Kind { name: "view", family: "relation", verbs: RELATION, prefix: "q/", privileges: READ, on_clone: OnClone::Copy, project: None, order: 7, secret: false, about: "a stored query with a name, run where it is used", also: &["virtual table"], shown: None, lineage: None },
    Kind { name: "materialized view", family: "relation", verbs: &["CREATE", "CREATE OR REPLACE", "ALTER", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "v/", privileges: READ, on_clone: OnClone::Copy, project: None, order: 7, secret: false, about: "a query's result kept current as its tables change, read like a table", also: &["dynamic table", "live table", "continuous query"], shown: None, lineage: None },
    Kind { name: "external table", family: "relation", verbs: &["CREATE", "CREATE OR REPLACE", "DROP", "UNDROP", "COMMENT ON"], prefix: "q/", privileges: READ, on_clone: OnClone::Copy, project: None, order: 7, secret: false, about: "a view of files outside the lake, read in place where they are", also: &["foreign table"], shown: None, lineage: None },
    Kind { name: "sequence", family: "relation", verbs: &["CREATE", "CREATE OR REPLACE", "ALTER", "DROP", "COMMENT ON", "SHOW CREATE"], prefix: "sq/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 4, secret: false, about: "numbers handed out one at a time, never twice (`nextval`)", also: &["serial", "auto increment"], shown: None, lineage: None },
    Kind { name: "index", family: "relation", verbs: &["CREATE", "ALTER", "DROP", "COMMENT ON", "SHOW CREATE"], prefix: "ix/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 6, secret: false, about: "a named set of a table's columns: each file written while it exists carries what it builds (a Bloom filter for a column, its words for `LIKE`)", also: &[], shown: None, lineage: None },
    Kind { name: "type", family: "type", verbs: &["CREATE", "ALTER", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "ty/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 4, secret: false, about: "a named set of labels a column may hold", also: &["enum"], shown: None, lineage: None },
    Kind { name: "function", family: "routine", verbs: ROUTINE, prefix: "r/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 6, secret: false, about: "a named computation, in SQL or Python, run per row, per batch or in a query", also: &["UDF", "user-defined function"], shown: None, lineage: None },
    Kind { name: "macro", family: "routine", verbs: ROUTINE, prefix: "r/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 6, secret: false, about: "a named SQL expression or query, expanded where it is written", also: &["SQL macro"], shown: None, lineage: None },
    Kind { name: "table function", family: "routine", verbs: ROUTINE, prefix: "r/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 6, secret: false, about: "a function that returns the rows of a table, used where a table is named", also: &["UDTF"], shown: None, lineage: None },
    Kind { name: "procedure", family: "routine", verbs: &["CREATE", "CREATE OR REPLACE", "CALL", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "r/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 8, secret: false, about: "a named piece of work, run with CALL as its caller", also: &["stored procedure"], shown: None, lineage: None },
    Kind { name: "task", family: "task", verbs: &["CREATE", "CREATE OR REPLACE", "ALTER", "EXECUTE", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "j/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 9, secret: false, about: "a statement run on a schedule, or after other tasks (AFTER)", also: &["job", "schedule", "cron"], shown: None, lineage: None },
    Kind { name: "secret", family: "secret", verbs: &["CREATE", "CREATE OR REPLACE", "DROP", "UNDROP", "COMMENT ON"], prefix: "e/", privileges: &["USAGE"], on_clone: OnClone::Leave, project: None, order: 3, secret: true, about: "credentials sealed in the lake, handed to a procedure and never shown", also: &["credential"], shown: None, lineage: None },
    Kind { name: "user", family: "user", verbs: &["CREATE", "ALTER", "DROP", "GRANT", "REVOKE", "COMMENT ON"], prefix: "u/", privileges: &[], on_clone: OnClone::Copy, project: Some("users are each environment's: a project makes roles (CREATE ROLE analyst), and an environment's admin grants them (GRANT analyst TO ann)"), order: 0, secret: true, about: "a person who signs in, with a password or token, and grants", also: &["login"], shown: None, lineage: None },
    Kind { name: "role", family: "user", verbs: &["CREATE", "DROP", "GRANT", "REVOKE", "COMMENT ON", "SHOW CREATE"], prefix: "u/", privileges: &[], on_clone: OnClone::Copy, project: None, order: 2, secret: false, about: "a group of grants, given to users", also: &["group"], shown: None, lineage: None },
    Kind { name: "database", family: "database", verbs: &["CREATE", "CLONE", "ATTACH", "DETACH", "DROP", "UNDROP", "COMMENT ON", "SHOW CREATE"], prefix: "a/", privileges: &["CLONE"], on_clone: OnClone::Copy, project: Some("a database is each environment's: an attached lake or catalog goes in pondra.toml ([env.prod] attach.events = { type = \"kafka\", url = \"…\" })"), order: 0, secret: false, about: "another lake this one reads, attached by name, or a branch cloned from one", also: &["catalog", "lake", "workspace"], shown: None, lineage: None },
    Kind { name: "share", family: "share", verbs: &["CREATE", "ALTER", "DROP", "GRANT", "REVOKE", "COMMENT ON", "SHOW CREATE"], prefix: "sh/", privileges: READ, on_clone: OnClone::Leave, project: Some(SHARES_PROJECT), order: 0, secret: false, about: "tables handed to other companies at published versions, through links that end", also: &["Delta Share", "data share"], shown: None, lineage: None },
    Kind { name: "recipient", family: "recipient", verbs: &["CREATE", "ALTER", "DROP", "COMMENT ON"], prefix: "sr/", privileges: &[], on_clone: OnClone::Leave, project: Some(SHARES_PROJECT), order: 0, secret: false, about: "a company that a share is granted to, with the token it reads with", also: &["data consumer"], shown: None, lineage: None },
    Kind { name: "identity provider", family: "identity provider", verbs: &["CREATE", "CREATE OR REPLACE", "DROP", "COMMENT ON", "SHOW CREATE"], prefix: "ip/", privileges: &[], on_clone: OnClone::Copy, project: Some("an identity provider is each environment's, as its users are: CREATE IDENTITY PROVIDER in each database"), order: 0, secret: false, about: "the company's sign-in (Okta, Entra ID, Google, Keycloak), whose tokens sign people in at every door", also: &["single sign-on", "SSO", "OpenID Connect", "OIDC", "security integration"], shown: None, lineage: None },
    Kind { name: "extension", family: "extension", verbs: &["INSTALL", "UNINSTALL", "LOAD"], prefix: "xt/", privileges: &[], on_clone: OnClone::Copy, project: Some("an extension is an admin's: INSTALL name FROM 'file or URL'; a project pins them after 1.0"), order: 0, secret: false, about: "functions in a WebAssembly file, installed once and kept in the lake", also: &["plugin"], shown: None, lineage: None },
];

/// The parts: stored inside one object, and listed beside the kinds.
pub static PARTS: &[Part] = &[
    Part { name: "column", inside: &["table", "view", "materialized view", "external table"], about: "a named, typed field of every row", also: &["field", "attribute"] },
    Part { name: "key", inside: &["table", "view", "materialized view"], about: "PRIMARY KEY or UNIQUE: the columns that name a row", also: &["primary key", "identifier"] },
    Part { name: "link", inside: &["table", "view", "materialized view"], about: "FOREIGN KEY: one table's rows name another's, held as Postgres holds it, or only counted when said NOT ENFORCED (a view's is a fact)", also: &["foreign key", "relationship", "reference"] },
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

pub fn list_sql(names: &[String]) -> String { names.iter().map(|n| ident(n)).collect::<Vec<_>>().join(", ") }

/// An Arrow type, as the lake records it, by its one name (`type_names::named`); a text that isn't one stays as it is.
pub fn sql_type(t: &str) -> String { crate::type_names::named(t) }
