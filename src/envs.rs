//! A project's environments and branches, as its pondra.toml says them: which database each is, what a branch's
//! database is made from, and the server it is on. One definition for every door that reads the file: `read` is the
//! only parser (the command line's `project.rs`, the node's `apply.rs`, the console's `git.rs`), and one for every
//! door that makes a branch's database: `pondra branch` and `pondra apply` on the command line (`project.rs`, `ci.rs`),
//! and the console's `git_checkout` of a branch (`git.rs`, W24), so a branch is the same pair of a Git branch and a
//! database whichever door starts it.
use anyhow::{ensure, Result};
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;

/// The pondra.toml section every branch takes (`is_branch`): `[branch]`. The environment a branch sends to a node.
pub(crate) const BRANCH: &str = "branch";

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct Toml {
    #[serde(default)]
    pub(crate) project: Section,
    #[serde(default)]
    pub(crate) env: BTreeMap<String, Env>,
    #[serde(default)]
    pub(crate) branch: Option<Env>, // what every branch takes: its values, attachments, clone and server
    /// A project that names no place (`placeless`, ADR-206), with the command line's `--url` and `--lake` not given (`project::toml_of`):
    /// its database is this machine's own, and a branch of it a clone in `lake.branches/`. Set by `read` from the text, never by a file.
    #[serde(skip)]
    pub(crate) local: bool,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct Section {
    #[serde(default)]
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) server: Option<String>, // the server the project's databases are on, unless an environment says
    #[serde(default)]
    pub(crate) pondra: Option<String>, // the Pondra versions the project needs: `>=0.95, <1.0` (`in_range`)
    #[serde(default)]
    pub(crate) release: Option<Vec<String>>, // the stages in order: each takes only what the stage before it passed (`released`, ADR-136)
    #[serde(default)]
    pub(crate) schemas: Option<Vec<String>>, // the only schemas its applies and tasks may change (`protect::Fence`, ADR-163)
}

#[derive(Deserialize, Default, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct Env {
    #[serde(default)]
    pub(crate) url: Option<String>,
    #[serde(default)]
    pub(crate) lake: Option<String>,
    #[serde(default)]
    pub(crate) server: Option<String>, // the server this environment's database is on (ADR-058)
    #[serde(default)]
    pub(crate) database: Option<String>, // its database's name, when it is not the environment's (a Git branch's `finance-test` is not `[env.test]`'s)
    #[serde(default)]
    pub(crate) clone: Option<String>, // made from this database when it isn't there (and by --fresh)
    #[serde(default)]
    pub(crate) protected: bool, // its objects change only by an apply: `pondra apply --watch` never applies here
    #[serde(default)]
    pub(crate) approval: bool, // its plans wait for an approval before an apply makes them (E3); turned on after an apply, never off here
    #[serde(default)]
    pub(crate) values: BTreeMap<String, toml::Value>, // $name values its statements are given
    #[serde(default)]
    pub(crate) attach: BTreeMap<String, Attach>, // lakes and catalogs attached to it (ATTACH)
    #[serde(default)]
    pub(crate) secrets: BTreeMap<String, String>, // a `$name` → `env:VARIABLE`, read on the applying machine: this environment's only
    #[serde(default, deserialize_with = "backup_form")]
    pub(crate) backup: Option<Backup>, // where its nightly backup goes: a task the project declares (ADR-220)
}

/// `backup` in an environment (ADR-220): a bucket the database is backed up to, every night unless `schedule` says, and how
/// many days of runs to keep (`retention_days`; none: the number the backup was last given, 7 at first, as `BACKUP DATABASE` has it).
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct Backup {
    pub(crate) to: String,
    #[serde(default = "nightly")]
    pub(crate) schedule: String,
    #[serde(default)]
    pub(crate) retention_days: Option<u64>,
}

/// The schedule a backup takes when pondra.toml names none: 03:00 UTC, every day.
fn nightly() -> String { "cron 0 3 * * * UTC".into() }

/// The two forms of `backup`: a place alone (`backup = "s3://…"`), or the table. A place alone is the table with the defaults;
/// the table's own errors are passed on, so an unknown key is named with the one it means (`parse_error`).
fn backup_form<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<Backup>, D::Error> {
    use serde::de::Error;
    match toml::Value::deserialize(d)? {
        toml::Value::String(to) => Ok(Some(Backup { to, schedule: nightly(), retention_days: None })),
        v => Backup::deserialize(v).map(Some).map_err(|e| D::Error::custom(e.message())),
    }
}

/// The task a project's `backup` is declared as (`apply::project`), and the name its copy in a clone keeps: one name, so a
/// clone's copy and `pondra status` find it by the same name.
pub(crate) const BACKUP_TASK: &str = "backup";

/// The statement that declares the backup task (ADR-220): when it runs and where the backup goes, as `CREATE TASK` takes them.
/// The backup itself is `backup::backup_sql`, the statement `pondra backup` runs.
pub(crate) fn backup_task(b: &Backup) -> String {
    format!("CREATE TASK {BACKUP_TASK} SCHEDULE {} AS\n{}", crate::objects::literal(&b.schedule), crate::backup::backup_sql(&b.to, b.retention_days))
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct Attach {
    pub(crate) url: String,
    #[serde(default, rename = "type")]
    pub(crate) kind: Option<String>,
    #[serde(default)]
    pub(crate) read_only: bool, // ATTACH's READ_ONLY
    #[serde(default)]
    pub(crate) endpoint: Option<String>, // ATTACH's ENDPOINT (TYPE iceberg's)
}

/// This machine's own database: the lake in the project's `lake/` folder, which `pondra` opens as its shell
/// there, unless `[env.local]` gives a lake, url or server. No server: `pondra apply local --watch` on a laptop.
pub(crate) const LOCAL: &str = "local";

/// The database a local project's `LOCAL` is, in SQL: the lake's folder is `lake/`, and a lake calls itself by its folder's name.
/// A local project's branches are made beside it, in `lake.branches/`, and a Git branch of this name is refused (`branch_db`).
pub(crate) const LOCAL_DB: &str = "lake";

/// The one parser of pondra.toml. Refused by name: a key nobody has (with the nearest one it means, where there is one),
/// the keys `[branch]` cannot take, `[env.branch]` and a `[env.dev]` with no `[branch]` (whose meaning changed), and a
/// file for another Pondra (`[project] pondra`).
pub(crate) fn read(text: &str) -> Result<Toml> {
    let mut toml: Toml = toml::from_str(text).map_err(|e| parse_error(&e))?;
    let refuse = |msg: String| Err(crate::codes::coded("22023", msg));
    if toml.env.contains_key(BRANCH) {
        return refuse("[branch] describes every branch: rename [env.branch]".into());
    }
    if toml.branch.is_none() && toml.env.contains_key("dev") {
        return refuse("[env.dev] is a stage of its own now; what every branch takes goes under [branch]: rename [env.dev] to [branch], or add a [branch] beside it".into());
    }
    if let Some(b) = &toml.branch {
        // (a stage's own keys: a branch names no one database, so it can't have one url, lake or database)
        for (key, set) in [("url", b.url.is_some()), ("lake", b.lake.is_some()), ("database", b.database.is_some()), ("protected", b.protected), ("approval", b.approval), ("backup", b.backup.is_some())] {
            if set {
                return refuse(format!("[branch] describes many databases, so it takes no {key}"));
            }
        }
    }
    if let Some(path) = &toml.project.release {
        release_path(&toml, path)?;
    }
    backup_path(&toml)?;
    if let Some(schemas) = &toml.project.schemas {
        if schemas.is_empty() {
            return refuse("[project] schemas is empty: name the schemas this project may change, or leave the key out".into());
        }
        if let Some(s) = schemas.iter().find(|s| !crate::text::plain(s)) {
            return refuse(format!("[project] schemas: {s:?} is no plain schema name (small letters, digits and _)"));
        }
    }
    if let Some(range) = &toml.project.pondra {
        let version = env!("CARGO_PKG_VERSION");
        if !in_range(range, version)? {
            return refuse(format!("this project needs Pondra {range} (pondra.toml's [project] pondra), and this is {version}"));
        }
    }
    toml.local = placeless(&toml);
    Ok(toml)
}

/// Whether pondra.toml names no place (ADR-206): no `server` in [project], and no `server`, `url` or `lake` in any environment
/// or in [branch]. Such a project works whole on this machine: `local` is its database, and a branch of it is made beside it.
pub(crate) fn placeless(toml: &Toml) -> bool {
    let places = |e: &Env| e.server.is_some() || e.url.is_some() || e.lake.is_some();
    toml.project.server.is_none() && !toml.env.values().any(places) && !toml.branch.as_ref().is_some_and(places)
}

/// What a name means as a clone's source: `prod` is this machine's own database (`LOCAL`) in a local project, which names no
/// server for it to be on (ADR-206); any other name, or any name in a project with a place, as it is.
pub(crate) fn source(toml: &Toml, name: &str) -> String {
    match name == "prod" && toml.local {
        true => LOCAL.to_string(),
        false => name.to_string(),
    }
}

/// The stages of `[project] release`, in order (ADR-136), refused by name as the file is read: each one a declared
/// `[env.X]` (prod too) once, with no url or lake of its own, and all on one server (`server_of`), since a stage can't read
/// another server's database yet.
fn release_path(toml: &Toml, path: &[String]) -> Result<()> {
    let refuse = |msg: String| Err(crate::codes::coded("22023", format!("release: {msg}")));
    let mut seen = std::collections::BTreeSet::new();
    for name in path {
        let Some(env) = toml.env.get(name) else {
            return refuse(format!("{name} isn't an environment in pondra.toml: add [env.{name}]"));
        };
        if !seen.insert(name) {
            return refuse(format!("{name} is in the path twice"));
        }
        if env.url.is_some() || env.lake.is_some() {
            return refuse(format!("{name} has its own url or lake: the stages of a release path are on one server"));
        }
    }
    if let Some(first) = path.first() {
        let server = server_of(toml, first);
        for name in &path[1..] {
            if server_of(toml, name) != server {
                return refuse(format!("{first} and {name} are on different servers, which can't be compared yet"));
            }
        }
    }
    Ok(())
}

/// `backup` in each environment, refused by name as the file is read (ADR-220). The place must be a bucket (a folder on the
/// server's disk is backed up by its owner, not by a task); the schedule must come; the retention must keep a run. A clone's
/// tasks are suspended, so a clone is backed up through its base, and a project that may change only some schemas may not
/// back up the whole database.
fn backup_path(toml: &Toml) -> Result<()> {
    for (name, env) in &toml.env {
        let Some(b) = &env.backup else { continue };
        let refuse = |msg: String| Err(crate::codes::coded("22023", format!("[env.{name}] backup: {msg}")));
        match crate::store::place(&b.to) {
            Ok(crate::store::Place::Bucket) => {}
            Ok(crate::store::Place::Folder) => return refuse(format!("{} is a folder on the server's own disk, which only the node's owner backs up into: name a bucket (s3://, gs://, az://), or make the task yourself (CREATE TASK … AS BACKUP DATABASE)", b.to)),
            _ => return refuse(format!("{} is not a bucket: name one (s3://, gs://, az://)", b.to)),
        }
        if b.retention_days == Some(0) {
            return refuse("retention_days = 0 keeps no run: name the days to keep, 1 or more".into());
        }
        if let Err(e) = crate::runs::schedule_ok(&b.schedule) {
            return refuse(format!("{e:#}"));
        }
        if env.clone.is_some() {
            return refuse("this environment is a clone, and a clone's tasks are suspended: back up the database it is cloned from".into());
        }
        if toml.project.schemas.is_some() {
            return refuse("a backup copies the whole database, and this project may change only its schemas: an admin makes the task".into());
        }
    }
    Ok(())
}

/// toml's own message, with the line and column it gives, and what the key was meant to be when a name is near.
fn parse_error(e: &toml::de::Error) -> anyhow::Error {
    let text = e.to_string().trim_end().to_string();
    let msg = e.message();
    // (toml 0.8 names the key and then the keys it expected, each in backticks: `a`, `b` or `a` or `b`)
    let mut ticks = msg.split('`').skip(1).step_by(2);
    let field = ticks.next().unwrap_or_default();
    let expected: Vec<&str> = ticks.collect();
    if !msg.starts_with("unknown field") || field.is_empty() {
        return crate::codes::coded("22023", format!("pondra.toml: {text}"));
    }
    match hint(field, &expected) {
        Some(h) => crate::codes::coded("22023", format!("pondra.toml: {text}\n{h}")),
        None => crate::codes::coded("22023", format!("pondra.toml: {text}")),
    }
}

/// What an unknown key was meant to be, in words. `secrets` at the top and `base` in an environment were real keys
/// once; each says where it goes now. The names come from the structs' own lists, so they are defined once.
fn hint(field: &str, expected: &[&str]) -> Option<String> {
    if field == "secrets" && expected.contains(&"project") {
        return Some("each environment names its own: [env.prod] secrets = { name = \"env:VARIABLE\" }".into());
    }
    if field == "base" && expected.contains(&"clone") {
        return Some("an environment's base is its clone = \"prod\"".into());
    }
    crate::text::nearest(field, expected.iter().copied()).map(|n| format!("did you mean {n}?"))
}

/// Whether a Pondra version is in a range: comparisons separated by commas (`>=0.95, <1.0`), each `>=`, `>`, `<=`, `<`
/// or `=` and 1 to 3 numbers (missing ones are 0; anything from `-` on is dropped, as a pre-release is the version's
/// own). Pure: `version` is the running Pondra's. A malformed range is refused by name.
pub(crate) fn in_range(range: &str, version: &str) -> Result<bool> {
    let wrong = |what: String| crate::codes::coded("22023", format!("pondra.toml's [project] pondra: {what}"));
    let want = |text: &str| -> Result<[u64; 3]> {
        let not_one = || wrong(format!("{text:?} is not a version (1 to 3 numbers, as 0.95)"));
        let core = text.split('-').next().unwrap_or_default();
        let parts: Vec<&str> = core.split('.').collect();
        ensure!(!core.is_empty() && parts.len() <= 3, not_one());
        let mut out = [0u64; 3];
        for (i, p) in parts.iter().enumerate() {
            out[i] = p.parse().map_err(|_| not_one())?;
        }
        Ok(out)
    };
    let have = want(version)?;
    let mut all = true;
    for part in range.split(',').map(str::trim) {
        let (op, rest) = ["<=", ">=", "<", ">", "="].iter().find_map(|op| part.strip_prefix(op).map(|r| (*op, r))).ok_or_else(|| {
            wrong(format!("{part:?} needs an operator: >=, >, <=, <, or = and a version, as >=0.95, <1.0"))
        })?;
        let n = want(rest.trim())?;
        all &= match op {
            "<=" => have <= n,
            ">=" => have >= n,
            "<" => have < n,
            ">" => have > n,
            _ => have == n,
        };
    }
    Ok(all)
}

/// A database's name as SQL takes it: `pr-123` and `feature/x` become `pr_123` and `feature_x`.
pub(crate) fn database(name: &str) -> String {
    let n: String = name.to_lowercase().chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).collect();
    if n.starts_with(|c: char| c.is_ascii_digit()) { format!("_{n}") } else { n }
}

/// The database an environment (or a branch's name) is: its declared `database`; for a pull request's name (`pr-12`,
/// `pr_12`) of a project with a name, `{project}_pr_12`, so two projects' pull requests never share one; else the
/// plain spelling (`database`). Every door that turns a name into a database asks this, and no other.
pub(crate) fn database_of(toml: &Toml, env: &str) -> String {
    // (a local project's `local` is the lake's database, before a declared `database` of its own)
    if toml.local && env == LOCAL {
        return LOCAL_DB.to_string();
    }
    if let Some(d) = toml.env.get(env).and_then(|e| e.database.as_deref()) {
        return database(d);
    }
    match pull_request(env) {
        Some(n) if !toml.project.name.is_empty() => database(&format!("{}_pr_{n}", toml.project.name)),
        _ => database(env),
    }
}

/// The number of a pull request's name: `pr-` or `pr_` and digits, nothing else.
pub(crate) fn pull_request(name: &str) -> Option<&str> {
    let n = name.strip_prefix("pr-").or_else(|| name.strip_prefix("pr_"))?;
    (!n.is_empty() && n.chars().all(|c| c.is_ascii_digit())).then_some(n)
}

/// Is `env` a branch: a name pondra.toml doesn't declare (prod never is, declared or not). Every branch takes `[branch]`.
pub(crate) fn is_branch(toml: &Toml, env: &str) -> bool {
    env != "prod" && !toml.env.contains_key(env)
}

/// The section that describes an environment's database: the declared environment's, else `[branch]` for a branch.
pub(crate) fn section_of<'a>(toml: &'a Toml, env: &str) -> Option<&'a Env> {
    match toml.env.get(env) {
        Some(e) => Some(e),
        None if is_branch(toml, env) => toml.branch.as_ref(),
        None => None,
    }
}

/// The database `env` is made from when it isn't there: its `clone`; a branch's is `[branch]`'s clone, else prod. None
/// for a database of its own (prod), which an apply makes empty on its server.
pub(crate) fn clone_of(toml: &Toml, env: &str) -> Option<String> {
    let src = match is_branch(toml, env) {
        true => toml.branch.as_ref().and_then(|b| b.clone.clone()).unwrap_or_else(|| source(toml, "prod")),
        false => toml.env.get(env)?.clone.clone()?,
    };
    let src = source(toml, &src);
    // (a database is not a clone of itself: an undeclared prod is its own database)
    (database_of(toml, env) != database_of(toml, &src)).then_some(src)
}

/// The server `env`'s database is on, without a trailing slash: its own `server` (a branch's is [branch]'s),
/// else the project's.
pub(crate) fn server_of(toml: &Toml, env: &str) -> Option<String> {
    section_of(toml, env).and_then(|e| e.server.clone()).or_else(|| toml.project.server.clone()).map(|s| s.trim_end_matches('/').to_string())
}

/// Is `db` the database of an environment pondra.toml declares (by its name, or its `database`)?
pub(crate) fn declared(toml: &Toml, db: &str) -> bool {
    toml.env.keys().any(|e| database(e) == db || database_of(toml, e) == db)
}

/// The database a branch named `name` is. Refused when the name is no branch's: git's main lines, prod, local, and
/// the environments pondra.toml declares.
pub(crate) fn branch_db(toml: &Toml, name: &str) -> Result<String> {
    let db = database_of(toml, name);
    ensure!(!matches!(db.as_str(), "main" | "master"), "{name} is git's main line, not a branch: git switch -c a-branch, then pondra branch a-branch");
    ensure!(db != "prod" && db != LOCAL && !declared(toml, &db), "{name} is an environment in pondra.toml, not a branch: pondra apply {name}");
    ensure!(db != database_of(toml, LOCAL), "{name} is the name of the local database ({LOCAL_DB}/): name the branch another way");
    Ok(db)
}

/// The database a checkout of the Git branch `name` goes with, and the database it is made from, as `pondra branch`
/// makes it: none for a name that is no branch's (`branch_db`: git's main lines, prod, local and the declared
/// environments, whose databases an apply changes rather than a checkout).
pub(crate) fn branch_database(toml: &Toml, name: &str) -> Option<(String, String)> {
    let db = branch_db(toml, name).ok()?;
    let from = database(&clone_of(toml, &db).unwrap_or_else(|| "prod".into()));
    Some((db, from))
}

/// The statement that makes database `db` from `from` with no file copied (ADR-047), and leaves one that is there as it
/// is: both names as SQL takes them (`database`). Callers pass a name through `database_of` first. A local project's branch
/// names its `location`: its files are made there, beside `lake/`, and not in the lake's own folder.
pub(crate) fn made_from(db: &str, from: &str, location: Option<&str>) -> String {
    let at = location.map(|l| format!(" LOCATION {}", crate::objects::literal(l))).unwrap_or_default();
    format!("CREATE DATABASE IF NOT EXISTS {}{at} CLONE {}", database(db), database(from))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn toml(text: &str) -> Toml {
        read(text).unwrap_or_else(|e| panic!("{e:#}"))
    }

    fn refused(text: &str) -> String {
        match read(text) {
            Ok(_) => panic!("{text} is read, and it must be refused"),
            Err(e) => format!("{e:#}"),
        }
    }

    /// `[project] schemas`: plain names, one at least (`public` as any other); left out, nothing is said.
    #[test]
    fn a_projects_schemas_are_plain_names() {
        assert_eq!(toml("[project]\nname = \"s\"\nschemas = [\"sales\", \"public\"]\n").project.schemas, Some(vec!["sales".to_string(), "public".to_string()]));
        assert_eq!(toml("[project]\nname = \"s\"\n").project.schemas, None);
        for (list, why) in [("[]", "schemas is empty"), ("[\"Sales\"]", "no plain schema name"), ("[\"b.sales\"]", "no plain schema name"), ("[\"\"]", "no plain schema name")] {
            let text = format!("[project]\nname = \"s\"\nschemas = {list}\n");
            assert!(refused(&text).contains(why), "{list}");
            assert_eq!(crate::codes::of(&read(&text).err().unwrap()), "22023");
        }
    }

    #[test]
    fn a_branchs_database_is_its_name_made_from_branchs_clone_else_prod() {
        let bare = toml("[project]\nname = \"s\"\nserver = \"https://x\"\n");
        assert_eq!(branch_database(&bare, "feature/x"), Some(("feature_x".into(), "prod".into())));
        assert_eq!(branch_database(&bare, "dev"), Some(("dev".into(), "prod".into())), "dev is a branch's name, like any other");
        let made = toml("[branch]\nclone = \"staging\"\n[env.test]\nclone = \"prod\"\n");
        assert_eq!(branch_database(&made, "pr-12"), Some(("pr_12".into(), "staging".into())));
        for name in ["main", "master", "prod", "local", "test"] {
            assert_eq!(branch_database(&made, name), None, "{name}: no branch's");
        }
        assert_eq!(made_from("pr-12", "Prod; DROP DATABASE prod", None), "CREATE DATABASE IF NOT EXISTS pr_12 CLONE prod__drop_database_prod", "names as SQL takes them, nothing more");
        assert_eq!(made_from("feature-x", "lake", Some("/p/lake.branches/feature_x")), "CREATE DATABASE IF NOT EXISTS feature_x LOCATION '/p/lake.branches/feature_x' CLONE lake");
    }

    #[test]
    fn a_misspelt_key_is_named_with_the_one_it_means() {
        let e = refused("[project]\nname = \"s\"\n[env.prod]\nprotcted = true\n");
        assert!(e.contains("did you mean protected?"), "{e}");
        assert!(e.contains("line 4"), "toml's own line stays: {e}");
        assert_eq!(crate::codes::of(&read("[env.prod]\nprotcted = true\n").err().unwrap()), "22023");
    }

    #[test]
    fn a_key_with_no_near_name_is_refused_as_toml_says() {
        let e = refused("[project]\nname = \"s\"\n[env.prod]\nzzqqxx = 1\n");
        assert!(e.contains("unknown field") && !e.contains("did you mean"), "{e}");
    }

    #[test]
    fn top_level_secrets_and_a_base_say_where_they_went() {
        let e = refused("[project]\nname = \"s\"\n[secrets]\ncrm = \"env:CRM\"\n");
        assert!(e.contains("each environment names its own: [env.prod] secrets = { name = \"env:VARIABLE\" }"), "{e}");
        let e = refused("[env.test]\nbase = \"prod\"\n");
        assert!(e.contains("an environment's base is its clone = \"prod\""), "{e}");
        assert_eq!(crate::codes::of(&read("[env.test]\nbase = \"prod\"\n").err().unwrap()), "22023");
    }

    #[test]
    fn a_release_path_names_declared_stages_on_one_server() {
        let ok = toml("[project]\nname = \"s\"\nserver = \"https://pre.acme.com\"\nrelease = [\"test\", \"prod\"]\n[env.test]\n[env.prod]\n");
        assert_eq!(ok.project.release.as_deref(), Some(&["test".to_string(), "prod".to_string()][..]));
        assert!(toml("[project]\nname = \"s\"\n[env.prod]\n").project.release.is_none(), "without it nothing changes");
        let e = refused("[project]\nname = \"s\"\nrelease = [\"test\", \"prod\"]\n[env.test]\n");
        assert!(e.contains("release: prod isn't an environment in pondra.toml: add [env.prod]"), "{e}");
        let e = refused("[project]\nname = \"s\"\nrelease = [\"test\", \"test\"]\n[env.test]\n");
        assert!(e.contains("release: test is in the path twice"), "{e}");
        let e = refused("[project]\nname = \"s\"\nrelease = [\"test\", \"prod\"]\n[env.test]\nserver = \"https://pre.acme.com\"\n[env.prod]\nserver = \"https://data.acme.com\"\n");
        assert!(e.contains("release: test and prod are on different servers, which can't be compared yet"), "{e}");
        let e = refused("[project]\nname = \"s\"\nrelease = [\"test\", \"prod\"]\n[env.test]\nurl = \"https://x\"\n[env.prod]\n");
        assert!(e.contains("test has its own url or lake"), "{e}");
    }

    #[test]
    fn a_dev_stage_alone_is_refused_and_a_branch_section_makes_it_a_stage() {
        let e = refused("[env.dev]\nclone = \"prod\"\n");
        assert!(e.contains("rename [env.dev] to [branch]"), "{e}");
        let ok = toml("[env.dev]\nclone = \"prod\"\n[branch]\nclone = \"prod\"\n");
        assert!(!is_branch(&ok, "dev") && is_branch(&ok, "feature"));
        assert!(refused("[env.branch]\nclone = \"prod\"\n").contains("rename [env.branch]"));
    }

    #[test]
    fn branch_takes_no_single_database_key() {
        for (key, line) in [("url", "url = \"https://x\""), ("lake", "lake = \"x\""), ("database", "database = \"x\""), ("protected", "protected = true")] {
            let e = refused(&format!("[branch]\n{line}\n"));
            assert!(e.contains(&format!("[branch] describes many databases, so it takes no {key}")), "{e}");
        }
        assert!(toml("[branch]\nserver = \"https://dev.acme.com\"\nclone = \"prod\"\n").branch.is_some());
    }

    #[test]
    fn in_range_reads_comparisons_and_refuses_a_malformed_one() {
        let cases = [
            (">=0.95", "0.95.0", true),
            (">=0.95", "0.94.9", false),
            (">0.95", "0.95.0", false),
            ("<1.0", "0.99", true),
            ("<=0.90", "0.90.0", true),
            ("<0.90", "0.90", false),
            ("=0.90", "0.90.0", true),
            (">=0.95, <1.0", "0.96.1", true),
            (">=0.95, <1.0", "1.0.0", false),
            (">=0.90.0-rc1", "0.90.0", true),
            ("=0.90.0-rc1", "0.90.0-dev", true),
        ];
        for (range, version, want) in cases {
            assert_eq!(in_range(range, version).unwrap(), want, "{range} against {version}");
        }
        for bad in ["0.95", ">=", ">=1.2.3.4", ">=x", ">=0.95,", ""] {
            assert!(in_range(bad, "0.90.0").is_err(), "{bad:?} is malformed");
        }
    }

    #[test]
    fn a_project_outside_its_pondra_is_refused_with_both_versions() {
        let e = refused("[project]\nname = \"s\"\npondra = \">=99.0\"\n");
        assert!(e.contains("this project needs Pondra >=99.0 (pondra.toml's [project] pondra), and this is "), "{e}");
        assert!(read("[project]\nname = \"s\"\npondra = \">=0.1\"\n").is_ok());
    }

    #[test]
    fn database_of_is_declared_then_pull_request_then_plain() {
        let t = toml("[project]\nname = \"sales\"\n[env.test]\ndatabase = \"finance_test\"\n");
        assert_eq!(database_of(&t, "test"), "finance_test");
        assert_eq!(database_of(&t, "pr-12"), "sales_pr_12");
        assert_eq!(database_of(&t, "pr_12"), "sales_pr_12");
        assert_eq!(database_of(&t, "pr-x"), "pr_x", "a name that is no pull request's is plain");
        assert_eq!(database_of(&toml("[project]\n"), "pr-12"), "pr_12", "no project name: plain");
        assert_eq!(database_of(&t, "feature/x"), "feature_x");
    }

    /// A project that names no place is local; one that names a server, url or lake anywhere is not (`[env.local] lake` is one).
    #[test]
    fn a_project_naming_no_place_is_local_and_one_naming_one_is_not() {
        assert!(toml("[project]\nname = \"s\"\n").local);
        assert!(toml("[project]\nname = \"s\"\n[env.prod]\nprotected = true\n[branch]\nclone = \"prod\"\n").local);
        assert!(!toml("[project]\nname = \"s\"\nserver = \"https://x\"\n").local);
        assert!(!toml("[project]\nname = \"s\"\n[env.prod]\nurl = \"https://x\"\n").local);
        assert!(!toml("[project]\nname = \"s\"\n[env.local]\nlake = \"x\"\n").local);
        assert!(!toml("[project]\nname = \"s\"\n[env.test]\nserver = \"https://x\"\n").local);
        assert!(!toml("[project]\nname = \"s\"\n[branch]\nserver = \"https://dev.acme.com\"\n").local);
    }

    /// A local project's `local` is the database `lake`, a declared `database` stays its own, and a branch is `lake` nowhere.
    #[test]
    fn a_local_projects_database_is_lake_and_a_declared_one_stays_its_own() {
        let local = toml("[project]\nname = \"s\"\n[env.test]\ndatabase = \"finance_test\"\n");
        assert_eq!(database_of(&local, LOCAL), "lake");
        assert_eq!(database_of(&local, "test"), "finance_test");
        assert_eq!(database_of(&toml("[project]\nname = \"s\"\nserver = \"https://x\"\n"), LOCAL), "local", "a project with a place keeps its own");
        assert!(branch_db(&local, "lake").is_err(), "a Git branch named lake is the local database's name, not a branch");
        assert!(branch_db(&local, "test").is_err(), "a declared environment is not a branch");
    }

    /// A branch of a local project is a clone of `local`, and `clone = "prod"` names `local` there; a project with a place is as before.
    #[test]
    fn a_local_projects_clone_of_prod_is_local() {
        let local = toml("[project]\nname = \"s\"\n[branch]\nclone = \"prod\"\n[env.test]\nclone = \"prod\"\n");
        assert_eq!(clone_of(&local, "feature"), Some("local".into()));
        assert_eq!(clone_of(&local, "test"), Some("local".into()));
        assert_eq!(clone_of(&local, LOCAL), None, "local is no clone of itself");
        let placed = toml("[project]\nname = \"s\"\nserver = \"https://x\"\n[branch]\nclone = \"prod\"\n");
        assert_eq!(clone_of(&placed, "feature"), Some("prod".into()));
    }

    #[test]
    fn is_branch_is_every_name_pondra_toml_does_not_declare_but_prod() {
        let t = toml("[project]\nname = \"s\"\n[env.test]\n[env.prod]\n");
        assert!(!is_branch(&t, "prod") && !is_branch(&t, "test"));
        assert!(is_branch(&t, "add-discounts") && is_branch(&t, "local"));
        assert!(!is_branch(&toml("[project]\nname = \"s\"\n"), "prod"), "prod undeclared is not a branch");
    }

    #[test]
    fn an_environment_takes_its_own_secrets_and_a_branch_its_own() {
        let t = toml("[project]\nname = \"s\"\n[env.prod.secrets]\ncrm = \"env:CRM_PROD\"\n[branch.secrets]\ncrm = \"env:CRM_DEV\"\n");
        assert_eq!(section_of(&t, "prod").and_then(|e| e.secrets.get("crm")).map(String::as_str), Some("env:CRM_PROD"));
        assert_eq!(section_of(&t, "feature").and_then(|e| e.secrets.get("crm")).map(String::as_str), Some("env:CRM_DEV"));
        assert!(section_of(&t, "prod").is_some_and(|e| e.secrets.len() == 1));
    }

    /// `backup` in an environment: a place alone, or the table; both give the same task (ADR-220).
    #[test]
    fn a_backup_is_a_place_alone_or_a_table_and_declares_one_task() {
        let alone = toml("[project]\nname = \"s\"\n[env.prod]\nbackup = \"s3://acme-backups/prod\"\n");
        let b = alone.env["prod"].backup.clone().expect("the place alone");
        assert_eq!((b.to.as_str(), b.schedule.as_str(), b.retention_days), ("s3://acme-backups/prod", "cron 0 3 * * * UTC", None));
        assert_eq!(backup_task(&b), "CREATE TASK backup SCHEDULE 'cron 0 3 * * * UTC' AS\nBACKUP DATABASE TO 's3://acme-backups/prod'");
        let table = toml("[project]\nname = \"s\"\n[env.prod]\nbackup = { to = \"gs://acme-backups/prod\", schedule = \"cron 30 1 * * * UTC\", retention_days = 30 }\n");
        let b = table.env["prod"].backup.clone().expect("the table");
        assert_eq!(backup_task(&b), "CREATE TASK backup SCHEDULE 'cron 30 1 * * * UTC' AS\nBACKUP DATABASE TO 'gs://acme-backups/prod' WITH (retention_days = 30)");
        assert!(toml("[project]\nname = \"s\"\n[env.prod]\n").env.get("prod").map_or(true, |e| e.backup.is_none()), "without it nothing changes");
    }

    /// Each refusal is named with its environment, and a key the table lacks is named with the one it means.
    #[test]
    fn a_backup_refuses_what_a_task_could_not_do_and_names_the_key_it_missed() {
        let prod = |line: &str| format!("[project]\nname = \"s\"\n[env.prod]\n{line}\n");
        let e = refused(&prod("backup = \"/var/backups/prod\""));
        assert!(e.contains("[env.prod] backup: /var/backups/prod is a folder on the server's own disk"), "{e}");
        let e = refused(&prod("backup = \"https://acme.com/backups\""));
        assert!(e.contains("[env.prod] backup: https://acme.com/backups is not a bucket"), "{e}");
        let e = refused(&prod("backup = { to = \"s3://b/p\", retention_days = 0 }"));
        assert!(e.contains("retention_days = 0 keeps no run"), "{e}");
        let e = refused(&prod("backup = { to = \"s3://b/p\", schedule = \"yesterday\" }"));
        assert!(e.contains("[env.prod] backup: SCHEDULE"), "{e}");
        let e = refused("[project]\nname = \"s\"\n[env.prod]\nbackup = \"s3://b/p\"\nclone = \"test\"\n");
        assert!(e.contains("this environment is a clone"), "{e}");
        let e = refused("[project]\nname = \"s\"\nschemas = [\"sales\"]\n[env.prod]\nbackup = \"s3://b/p\"\n");
        assert!(e.contains("a backup copies the whole database"), "{e}");
        let e = refused("[project]\nname = \"s\"\n[branch]\nbackup = \"s3://b/p\"\n");
        assert!(e.contains("[branch] describes many databases, so it takes no backup"), "{e}");
        let e = refused(&prod("backup = { to = \"s3://b/p\", schedul = \"5 minutes\" }"));
        assert!(e.contains("did you mean schedule?"), "{e}");
        assert_eq!(crate::codes::of(&read(&prod("backup = \"/var/backups/prod\"")).err().unwrap()), "22023");
    }

    #[test]
    fn the_acme_file_of_the_design_reads_with_its_unbuilt_keys_left_out() {
        let acme = "[project]\nname = \"finance\"\n\n[branch]                                   # own copies and pull request copies\nserver = \"https://dev.acme.com\"\nclone = \"prod\"\n\n[env.dev]\nserver = \"https://dev.acme.com\"\nclone = \"prod\"\nprotected = true\n\n[env.test]\nserver = \"https://pre.acme.com\"\nclone = \"prod\"\nprotected = true\n\n[env.uat]\nserver = \"https://pre.acme.com\"\nclone = \"prod\"\nprotected = true\n\n[env.prod]\nserver = \"https://data.acme.com\"\nprotected = true\nattach.erp = { url = \"s3://acme-onprem/erp\", read_only = true }\n";
        let t = toml(acme);
        assert_eq!(t.env.len(), 4);
        assert!(t.env["prod"].attach.contains_key("erp"));
        assert_eq!(clone_of(&t, "feature"), Some("prod".into()));
    }
}
