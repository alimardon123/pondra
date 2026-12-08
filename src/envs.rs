//! A project's environments and branches, as its pondra.toml says them: which database each is, what a branch's
//! database is made from, and the server it is on. One definition for every door that makes a branch's database:
//! `pondra branch` and `pondra apply` on the command line (`project.rs`, `ci.rs`), and the console's `git_checkout`
//! of a branch (`git.rs`, W24), so a branch is the same pair of a Git branch and a database whichever door starts it.
use anyhow::{ensure, Result};
use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Deserialize, Default)]
pub(crate) struct Toml {
    #[serde(default)]
    pub(crate) project: Section,
    #[serde(default)]
    pub(crate) env: BTreeMap<String, Env>,
    #[serde(default)]
    pub(crate) secrets: BTreeMap<String, String>, // a `$name` → `env:VARIABLE`, read on the applying machine
}

#[derive(Deserialize, Default)]
pub(crate) struct Section {
    #[serde(default)]
    pub(crate) server: Option<String>, // the server the project's databases are on, unless an environment says
}

#[derive(Deserialize, Default, Clone)]
pub(crate) struct Env {
    #[serde(default)]
    pub(crate) url: Option<String>,
    #[serde(default)]
    pub(crate) lake: Option<String>,
    #[serde(default)]
    pub(crate) server: Option<String>, // the server this environment's database is on (ADR-058)
    #[serde(default, alias = "base")]
    pub(crate) clone: Option<String>, // made from this database when it isn't there (and by --fresh)
    #[serde(default)]
    pub(crate) protected: bool, // its objects change only by an apply: `pondra apply --watch` never applies here
}

/// This machine's own database: the lake in the project's `lake/` folder, which `pondra` opens as its shell
/// there, unless `[env.local]` gives a lake, url or server. No server: `pondra apply local --watch` on a laptop.
pub(crate) const LOCAL: &str = "local";

/// A database's name as SQL takes it: `pr-123` and `feature/x` become `pr_123` and `feature_x`.
pub(crate) fn database(name: &str) -> String {
    let n: String = name.to_lowercase().chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).collect();
    if n.starts_with(|c: char| c.is_ascii_digit()) { format!("_{n}") } else { n }
}

/// Is `env` a branch: a name pondra.toml doesn't declare, or `dev` (whose section is every branch's).
pub(crate) fn is_branch(toml: &Toml, env: &str) -> bool {
    env == "dev" || !toml.env.contains_key(env)
}

/// The pondra.toml section that describes an environment's database: its own, or [env.dev] for a branch.
fn section_of<'a>(toml: &'a Toml, env: &str) -> Option<&'a Env> {
    toml.env.get(if is_branch(toml, env) { "dev" } else { env })
}

/// The database `env` is made from when it isn't there: its `clone`; a branch's is [env.dev]'s clone,
/// else prod. None for a database of its own (prod), which an apply makes empty on its server.
pub(crate) fn clone_of(toml: &Toml, env: &str) -> Option<String> {
    let src = match is_branch(toml, env) {
        true => toml.env.get("dev").and_then(|e| e.clone.clone()).unwrap_or_else(|| "prod".into()),
        false => toml.env.get(env)?.clone.clone()?,
    };
    // (a database is not a clone of itself: an undeclared prod is its own database)
    (database(env) != database(&src)).then_some(src)
}

/// The server `env`'s database is on, without a trailing slash: its own `server` (a branch's is
/// [env.dev]'s), else the project's.
pub(crate) fn server_of(toml: &Toml, env: &str) -> Option<String> {
    section_of(toml, env).and_then(|e| e.server.clone()).or_else(|| toml.project.server.clone()).map(|s| s.trim_end_matches('/').to_string())
}

/// Is `db` the database of an environment pondra.toml declares? dev is every branch's section, not one.
pub(crate) fn declared(toml: &Toml, db: &str) -> bool {
    toml.env.keys().any(|e| e.as_str() != "dev" && database(e) == db)
}

/// The database a branch named `name` is. Refused when the name is no branch's: git's main lines, prod,
/// and the environments pondra.toml declares.
pub(crate) fn branch_db(toml: &Toml, name: &str) -> Result<String> {
    let db = database(name);
    ensure!(!matches!(db.as_str(), "main" | "master"), "{name} is git's main line, not a branch: git switch -c a-branch, then pondra branch a-branch");
    ensure!(db != "prod" && db != LOCAL && !declared(toml, &db), "{name} is an environment in pondra.toml, not a branch: pondra apply {name}");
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
/// is: both names as SQL takes them (`database`), whatever pondra.toml or a branch's name holds.
pub(crate) fn made_from(db: &str, from: &str) -> String {
    format!("CREATE DATABASE IF NOT EXISTS {} CLONE {}", database(db), database(from))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn toml(text: &str) -> Toml {
        toml::from_str(text).unwrap()
    }

    #[test]
    fn a_branchs_database_is_its_name_made_from_devs_clone_else_prod() {
        let bare = toml("[project]\n");
        assert_eq!(branch_database(&bare, "feature/x"), Some(("feature_x".into(), "prod".into())));
        assert_eq!(branch_database(&bare, "dev"), Some(("dev".into(), "prod".into())), "dev is every branch's section, and a branch");
        let made = toml("[env.dev]\nclone = \"staging\"\n[env.test]\nclone = \"prod\"\n");
        assert_eq!(branch_database(&made, "pr-12"), Some(("pr_12".into(), "staging".into())));
        for name in ["main", "master", "prod", "local", "test"] {
            assert_eq!(branch_database(&made, name), None, "{name}: no branch's");
        }
        assert_eq!(made_from("pr-12", "Prod; DROP DATABASE prod"), "CREATE DATABASE IF NOT EXISTS pr_12 CLONE prod__drop_database_prod", "names as SQL takes them, nothing more");
    }
}
