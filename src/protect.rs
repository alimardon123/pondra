//! Protected databases (ADR-058, step 3). `ALTER DATABASE db SET (protected = true)` marks a database
//! whose project objects change only through an apply: what a project's last finished apply declared
//! (`applies::declared`) is refused by name, unless an apply is making it (`APPLYING`). Rows, people
//! and objects no project declared stay as they were, in the project's schema too. A branch isn't
//! protected: its `z/` keys are never copied (`branch::make`). Lifting it is an admin's statement,
//! written to `pondra.audit` (class `role`) and shown in `pondra.databases` until it is set again.
use crate::ddl::{self, Ddl};
use crate::store::{json, Lake};
use crate::write::Stmt;
use anyhow::{bail, ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Where the protection is kept: under `z/`, which a branch never copies.
pub const KEY: &str = "z/protect";

/// The protection's record in the catalog (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: KEY, owner: "protect", holds: "what the lake is protected against, and until when" }];

/// The protection says who may change what (only an apply a project's objects), and a protected database writes its row
/// writes to the audit log (`audit::writes`): a change to it moves the catalog's rights version (`records::Rights`).
pub const RIGHTS: &[&str] = &[KEY];

/// A database's protection, and its last change: when, and by whom. An approval (E3) is its own setting beside it, with
/// its own stamp: `protected` keeps its meaning alone, and a protection written before the approval reads as it did.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Protection {
    pub protected: bool,
    pub at_ms: u64,
    pub by: String,
    /// A project's plan waits for an APPROVE holder before an apply makes it (`applies::keep`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub approval: bool,
    /// Whether whoever applied a plan may approve it too (`self_approval = false` says no). Unset: yes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub self_approval: Option<bool>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub approval_at_ms: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub approval_by: String,
}

fn is_zero(n: &u64) -> bool { *n == 0 }

impl Protection {
    /// May whoever applied a plan approve it too (`self_approval`: unset is yes)?
    pub fn self_approval_allowed(&self) -> bool { self.self_approval != Some(false) }
}

tokio::task_local! {
    /// Set by an apply around its statements: a project's objects may change while it runs.
    pub static APPLYING: ();
}

/// Whether an apply is making the project true in this task (its statements, and a Python procedure's
/// calls back while it runs: `auth::lend`). A procedure started with `pondra.start` is not: it would
/// outlive the apply, so it has no exemption (`routines::start` refuses to start one).
pub fn applying() -> bool { APPLYING.try_with(|_| ()).is_ok() }

pub async fn of(lake: &Lake) -> Result<Option<Protection>> { lake.cat.get(KEY).await }

/// Whether the database is protected: by `protected`, or by an approval, which protects it too (E3, so a direct statement and
/// the audit follow it as they do a protection).
pub async fn protected(lake: &Lake) -> Result<bool> { Ok(of(lake).await?.is_some_and(|p| p.protected || p.approval)) }

/// Whether the database waits for approvals (`approval`, its own setting: `protected` alone never waits).
pub async fn approval(lake: &Lake) -> Result<bool> { Ok(of(lake).await?.is_some_and(|p| p.approval)) }

/// `ALTER DATABASE db SET (protected = on)`: run on db's own leader, under its lock (`ddl::carry_out`). The approval, its stamp
/// and its self-approval stay as they are; an approval on keeps the protection on (lift it first).
pub async fn set(lake: &Lake, database: &str, on: bool, by: &str) -> Result<Value> {
    let here = ddl::lake_name(lake);
    ensure!(database == here, crate::codes::coded("0A000", format!("this is the database {here}: run ALTER DATABASE {database} SET (protected = …) on {database}")));
    let current = of(lake).await?.unwrap_or_default();
    if !on && current.approval {
        return Err(crate::codes::coded("42501", format!("permission denied: {database} waits for approvals, so its protection stays: lift the approval first (ALTER DATABASE {database} SET (approval = false))")));
    }
    if !on && !current.protected {
        return Ok(j!({"database": database, "protected": false, "unchanged": true})); // (nothing to lift)
    }
    let now = Protection { protected: on, at_ms: crate::log::now_ms(), by: by.to_string(), ..current };
    lake.cat.commit(vec![(KEY.to_string(), json(&now))], &[]).await?;
    Ok(j!({"database": database, "protected": on}))
}

/// `ALTER DATABASE db SET (approval = on | off)` and `SET (self_approval = on | off)`: run on db's own leader, under its lock,
/// as `set` is. Turning the approval on raises the lake's format once (`format::APPROVAL`): a node from before reads the lake's
/// protection without it, and so would let a project's plan through unapproved. Each setting keeps the other's fields.
pub async fn set_approval(lake: &Lake, database: &str, on: Option<bool>, own: Option<bool>, by: &str) -> Result<Value> {
    let here = ddl::lake_name(lake);
    ensure!(database == here, crate::codes::coded("0A000", format!("this is the database {here}: run ALTER DATABASE {database} SET (approval = …) on {database}")));
    let mut now = of(lake).await?.unwrap_or_default();
    if on == Some(true) && !now.approval {
        crate::format::require(lake, crate::format::APPROVAL, "an approval: a plan that waits for one").await.map_err(|e| crate::codes::coded("0A000", format!("{e:#}")))?;
    }
    if let Some(on) = on.filter(|on| *on != now.approval) {
        now.approval = on;
        now.approval_at_ms = crate::log::now_ms();
        now.approval_by = by.to_string();
    }
    if let Some(own) = own {
        now.self_approval = Some(own);
    }
    lake.cat.commit(vec![(KEY.to_string(), json(&now))], &[]).await?;
    Ok(j!({"database": database, "approval": now.approval, "self_approval": now.self_approval_allowed()}))
}

/// Who a protection change is made by, when the statement doesn't say (`pondra.databases`): `asker`, the name of who
/// sends it (none: the node's own, "admin").
pub fn stamp(d: &mut Ddl, asker: &str) {
    if let Ddl::Protect { by, .. } | Ddl::Approval { by, .. } = d {
        if by.is_empty() {
            *by = if asker.is_empty() { "admin".into() } else { asker.to_string() };
        }
    }
}

/// Where a statement comes in (`write::on_node_listed`): stamps a protection change with who makes
/// it (`asker`, its sender's name), and refuses a change to a project's object in a protected database.
pub async fn door(lake: &Lake, mut stmt: Stmt, asker: &str) -> Result<Stmt> {
    if let Stmt::Ddl(ds) = &mut stmt {
        ds.iter_mut().for_each(|d| stamp(d, asker));
    }
    for t in touched(&stmt) {
        check(lake, t).await?;
    }
    Ok(stmt)
}

/// The same refusal for one statement sent straight to the cluster's door (`peers::ddl`).
pub async fn check_ddl(lake: &Lake, d: &Ddl) -> Result<()> {
    for t in ddl_touches(d) {
        check(lake, t).await?;
    }
    Ok(())
}

/// The same refusal for `POST /tables/{name}`, which may add columns to a table that is there.
pub async fn check_table(lake: &Lake, name: &str) -> Result<()> { check(lake, Touch::Object(name.to_string())).await }

/// What a change touches, by name.
enum Touch {
    Object(String),                         // a table, view, routine, secret or attachment
    Schema(String),                         // DROP SCHEMA: the schema, and what is in it
    Roles(Vec<String>),                     // a role altered or dropped, or granted to or revoked from
    Database(Option<String>, &'static str), // a database refreshed or dropped (None: this one)
}

/// The objects a statement changes, by the names `apply` keys them by (`status.rs` reads who changed what).
pub(crate) fn named(sql: &str) -> Vec<String> {
    let Some(stmt) = crate::write::parse(sql) else { return vec![] };
    touched(&stmt).into_iter().filter_map(|t| match t {
        Touch::Object(n) => {
            let (s, t) = crate::text::split(&n);
            Some(crate::text::join(s, t))
        }
        _ => None,
    }).collect()
}

/// What a statement changes. Rows, and what a session keeps, change no object.
fn touched(stmt: &Stmt) -> Vec<Touch> {
    match stmt {
        Stmt::Create(c) if c.temporary => vec![], // (a session's: `temp.rs`)
        Stmt::Create(c) => vec![Touch::Object(crate::text::object(&c.name))],
        Stmt::Define(t, _) | Stmt::AddColumn(t, ..) | Stmt::SetOptions(t, ..) | Stmt::AddKey(t, ..) | Stmt::AddFilled(t, ..) | Stmt::Retype(t, _) => vec![Touch::Object(t.clone())],
        Stmt::Ddl(ds) => ds.iter().flat_map(ddl_touches).collect(),
        Stmt::Insert(..) | Stmt::InsertInto(..) | Stmt::Update(..) | Stmt::Delete(..) | Stmt::Truncate(..) | Stmt::Merge(_) | Stmt::Invalid(_) | Stmt::Refused(..) | Stmt::CopyTo(..) | Stmt::CopyInto(..) | Stmt::TempView(..) | Stmt::TempSecret(..) | Stmt::TempRoutine(..) | Stmt::Theirs | Stmt::UndropFile(_) => vec![],
    }
}

/// What a statement the leader carries out changes, by name.
fn ddl_touches(d: &Ddl) -> Vec<Touch> {
    let object = |n: &str| vec![Touch::Object(n.to_string())];
    match d {
        Ddl::UndropKept { kind, name } if kind == "schema" => vec![Touch::Schema(name.clone())],
        Ddl::UndropKept { kind, .. } if kind == "database" => vec![], // (as a CREATE DATABASE: it changes nothing here)
        Ddl::DropTable { name, .. } | Ddl::Undrop { name } | Ddl::UndropKept { name, .. } | Ddl::Clone { name, .. } | Ddl::CreateView { name, .. } | Ddl::CreateExternal { name, .. }
        | Ddl::CreateMaterialized { name, .. } | Ddl::DropView { name, .. } | Ddl::Attach { name, .. } | Ddl::AttachAt { name, .. } | Ddl::Detach { name, .. } | Ddl::CreateRoutine { name, .. }
        | Ddl::DropRoutine { name, .. } | Ddl::CreateSecret { name, .. } | Ddl::AttachOutside { name, .. } | Ddl::DropSecret { name, .. } | Ddl::CreateTask { name, .. }
        | Ddl::DropTask { name, .. } | Ddl::AlterTask { name, .. } | Ddl::DetachView { name } | Ddl::SuspendView { name, .. } | Ddl::KeepView { name, .. } | Ddl::ViewFacts { view: name, .. } | Ddl::PlaceViewColumn { view: name, .. }
        | Ddl::FetchExtension { name, .. } | Ddl::InstallExtension { name, .. } | Ddl::UninstallExtension { name, .. } | Ddl::Entry { object: name, .. } | Ddl::GiveOut { name, .. } => object(name),
        Ddl::AlterColumn { table, .. } | Ddl::Constraint { table, .. } => object(table),
        Ddl::RenameTable { name, to, .. } => vec![Touch::Object(name.clone()), Touch::Object(to.clone())],
        Ddl::Swap { .. } => vec![], // (a swap changes what two tables hold, as writes do: a protected database allows it, and no definition changes)
        Ddl::ReplaceTable { name, .. } => object(name), // (a replace takes the table's place: its definition changes as a drop's does)
        Ddl::Replacing { name, then } => std::iter::once(Touch::Object(name.clone())).chain(ddl_touches(then)).collect(),
        Ddl::Staged { name, step, .. } => std::iter::once(Touch::Object(name.clone())).chain(match step { // (a swap or a drop changes `name`'s view, as a replace does)
            crate::ddl::Step::Make(then) => ddl_touches(then),
            crate::ddl::Step::Swap | crate::ddl::Step::Drop | crate::ddl::Step::Unmake { .. } => vec![],
        }).collect(),
        Ddl::Unless { then, .. } => ddl_touches(then),
        Ddl::Remade { views, .. } => views.iter().flat_map(ddl_touches).collect(),
        Ddl::Object(crate::objects::Op::OrAlterTable { name, .. }) => object(name),
        Ddl::Object(crate::objects::Op::Comment { .. }) | Ddl::About(_) | Ddl::Question(_) => vec![], // (a comment, what a column means, or a question it answers, changes no object's definition)
        Ddl::Uses { .. } => vec![], // (a workspace file's save: its uses are its text, no object's definition)
        Ddl::DropSchema { name, .. } => vec![Touch::Schema(name.clone())],
        Ddl::Refresh { database, .. } => vec![Touch::Database(database.clone(), "refreshed")],
        Ddl::SetLocation { database, .. } => vec![Touch::Database(Some(database.clone()), "moved")],
        Ddl::DropDatabase { name, .. } => vec![Touch::Database(Some(name.clone()), "dropped")],
        Ddl::Users(c) => users(c),
        // (none of these is a project's: `apply::head` refuses the kinds a project can't declare)
        Ddl::CreateSchema { .. } | Ddl::CreateDatabase { .. } | Ddl::Branch(_) | Ddl::Pin { .. } | Ddl::Unpin { .. } | Ddl::Apply { .. } | Ddl::ExecuteTask { .. } | Ddl::RefreshView { .. }
        | Ddl::RunLog | Ddl::AuditLog | Ddl::HistoryLog | Ddl::MonitorsLog | Ddl::Fed { .. } | Ddl::Shares(_) | Ddl::Sequence(_) | Ddl::Index(_) | Ddl::Type(_) | Ddl::Protect { .. } | Ddl::Binding { .. }
        | Ddl::Approval { .. } | Ddl::SchemaDefaults { .. } | Ddl::DatabaseDefaults { .. }
        | Ddl::BackupDatabase { .. } | Ddl::RestoreDatabase { .. } | Ddl::Backup(_) => vec![], // (a backup reads the database; a restore makes a new one)
    }
}

/// The objects a statement the leader carries out changes, by their names as it writes them (`attach_at::into`).
pub(crate) fn objects_named(d: &Ddl) -> Vec<String> {
    ddl_touches(d).into_iter().filter_map(|t| match t {
        Touch::Object(n) | Touch::Schema(n) => Some(n),
        Touch::Roles(_) | Touch::Database(..) => None,
    }).collect()
}

/// A role's change: the roles it names (people's membership and tokens are the environment admin's).
fn users(c: &crate::users::Change) -> Vec<Touch> {
    use crate::users::Change;
    match c {
        Change::Alter { name, .. } | Change::Drop { name, .. } => vec![Touch::Roles(vec![name.clone()])],
        Change::Grant { to: roles, .. } | Change::Revoke { from: roles, .. } => vec![Touch::Roles(roles.clone())],
        Change::Each { all } => all.iter().flat_map(users).collect(),
        Change::Stands(_) | Change::Create { .. } | Change::GrantRole { .. } | Change::RevokeRole { .. } | Change::CreateToken { .. } | Change::DropToken { .. }
        | Change::CreateProvider { .. } | Change::DropProvider { .. } => vec![],
    }
}

/// Refuses a change to what a project declares in a protected database (none while an apply runs).
async fn check(lake: &Lake, t: Touch) -> Result<()> {
    if applying() {
        return Ok(());
    }
    match t {
        Touch::Object(name) => check_object(lake, &name).await,
        Touch::Schema(name) => check_schema(lake, &name).await,
        Touch::Roles(roles) => check_roles(lake, &roles).await,
        Touch::Database(name, what) => check_database(lake, name, what).await,
    }
}

/// The database a name is in (its name, and the lake when it isn't this one) and the name inside it.
async fn place(lake: &Lake, name: &str) -> (String, Option<Arc<Lake>>, String) {
    let here = ddl::lake_name(lake);
    match ddl::resolve(lake, name).await {
        Ok((Some(other), local)) => (name.split('.').next().unwrap_or_default().to_string(), Some(other), local),
        Ok((None, local)) => (here, None, local),
        Err(_) => (here, None, name.to_string()), // (not a name here: taken as written, and the statement fails all the same)
    }
}

async fn check_object(lake: &Lake, name: &str) -> Result<()> {
    let (db, other, local) = place(lake, name).await;
    let target = other.as_deref().unwrap_or(lake);
    if !protected(target).await? {
        return Ok(());
    }
    let owned = owner(&crate::applies::declared(target).await?, |k, n| !matches!(k, "schema" | "role" | "grant") && n == local);
    refuse(owned, &db)
}

/// DROP SCHEMA: refused when the schema is a project's, or a project's object is in it.
async fn check_schema(lake: &Lake, schema: &str) -> Result<()> {
    if !protected(lake).await? {
        return Ok(());
    }
    let inside = format!("{schema}.");
    let owned = owner(&crate::applies::declared(lake).await?, |k, n| (k == "schema" && n == schema) || (!matches!(k, "role" | "grant") && n.starts_with(&inside)));
    refuse(owned, &ddl::lake_name(lake))
}

async fn check_roles(lake: &Lake, roles: &[String]) -> Result<()> {
    if !protected(lake).await? {
        return Ok(());
    }
    let declared = crate::applies::declared(lake).await?;
    for role in roles {
        refuse(owner(&declared, |k, n| makes_role(k, n, role)), &ddl::lake_name(lake))?;
    }
    Ok(())
}

/// A protected database isn't refreshed or dropped. `name` None is this database.
async fn check_database(lake: &Lake, name: Option<String>, what: &str) -> Result<()> {
    let here = ddl::lake_name(lake);
    let name = name.unwrap_or_else(|| here.clone());
    let other = if name == here { None } else { attached_as(lake, &name) };
    let db = match (name == here, &other) {
        (true, _) => lake,
        (false, Some(o)) => &**o,
        (false, None) => return Ok(()), // (not attached here: the statement says so)
    };
    if protected(db).await? {
        bail!("permission denied: database {name} is protected, so it isn't {what}: ALTER DATABASE {name} SET (protected = false) lifts it (an admin's)");
    }
    Ok(())
}

fn attached_as(lake: &Lake, name: &str) -> Option<Arc<Lake>> {
    lake.attached.read().unwrap().iter().find(|(n, _)| n == name).map(|(_, l)| l.clone())
}

/// The first declared key that `mine` says is a project's own, with its project's name.
fn owner(declared: &BTreeMap<String, String>, mine: impl Fn(&str, &str) -> bool) -> Option<(String, String)> {
    declared.iter().find(|(k, _)| {
        let (kind, name) = crate::applies::split_key(k.as_str());
        mine(kind, name)
    }).map(|(k, p)| (k.clone(), p.clone()))
}

/// Whether a project's key makes `role` one of its roles: declared (`role r`), or granted to (`grant … TO r`).
fn makes_role(kind: &str, name: &str, role: &str) -> bool {
    (kind == "role" && name == role) || (kind == "grant" && grantees(name).iter().any(|g| g == role))
}

/// The roles a project's grant names: the text after its last TO (`TO analyst, "Ann"`), as SQL names them.
fn grantees(grant: &str) -> Vec<String> {
    let Some(at) = grant.to_ascii_uppercase().rfind(" TO ") else { return vec![] };
    crate::text::items(&grant[at + 4..]).into_iter().map(crate::text::object_of).collect()
}

/// The refusal for a change to what `owned` names (its key and its project), in database `db`.
fn refuse(owned: Option<(String, String)>, db: &str) -> Result<()> {
    match owned {
        Some((key, project)) => bail!("permission denied: {key} is project {project}'s, and {db} is protected: change it in the project and apply it (or an admin lifts the protection: ALTER DATABASE {db} SET (protected = false))"),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn lake() -> std::sync::Arc<Lake> { Lake::open(&format!("memory://protect-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap() }

    /// `protected` and `approval` keep each other's fields, and the approval's own stamp is its own: a lifted protection
    /// is refused while an approval is on (E3, h).
    #[tokio::test]
    async fn protect_and_approval_keep_each_others_fields() {
        let lake = lake().await;
        let here = ddl::lake_name(&lake);
        set_approval(&lake, &here, Some(true), Some(false), "ann").await.unwrap();
        set(&lake, &here, true, "bo").await.unwrap();
        let p = of(&lake).await.unwrap().unwrap();
        assert!(p.protected && p.approval && !p.self_approval_allowed(), "both on, and self-approval off");
        assert_eq!((p.by.as_str(), p.approval_by.as_str()), ("bo", "ann"), "each keeps its own stamp");
        assert!(protected(&lake).await.unwrap() && approval(&lake).await.unwrap());
        let lifted = set(&lake, &here, false, "cy").await.err().expect("refused while the approval is on");
        assert_eq!(crate::codes::of(&lifted), "42501");
        set_approval(&lake, &here, Some(false), None, "ann").await.unwrap();
        set(&lake, &here, false, "cy").await.unwrap();
        let p = of(&lake).await.unwrap().unwrap();
        assert!(!p.protected && !p.approval && !p.self_approval_allowed(), "lifting one leaves the other's fields");
        assert_eq!(p.by, "cy");
        assert!(!protected(&lake).await.unwrap());
    }

    /// A protection written before the approval reads as it did: protected, no approval, self-approval allowed; and what
    /// it writes again has no approval keys in it.
    #[tokio::test]
    async fn a_protection_written_before_reads_the_same() {
        let lake = lake().await;
        lake.cat.commit(vec![(KEY.to_string(), json(&serde_json::json!({"protected": true, "at_ms": 5, "by": "ann"})))], &[]).await.unwrap();
        let p = of(&lake).await.unwrap().unwrap();
        assert!(p.protected && !p.approval && p.self_approval_allowed() && p.approval_by.is_empty());
        assert!(protected(&lake).await.unwrap() && !approval(&lake).await.unwrap());
        let back = serde_json::to_value(&p).unwrap();
        assert!(back.get("approval").is_none() && back.get("self_approval").is_none() && back.get("approval_at_ms").is_none(), "an unset setting is not written");
    }
}
