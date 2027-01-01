//! Protected databases (ADR-058, step 3). `ALTER DATABASE db SET (protected = true)` marks a database
//! whose project objects change only through an apply: what a project's last finished apply declared
//! (`applies::declared`) is refused by name, unless an apply is making it (`APPLYING`). Rows, people
//! and objects no project declared stay as they were, in the project's schema too. A branch isn't
//! protected: its `z/` keys are never copied (`branch::make`). Lifting it is an admin's statement,
//! written to `pondra.audit` (class `role`) and shown in `pondra.databases` until it is set again.
//!
//! And a project's fence (ADR-163, invariants 642 and 643): what a project with `[project] schemas` may change, checked for
//! every statement its apply or a task it made runs (`outside`).
use crate::ddl::{self, Ddl};
use crate::store::{json, Lake};
use crate::write::Stmt;
use anyhow::{bail, ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::{BTreeMap, BTreeSet};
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

/// Where a statement comes in (`write::on_node_listed`): refuses what is outside its asker's fence, stamps a protection change
/// with who makes it (`by`, its sender) and a task with its fence, and refuses a change to a project's object in a protected
/// database.
pub async fn door(lake: &Lake, mut stmt: Stmt, by: &crate::auth::Principal) -> Result<Stmt> {
    if let Some(f) = by.scope.fence() {
        outside(lake, &stmt, f).await?;
    }
    if let Stmt::Ddl(ds) = &mut stmt {
        ds.iter_mut().for_each(|d| {
            stamp(d, &by.name);
            fence_tasks(d, by.scope.fence());
        });
    }
    for t in touched(&stmt) {
        check(lake, t).await?;
    }
    Ok(stmt)
}

// ---------------------------------------------------------------- a project's fence

/// What a project with `[project] schemas` may change (ADR-163): the objects and rows of its schemas. It goes with the scope of
/// whoever its apply runs as (`rights::Scope::fenced`), and with each task the apply makes (`runs::Task::fence`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Fence {
    pub project: String,
    pub schemas: Vec<String>,
    /// The keys (`role r`, `secret s`, `attach a`) of what the project declares that is in no schema.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub own: BTreeSet<String>,
}

impl Fence {
    /// Is `name`, as the catalog names it (`t`, `s.t`), in one of its schemas? Another database's (`l.s.t`) never is.
    pub fn holds(&self, name: &str) -> bool {
        let (schema, own) = crate::text::split(name);
        !own.contains('.') && self.lists(schema)
    }

    fn lists(&self, schema: &str) -> bool { self.schemas.iter().any(|s| s == schema) }

    /// What a task made under it keeps: not `own`, which is that apply's alone (a task makes no role, secret or attachment).
    pub fn for_a_task(&self) -> Fence { Fence { own: BTreeSet::new(), ..self.clone() } }

    /// Why it may not change `what`.
    pub fn words(&self, what: &str) -> String {
        format!("permission denied: project {} works in {} ([project] schemas), so it may not change {what}", self.project, self.schemas.join(", "))
    }

    /// `words`, as every door refuses it.
    pub fn refused(&self, what: &str) -> anyhow::Error { crate::codes::coded("42501", self.words(what)) }
}

/// What a statement changes, as a fence judges it.
enum In {
    Name(String),        // an object in a schema, as the statement names it
    Schema(String),      // a schema itself
    Kept(String),        // what has no schema, by its key: the project's own, or not its to change
    Role(String),        // the same, of a role; a user is never a project's
    Admin(&'static str), // never a project's
}

/// Refuses (42501) what `stmt` changes outside `fence`, by its name. Each name is placed as the statement's own path places it
/// (`ddl::resolve`); one that names nothing here is judged as it is written.
pub async fn outside(lake: &Lake, stmt: &Stmt, fence: &Fence) -> Result<()> {
    if crate::temp::own(stmt) {
        return Ok(()); // (the session's own tables and views)
    }
    for p in places(stmt) {
        let (ok, what) = match p {
            In::Name(n) => (inside(lake, &n, fence).await, n),
            In::Schema(s) => (fence.lists(&s), format!("schema {s}")),
            In::Kept(k) => (fence.own.contains(&k), format!("{k}, which it doesn't declare")),
            In::Role(r) => {
                // (`CREATE ROLE IF NOT EXISTS ann` declares a role where a user has the name: she is still an admin's to drop)
                let user = lake.cat.get::<crate::users::User>(&crate::users::user_key(&r)).await?.is_some_and(|u| u.login || u.superuser);
                (!user && fence.own.contains(&format!("role {r}")), format!("role {r}, which it doesn't declare"))
            }
            In::Admin(what) => (false, format!("{what}: that is an admin's")),
        };
        if !ok {
            return Err(fence.refused(&what));
        }
    }
    // (an enforced key changes the table it names too: it refuses that one's deletes, and marks it, `links::marked`)
    for (_, k) in crate::constraints::links_made(lake, stmt).await?.iter().filter(|(_, k)| k.is_held_link()) {
        let Some((parent, _)) = &k.references else { continue };
        if !inside(lake, parent, fence).await {
            return Err(fence.refused(&format!("{parent}, whose deletes an enforced FOREIGN KEY can refuse (write it NOT ENFORCED)")));
        }
    }
    Ok(())
}

/// Is `name`, as a statement says it, in one of `fence`'s schemas?
pub(crate) async fn inside(lake: &Lake, name: &str, fence: &Fence) -> bool {
    match ddl::resolve(lake, name).await {
        Ok((other, local)) => other.is_none() && fence.holds(&local),
        // (a schema this plan has yet to make, or none: `lake.sales.t` is `sales.t`, and any other three-part name is another's)
        Err(_) => fence.holds(name.strip_prefix(&format!("{}.", ddl::lake_name(lake))).filter(|n| n.contains('.')).unwrap_or(name)),
    }
}

/// `to`, as a rename of `name` reads it: a bare one is in the old name's schema (`ddl::rename_names`).
pub(crate) fn beside(name: &str, to: &str) -> String {
    match name.rsplit_once('.') {
        Some((schema, _)) if !to.contains('.') => format!("{schema}.{to}"),
        _ => to.to_string(),
    }
}

/// Every table a statement writes, and everything it defines. (No `_` arm, nor in `ddl_places`: a new statement doesn't build
/// until it is placed.)
fn places(stmt: &Stmt) -> Vec<In> {
    match stmt {
        Stmt::Create(c) => vec![In::Name(crate::text::object(&c.name))],
        Stmt::Insert(t, _) | Stmt::InsertInto(t, ..) | Stmt::CopyInto(t, ..) | Stmt::Update(t, ..) | Stmt::Delete(t, _) | Stmt::Define(t, _) | Stmt::AddColumn(t, ..)
        | Stmt::SetOptions(t, ..) | Stmt::AddKey(t, ..) | Stmt::AddFilled(t, ..) | Stmt::Retype(t, _) => vec![In::Name(t.clone())],
        Stmt::Truncate(tables, _) => tables.iter().cloned().map(In::Name).collect(),
        Stmt::Merge(m) => vec![In::Name(m.target.clone())],
        Stmt::Ddl(ds) => ds.iter().flat_map(ddl_places).collect(),
        // (files, the session's own, and what is refused as it is written)
        Stmt::CopyTo(..) | Stmt::Theirs | Stmt::UndropFile(_) | Stmt::TempView(..) | Stmt::TempSecret(..) | Stmt::TempRoutine(..) | Stmt::Invalid(_) | Stmt::Refused(..) => vec![],
    }
}

/// `ddl_touches` is what a protected database guards, which lets a swap, a comment, a sequence and an index through on purpose:
/// a fence asks where each is.
fn ddl_places(d: &Ddl) -> Vec<In> {
    let one = |n: &str| vec![In::Name(n.to_string())];
    let two = |a: &str, b: &str| vec![In::Name(a.to_string()), In::Name(b.to_string())];
    let kept = |kind: &str, n: &str| vec![In::Kept(format!("{kind} {n}"))];
    match d {
        Ddl::DropTable { name, .. } | Ddl::Undrop { name } | Ddl::Clone { name, .. } | Ddl::CreateView { name, .. } | Ddl::CreateExternal { name, .. } | Ddl::CreateMaterialized { name, .. }
        | Ddl::DropView { name, .. } | Ddl::DetachView { name } | Ddl::SuspendView { name, .. } | Ddl::KeepView { name, .. } | Ddl::RefreshView { name } | Ddl::ViewFacts { view: name, .. }
        | Ddl::PlaceViewColumn { view: name, .. } | Ddl::Constraint { table: name, .. } | Ddl::GiveOut { name, .. } | Ddl::CreateRoutine { name, .. } | Ddl::DropRoutine { name, .. }
        | Ddl::CreateTask { name, .. } | Ddl::DropTask { name, .. } | Ddl::ExecuteTask { name, .. } | Ddl::AlterTask { name, .. } | Ddl::Object(crate::objects::Op::OrAlterTable { name, .. }) => one(name),
        Ddl::AlterColumn { table, change: ddl::Change::Identity { sequence: Some(s), .. }, .. } => two(table, s), // (SEQUENCE NAME: it makes that one)
        Ddl::AlterColumn { table, .. } => one(table),
        Ddl::RenameTable { name, to, .. } => two(name, &beside(name, to)),
        Ddl::Swap { name, with } => two(name, with),
        Ddl::ReplaceTable { name, staged, .. } => two(name, staged),
        Ddl::Unless { then, .. } => ddl_places(then),
        Ddl::Replacing { name, then } | Ddl::Staged { name, step: ddl::Step::Make(then), .. } => one(name).into_iter().chain(ddl_places(then)).collect(),
        Ddl::Staged { name, step: ddl::Step::Swap | ddl::Step::Drop | ddl::Step::Unmake { .. }, .. } => one(name),
        Ddl::Remade { views } => views.iter().flat_map(ddl_places).collect(),
        Ddl::UndropKept { kind, name } | Ddl::Object(crate::objects::Op::Comment { kind, name, .. }) => of_kind(kind, name),
        Ddl::About(c) => match (c.on, &c.kind) {
            (crate::about::On::Schema, _) => vec![In::Schema(c.name.clone())],
            (crate::about::On::Other, kind) => of_kind(kind.as_deref().unwrap_or_default(), &c.name),
            _ => one(&c.name),
        },
        Ddl::Question(c) if c.on == crate::about::On::Schema => vec![In::Schema(c.name.clone())],
        Ddl::Question(c) => one(&c.name),
        Ddl::Sequence(c) => match c {
            crate::seq::Change::Create { name, .. } | crate::seq::Change::Alter { name, rename: None, .. } | crate::seq::Change::Own { name, by: None, .. } => one(name),
            crate::seq::Change::Alter { name, rename: Some(to), .. } => two(name, &beside(name, to)),
            crate::seq::Change::Own { name, by: Some((table, _)), .. } => two(name, table),
            crate::seq::Change::Drop { names, .. } => names.iter().cloned().map(In::Name).collect(),
        },
        Ddl::Index(c) => match c {
            crate::index::Change::Create { name, table, .. } => two(table, &beside(table, name.as_deref().unwrap_or("index"))), // (one with no name takes the table's)
            crate::index::Change::Put { name, index } => two(&index.table, name),
            crate::index::Change::Rename { name, to, .. } => two(name, &beside(name, to)),
            crate::index::Change::Drop { names, .. } => names.iter().cloned().map(In::Name).collect(),
            crate::index::Change::Rebuild { name, .. } => one(name), // (an index is in its table's schema, by its own name as by its table's)
        },
        Ddl::Type(c) => match c {
            crate::types::Change::Create { name, .. } | crate::types::Change::Add { name, .. } => one(name),
            crate::types::Change::Rename { name, to } => two(name, &beside(name, to)),
            crate::types::Change::Drop { names, .. } => names.iter().cloned().map(In::Name).collect(),
        },
        Ddl::CreateSchema { name, .. } | Ddl::DropSchema { name, .. } | Ddl::SchemaDefaults { name, .. } => vec![In::Schema(name.clone())],
        Ddl::Attach { name, .. } | Ddl::AttachOutside { name, .. } | Ddl::AttachAt { name, .. } | Ddl::Detach { name, .. } => kept("attach", name),
        Ddl::CreateSecret { name, .. } | Ddl::DropSecret { name, .. } => kept("secret", name),
        Ddl::Users(c) => user_places(c),
        Ddl::UsersEach(all) => all.iter().flat_map(user_places).collect(),
        Ddl::Shares(_) => vec![In::Admin("a share")],
        Ddl::FetchExtension { .. } | Ddl::InstallExtension { .. } | Ddl::UninstallExtension { .. } | Ddl::Entry { .. } => vec![In::Admin("an extension or what one adds")],
        Ddl::CreateDatabase { .. } | Ddl::DropDatabase { .. } | Ddl::Branch(_) | Ddl::Pin { .. } | Ddl::Unpin { .. } | Ddl::Refresh { .. } | Ddl::SetLocation { .. } | Ddl::BackupDatabase { .. }
        | Ddl::RestoreDatabase { .. } | Ddl::Backup(_) | Ddl::Protect { .. } | Ddl::Approval { .. } | Ddl::Binding { .. } | Ddl::DatabaseDefaults { .. } => vec![In::Admin("a database")],
        Ddl::Apply { .. } | Ddl::RunLog | Ddl::AuditLog | Ddl::HistoryLog | Ddl::MonitorsLog | Ddl::Fed { .. } | Ddl::Uses { .. } => vec![], // (the node's own records)
    }
}

/// Where an object of `kind`, as SQL words it, is: a comment's or an UNDROP's. A kind no project places is an admin's.
fn of_kind(kind: &str, name: &str) -> Vec<In> {
    vec![match (kind, crate::objects::kind(kind).map(|k| k.family)) {
        ("column", _) => In::Name(name.rsplit_once('.').map_or(name, |(table, _)| table).to_string()),
        ("role", _) => In::Role(name.to_string()),
        (_, Some("relation" | "routine" | "task" | "type")) => In::Name(name.to_string()),
        (_, Some("schema")) => In::Schema(name.to_string()),
        (_, Some("secret")) => In::Kept(format!("secret {name}")),
        _ => In::Admin("an object of this kind"),
    }]
}

/// A role of the project's own, and grants on what is in its schemas, to any role.
fn user_places(c: &crate::users::Change) -> Vec<In> {
    use crate::users::{Change, On};
    vec![match c {
        Change::Stands(_) => return vec![], // (it changes no right: the leader answers whether it stands already)
        Change::Create { name, login: false, superuser: false, .. } | Change::Drop { name, .. } => In::Role(name.clone()),
        Change::Grant { on, database: None, .. } | Change::Revoke { on, database: None, .. } => match on {
            On::Table(t) => In::Name(t.clone()),
            On::Schema(s) => In::Schema(s.clone()),
            On::Object { kind, name } if kind == crate::pg_roles::SEQUENCE => match name.strip_suffix(".*") {
                Some(s) => In::Schema(s.to_string()),
                None => In::Name(name.clone()),
            },
            On::Lake | On::Secret(_) | On::Database(_) | On::Object { .. } => In::Admin("who may use more than a table or a schema"),
        },
        Change::Grant { .. } | Change::Revoke { .. } | Change::Create { .. } | Change::Alter { .. } | Change::GrantRole { .. } | Change::RevokeRole { .. } | Change::CreateToken { .. }
        | Change::DropToken { .. } | Change::CreateProvider { .. } | Change::DropProvider { .. } => In::Admin("a user, a membership or a sign-in"),
    }]
}

/// A task keeps the fence it is made with (invariant 643), as its maker's scope has it: never as its request says.
fn fence_tasks(d: &mut Ddl, fence: Option<&Fence>) {
    match d {
        Ddl::CreateTask { task, .. } => task.fence = fence.map(Fence::for_a_task),
        Ddl::Unless { then, .. } => fence_tasks(then, fence),
        _ => {}
    }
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
        Ddl::UsersEach(all) => all.iter().flat_map(users).collect(),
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
    (kind == "role" && name == role) || (kind == "grant" && crate::pg_roles::grants_to(name).iter().any(|g| g == role))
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

    /// What each statement changes, inside a project's schemas and outside (ADR-163, invariant 642): each group has one of both.
    #[tokio::test]
    async fn a_fence_holds_every_statement() {
        let lake = lake().await;
        for s in ["sales", "finance"] { // (`sales_raw` isn't made yet: its names are judged as they are written)
            lake.cat.commit(vec![(ddl::schema_key(s), json(&ddl::Schema::default()))], &[]).await.unwrap();
        }
        let here = ddl::lake_name(&lake);
        let fence = Fence { project: "sales".into(), schemas: vec!["sales".into(), "sales_raw".into()], own: ["role bi", "secret s3", "attach ref"].iter().map(|s| s.to_string()).collect() };
        let said = |sql: String| {
            let (lake, fence) = (lake.clone(), fence.clone());
            async move {
                let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: no statement"));
                assert!(!matches!(stmt, Stmt::Invalid(_) | Stmt::Refused(..)), "{sql}: doesn't read");
                outside(&lake, &stmt, &fence).await.map_err(|e| {
                    assert_eq!(crate::codes::of(&e), "42501", "{sql}");
                    e.to_string()
                })
            }
        };
        // (each with `S` the schema: `sales` is let through, `finance` and none are refused)
        for sql in [
            "INSERT INTO S.t VALUES (1)",
            "INSERT INTO S.t (a) VALUES (1)",
            "UPDATE S.t SET a = 1",
            "DELETE FROM S.t",
            "TRUNCATE S.t",
            "MERGE INTO S.t USING sales.u ON t.a = u.a WHEN MATCHED THEN DELETE",
            "COPY INTO S.t FROM 'x.csv'",
            "CREATE TABLE S.t (a int)",
            "CREATE TABLE S.t AS SELECT 1 a",
            "ALTER TABLE S.t ADD COLUMN b int",
            "ALTER TABLE S.t DROP COLUMN b",
            "ALTER TABLE S.t SET (ttl = 'a:60')",
            "ALTER TABLE S.t ADD PRIMARY KEY (a)",
            "ALTER TABLE S.t ALTER COLUMN a TYPE bigint",
            "ALTER TABLE S.t RENAME TO u",
            "ALTER TABLE S.t SWAP WITH sales.u",
            "ALTER TABLE sales.u SWAP WITH S.t",
            "DROP TABLE S.t",
            "UNDROP TABLE S.t",
            "UNDROP VIEW S.v",
            "CREATE TABLE S.t CLONE finance.u",
            "CREATE VIEW S.v AS SELECT * FROM finance.t",
            "CREATE OR REPLACE VIEW S.v AS SELECT 1 a",
            "DROP VIEW S.v",
            "CREATE MATERIALIZED VIEW S.v AS SELECT a, count(*) n FROM sales.t GROUP BY a",
            "CREATE MACRO S.f(x) AS x + 1",
            "DROP MACRO S.f",
            "CREATE TASK S.k SCHEDULE '1 hour' AS SELECT 1",
            "CREATE TASK IF NOT EXISTS S.k SCHEDULE '1 hour' AS SELECT 1",
            "ALTER TASK S.k SUSPEND",
            "DROP TASK S.k",
            "CREATE SEQUENCE S.s",
            "ALTER SEQUENCE S.s RESTART WITH 1",
            "ALTER SEQUENCE sales.s OWNED BY S.t.a",
            "DROP SEQUENCE S.s",
            "CREATE INDEX i ON S.t (a)",
            "DROP INDEX S.i",
            "REINDEX TABLE S.t",
            "REINDEX INDEX CONCURRENTLY S.i",
            "CREATE TYPE S.mood AS ENUM ('a')",
            "DROP TYPE S.mood",
            "CREATE SCHEMA S",
            "DROP SCHEMA S",
            "COMMENT ON TABLE S.t IS 'x'",
            "COMMENT ON COLUMN S.t.a IS 'x'",
            "COMMENT ON SCHEMA S IS 'x'",
            "GRANT SELECT ON S.t TO ann",
            "REVOKE SELECT ON S.t FROM ann",
            "GRANT SELECT ON SCHEMA S TO ann",
            "GRANT SELECT ON sales.u, S.t TO ann",
            // (the table an enforced key names: its deletes are held to it)
            "CREATE TABLE sales.t (a int REFERENCES S.u)",
            "CREATE TABLE IF NOT EXISTS sales.t (a int, FOREIGN KEY (a) REFERENCES S.u (a))",
            "CREATE OR ALTER TABLE sales.t (a int REFERENCES S.u)",
            "ALTER TABLE sales.t ADD FOREIGN KEY (a) REFERENCES S.u (a)",
            "ALTER TABLE sales.t ADD CONSTRAINT k FOREIGN KEY (a) REFERENCES S.u NOT VALID",
        ] {
            let of = |s: &str| sql.replace("S.", &format!("{s}.")).replace("SCHEMA S", &format!("SCHEMA {s}"));
            assert_eq!(said(of("sales")).await, Ok(()), "{sql}");
            let told = said(of("finance")).await.expect_err(sql);
            assert!(told.starts_with("permission denied: project sales works in sales, sales_raw ([project] schemas), so it may not change ") && told.contains("finance"), "{told}");
            if !sql.contains("SCHEMA S") && !sql.contains("OWNED BY") {
                assert!(said(sql.replace("S.", "")).await.is_err(), "{sql}: public isn't listed");
            }
        }
        // A key that is only counted holds nothing back, so it may name another's table, until an ALTER enforces it or a clone takes one.
        for sql in ["CREATE TABLE sales.t (a int REFERENCES finance.u NOT ENFORCED)", "ALTER TABLE sales.t ADD FOREIGN KEY (a) REFERENCES finance.u NOT ENFORCED"] {
            assert_eq!(said(sql.to_string()).await, Ok(()), "{sql}");
        }
        for (table, parent, enforced) in [("sales.child", "finance.u", false), ("sales.near", "sales.u", false), ("finance.child", "finance.u", true)] {
            use crate::table_record::{Constraint, Kind};
            let Some(Stmt::Ddl(ds)) = crate::write::parse(&format!("ALTER TABLE {table} ADD CONSTRAINT k FOREIGN KEY (a) REFERENCES {parent} (a)")) else { panic!("an ALTER") };
            let Ddl::Constraint { change: crate::constraints::Change::Add(k, _), .. } = &ds[0] else { panic!("a key") };
            assert_eq!(k.kind, Kind::ForeignKey);
            let mut meta = crate::store::TableMeta::default();
            meta.constraints = vec![Constraint { enforced, ..k.clone() }];
            lake.cat.commit(vec![(crate::store::table_key(table), json(&meta))], &[]).await.unwrap();
        }
        for (sql, ok) in [
            ("ALTER TABLE sales.child ALTER CONSTRAINT k ENFORCED", false),
            ("ALTER TABLE sales.near ALTER CONSTRAINT k ENFORCED", true),
            ("ALTER TABLE sales.child ALTER CONSTRAINT k NOT ENFORCED", true),
            ("CREATE TABLE sales.c CLONE finance.child", false),
            ("CREATE TABLE sales.c CLONE sales.child", true),
        ] {
            assert_eq!(said(sql.to_string()).await.is_ok(), ok, "{sql}");
        }
        // What has no schema: the project's own only, and an admin's never.
        for (sql, ok) in [
            ("CREATE ROLE bi", true),
            ("DROP ROLE bi", true),
            ("CREATE ROLE other", false),
            ("CREATE USER bi PASSWORD 'pw123456'", false),
            ("CREATE ROLE bi SUPERUSER", false),
            ("ALTER USER bi SUPERUSER", false),
            ("GRANT bi TO ann", false),
            ("DROP ROLE bi, other", false),
            ("CREATE ROLE bi IN ROLE other", false),
            ("GRANT USAGE ON SCHEMA finance TO ann", true), // (it changes no right: `users::Change::Stands`)
            ("CREATE SECRET s3 (TYPE s3, KEY_ID 'a', SECRET 'b')", true),
            ("DROP SECRET s3", true),
            ("DROP SECRET gcs", false),
            ("ATTACH 'memory://r' AS ref", true),
            ("DETACH ref", true),
            ("ATTACH 'memory://r' AS other", false),
            ("GRANT APPLY ON DATABASE pondra TO ann", false),
            ("GRANT USAGE ON SECRET s3 TO ann", false),
            ("CREATE DATABASE d", false),
            ("DROP DATABASE d", false),
            ("ALTER DATABASE pondra SET (protected = false)", false),
            ("ALTER DATABASE pondra SET (approval = false)", false),
            ("CREATE SHARE s", false),
        ] {
            assert_eq!(said(sql.to_string()).await.is_ok(), ok, "{sql}");
        }
        // Names: quoted, another schema's twin, this lake's in full, another lake's, a rename's bare name.
        for (sql, ok) in [
            ("INSERT INTO \"Sales\".t VALUES (1)".to_string(), false),
            ("INSERT INTO SALES.t VALUES (1)".to_string(), true),
            ("INSERT INTO sales.\"T\" VALUES (1)".to_string(), true),
            (format!("INSERT INTO {here}.sales.t VALUES (1)"), true),
            (format!("INSERT INTO {here}.finance.t VALUES (1)"), false),
            ("INSERT INTO shop.sales.t VALUES (1)".to_string(), false),
            ("ALTER TABLE sales.t RENAME TO t2".to_string(), true),
            ("INSERT INTO sales_raw.t VALUES (1)".to_string(), true),
            ("TRUNCATE sales.t, finance.t".to_string(), false),
            ("CREATE TEMP VIEW finance AS SELECT 1".to_string(), true),
        ] {
            assert_eq!(said(sql.clone()).await.is_ok(), ok, "{sql}");
        }
        // A role of the project's whose name a user has is an admin's to drop.
        lake.cat.commit(vec![(crate::users::user_key("bi"), json(&crate::users::User { login: true, ..Default::default() }))], &[]).await.unwrap();
        assert!(said("DROP ROLE bi".to_string()).await.is_err());
    }

    /// A project's grant makes the roles it names its own, however the grant spells them.
    #[test]
    fn a_grants_roles_are_the_projects() {
        for to in ["bi", "ann, bi", "ROLE bi", "GROUP bi", "\"bi\"", "bi WITH INHERIT TRUE", "bi GRANTED BY ann2", "bi WHERE note = 'x TO y'"] {
            let name = format!("SELECT ON TABLE t TO {to}");
            assert!(makes_role("grant", &name, "bi"), "{name}");
            for other in ["ann2", "role", "y'"] {
                assert!(!makes_role("grant", &name, other), "{name}: {other}");
            }
        }
    }

    /// The door: nothing changes without a fence, and a protection (which lets a swap and a comment through) doesn't stand in for one.
    #[tokio::test]
    async fn the_door_asks_the_fence_of_who_sends() {
        let lake = lake().await;
        let stmt = |sql: &str| crate::write::parse(sql).unwrap();
        let admin = crate::auth::Principal::of(crate::auth::Role::Admin);
        let fence = Fence { project: "sales".into(), schemas: vec!["sales".into()], own: BTreeSet::from(["role r".to_string()]) };
        let fenced = crate::auth::Principal { scope: admin.scope.clone().fenced(fence.clone()), ..admin.clone() };
        set(&lake, &ddl::lake_name(&lake), true, "ann").await.unwrap();
        for sql in ["ALTER TABLE finance.t SWAP WITH finance.u", "COMMENT ON TABLE finance.t IS 'x'", "UPDATE finance.t SET a = 1"] {
            assert!(door(&lake, stmt(sql), &admin).await.is_ok(), "{sql}");
            assert!(door(&lake, stmt(sql), &fenced).await.is_err(), "{sql}");
        }
        // (a task takes its maker's fence, whatever its request says, and never `own`)
        for sql in ["CREATE TASK sales.k SCHEDULE '1 hour' AS SELECT 1", "CREATE TASK IF NOT EXISTS sales.k SCHEDULE '1 hour' AS SELECT 1"] {
            for (who, want) in [(&fenced, Some(fence.for_a_task())), (&admin, None)] {
                let Stmt::Ddl(mut ds) = stmt(sql) else { panic!("{sql}") };
                fence_tasks(&mut ds[0], Some(&Fence { project: "forged".into(), ..Default::default() }));
                let Stmt::Ddl(ds) = door(&lake, Stmt::Ddl(ds), who).await.unwrap() else { panic!("{sql}") };
                let made = match &ds[0] {
                    Ddl::Unless { then, .. } => then,
                    d => d,
                };
                let Ddl::CreateTask { task, .. } = made else { panic!("{sql}: no task") };
                assert_eq!(task.fence, want, "{sql}");
            }
        }
    }
}
