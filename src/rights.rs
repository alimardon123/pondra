//! Rights: what a principal may do, decided in one place (design v2.1 §5 "Rights: one module, two parts", step 6).
//!
//! `may(who, action, object)` is the gate. A door, a statement's write, a stream of a table's rows and a lock ask it, and
//! nothing else reads a user's grants or compares a role to decide one of these. A principal (`auth::Principal`) is a
//! role and, for a user who isn't a superuser, its grants. A token, a superuser and an open node have no grants: their
//! role decides. A user's grants decide what it may do to a table, and it never defines the lake. Every refusal is a
//! `Refusal`, insufficient_privilege (42501) at every door, in the words made here.
//!
//! Step 6's later pieces fill this in behind the same call (l3/rights-prep.md): what the principal sees (its `Scope`,
//! which answers 42P01 for an object it doesn't see), the rights epoch, a grant's row predicate and a role's ceiling.

use crate::auth::{catalog_name, Principal, Role};
use crate::write::Stmt;

/// What a principal asks to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Read some of a table's columns: SELECT. (Which ones, planning asks of the grants.)
    Select,
    /// Read every column of a table: a stream of its rows (Kafka's fetch, Flight's DoGet, `/watch`, `/lookup`, MCP's
    /// `watch`, an Iceberg engine's read) and RETURNING's rows.
    SelectAll,
    Insert,
    Update,
    Delete,
    /// Take a table's rows as an UPDATE does: `SELECT … FOR UPDATE`, which needs UPDATE's privilege, as Postgres asks.
    Lock,
    /// Make or change the lake's tables, views, schemas, routines or users.
    Define,
    /// Write files outside the lake: `COPY (…) TO 'url'`.
    Export,
    /// Write the lake where no table is named: CHECKPOINT, the workspace's files (`pondra.git_*`).
    Write,
    /// Run code on the node: DO, a Python file or notebook (`pondra.run`).
    RunCode,
}

/// A privilege a grant gives (step 6, typed as the #610 review's piece 2 asked): a table's four; USAGE, a secret's; CLONE, a
/// database's or a schema's (ADR-058); APPLY, a database's; and an extension kind's own (`Of`: READ on a connection,
/// `objects::Kind::privileges`). A grant keeps it as its lower-case word, as grants always were (`word`, serde), and SQL
/// shows it in upper case (`Display`).
///
/// Room is kept for more of the core's. From the connections design (designs/etl-and-bi-tools.md §3.7, approved 12-02,
/// built after 1.0): a secret's REVEAL beside its USAGE (USAGE lends it to a connection, REVEAL shows its value: C22), and
/// a role's RUN AS (a pipeline or job works as that role: C26). From the team workflow design
/// (designs/team-workflow-design.md, approved 12-07, built after the redesign): a database's APPROVE apart from its APPLY
/// (who approves a plan isn't who applies it: W1: APPROVE is `Approve` here, E3), and PLAN, a user who may only plan against it
/// (X8). Each comes as a variant here, or as a word no kind may take (`RESERVED`).
#[derive(Clone, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub enum Privilege {
    Select,
    Insert,
    Update,
    Delete,
    Usage,
    Clone,
    Apply,
    Approve,
    Of(std::sync::Arc<str>), // (an extension kind's own, in lower case)
}

impl Privilege {
    /// A table's privileges: what `ALL` gives on one, and those a filter on rows may hold.
    pub const TABLE: [Privilege; 4] = [Privilege::Select, Privilege::Insert, Privilege::Update, Privilege::Delete];

    /// The words kept for the core's privileges (APPROVE is `Approve` now; PLAN on a database, REVEAL on a secret, RUN AS on a
    /// role come): no kind's own.
    pub const RESERVED: [&'static str; 5] = ["approve", "plan", "reveal", "run", "run as"];

    /// The privilege a word names, in any case: a core one, else an extension kind's own.
    pub fn of(word: &str) -> Privilege {
        match word.to_ascii_lowercase().as_str() {
            "select" => Privilege::Select,
            "insert" => Privilege::Insert,
            "update" => Privilege::Update,
            "delete" => Privilege::Delete,
            "usage" => Privilege::Usage,
            "clone" => Privilege::Clone,
            "apply" => Privilege::Apply,
            "approve" => Privilege::Approve,
            other => Privilege::Of(other.into()),
        }
    }

    /// Its word as a grant keeps it: `select`, a kind's own in lower case.
    pub fn word(&self) -> &str {
        match self {
            Privilege::Select => "select",
            Privilege::Insert => "insert",
            Privilege::Update => "update",
            Privilege::Delete => "delete",
            Privilege::Usage => "usage",
            Privilege::Clone => "clone",
            Privilege::Apply => "apply",
            Privilege::Approve => "approve",
            Privilege::Of(w) => w,
        }
    }

    /// Is it a table's (SELECT, INSERT, UPDATE or DELETE)?
    pub fn of_tables(&self) -> bool { Privilege::TABLE.contains(self) }
}

impl std::fmt::Display for Privilege {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.word().to_uppercase()) }
}

impl From<&str> for Privilege {
    fn from(word: &str) -> Privilege { Privilege::of(word) }
}

impl serde::Serialize for Privilege {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> { s.serialize_str(self.word()) }
}

impl<'de> serde::Deserialize<'de> for Privilege {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Privilege, D::Error> { Ok(Privilege::of(&String::deserialize(d)?)) }
}

impl Action {
    /// The action a grant's privilege names (SELECT, INSERT, UPDATE, DELETE).
    pub fn of(privilege: &Privilege) -> Option<Action> {
        match privilege {
            Privilege::Select => Some(Action::Select),
            Privilege::Insert => Some(Action::Insert),
            Privilege::Update => Some(Action::Update),
            Privilege::Delete => Some(Action::Delete),
            _ => None,
        }
    }

    /// The privilege a user is granted for it (None: a user is never granted it: a superuser's).
    pub fn privilege(self) -> Option<Privilege> {
        match self {
            Action::Select | Action::SelectAll => Some(Privilege::Select),
            Action::Insert => Some(Privilege::Insert),
            Action::Update | Action::Lock => Some(Privilege::Update),
            Action::Delete => Some(Privilege::Delete),
            Action::Define | Action::Export | Action::Write | Action::RunCode => None,
        }
    }

    /// What a statement that needs `role` asks of the lake: an extension's, by its entry (`statements::role`).
    fn of_role(role: Role) -> Option<Action> {
        match role {
            Role::Admin => Some(Action::Define),
            Role::Write => Some(Action::Write),
            Role::Read => Some(Action::Select),
            Role::None => None,
        }
    }

    /// The role it needs: of a principal with no grants (a token, a superuser, an open node), and of a user for what no
    /// grant names (a user's role is a writer's when it is granted a write, and never an admin's).
    fn role(self) -> Role {
        match self {
            Action::Select | Action::SelectAll => Role::Read,
            Action::Insert | Action::Update | Action::Delete | Action::Lock | Action::Write => Role::Write,
            Action::Define | Action::Export | Action::RunCode => Role::Admin,
        }
    }

    /// What it is, in a refusal's words ("this token may not …").
    fn words(self) -> &'static str {
        match self {
            Action::Select | Action::SelectAll => "read",
            Action::Insert | Action::Update | Action::Delete | Action::Write => "write",
            Action::Lock => "take rows FOR UPDATE, as an UPDATE does",
            Action::Define => "change the lake's tables, views, schemas, routines or users",
            Action::Export => "write files outside the lake",
            Action::RunCode => "run code on the node",
        }
    }

    /// Does it change a table's rows?
    fn writes(self) -> bool { matches!(self, Action::Insert | Action::Update | Action::Delete) }
}

/// What an action is done to.
#[derive(Clone, Copy, Debug)]
pub enum Object<'a> {
    /// A table or a view, as SQL or the catalog names it (`public.t` is `t`).
    Table(&'a str),
    /// A sequence, as the catalog names it, by a grant on it alone: its numbers are taken (`Insert`), set (`Update`) or read (`Select`).
    Sequence(&'a str),
    /// The lake: its definitions, and the files outside it.
    Lake,
}

/// Why `may` said no: insufficient_privilege (42501) at every door, in words that say what to grant where a grant would
/// do. (`?` makes it the coded error every door reads the SQLSTATE of.)
#[derive(Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub text: String,
}

impl Refusal {
    fn new(text: String) -> Refusal { Refusal { code: "42501", text } }

    /// A table the principal doesn't know is there (`Scope::knows`), answered as one that isn't: 42P01, in the words a
    /// write to a table that isn't there has. The audit log still writes it as refused (`told_unseen`).
    fn unseen(table: &str) -> Refusal {
        told_unseen();
        Refusal { code: "42P01", text: format!("no table {table}") }
    }
}

tokio::task_local! {
    /// Around a statement the audit log writes (`noting`): set when it was told that a table it holds no privilege on
    /// isn't there. Its asker can't tell that from a table that isn't, and the audit log writes it as the refusal it is.
    static UNSEEN: std::sync::atomic::AtomicBool;
}

/// `f`, and whether it was told that a table it holds no privilege on isn't there (`Refusal::unseen`, `query::guarded`).
pub async fn noting<F: std::future::Future>(f: F) -> (F::Output, bool) {
    UNSEEN.scope(Default::default(), async { (f.await, UNSEEN.with(|u| u.load(std::sync::atomic::Ordering::Relaxed))) }).await
}

/// The request being served was told that a table it holds no privilege on isn't there (`noting`).
pub fn told_unseen() { let _ = UNSEEN.try_with(|u| u.store(true, std::sync::atomic::Ordering::Relaxed)); }

/// A statement's planning error as `scope` (its planning session's, `Scope::of_session`) is told it. A column that isn't
/// there is said without the columns that are (DataFusion lists them, or the nearest one, "Did you mean …"), unless the
/// scope is whole: they may be columns it may not read, which no answer names (`query::Guarded::shown`).
pub fn said_to(scope: &Scope, e: datafusion::error::DataFusionError) -> datafusion::error::DataFusionError {
    use datafusion::{common::SchemaError, error::DataFusionError};
    if scope.whole() {
        return e;
    }
    let missing = match e.find_root() {
        DataFusionError::SchemaError(s, _) => match s.as_ref() {
            SchemaError::FieldNotFound { field, valid_fields } if !valid_fields.is_empty() => Some(field.clone()),
            _ => None,
        },
        _ => None,
    };
    match missing {
        Some(field) => {
            // (where the column stood stays, `engine::spot`; the planner's words beside it, which may name the columns
            // that are like it, go with the list)
            let at = e.diagnostic().and_then(|d| d.span);
            let said = DataFusionError::SchemaError(Box::new(SchemaError::FieldNotFound { field, valid_fields: vec![] }), Box::new(None));
            match at {
                Some(span) => said.with_diagnostic(datafusion::common::Diagnostic::new_error("", Some(span))),
                None => said,
            }
        }
        None => e,
    }
}

/// Does SQL text `text` name any of `columns` (by its words, as a CHECK's `conkey` is read; one that is no word, `"card number"`,
/// as it is quoted)?
pub fn names_any(text: &str, columns: &[String]) -> bool {
    let word = |ch: char| ch.is_alphanumeric() || ch == '_';
    columns.iter().any(|c| match c.chars().all(word) {
        true => text.split(|ch: char| !word(ch)).any(|w| c.eq_ignore_ascii_case(w)),
        false => text.contains(&crate::text::quoted(c)),
    })
}

/// Does an error's `text` name the column `name` as DataFusion writes one: with its table (`s.t.pay`), or past a `.` or a
/// quote (`p.pay`, `'pay'`), or as a `field name pay`? A bare word of it may be a word like any other.
pub fn says_column(text: &str, table: Option<&str>, name: &str) -> bool {
    let part = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
    let found = table.map_or_else(|| name.to_string(), |t| format!("{t}.{name}"));
    text.match_indices(&found).any(|(at, _)| {
        let (before, after) = (&text[..at], &text[at + found.len()..]);
        !after.starts_with(part) && (table.is_some() && !before.ends_with(part) || before.ends_with(['.', '"', '\'', '`']) || before.ends_with("field name "))
    })
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.text) }
}

impl From<Refusal> for anyhow::Error {
    fn from(r: Refusal) -> anyhow::Error { crate::codes::coded(r.code, r.text) }
}

/// READ ONLY, its own option or a role's: it reads, whatever it is granted. The session's temporary tables and its
/// `$variables` write nothing to the lake and never ask (`may_write`); a CALL asks nothing itself, and its statements ask.
fn reads_only(name: &str, scope: &Scope, action: Action) -> Result<(), Refusal> {
    match matches!(action, Action::Select | Action::SelectAll) {
        true => Ok(()),
        false => scope.read_only_refusal(name, action.words()).map_or(Ok(()), |words| Err(Refusal::new(words))),
    }
}

/// WRITES TO BRANCH (step 6 piece 6d): its writes land on its branch alone. A write to anything but its branch's tables
/// (this database's tables and the lake itself, another database's) is refused naming its branch, at every door: the row
/// doors write this database, so they refuse it before a row is read. Its branch's tables it writes with its grants here.
fn outside_branch(name: &str, scope: &Scope, action: Action, object: Object) -> Result<(), Refusal> {
    let Some(branch) = scope.branch() else { return Ok(()) };
    if matches!(action, Action::Select | Action::SelectAll) || matches!(object, Object::Table(t) if scope.own(t).is_some()) {
        return Ok(());
    }
    let what = match object {
        Object::Table(t) | Object::Sequence(t) => format!("{} {t}", action.words()),
        Object::Lake => action.words().to_string(),
    };
    Err(Refusal::new(format!("permission denied: {}'s writes go to its branch {branch} (WRITES TO BRANCH), so it may not {what} here: its sessions start in {branch}, where SQL's INSERT, UPDATE, DELETE and MERGE write", name)))
}

/// A project's fence (ADR-163), at the row doors: a write to a table outside its `[project] schemas` is refused, whether or not
/// the table is there. SQL's own (`Via::Sql`) passes: `protect::outside` has asked every name the statement changes, as its path
/// places it. FOR UPDATE's lock changes nothing.
fn outside_fence(scope: &Scope, action: Action, object: Object, via: Via) -> Result<(), Refusal> {
    let (Some(fence), Object::Table(t)) = (scope.fence(), object) else { return Ok(()) };
    if via == Via::Sql || matches!(action, Action::Select | Action::SelectAll | Action::Lock) || fence.holds(&scope.own(t).unwrap_or_else(|| catalog_name(t))) {
        return Ok(());
    }
    Err(Refusal::new(fence.words(t)))
}

/// MAX_ROWS (step 6 piece 6b): an answer its member is sent holds n rows at most, and a read of a table's rows whole (a
/// stream of them: `/watch`, MCP's `changes`, Kafka's fetch, Flight's follow, the Iceberg catalog's files) has no end to
/// cut at, so it is refused, at every door at once. What asks as SQL (`Via::Sql`) isn't a stream: SQL's own write reading
/// the rows it wrote (RETURNING, its answer a statement's, cut there), and a key's one row (`/lookup`, which n >= 1 never
/// cuts).
fn uncut(name: &str, scope: &Scope, action: Action, via: Via) -> Result<(), Refusal> {
    match scope.max_rows() {
        Some(n) if action == Action::SelectAll && via != Via::Sql => Err(Refusal::new(format!(
            "permission denied: MAX_ROWS {n} holds {} (an option of its own or of a role it holds), and a stream of a table's rows has no end to cut at: query it, with a LIMIT",
            name
        ))),
        _ => Ok(()),
    }
}

/// May `who` do `action` to `object`?
pub fn may(who: &Principal, action: Action, object: Object) -> Result<(), Refusal> { may_in(&who.name, who.role, &who.scope, action, object, Via::Door) }

/// The way a write comes, and so what a filter on the rows of a grant lets it do (`may_in`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Via {
    /// A door that takes a table whole (`/insert`'s files, an Iceberg engine's commit, a read of every row): its rows go in
    /// unchecked, so a filter on the rows it may insert or change refuses it.
    Door,
    /// A row door's `writer::Writer` (COPY, Kafka's produce, Flight's DoPut, `/append`): each row it inserts meets its writer's
    /// INSERT filter (`Writer::shape`, `write::held`), but its UPDATE and DELETE replace or delete rows by their key, unread.
    Writer,
    /// SQL's own write (`may_write`): it reads the rows it changes through its writer's filters on them (`change.rs`), and each
    /// row it inserts meets its INSERT filter (`write::held`).
    Sql,
}

/// `may`, for `who` and a write that comes `via` one way. `who` is given by its caller, never read off the task.
pub fn may_via(who: &Principal, action: Action, object: Object, via: Via) -> anyhow::Result<()> { Ok(may_in(&who.name, who.role, &who.scope, action, object, via)?) }

/// `may`, for the asker a scope is for (`Scope::asked_by`): what a planning session asks of its own rights, by the same rule
/// (`may_in`), so a check made from a scope and one made from its principal can't differ. No asker: refused, as no one asks.
pub fn may_scoped(scope: &Scope, action: Action, object: Object) -> Result<(), Refusal> {
    let Some(a) = scope.asker.as_deref() else { return Err(Refusal::new("permission denied: no one asks".into())) };
    may_in(&a.name, a.role, scope, action, object, Via::Door)
}

fn may_in(name: &str, role: Role, scope: &Scope, action: Action, object: Object, via: Via) -> Result<(), Refusal> {
    let superuser = role == Role::Admin && scope.whole();
    reads_only(name, scope, action)?;
    outside_branch(name, scope, action, object)?;
    outside_fence(scope, action, object, via)?;
    uncut(name, scope, action, via)?;
    // (a role first: a token's, a user's for what no grant names, and whoever isn't signed in, which sees nothing)
    let need = action.role();
    let token = scope.whole() || role == Role::None;
    if (token || action.privilege().is_none()) && role < need {
        let needs = match need {
            Role::Admin => "an admin token, or a superuser",
            Role::Write => "a write token, or a user granted a write",
            _ => "a token, or a user's sign-in",
        };
        return Err(Refusal::new(format!("this {} may not {}: it needs {needs}", if token { "token" } else { "user" }, action.words())));
    }
    let t = match object {
        Object::Table(t) => t,
        Object::Sequence(s) => match &scope.access {
            Some(a) if !a.sequence(s, action) => return Err(Refusal::new(format!("permission denied for sequence {s}"))),
            _ => return Ok(()),
        },
        Object::Lake => return Ok(()),
    };
    let table = scope.own(t).unwrap_or_else(|| catalog_name(t)); // (its branch's table: its grants here, `Scope::own`)
    // (the lake's records and a table's old versions: Pondra writes them, and only a superuser streams their rows; SQL
    // reads the records through `pondra.audit` and `pondra.history`, which show a user its own statements only)
    if crate::sys::hidden(&table) && (action.writes() || action == Action::Define) {
        return Err(Refusal::new(format!("{table} is written by Pondra alone")));
    }
    if crate::sys::hidden(&table) && action == Action::SelectAll && !superuser {
        return Err(Refusal::new(format!("permission denied: {table} is Pondra's own, and its rows stream to a superuser only")));
    }
    let (Some(a), Some(privilege)) = (&scope.access, action.privilege()) else { return Ok(()) };
    let granted = match action {
        Action::SelectAll => a.columns(&privilege, &table) == Some(None),
        _ => a.may(&privilege, &table),
    };
    // (every column and every row, `Scope::reads_all`: a table some of whose rows its grants hide is read with SELECT, which
    // filters them)
    if granted && action == Action::SelectAll && !scope.reads_all(&table) {
        return Err(Refusal::new(format!("permission denied: {table} shows {} some of its rows only (a filter on its rows in a grant): read it with SELECT", name)));
    }
    // (a load's rows replace their keys' rows or delete them, unread: a writer some of whose rows its grants hide changes them
    // with SQL, which reads them through the filter, so it never replaces or deletes a row it can't read)
    // (and a door that takes a table whole doesn't check its new rows against a filter on the rows its writer may insert:
    // SQL's INSERT and the row doors' writer check each)
    if granted && via == Via::Door && action == Action::Insert && a.rows(&Privilege::Insert, &table, false).is_some() {
        return Err(Refusal::new(format!("permission denied: {table} lets {} insert some rows only (a filter on its rows in a grant): insert them with SQL's INSERT, COPY, Kafka, Flight's DoPut or /append, which check each", name)));
    }
    if granted && via != Via::Sql && matches!(action, Action::Update | Action::Delete) && [&privilege, &Privilege::Select].iter().any(|p| a.rows(p, &table, false).is_some()) {
        let held = match a.rows(&Privilege::Select, &table, false) {
            Some(_) => format!("shows {} some of its rows only", name),
            None => format!("lets {} {} some of its rows only", name, privilege.word()),
        };
        return Err(Refusal::new(format!("permission denied: {table} {held} (a filter on its rows in a grant): change them with SQL's UPDATE, DELETE, MERGE or INSERT … ON CONFLICT")));
    }
    if granted {
        return Ok(());
    }
    if !a.knows(&table) {
        return Err(Refusal::unseen(&table)); // (never "permission denied": that would say it is there)
    }
    let p = privilege.to_string();
    let what = if action == Action::SelectAll { format!("{p} on every column of") } else { format!("{p} on") };
    Err(Refusal::new(format!("permission denied: {what} {table} (GRANT {p} ON {table} TO {})", name)))
}

/// May `who` run this write? Every action the write asks of its table, as `asks` lists them. `who` asks with its
/// statement's role: a door's, a statement's `Who` (`routines::Who::asker`), given by its caller, never read off the task.
pub fn may_write(who: &Principal, stmt: &Stmt) -> anyhow::Result<()> {
    if let Stmt::Truncate(tables, _) = stmt {
        return tables.iter().try_for_each(|t| may_write(who, &Stmt::Delete(t.clone(), None))); // (every table's, before any is written)
    }
    if crate::temp::own(stmt) {
        return Ok(()); // (the session's own tables and views: any role may keep them)
    }
    let (table, actions) = asks(stmt);
    let Some(&first) = actions.first() else { return Ok(()) };
    // (CLONE is enough to make a branch, and its owner drops it: `branch::door` checks. Not READ ONLY's: 11-20 audit L1)
    if !who.scope.whole() && matches!(stmt, Stmt::Ddl(ds) if ds.len() == 1 && matches!(ds[0], crate::ddl::Ddl::CreateDatabase { clone: Some(_), .. } | crate::ddl::Ddl::DropDatabase { .. })) {
        reads_only(&who.name, &who.scope, first)?;
        outside_branch(&who.name, &who.scope, first, Object::Lake)?;
        return Ok(());
    }
    // (APPLY is enough to REFRESH a database, as CLONE is to branch one: `branch::user_door` and `protect::door` say which one. A
    // user who isn't a superuser needs no more than that, and a REFRESH of a database it may not apply to is refused there)
    let refresh = matches!(stmt, Stmt::Ddl(ds) if ds.len() == 1 && matches!(ds[0], crate::ddl::Ddl::Refresh { .. }));
    if !who.scope.whole() && refresh && who.scope.applies() {
        reads_only(&who.name, &who.scope, first)?;
        outside_branch(&who.name, &who.scope, first, Object::Lake)?;
        return Ok(());
    }
    let object = if table.is_empty() { Object::Lake } else { Object::Table(&table) };
    for action in actions {
        // (a REFRESH that a user without APPLY may not make says what it lacks; a branch's owner, who may define here, passes as before)
        if let Err(r) = may_in(&who.name, who.role, &who.scope, action, object, Via::Sql) {
            if refresh && !who.scope.whole() {
                return Err(Refusal::new(format!("permission denied: a REFRESH needs APPLY on the database (GRANT APPLY ON DATABASE … TO {})", who.name)).into());
            }
            return Err(r.into());
        }
    }
    Ok(())
}

/// What the request being served may see and read (design v2.1 §5, step 6 piece 2): everything (`whole`: a token, a
/// superuser, an open node, the node's own work), what a user's grants name, or nothing (whoever isn't signed in, and work
/// no one asked for). Listings ask `sees`, planning asks `columns`, the key lookup asks `reads`, the results cache keeps an
/// answer under `key`, and nothing outside this module reads a user's grants. There is no default: each scope is made as
/// one of these, by name. It also says who it is for, as far as planning asks (`superuser`, `asker`: M8 piece 3d-3b), which
/// only a principal tells it (`Principal::asking`).
#[derive(Clone)]
pub struct Scope {
    access: Option<std::sync::Arc<crate::users::Access>>,
    asker: Option<std::sync::Arc<Asker>>, // (None: made without a principal, which names no one and is no superuser's)
    key: Option<std::sync::Arc<str>>, // (`key` when its grants filter rows: theirs with its reader filled in; None: `Access::key`)
    writing: Option<std::sync::Arc<(String, String)>>, // (a write's table and its privilege's filter on its rows, ANDed to SELECT's: `writing`)
    // (a project's apply, or its task: what it may change. A Scope made again from its user's name has none, so every check is on
    // the node the apply runs on, before a statement is sent to the leader; what only the leader can ask, the sequences a view or
    // a DEFAULT moves, goes with the change: `change::Asked::fence`)
    fence: Option<std::sync::Arc<crate::protect::Fence>>,
}

/// Who a scope is for, as planning asks it (`pondra.history`'s rows, `pondra.audit`): its principal's name, whether that
/// principal is an admin, and whether it runs the nodes. Set only from a principal (`Scope::asked_by`), never made of loose
/// values.
#[derive(Clone)]
struct Asker {
    name: String,
    role: Role,         // (its role: Admin with a whole scope is a superuser's, `Scope::superuser`; `Scope::writer`)
    door: &'static str, // (which door it came in by: `Scope::on_postgres`)
    reads: bool,        // (it asked at a door that reads only: `Scope::reads_only_door`, `Principal::reading`)
    roles: Vec<String>, // (its roles, direct and inherited, sorted: a filter's `current_roles()`, `row_filter::Reader`)
    operator: bool,     // (whoever runs the nodes: `Principal::operator`, `Scope::operator`)
    upkeep: bool,       // (what is kept already runs on: `Scope::upkeep`)
}

/// Who asks, for a function its statement's session registers before the session is told (`seq::register`: a statement's
/// set, added as the session is made, before `Scope::onto`): one slot per session, which the function holds and reads when
/// it is called, and `onto` fills. A UDF can't read the session's extensions when it is called, only its options, and a
/// scope in the options would copy them every statement (1.3 µs: `options_mut`); the slot costs an `Arc` (#1921, L1's M2).
#[derive(Default)]
pub struct Asking(std::sync::RwLock<Option<Scope>>);

impl std::fmt::Debug for Asking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Asking") }
}

impl Asking {
    /// `ctx`'s slot, made the first time one of its functions asks: with the session's scope when it has one already.
    pub fn of(ctx: &datafusion::prelude::SessionContext) -> std::sync::Arc<Asking> {
        let state = ctx.state_ref();
        let mut state = state.write();
        if let Some(a) = state.config().get_extension::<Asking>() {
            return a;
        }
        let a = std::sync::Arc::new(Asking(std::sync::RwLock::new(state.config().get_extension::<Scope>().map(|s| (*s).clone()))));
        state.config_mut().set_extension(a.clone());
        a
    }

    /// Whom it asks for: the session's scope, or nothing before it has one (M8: never whole).
    pub fn scope(&self) -> Scope { self.0.read().unwrap().clone().unwrap_or_else(Scope::nothing) }
}

impl Scope {
    /// Everything, this lake's and the lakes attached to it: a token's, a superuser's, an open node's, and the node's own
    /// work's (`auth::Principal::node`). `tools/scope_check.py` counts where one is made.
    pub fn everything() -> Scope { Scope { access: None, asker: None, key: None, writing: None, fence: None } }

    /// Nothing: no table, column, name or code. Whoever isn't signed in (`Principal::of(Role::None)`), and a session planned
    /// for no one (`Asking::scope`).
    pub fn nothing() -> Scope { Scope { access: Some(std::sync::Arc::new(Default::default())), asker: None, key: None, writing: None, fence: None } }

    /// What a user who isn't a superuser may see: what `access` grants it (`users::principal_with` makes it once, as the
    /// principal is made).
    pub fn granted(access: std::sync::Arc<crate::users::Access>) -> Scope { Scope { access: Some(access), asker: None, key: None, writing: None, fence: None } }

    /// The scope a planning session was made for (`query::session_for`): the session carries it to everything planned in it
    /// (a `SessionConfig` extension). A session made without one sees nothing: it
    /// never falls back to whole (M8 piece 3).
    pub fn of_session(config: &datafusion::prelude::SessionConfig) -> Scope {
        config.get_extension::<Scope>().map_or_else(Scope::nothing, |s| (*s).clone())
    }

    /// Give `ctx` this scope, for everything planned in it to read (`of_session`), and for the functions it registered
    /// before (`Asking`).
    pub fn onto(&self, ctx: &datafusion::prelude::SessionContext) {
        let state = ctx.state_ref();
        let mut state = state.write();
        if let Some(a) = state.config().get_extension::<Asking>() {
            *a.0.write().unwrap() = Some(self.clone());
        }
        state.config_mut().set_extension(std::sync::Arc::new(self.clone()));
    }

    /// A user's own quota (`users::quota`); None: whole, which has none.
    pub fn limits(&self) -> Option<crate::users::Limits> { self.access.as_ref().map(|a| a.limits) }

    /// When it is READ ONLY (its own option or a role's: it reads, whatever it is granted), the words `name` is refused in at
    /// every door for what it may not do (`doing`): a statement's (`reads_only`), and a door's that refuses it before one (the
    /// HTTP role gate). None: it isn't.
    pub fn read_only_refusal(&self, name: &str, doing: &str) -> Option<String> {
        self.access.as_ref().is_some_and(|a| a.limits.read_only())
            .then(|| format!("permission denied: {name} is READ ONLY (an option of its own or of a role it holds), so it may not {doing}"))
    }

    /// The rows an answer sent to it may have (`MAX_ROWS`, the tightest of its own and its roles': step 6 piece 6b). None:
    /// no limit, as for a superuser and the node.
    pub fn max_rows(&self) -> Option<u64> { self.limits().and_then(|l| l.max_rows).filter(|n| *n > 0) }

    /// What its running statements on a node may hold of the query memory together, in bytes (`MAX_MEMORY`, the tightest
    /// of its own and its roles': step 6 piece 6c, `users::capped_session`). None: no limit, as for a superuser and the node.
    pub fn max_memory(&self) -> Option<u64> { self.limits().and_then(|l| l.max_memory).filter(|n| *n > 0) }

    /// Everything: no grants narrow it.
    pub fn whole(&self) -> bool { self.access.is_none() }

    /// The same scope, for `p` (`Principal::asking`): its name, whether it is an admin, and whether it runs the nodes, for
    /// planning to ask (`superuser`, `asker`, `operator`). The only way a scope learns who it is for.
    pub(crate) fn asked_by(&self, p: &Principal) -> Scope {
        let mut roles: Vec<String> = self.names().map_or(vec![], |n| n.iter().filter(|r| **r != p.name && *r != "public").cloned().collect());
        roles.sort();
        let asker = Asker { name: p.name.clone(), role: p.role, door: p.door, reads: p.reads, roles, operator: p.operator, upkeep: false };
        let reader = crate::row_filter::Reader { name: &asker.name, roles: &asker.roles };
        // (a filter that names its reader answers per reader: its filled-in text goes in the key, step 6 piece 5)
        let key = self.access.as_ref().filter(|a| a.filters().next().is_some()).map(|a| {
            let mut filled: Vec<String> = a.filters().map(|f| crate::row_filter::filled(f, Some(&reader))).collect();
            filled.sort();
            filled.dedup();
            crate::users::sha256(&serde_json::to_string(&(a.key(), filled)).unwrap_or_default())[..32].into()
        });
        Scope { access: self.access.clone(), asker: Some(std::sync::Arc::new(asker)), key, writing: None, fence: self.fence.clone() }
    }

    /// The same scope, for what a project's apply runs (`apply::making`) and what a task it made does (`runs::Task::fence`): it
    /// changes nothing outside `f` (ADR-163). What it reads is the same, so its `key` is too.
    pub fn fenced(self, f: crate::protect::Fence) -> Scope { Scope { fence: Some(std::sync::Arc::new(f)), ..self } }

    /// What it may change, when a project fences it.
    pub fn fence(&self) -> Option<&crate::protect::Fence> { self.fence.as_deref() }

    /// Is it a superuser's (`pondra.audit`, every row of `pondra.history`)? Whole, and its principal an admin. Never whole
    /// alone: a read token's is whole too, and a scope made without a principal is no one's.
    pub fn superuser(&self) -> bool { self.whole() && self.asker.as_ref().is_some_and(|a| a.role == Role::Admin) }

    /// The name of whom it is for (its principal's: "" for nobody's), or None for a scope made without a principal.
    pub fn asker(&self) -> Option<&str> { self.asker.as_ref().map(|a| a.name.as_str()) }

    /// Who asks, as `current_user` says it: its principal's name, or `pondra` for the node's own work, no one, or a scope
    /// made without a principal (`auth::user_named`, as a write's author is stamped).
    pub fn user(&self) -> String { self.asker.as_ref().map_or_else(|| crate::auth::NODE_USER.into(), |a| crate::auth::user_named(&a.name, a.door)) }

    /// Whom it is for, as one string: an answer kept for it is read back only by a scope for the same (`pages.rs`), its
    /// principal's name, role and whether it runs the nodes; `node` for a scope made without a principal (the node's own work's).
    pub fn holder(&self) -> String { self.asker.as_ref().map_or_else(|| "node".into(), |a| format!("{}|{:?}|{}", a.name, a.role, a.operator)) }

    /// Did whom it is for ask at a door that reads only (`Principal::reading`: MCP's query tool, a Flight ticket), so nothing it runs
    /// moves a sequence. False without an asker.
    pub fn reads_only_door(&self) -> bool { self.asker.as_ref().is_some_and(|a| a.reads) }

    /// Is whom it is for a writer (its role is Write or Admin)? False without an asker.
    pub fn writer(&self) -> bool { self.asker.as_ref().is_some_and(|a| a.role >= Role::Write) }

    /// Is it the node's own work's (`Principal::node`: a view kept current, a merge, a task's look), which nobody waits for?
    pub fn nodes_own(&self) -> bool { self.asker.as_ref().is_some_and(|a| a.door == "node" && !a.operator) }

    /// The same scope for the upkeep of what is kept already: a materialized view's rows, a feed's. A view kept from before its query
    /// was refused goes on as it was (`dropped_clauses`), and holds no write up. (A task's statement and a rule's check are asked.)
    pub fn upkeep(mut self) -> Scope {
        if let Some(a) = &mut self.asker {
            std::sync::Arc::make_mut(a).upkeep = true;
        }
        self
    }

    /// Is it such upkeep's (`upkeep`)?
    pub fn is_upkeep(&self) -> bool { self.asker.as_ref().is_some_and(|a| a.upkeep) }

    /// Did whom it is for come in by Postgres's door? False without an asker.
    pub fn on_postgres(&self) -> bool { self.asker.as_ref().is_some_and(|a| a.door == "postgres") }

    /// Is it for whoever runs the nodes (one of their tokens, their key, the program that started this one:
    /// `Principal::operator`)? A scope made without a principal is not.
    pub fn operator(&self) -> bool { self.asker.as_ref().is_some_and(|a| a.operator) }

    /// The branch its writes land on (`WRITES TO BRANCH`, its own or a role's, and not READ ONLY: step 6 piece 6d), by its
    /// name here, and the lake it is a branch of (`users::principal_with` sets it). None: it writes where it is granted, as
    /// a superuser and the node do.
    pub fn home(&self) -> Option<&crate::users::Home> { self.access.as_ref().and_then(|a| a.branch.as_ref()) }

    /// Its branch's name here (`home`).
    pub fn branch(&self) -> Option<&str> { self.home().map(|h| h.name.as_str()) }

    /// A table of its branch (`b.t`, `b.s.t`), by its name there as the catalog names it (`t`, `s.t`): its grants here
    /// are its grants on its branch's tables of the same names, never more (step 6 piece 6d). None for any other name.
    pub fn own(&self, table: &str) -> Option<String> {
        let rest = table.strip_prefix(self.branch()?)?.strip_prefix('.')?;
        Some(catalog_name(rest))
    }

    /// The folder name its principal stages a joined page's rows under (`auth::slug`, as `auth::page_creates` checks): none
    /// for whoever runs the nodes, for a nameless one, and for a scope made without a principal.
    pub fn slug(&self) -> Option<String> {
        self.asker.as_ref().filter(|a| !a.operator && !a.name.is_empty()).map(|a| crate::text::hex(a.name.as_bytes()))
    }

    /// What an answer kept for it is kept under, beside its text (`App::remembers`, the Postgres port's too): what it
    /// holds, its grants and its names, never who holds it. So a GRANT or a REVOKE makes another key, and no answer made
    /// under other grants is ever given; "" when whole, as every token's and superuser's answers are kept today. Whom it is
    /// for isn't in it: what answers by that (`pondra.history`, `pondra.audit`) is never kept (`App::remembers`).
    /// Where its grants filter rows, their filters filled in for its reader are in it too (step 6 piece 5), so a filter on
    /// `current_user` keeps two readers' answers apart whatever else the key holds.
    pub fn key(&self) -> &str { self.key.as_deref().unwrap_or_else(|| self.access.as_ref().map_or("", |a| a.key())) }

    /// The rows of `table` (as the catalog names it) it may use for `privilege` (as `Action::privilege` names it), as one
    /// SQL condition over the table's columns with its reader filled in (`row_filter::filled`): None, every row (whole,
    /// or a grant with no filter). Its grants' filters join with OR. `query::Guarded` plans it (step 6 piece 5b).
    pub fn rows(&self, privilege: &Privilege, table: &str) -> Option<String> { self.rows_of(privilege, table, false) }

    /// The same, for a table of another lake attached here (`l.t`, `l.s.t`): only grants naming it count (`named`).
    pub fn rows_named(&self, privilege: &Privilege, table: &str) -> Option<String> {
        match self.own(table) {
            Some(t) => self.rows(privilege, &t), // (its branch's: its grants here, `own`)
            None => self.rows_of(privilege, table, true),
        }
    }

    fn rows_of(&self, privilege: &Privilege, table: &str, named: bool) -> Option<String> {
        let granted = self.granted_rows(privilege, table, named);
        match self.writing.as_deref() {
            Some((t, also)) if *privilege == Privilege::Select && !named && t == table => Some(match granted {
                Some(read) => format!("({read}) AND ({also})"),
                None => also.clone(),
            }),
            _ => granted,
        }
    }

    /// The scope a write reads the rows of `table` it changes with (`change::rows_of`): its SELECT filter on them and
    /// `privilege`'s (UPDATE's or DELETE's, step 6 piece 5c) together, so it changes only rows both hold, and its own
    /// conditions run on those only (`query::Guarded`, its barrier). Every read of `table` it plans takes both, a
    /// subquery's too. Itself when `privilege` has no filter on `table`. Its key is its own: no answer is shared with a read's.
    pub fn writing(&self, privilege: &Privilege, table: &str) -> Scope {
        let Some(also) = self.rows(privilege, table) else { return self.clone() };
        let key = crate::users::sha256(&serde_json::to_string(&(self.key(), privilege, table, &also)).unwrap_or_default())[..32].into();
        Scope { key: Some(key), writing: Some(std::sync::Arc::new((table.to_string(), also))), ..self.clone() }
    }

    /// Does a grant filter the rows of `table` it may use, for any privilege? Then a write of it is planned, so each filter
    /// reads the rows it changes: never a key's row read without planning (`txn::point_change`).
    pub fn filtered(&self, table: &str) -> bool { Privilege::TABLE.iter().any(|p| self.rows(p, table).is_some()) }

    fn granted_rows(&self, privilege: &Privilege, table: &str, named: bool) -> Option<String> {
        let filters = self.access.as_ref()?.rows(privilege, table, named)?;
        let reader = self.asker.as_ref().map(|a| crate::row_filter::Reader { name: &a.name, roles: &a.roles });
        let filled: Vec<String> = filters.iter().map(|f| crate::row_filter::filled(f, reader.as_ref())).collect();
        Some(match filled.as_slice() {
            [one] => one.clone(),
            many => many.iter().map(|f| format!("({f})")).collect::<Vec<_>>().join(" OR "),
        })
    }

    /// May it read these columns of `table` (as the catalog names it)? A key lookup asks before it answers without
    /// planning (`serve::point`), as `query::Guarded` asks of a plan's scan: every column it returns and its key's.
    /// A table some of whose rows its grants hide (`rows`) is read only as planned, through `query::Guarded`, never by its key.
    pub fn reads<'a>(&self, table: &str, mut columns: impl Iterator<Item = &'a str>) -> bool {
        if self.rows(&Privilege::Select, table).is_some() {
            return false;
        }
        match self.columns(table) {
            None => false,
            Some(None) => true,
            Some(Some(granted)) => columns.all(|c| granted.contains(c)),
        }
    }

    /// Does it see `object`? A table or view (as the catalog names it, `l.t` for another lake's) when it may read any of
    /// its columns (SELECT, S27); the lake's own records (its users, identity providers, shares) when it is whole.
    pub fn sees(&self, object: Object) -> bool {
        match (&self.access, object) {
            (None, _) => true,
            (Some(a), Object::Table(t)) => a.may(&Privilege::Select, t),
            (Some(a), Object::Sequence(s)) => a.sequence(s, Action::Select),
            (Some(_), Object::Lake) => false,
        }
    }

    /// The same, for a table or view of another lake attached here (`l.t`, `l.s.t`): only grants naming it count, as its
    /// reads ask (`named`). ON ALL TABLES and ON SCHEMA are this lake's, so they show none of another's.
    pub fn sees_named(&self, table: &str) -> bool {
        match self.own(table) {
            Some(t) => self.sees(Object::Table(&t)),
            None => self.access.as_ref().is_none_or(|a| a.named(&Privilege::Select, table).is_some()),
        }
    }

    /// Does it know `table` (as the catalog names it) is there? Whole, or holding any privilege on it (SELECT, INSERT,
    /// UPDATE or DELETE, on it, its schema or the lake). A table it doesn't know is answered as one that isn't there,
    /// 42P01, at every door: planning finds no such table, and `may` says "no table", so no answer tells it the table
    /// exists, nor its columns. One it knows but may not read or write is refused, 42501.
    pub fn knows(&self, table: &str) -> bool { self.access.as_ref().is_none_or(|a| a.knows(table)) }

    /// The same, for a table of another lake attached here (`l.t`, `l.s.t`): only grants naming it count (`named`).
    pub fn knows_named(&self, table: &str) -> bool {
        match self.own(table) {
            Some(t) => self.knows(&t),
            None => self.access.as_ref().is_none_or(|a| a.knows_named(table)),
        }
    }

    /// `e`, as it is told it at every door. Where a write broke a constraint, what stands after the constraint's name is for one
    /// who may read what it names, as Postgres gives its DETAIL: a key's columns and the row's values of them, and every
    /// column, for a CHECK's condition. A FOREIGN KEY's parent is named to one who knows it is there. A temporary table is its
    /// session's own. Told twice, it is as told once.
    pub fn told(&self, e: anyhow::Error) -> anyhow::Error {
        if self.whole() {
            return e;
        }
        let Some(about) = crate::codes::about(&e).filter(|a| !a.table.starts_with("pg_temp.")).cloned() else { return e };
        // (a parent's row that another table's key names is told by the child's rights, not the parent's: `told_of_child`)
        if let Some(parent) = about.parent.clone() {
            return self.told_of_child(e, &about, &parent);
        }
        let Some(name) = about.constraint.as_ref().map(|c| format!("\"{c}\"")) else { return e };
        let said = crate::codes::words(&e);
        let Some((before, why)) = said.split_once(&format!("{name}: ")) else { return e };
        // (another database's table is read by the grants naming it here, `l.t`, as its reads are)
        let there = |t: &str| about.database.as_ref().map(|db| format!("{db}.{t}"));
        let (columns, rows) = match there(&about.table) {
            Some(t) => (self.columns_named(&t), self.rows_named(&Privilege::Select, &t)),
            None => (self.columns(&about.table), self.rows(&Privilege::Select, &about.table)),
        };
        let reads = |c: &str| columns.as_ref().is_some_and(|these| these.as_ref().is_none_or(|these| these.contains(c)));
        let told = match why.strip_prefix("Key (").and_then(|key| key.split_once(")=(")) {
            Some((key, _)) if rows.is_none() && key.split(", ").all(reads) => {
                let parent = why.rsplit_once("is not present in table \"").and_then(|(row, t)| Some((row, t.strip_suffix('"')?)));
                match parent {
                    Some((row, t)) if !there(t).map_or_else(|| self.knows(t), |t| self.knows_named(&t)) => format!(": {row}is not present in the table it references"),
                    _ => return e,
                }
            }
            None if columns == Some(None) || why.starts_with("MATCH FULL") => return e,
            _ => String::new(),
        };
        about.on(crate::codes::coded(crate::codes::of(&e), format!("{before}{name}{told}")))
    }

    /// `told`, of a change to `parent`'s rows that rows of another table, `about`'s, refused: that table is named to one who knows it
    /// is there, and the key to one who reads it of every row of the parent, in Postgres's words either way.
    fn told_of_child(&self, e: anyhow::Error, about: &crate::codes::About, parent: &str) -> anyhow::Error {
        let there = |t: &str| about.database.as_ref().map(|db| format!("{db}.{t}"));
        let (code, short) = (crate::codes::of(&e), |t: &str| crate::text::split(t).1.to_string());
        if !there(&about.table).map_or_else(|| self.knows(&about.table), |t| self.knows_named(&t)) {
            let alone = crate::codes::About { table: parent.into(), constraint: None, parent: None, ..about.clone() };
            return alone.on(crate::codes::coded(code, format!("update or delete on table \"{}\" violates a foreign key constraint of another table", short(parent))));
        }
        let said = crate::codes::words(&e);
        let Some((before, key)) = said.split_once(": Key (").and_then(|(b, row)| Some((b, row.split_once(")=(")?.0))) else { return e };
        let (columns, rows) = match there(parent) {
            Some(t) => (self.columns_named(&t), self.rows_named(&Privilege::Select, &t)),
            None => (self.columns(parent), self.rows(&Privilege::Select, parent)),
        };
        let reads = |c: &str| columns.as_ref().is_some_and(|these| these.as_ref().is_none_or(|these| these.contains(c)));
        match rows.is_none() && key.split(", ").all(reads) {
            true => e,
            false => about.clone().on(crate::codes::coded(code, format!("{before}: Key is still referenced from table \"{}\"", short(&about.table)))),
        }
    }

    /// The columns of `table` (as the catalog names it) it reads: None, none; Some(None), every column; Some(these).
    pub fn columns(&self, table: &str) -> Option<Option<std::collections::HashSet<String>>> { self.access.as_ref().map_or(Some(None), |a| a.columns(&Privilege::Select, table)) }

    /// SELECT's columns of `table`, a table of another lake attached here (`named`): as `columns`, of the grants naming it.
    pub fn columns_named(&self, table: &str) -> Option<Option<std::collections::HashSet<String>>> { self.named(&Privilege::Select, table) }

    /// Does it read all of `table` (as the catalog names it): every column, and every row (no grant's filter on its rows)?
    /// Whole: always. `may`'s SelectAll asks it (a whole read: a load, COPY TO, a stream), and a listing tells it of each
    /// table it lists (`ddl::Listed::whole`), so the two differ only under MAX_ROWS, which `may` refuses a stream (`uncut`)
    /// while this still says the grants read it all.
    pub fn reads_all(&self, table: &str) -> bool { self.columns(table) == Some(None) && self.rows(&Privilege::Select, table).is_none() }

    /// The same, for a table of another lake attached here (`l.t`, `l.s.t`): only grants naming it count (`named`).
    pub fn reads_all_named(&self, table: &str) -> bool { self.columns_named(table) == Some(None) && self.rows_named(&Privilege::Select, table).is_none() }

    /// `privilege`'s columns of `table`, a table of another lake attached here (`l.t`, `l.s.t`): only grants naming it count;
    /// ON ALL TABLES and ON SCHEMA are this lake's.
    pub fn named(&self, privilege: &Privilege, table: &str) -> Option<Option<std::collections::HashSet<String>>> {
        match (self.own(table), &self.access) {
            (Some(t), Some(a)) => a.columns(privilege, &t), // (its branch's: its grants here, `own`)
            (_, a) => a.as_ref().map_or(Some(None), |a| a.named(privilege, table)),
        }
    }

    /// The columns of `table` (as the catalog names it; `attached`: another lake's here, `l.t`) whom it is for may use for
    /// `privilege` with SQL's own statements, as `has_table_privilege` and its kin say: None, none; Some(None), every column;
    /// Some(these). Its grants', where the gate lets it do so at all (`may_in`: a token's role, READ ONLY, WRITES TO BRANCH).
    pub fn holds(&self, privilege: &Privilege, table: &str, attached: bool) -> Option<Option<std::collections::HashSet<String>>> {
        let columns = match attached {
            true => self.named(privilege, table),
            false => self.access.as_ref().map_or(Some(None), |a| a.columns(privilege, table)),
        }?;
        // (asked only of what its grants give, so it is never told here that a table isn't there: `told_unseen`)
        let (a, action) = (self.asker.as_deref()?, Action::of(privilege)?);
        may_in(&a.name, a.role, self, action, Object::Table(table), Via::Sql).is_ok().then_some(columns)
    }

    /// May it use the secret `name` (GRANT USAGE ON SECRET)?
    pub fn secret(&self, name: &str) -> bool { self.access.as_ref().is_none_or(|a| a.secret(name)) }

    /// May it use the object `name` of an extension's `kind` for `privilege` (`READ` on a connection)? Whole: always.
    pub fn may_use(&self, kind: &str, name: &str, privilege: &Privilege) -> bool { self.access.as_ref().is_none_or(|a| a.may_use(kind, name, privilege)) }

    /// The schemas a user granted CLONE may branch (ADR-058): None, no CLONE grant (and a whole scope, which needs none);
    /// Some(none), every schema (CLONE ON DATABASE); Some(these), CLONE ON SCHEMA.
    pub fn clones(&self) -> Option<Vec<String>> { self.access.as_ref().and_then(|a| a.clones()) }

    /// May it branch `db`, a database attached here, through its attachment (GRANT CLONE ON DATABASE db)?
    pub fn clones_of(&self, db: &str) -> bool { self.access.as_ref().is_none_or(|a| a.clones_of(db)) }

    /// Is it a user granted APPLY on this database (`apply::applier`)? A whole scope applies by its role instead: false.
    pub fn applies(&self) -> bool { self.access.as_ref().is_some_and(|a| a.applies()) }

    /// Is it a user granted APPROVE on this database (E3: `apply::approve`)? A whole scope approves by its role instead: false.
    pub fn approves(&self) -> bool { self.access.as_ref().is_some_and(|a| a.approves()) }

    /// Is it shown routines' code, tasks' statements and views' queries (S27): a token, a superuser, an open node,
    /// and a user who could hold them anyway (APPLY deploys them, CLONE ON DATABASE copies them into a branch it
    /// owns)? A user granted some tables is shown their names and parameters only.
    pub fn shows_code(&self) -> bool { self.access.as_ref().is_none_or(|a| a.applies() || a.approves() || a.clones().is_some_and(|s| s.is_empty())) }

    /// The names whose grants it has: a user's own, its roles' and public's. None: whole.
    pub fn names(&self) -> Option<&std::collections::HashSet<String>> { self.access.as_ref().map(|a| &a.names) }
}

/// The table a write changes (as the catalog names it; empty: the lake's) and what it asks to do to it.
pub fn asks(stmt: &Stmt) -> (String, Vec<Action>) {
    match stmt {
        Stmt::Insert(t, _) | Stmt::InsertInto(t, ..) | Stmt::CopyInto(t, ..) => (catalog_name(t), vec![Action::Insert]), // (COPY INTO's rows are an INSERT's)
        Stmt::Update(t, ..) => (catalog_name(t), vec![Action::Update]),
        Stmt::Delete(t, _) => (catalog_name(t), vec![Action::Delete]),
        Stmt::Truncate(ts, _) => (ts.first().map(|t| catalog_name(t)).unwrap_or_default(), vec![Action::Delete]), // (each one's: `may_write`)
        Stmt::Merge(m) => (catalog_name(&m.target), m.privileges().iter().filter_map(Action::of).collect()),
        // (a `$` table is Pondra's: a superuser's CREATE or definition of one is refused as a row write to it is. A replace's
        // staged table is defined by the leader's own steps, which no door checks: `write::create_as`)
        Stmt::Create(c) => (catalog_name(&crate::text::object(&c.name)), vec![Action::Define]),
        Stmt::Define(t, _) | Stmt::AddColumn(t, ..) | Stmt::SetOptions(t, ..) | Stmt::AddKey(t, ..) | Stmt::AddFilled(t, ..) | Stmt::Retype(t, _) => (catalog_name(t), vec![Action::Define]),
        // (an extension's statement: the right its entry names, `statements::role`, an admin's for each today)
        // (UNDROP of a kind one of them drops: that DROP's right)
        Stmt::Ddl(ds) if ds.iter().any(|d| matches!(d, crate::ddl::Ddl::Entry { .. }) || crate::statements::undrops_entry(d)) => (String::new(), Action::of_role(crate::statements::role(ds)).into_iter().collect()),
        Stmt::Ddl(_) => (String::new(), vec![Action::Define]),
        Stmt::CopyTo(..) => (String::new(), vec![Action::Export]),
        // (as DELETE /files took it: a writer's, and a `.py`, code a node runs, an admin's)
        Stmt::UndropFile(p) => (String::new(), vec![if crate::auth::py_name(p) { Action::RunCode } else { Action::Write }]),
        // (a statement written wrong, or a temporary object of another session's: its own answer says why)
        _ => (String::new(), vec![]),
    }
}

/// What rows written to a table ask beyond INSERT, as SQL's own writes do (S11): rows that replace their key's
/// (`replaces`: ON CONFLICT DO UPDATE asks UPDATE) and rows taken out (`deletes`: DELETE). A door that takes rows or
/// another engine's commits (`/append`, Flight's DoPut, Kafka's produce, COPY FROM, an Iceberg engine's commit) asks them
/// once it knows, so a user granted INSERT alone neither overwrites nor deletes through a back door.
pub fn changing(replaces: bool, deletes: bool) -> impl Iterator<Item = Action> {
    [(replaces, Action::Update), (deletes, Action::Delete)].into_iter().filter_map(|(asked, action)| asked.then_some(action))
}

/// When a stream that goes on ends (design §5 `follow`, step 6 piece 4: l7-wip/step6-piece4-follow-plan.md): once its
/// caller may no longer have it. Every long-lived stream ends through it: the commit feed, `/watch`, `/live` and Flight's
/// follow stream. A REVOKE, a DROP USER, a new password or a token taken back is a commit that moves the rights version
/// (`Catalog::rights_changed`), so it is asked again as that commit is applied, on every node: one node's revoke ends a
/// stream on another with the commit, not a second later. Else its credential's end (`Principal::until`): the one timer.
/// Nothing else wakes it (11-08 audit M7: it woke every second, rights moved or not).
///
/// Asked again, its credential signs in the door's way (`signin::again`) and must still be let have the stream (`still`),
/// else it ends, and is audited as `Principal::again` does. An open node's anyone (`who` None: nothing signed) goes on
/// until the lake signs its users in, its first CREATE USER. The nodes' own (`operator`, a token's) never end. `who` is
/// the caller its door signed in, given now: the stream is polled after the request's scope has ended.
pub fn follow_until(app: crate::app::App, who: Option<Principal>, operator: bool, header: Option<String>, still: impl Fn(&Principal) -> bool + Send + Sync + 'static) -> impl std::future::Future<Output = ()> + Send + 'static {
    followed(app, who, operator, header, still).0
}

/// `follow_until`, and whom it last signed in: a stream that answers as its caller asks it, never signing in again on its
/// own (`/live`: 11-30 audit M4). The receiver closes as the stream ends; it never changes for the nodes' own.
pub fn followed(app: crate::app::App, who: Option<Principal>, operator: bool, header: Option<String>, still: impl Fn(&Principal) -> bool + Send + Sync + 'static) -> (impl std::future::Future<Output = ()> + Send + 'static, tokio::sync::watch::Receiver<Principal>) {
    let who = who.unwrap_or_else(|| Principal::of(Role::None)); // (nothing signed: asked once the rights move)
    let (now, current) = tokio::sync::watch::channel(who.clone());
    let follow = async move {
        if operator || who.operator {
            return std::future::pending().await;
        }
        let mut moved = app.lake.cat.rights_changed();
        let mut who = who;
        loop {
            moved.borrow_and_update(); // (seen before it is asked: a move while it signs in wakes the wait below)
            let signed = who.again(&app, || async {
                match crate::signin::again(&app, &crate::auth::Credential::of_header(header.as_deref())).await {
                    Ok(p) if still(&p) => Ok(p),
                    _ if app.open().await => Ok(who.clone()), // (an open node's anyone, until it signs its users in)
                    Ok(_) => Err("it may no longer have this answer (a grant taken back, or a superuser no more)".to_string()),
                    Err(why) => Err(why),
                }
            });
            who = match signed.await {
                None => who,
                Some(Ok(p)) => p,
                Some(Err(_)) => return,
            };
            now.send_replace(who.clone());
            if !moved_or_ended(&mut moved, &who).await {
                return; // (the catalog is gone: its node stops)
            }
        }
    };
    (follow, current)
}

/// Until `who` may have to sign in again: a commit moves the lake's rights (`moved`, from `Catalog::rights_changed`, past
/// what it last saw) or its credential ends (`Principal::until`). False once the catalog is gone (its node stops). What
/// `follow_until` waits on between sign-ins, and Kafka's long-poll fetch, which answers then with what it has so its next
/// request signs in again (`kafka::fetch`). Never, for an operator (`Principal::stale`).
pub async fn moved_or_ended(moved: &mut tokio::sync::watch::Receiver<u64>, who: &Principal) -> bool {
    if who.operator {
        return std::future::pending().await;
    }
    // (its end, on the core's clock, as `stale` reads it: a millisecond past, so `stale` sees it ended. An end already
    // past, as an open node's anyone may keep, waits for the rights alone)
    let at = crate::clock::wall_ms();
    let ends = who.until.filter(|u| *u >= at).map(|u| std::time::Duration::from_millis(u - at + 1));
    tokio::select! {
        moved = moved.changed() => moved.is_ok(),
        _ = async { match ends { Some(d) => tokio::time::sleep(d).await, None => std::future::pending().await } } => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::users::{Access, Grant, On};
    use std::sync::Arc;

    fn user(grants: &[(&str, On, &[&str])]) -> Principal {
        let grants = grants.iter().map(|(p, on, cols)| Grant { privilege: Privilege::of(p), on: on.clone(), columns: cols.iter().map(|c| c.to_string()).collect(), rows: None }).collect();
        Principal { name: "ann".into(), scope: Scope::granted(Arc::new(Access::granted(grants))), ..Principal::of(Role::Read) }
    }

    fn said(r: Result<(), Refusal>) -> String { r.err().map(|r| r.text).unwrap_or_else(|| "ok".into()) }

    /// A user with APPLY on a database may REFRESH it, and nothing else that defines it: DROP TABLE is still refused (E5).
    #[test]
    fn apply_lets_a_user_refresh_and_nothing_more() {
        let apply = Grant { privilege: Privilege::Apply, on: On::Lake, columns: vec![], rows: None };
        let ann = Principal { name: "ann".into(), scope: Scope::granted(Arc::new(Access::granted(vec![apply]))), ..Principal::of(Role::Read) };
        let refresh = Stmt::Ddl(vec![crate::ddl::Ddl::Refresh { database: None, tables: vec![], pinned: None, reads: None }]);
        assert!(may_write(&ann, &refresh).is_ok(), "APPLY refreshes");
        let drop = Stmt::Ddl(vec![crate::ddl::Ddl::DropTable { name: "t".into(), if_exists: false, purge: false, made_by: None }]);
        assert!(may_write(&ann, &drop).is_err(), "APPLY doesn't drop a table");
        let mut reader = Access::granted(vec![Grant { privilege: Privilege::Apply, on: On::Lake, columns: vec![], rows: None }]);
        reader.limits.read_only = Some(true);
        let read_only = Principal { scope: Scope::granted(Arc::new(reader)), ..ann.clone() };
        assert!(may_write(&read_only, &refresh).is_err(), "READ ONLY is refused, APPLY or not");
        let select = Principal { name: "ann".into(), scope: Scope::granted(Arc::new(Access::granted(vec![Grant { privilege: Privilege::Select, on: On::Table("t".into()), columns: vec![], rows: None }]))), ..Principal::of(Role::Read) };
        let told = format!("{:#}", may_write(&select, &refresh).expect_err("SELECT alone doesn't refresh"));
        assert!(told.contains("APPLY"), "{told}");
    }

    /// A project's fence stays on whatever is made of its scope, and a row door writes no table outside it (ADR-163).
    #[test]
    fn a_fence_stays_on_its_scope_and_holds_at_the_row_doors() {
        let fence = crate::protect::Fence { project: "sales".into(), schemas: vec!["sales".into()], ..Default::default() };
        let who = |p: Principal| Principal { scope: p.scope.clone().fenced(fence.clone()), ..p };
        let filter = Grant { privilege: Privilege::Update, on: On::Table("sales.t".into()), columns: vec![], rows: Some("id > 1".into()) };
        let filtered = who(Principal { scope: Scope::granted(Arc::new(Access::granted(vec![filter]))), ..Principal::of(Role::Read) });
        assert_eq!(filtered.scope.writing(&Privilege::Update, "sales.t").fence(), Some(&fence));
        assert_eq!(filtered.asking().scope.fence(), Some(&fence));
        let admin = who(Principal::of(Role::Admin));
        for via in [Via::Door, Via::Writer] {
            for (table, ok) in [("sales.t", true), ("finance.t", false), ("t", false), ("public.t", false), ("shop.sales.t", false)] {
                assert_eq!(may_via(&admin, Action::Insert, Object::Table(table), via).is_ok(), ok, "{table} {via:?}");
                assert!(may_via(&admin, Action::SelectAll, Object::Table(table), via).is_ok(), "{table} is read");
                assert!(may_via(&admin, Action::Lock, Object::Table(table), via).is_ok(), "{table} is read FOR UPDATE");
            }
        }
        // (as SQL writes: `protect::outside` asked its names first. one of Pondra's own is refused each way, inside or not)
        for (table, ways) in [("sales.t", [true, true, true]), ("Sales.t", [false, false, true]), ("finance.t", [false, false, true]), ("sales.t$old", [false, false, false]), ("finance.t$old", [false, false, false])] {
            for (via, ok) in [Via::Door, Via::Writer, Via::Sql].into_iter().zip(ways) {
                assert_eq!(may_via(&admin, Action::Update, Object::Table(table), via).is_ok(), ok, "{table} {via:?}");
            }
        }
        let told = said(may(&admin, Action::Delete, Object::Table("finance.t")));
        assert_eq!(told, "permission denied: project sales works in sales ([project] schemas), so it may not change finance.t");
        assert!(may(&Principal::of(Role::Admin), Action::Insert, Object::Table("finance.t")).is_ok(), "no fence, no change");
    }

    /// An error names a column where DataFusion wrote one (`says_column`): by its table's name, an alias's or in quotes, never
    /// by a word that is spelled as it.
    #[test]
    fn a_column_is_told_from_a_word() {
        for (text, table, named) in [
            ("column \"crm.t.pay\" must appear in the GROUP BY clause", Some("crm.t"), true),
            ("Too many columns! The subquery should only return one column: t.id, t.pay", Some("t"), true),
            ("column \"s.pay\" must appear in the GROUP BY clause", None, true),
            ("Incompatible inputs for Union on column 'pay'", None, true),
            ("Schema error: Ambiguous reference to unqualified field name pay", None, true),
            ("one of the rows to pay is short", None, false),
            ("t.payroll is short, last.pay is not", Some("t"), false),
            ("t.payroll is short", None, false),
        ] {
            assert_eq!(says_column(text, table, "pay"), named, "{text}");
        }
    }

    /// What stands after a broken constraint's name is told to whom may read what it names (`Scope::told`): another database's
    /// table by the grants that name it here, never this one's of its name, and a session's own temporary table whole.
    #[test]
    fn a_broken_constraint_is_told_by_what_its_writer_may_read() {
        use crate::codes::{about, coded, of, there, words, About};
        const KEY: &str = ": Key (id, note)=(1, x) already exists";
        const CHECK: &str = ": CHECK (id < 5)";
        const LINK: &str = ": Key (id)=(7) is not present in table \"p\"";
        let broken = |table: &str, why: &str| About::constraint(table, "k").on(coded("23505", format!("it breaks \"k\"{why}")));
        let on = |t: &str| On::Table(t.into());
        let filtered = Grant { privilege: Privilege::Select, on: on("t"), columns: vec![], rows: Some("id > 1".into()) };
        let filtered = Principal { scope: Scope::granted(Arc::new(Access::granted(vec![filtered]))), ..Principal::of(Role::Read) };
        for (who, e, told) in [
            (user(&[("insert", on("t"), &[])]), broken("t", KEY), ""),
            (user(&[("select", on("t"), &["id"])]), broken("t", KEY), ""),
            (user(&[("select", on("t"), &["id", "note"])]), broken("t", KEY), KEY),
            (user(&[("select", on("t"), &["id"])]), broken("t", CHECK), ""),
            (user(&[("select", on("t"), &[])]), broken("t", CHECK), CHECK),
            (filtered.clone(), broken("t", KEY), ""), // (a row its filter hides may hold the key)
            (filtered, broken("t", CHECK), CHECK),
            // (the row's own key is its writer's to read, though not the name of a table they know nothing of)
            (user(&[("select", on("t"), &[])]), broken("t", LINK), ": Key (id)=(7) is not present in the table it references"),
            (user(&[("select", on("t"), &[]), ("insert", on("p"), &[])]), broken("t", LINK), LINK),
            (user(&[("insert", on("t"), &[])]), broken("pg_temp.t", KEY), KEY),
            (user(&[("select", on("t"), &[])]), there(broken("t", KEY), "shop"), ""),
            (user(&[("select", on("shop.t"), &[])]), there(broken("t", KEY), "shop"), KEY),
            (user(&[("select", on("shop.t"), &[])]), broken("t", KEY), ""),
            (Principal::node(), broken("t", LINK), LINK),
        ] {
            let of_it = about(&e).cloned();
            let e = who.scope.told(who.scope.told(e)); // (a statement's end and its door both ask)
            assert_eq!((of(&e), words(&e), about(&e).cloned()), ("23505", format!("it breaks \"k\"{told}"), of_it), "{:?}", who.scope.key());
        }
        // (a FOREIGN KEY's child is named to one who knows it, and its key is told only to one who reads the parent's rows; one who
        // knows neither child nor key gets the parent's name alone, so the child's name never leaks to a DELETE on the parent)
        let child_key = |words: &str| About { parent: Some("p".into()), ..About::constraint("c", "k") }.on(coded("23503", words));
        let names = "update or delete on table \"p\" violates foreign key constraint \"k\" on table \"c\"";
        let full = format!("{names}: Key (id)=(1) is still referenced from table \"c\"");
        let masked = format!("{names}: Key is still referenced from table \"c\"");
        let alone = "update or delete on table \"p\" violates a foreign key constraint of another table";
        for (who, told, table) in [
            (user(&[("select", on("p"), &[]), ("select", on("c"), &[])]), full.clone(), "c"),
            (user(&[("delete", on("p"), &[]), ("select", on("c"), &[])]), masked, "c"),
            (user(&[("delete", on("p"), &[])]), alone.to_string(), "p"),
        ] {
            let e = who.scope.told(who.scope.told(child_key(&full)));
            assert_eq!((of(&e), words(&e), about(&e).map(|a| a.table.to_string())), ("23503", told, Some(table.to_string())), "{:?}", who.scope.key());
        }
    }

    /// A privilege is kept as the word a grant always kept (users' files read as before), shown in upper case, and a word
    /// no core privilege names is an extension kind's own.
    #[test]
    fn a_privilege_is_kept_as_its_word() {
        for p in [Privilege::Select, Privilege::Insert, Privilege::Update, Privilege::Delete, Privilege::Usage, Privilege::Clone, Privilege::Apply, Privilege::Approve] {
            assert_eq!(Privilege::of(p.word()), p);
            assert_eq!(Privilege::of(&p.to_string()), p, "in any case");
            assert_eq!(serde_json::to_string(&p).unwrap(), format!("\"{}\"", p.word()));
            assert_eq!(serde_json::from_str::<Privilege>(&format!("\"{}\"", p.word())).unwrap(), p);
        }
        assert_eq!(Privilege::of("READ"), Privilege::Of("read".into()));
        assert_eq!(Privilege::of("read").to_string(), "READ");
        let g: Grant = serde_json::from_str(r#"{"privilege":"select","on":{"kind":"table","name":"t"}}"#).unwrap();
        assert_eq!((g.privilege.clone(), serde_json::to_string(&g).unwrap().as_str()), (Privilege::Select, r#"{"privilege":"select","on":{"kind":"table","name":"t"}}"#));
        assert!(Privilege::TABLE.iter().all(Privilege::of_tables) && !Privilege::Usage.of_tables() && !Privilege::of("read").of_tables());
        assert_eq!(Privilege::TABLE.iter().filter_map(Action::of).filter_map(Action::privilege).collect::<Vec<_>>(), Privilege::TABLE);
    }

    /// The core's privileges to come (REVEAL, RUN AS: the connections design's C22 and C26) are no kind's own word.
    #[test]
    fn no_kind_takes_a_word_kept_for_the_core() {
        for k in crate::objects::all_kinds() {
            assert!(k.privileges.iter().all(|p| !Privilege::RESERVED.contains(&p.to_ascii_lowercase().as_str())), "{} takes a word kept for the core's privileges", k.name);
        }
    }

    /// WRITES TO BRANCH (step 6 piece 6d): a user's writes go to its branch alone, with its grants here on its branch's
    /// tables of the same names, never more; it reads here as granted; READ ONLY wins; a superuser has no branch.
    #[test]
    fn a_principal_under_writes_to_branch_writes_its_branch_alone() {
        let agent = |read_only: bool| {
            let mut a = Access::granted(vec![
                Grant { privilege: Privilege::Select, on: On::Table("t".into()), columns: vec![], rows: None },
                Grant { privilege: Privilege::Insert, on: On::Table("t".into()), columns: vec![], rows: None },
            ]);
            a.limits = crate::users::Limits { to_branch: Some(true), read_only: read_only.then_some(true), ..Default::default() };
            a.branch = a.limits.writes_to_branch().then(|| crate::users::Home { name: crate::agent::branch_name("Bot"), base: "/lake".into() }); // (as `users::principal_with` sets it)
            Principal { name: "Bot".into(), scope: Scope::granted(Arc::new(a)), ..Principal::of(Role::Write) }.asking()
        };
        let bot = agent(false);
        assert_eq!(bot.scope.branch(), Some("bot_agent"));
        assert_eq!((bot.scope.own("bot_agent.t"), bot.scope.own("bot_agent.public.t"), bot.scope.own("bot_agent.s.t")), (Some("t".into()), Some("t".into()), Some("s.t".into())));
        assert_eq!((bot.scope.own("t"), bot.scope.own("bot_agentx.t"), bot.scope.own("other.t")), (None, None, None));
        // (its branch's t, with its grants on t here; its branch's u, which it holds nothing on, unseen as here)
        assert_eq!(said(may(&bot, Action::Insert, Object::Table("bot_agent.public.t"))), "ok");
        assert_eq!(said(may(&bot, Action::Select, Object::Table("bot_agent.t"))), "ok");
        assert_eq!(said(may(&bot, Action::Update, Object::Table("bot_agent.t"))), "permission denied: UPDATE on t (GRANT UPDATE ON t TO Bot)");
        assert_eq!(may(&bot, Action::Insert, Object::Table("bot_agent.u")).err().map(|r| r.code), Some("42P01"));
        assert!(bot.scope.sees_named("bot_agent.t") && !bot.scope.sees_named("bot_agent.u") && bot.scope.knows_named("bot_agent.public.t"));
        assert_eq!(bot.scope.named(&Privilege::Insert, "bot_agent.t"), Some(None));
        assert_eq!(bot.scope.named(&Privilege::Insert, "other.t"), None, "another database's: only grants naming it, as before");
        // (here: it reads as granted, and writes nothing, whatever it holds)
        assert_eq!(said(may(&bot, Action::Select, Object::Table("t"))), "ok");
        let refused = "permission denied: Bot's writes go to its branch bot_agent (WRITES TO BRANCH), so it may not write t here: its sessions start in bot_agent, where SQL's INSERT, UPDATE, DELETE and MERGE write";
        assert_eq!(said(may(&bot, Action::Insert, Object::Table("t"))), refused);
        assert_eq!(said(may(&bot, Action::Insert, Object::Table("other.t"))), refused.replace("write t", "write other.t"));
        assert!(said(may(&bot, Action::Write, Object::Lake)).starts_with("permission denied: Bot's writes go to its branch bot_agent"));
        // (READ ONLY wins: no branch, and no write anywhere)
        let ro = agent(true);
        assert_eq!(ro.scope.branch(), None);
        assert!(said(may(&ro, Action::Insert, Object::Table("bot_agent.t"))).contains("is READ ONLY"));
        // (a superuser and the node take no options: no branch)
        assert_eq!((Principal::node().scope.branch(), Principal::token(Role::Admin).scope.branch()), (None, None));
    }

    /// MAX_ROWS: a stream of a table's rows whole has no end to cut at, so a principal under it may not read one (SelectAll:
    /// `/watch`, MCP's `changes`, Kafka, Flight's follow, the Iceberg catalog), whatever it is granted; it queries as granted,
    /// its writes read their own rows (RETURNING) and a key's row is read (`/lookup`), both as SQL, and with MAX_ROWS 0 or
    /// none it streams as before.
    #[test]
    fn a_principal_under_max_rows_streams_no_table_whole() {
        let capped = |max_rows: Option<u64>| {
            let mut a = Access::granted(vec![Grant { privilege: Privilege::Select, on: On::Table("t".into()), columns: vec![], rows: None }]);
            a.limits = crate::users::Limits { max_rows, ..Default::default() };
            Principal { name: "bot".into(), scope: Scope::granted(Arc::new(a)), ..Principal::of(Role::Read) }.asking()
        };
        let bot = capped(Some(5));
        let refused = "permission denied: MAX_ROWS 5 holds bot (an option of its own or of a role it holds), and a stream of a table's rows has no end to cut at: query it, with a LIMIT";
        assert_eq!(said(may(&bot, Action::SelectAll, Object::Table("t"))), refused);
        assert_eq!(may(&bot, Action::SelectAll, Object::Table("t")).err().map(|r| r.code), Some("42501"));
        assert_eq!(said(may(&bot, Action::Select, Object::Table("t"))), "ok", "a query: its answer is cut instead");
        assert_eq!(may_in(&bot.name, bot.role, &bot.scope, Action::SelectAll, Object::Table("t"), Via::Sql).map_err(|r| r.text), Ok(()), "RETURNING, a key's row: as SQL");
        for unlimited in [capped(None), capped(Some(0))] {
            assert_eq!(said(may(&unlimited, Action::SelectAll, Object::Table("t"))), "ok", "no MAX_ROWS, or MAX_ROWS 0: streams as before");
        }
        assert_eq!(said(may(&Principal::token(Role::Read), Action::SelectAll, Object::Table("t"))), "ok", "a token takes no options");
    }

    /// Every action, by a token of each role, a superuser and a user with grants: what `may` answers, in its words.
    #[test]
    fn may_decides_from_the_role_and_the_grants() {
        let t = Object::Table("public.t");
        let reader = Principal::token(Role::Read);
        let writer = Principal::token(Role::Write);
        let admin = Principal::token(Role::Admin);
        assert_eq!(said(may(&reader, Action::Select, t)), "ok");
        assert_eq!(said(may(&reader, Action::SelectAll, t)), "ok");
        assert_eq!(said(may(&reader, Action::Insert, t)), "this token may not write: it needs a write token, or a user granted a write");
        assert_eq!(said(may(&reader, Action::Write, Object::Lake)), "this token may not write: it needs a write token, or a user granted a write");
        assert_eq!(said(may(&reader, Action::Lock, t)), "this token may not take rows FOR UPDATE, as an UPDATE does: it needs a write token, or a user granted a write");
        assert_eq!(said(may(&Principal::token(Role::None), Action::Select, t)), "this token may not read: it needs a token, or a user's sign-in");
        assert_eq!(said(may(&writer, Action::Delete, t)), "ok");
        assert_eq!(said(may(&writer, Action::Write, Object::Lake)), "ok");
        assert_eq!(said(may(&writer, Action::Define, Object::Lake)), "this token may not change the lake's tables, views, schemas, routines or users: it needs an admin token, or a superuser");
        assert_eq!(said(may(&writer, Action::Export, Object::Lake)), "this token may not write files outside the lake: it needs an admin token, or a superuser");
        assert_eq!(said(may(&writer, Action::RunCode, Object::Lake)), "this token may not run code on the node: it needs an admin token, or a superuser");
        assert_eq!(said(may(&admin, Action::Define, t)), "ok");
        assert_eq!(said(may(&admin, Action::Export, Object::Lake)), "ok");
        assert_eq!(said(may(&admin, Action::RunCode, Object::Lake)), "ok");

        let ann = user(&[("select", On::Table("t".into()), &["a"]), ("insert", On::Table("t".into()), &[]), ("select", On::Schema("s".into()), &[])]);
        assert_eq!(said(may(&ann, Action::Select, t)), "ok"); // (some columns: planning picks them)
        assert_eq!(said(may(&ann, Action::SelectAll, t)), "permission denied: SELECT on every column of t (GRANT SELECT ON t TO ann)");
        assert_eq!(said(may(&ann, Action::SelectAll, Object::Table("s.u"))), "ok");
        assert_eq!(said(may(&ann, Action::Insert, t)), "ok");
        assert_eq!(said(may(&ann, Action::Update, t)), "permission denied: UPDATE on t (GRANT UPDATE ON t TO ann)");
        assert_eq!(said(may(&ann, Action::Lock, t)), "permission denied: UPDATE on t (GRANT UPDATE ON t TO ann)");
        assert_eq!(said(may(&ann, Action::Delete, Object::Table("s.u"))), "permission denied: DELETE on s.u (GRANT DELETE ON s.u TO ann)"); // (it knows s.u: SELECT on s)
        assert_eq!(said(may(&ann, Action::Delete, Object::Table("u"))), "no table u"); // (no privilege on u: as if it weren't there)
        assert_eq!((may(&ann, Action::SelectAll, Object::Table("u")).unwrap_err().code, may(&ann, Action::Insert, Object::Table("u")).unwrap_err().code), ("42P01", "42P01"));
        assert!(said(may(&ann, Action::Define, t)).starts_with("this user may not change the lake's tables"));
        assert_eq!(said(may(&ann, Action::Export, Object::Lake)), "this user may not write files outside the lake: it needs an admin token, or a superuser");
        assert_eq!(said(may(&ann, Action::Write, Object::Lake)), "this user may not write: it needs a write token, or a user granted a write"); // (a reader's role)
        let bob = Principal { role: Role::Write, ..ann.clone() };
        assert_eq!(said(may(&bob, Action::Write, Object::Lake)), "ok"); // (a user granted a write: CHECKPOINT, the workspace's files)
        assert_eq!(said(may(&bob, Action::RunCode, Object::Lake)), "this user may not run code on the node: it needs an admin token, or a superuser");
        assert_eq!(may(&ann, Action::Update, t).unwrap_err().code, "42501");
    }

    /// The lake's records and a table's old versions: nobody writes them, and only a superuser streams their rows.
    #[test]
    fn hidden_tables_are_pondras() {
        let audit = Object::Table("pondra$audit");
        let all = user(&[("select", On::Lake, &[]), ("insert", On::Lake, &[])]);
        assert_eq!(said(may(&Principal::token(Role::Admin), Action::Insert, audit)), "pondra$audit is written by Pondra alone");
        assert_eq!(said(may(&Principal::token(Role::Admin), Action::Define, audit)), "pondra$audit is written by Pondra alone");
        assert_eq!(said(may(&all, Action::Insert, audit)), "pondra$audit is written by Pondra alone");
        assert_eq!(said(may(&Principal::token(Role::Admin), Action::SelectAll, audit)), "ok");
        assert_eq!(said(may(&Principal::token(Role::Write), Action::SelectAll, audit)), "permission denied: pondra$audit is Pondra's own, and its rows stream to a superuser only");
        assert_eq!(said(may(&all, Action::SelectAll, audit)), "permission denied: pondra$audit is Pondra's own, and its rows stream to a superuser only");
    }

    /// A column that isn't there is said without the columns that are, to a user with grants: they may be ones it may not
    /// read (`super::said`). A token and a superuser are told them, and the nearest.
    #[tokio::test]
    async fn a_missing_column_names_no_other_to_a_user_with_grants() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{field_not_found, DFSchema};
        let schema = DFSchema::try_from_qualified_schema("t", &Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("card", DataType::Utf8, true)])).unwrap();
        let schema = &schema;
        let told = move |p: Principal| async move { super::said_to(&p.scope, field_not_found(Some("t"), "car", schema)).to_string() };
        let ann = user(&[("select", On::Table("t".into()), &["id"])]);
        assert_eq!(told(ann).await, "Schema error: No field named t.car.", "the column as the statement named it, and no other");
        let admin = told(Principal::token(Role::Admin)).await;
        assert!(admin.contains("Did you mean 't.card'?") && admin.contains("Valid fields are t.id, t.card."), "{admin}");
        assert_eq!(crate::codes::of(&anyhow::Error::new(super::said_to(&Scope::nothing(), field_not_found(Some("t"), "car", schema)))), "42703");
        // (where the column stood stays, without the planner's words beside it, which may name another)
        use datafusion::common::{Diagnostic, Location, Span};
        let span = Span::new(Location { line: 1, column: 8 }, Location { line: 1, column: 12 });
        let placed = move || field_not_found(Some("t"), "car", schema).with_diagnostic(Diagnostic::new_error("column 't.car' not found", Some(span)).with_help("did you mean 't.card'?", None));
        let ann = user(&[("select", On::Table("t".into()), &["id"])]);
        let e = anyhow::Error::new(super::said_to(&ann.scope, placed()));
        assert_eq!((crate::engine::spot(&e), e.to_string()), (Some((1, 8)), "Schema error: No field named t.car.".to_string()));
        let words = format!("{:?}", e.chain().find_map(|c| c.downcast_ref::<datafusion::error::DataFusionError>()).and_then(|d| d.diagnostic()));
        assert!(!words.contains("card"), "{words}");
    }

    /// Whoever isn't signed in sees nothing (11-08 audit M8), as it may do nothing: no table, column or name, no code, and no
    /// answer kept under a whole scope's key; nor does a session planned for no one. The node's own work sees everything, and
    /// so does a token.
    #[test]
    fn no_one_sees_nothing() {
        let sees = |s: &Scope| (s.whole(), s.sees(Object::Table("t")), s.columns("t").is_some(), s.reads("t", ["a"].into_iter()), s.shows_code(), s.key().is_empty());
        let nothing = (false, false, false, false, false, false);
        let everything = (true, true, true, true, true, true);
        assert_eq!(sees(&Principal::of(Role::None).scope), nothing, "nobody signed in");
        assert_eq!(sees(&Asking::default().scope()), nothing, "a session planned for no one");
        assert_eq!(sees(&Principal::node().scope), everything);
        assert_eq!(sees(&Principal::token(Role::Read).scope), everything);
        assert!(Principal::of(Role::Read).scope.whole() && Principal::of(Role::Admin).scope.whole());
    }

    /// An answer is kept under what its scope holds (`Scope::key`): the same grants and names in any order are one key;
    /// another column, table, privilege or name is another, and so is a REVOKE; a whole scope's is "" and no granted one's
    /// is. A key lookup reads only what it may (`Scope::reads`).
    #[test]
    fn a_scope_is_kept_by_what_it_holds() {
        let scope = |grants: &[(&str, On, &[&str])], names: &[&str]| {
            let mut a = Access::granted(grants.iter().map(|(p, on, cols)| Grant { privilege: Privilege::of(p), on: on.clone(), columns: cols.iter().map(|c| c.to_string()).collect(), rows: None }).collect());
            a.names = names.iter().map(|n| n.to_string()).collect();
            Scope::granted(Arc::new(a))
        };
        let t = || On::Table("t".into());
        let ann = scope(&[("select", t(), &["a", "b"]), ("select", On::Table("u".into()), &[])], &["ann", "analyst", "public"]);
        let same = scope(&[("select", On::Table("u".into()), &[]), ("select", t(), &["a", "b"]), ("select", t(), &["a", "b"])], &["public", "analyst", "ann"]);
        assert_eq!(ann.key(), same.key(), "the same grants and names, in another order and one twice: one key");
        assert_eq!(ann.key().len(), 32);
        let others = [
            scope(&[("select", t(), &["a"]), ("select", On::Table("u".into()), &[])], &["ann", "analyst", "public"]), // (a column fewer)
            scope(&[("select", t(), &["a", "b"])], &["ann", "analyst", "public"]),                                      // (a REVOKE of u)
            scope(&[("select", t(), &["a", "b"]), ("insert", On::Table("u".into()), &[])], &["ann", "analyst", "public"]), // (another privilege)
            scope(&[("select", t(), &["a", "b"]), ("select", On::Table("u".into()), &[])], &["bob", "analyst", "public"]), // (another name)
            scope(&[], &[]),
        ];
        for (i, o) in others.iter().enumerate() {
            assert_ne!(o.key(), ann.key(), "{i}");
            assert!(others[..i].iter().all(|p| p.key() != o.key()), "{i}");
        }
        assert_eq!(Scope::everything().key(), "");
        assert!(others.iter().chain([&ann]).all(|s| !s.key().is_empty()), "a granted scope never shares a whole one's answers");
        let read = |s: &Scope, table: &str, cols: &[&str]| s.reads(table, cols.iter().copied());
        assert!(read(&ann, "t", &["a", "b"]) && read(&ann, "u", &["x", "y"]) && read(&Scope::everything(), "v", &["z"]));
        assert!(!read(&ann, "t", &["a", "c"]) && !read(&ann, "v", &[]), "a column not granted, or a table: SQL answers it, refusing");
    }

    /// A filter naming `current_roles()` is filled in with its reader's roles, direct and inherited (its names but its own
    /// and public's), sorted (R1): readers with the same roles and grants keep one key, and a role more is another.
    #[test]
    fn a_filter_on_rows_names_its_readers_roles() {
        let access = |names: &[&str]| {
            let mut a = Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec![], rows: Some("array_has_any(groups, current_roles())".into()) }]);
            a.names = names.iter().map(|n| n.to_string()).collect();
            Arc::new(a)
        };
        let as_ = |name: &str, a: &Arc<Access>| Principal { name: name.into(), scope: Scope::granted(a.clone()), ..Principal::of(Role::Read) }.asking();
        let both = access(&["ann", "public", "staff", "finance"]);
        let ann = as_("ann", &both);
        assert_eq!(ann.scope.rows(&Privilege::Select, "t").as_deref(), Some("array_has_any(groups, ARRAY['finance', 'staff'])"));
        assert_eq!(ann.scope.key(), as_("ann", &both).scope.key());
        let one = as_("ann", &access(&["ann", "public", "staff"]));
        assert_eq!(one.scope.rows(&Privilege::Select, "t").as_deref(), Some("array_has_any(groups, ARRAY['staff'])"), "a role taken away: its rows go");
        assert_ne!(one.scope.key(), ann.scope.key());
        let none = as_("ann", &access(&["ann", "public"]));
        assert_eq!(none.scope.rows(&Privilege::Select, "t").as_deref(), Some("array_has_any(groups, CAST(ARRAY[] AS VARCHAR[]))"));
    }

    /// A grant's filter on rows (step 6 piece 5): its grants' filters join with OR, one with none shows every row, and each
    /// is filled in for its reader. A table some of whose rows are hidden is never read whole (`SelectAll`) nor by its key
    /// (`reads`), and two readers of one filter on `current_user` keep their answers apart, with the same names and grants.
    #[test]
    fn a_filter_on_rows_is_its_readers() {
        let grant = |p: &str, on: On, rows: Option<&str>| Grant { privilege: p.into(), on, columns: vec![], rows: rows.map(String::from) };
        let t = || On::Table("t".into());
        let access = |grants: Vec<Grant>| {
            let mut a = Access::granted(grants);
            a.names = ["ann", "public"].iter().map(|n| n.to_string()).collect();
            Arc::new(a)
        };
        let as_ = |name: &str, a: &Arc<Access>| Principal { name: name.into(), scope: Scope::granted(a.clone()), ..Principal::of(Role::Read) }.asking();
        let mine = access(vec![grant("select", t(), Some("owner = current_user")), grant("select", On::Schema("public".into()), Some("dept = 'x'")), grant("insert", t(), None)]);
        let (ann, bob) = (as_("ann", &mine), as_("bob", &mine));
        assert_eq!(ann.scope.rows(&Privilege::Select, "t").as_deref(), Some("(dept = 'x') OR (owner = 'ann')"));
        assert_eq!(bob.scope.rows(&Privilege::Select, "t").as_deref(), Some("(dept = 'x') OR (owner = 'bob')"));
        assert_eq!(ann.scope.rows(&Privilege::Select, "u").as_deref(), Some("dept = 'x'"), "the schema's grant, for every table of it");
        assert_eq!(ann.scope.rows(&Privilege::Insert, "t"), None, "another privilege's grant, with no filter: every row");
        assert_eq!(Scope::granted(mine.clone()).rows(&Privilege::Select, "t").as_deref(), Some("(dept = 'x') OR (FALSE)"), "no reader: no one's rows");
        assert_eq!(Principal::node().scope.rows(&Privilege::Select, "t"), None);
        let every = access(vec![grant("select", t(), Some("owner = current_user")), grant("select", On::Lake, None)]);
        assert_eq!(as_("ann", &every).scope.rows(&Privilege::Select, "t"), None, "one grant with no filter: every row");
        let named = access(vec![grant("select", On::Table("l.t".into()), Some("n > 1")), grant("select", On::Lake, Some("n > 2"))]);
        assert_eq!(as_("ann", &named).scope.rows_named(&Privilege::Select, "l.t").as_deref(), Some("n > 1"), "another lake's table: only grants naming it");

        assert_ne!(ann.scope.key(), bob.scope.key(), "one filter on current_user, the same grants and names: two keys");
        assert_eq!(ann.scope.key(), as_("ann", &mine).scope.key());
        let plain = access(vec![grant("select", t(), None)]);
        assert_eq!(as_("ann", &plain).scope.key(), as_("bob", &plain).scope.key(), "no filter: the key is what the scope holds, as before");
        assert_eq!(as_("ann", &plain).scope.key(), plain.key());

        assert_eq!(said(may(&ann, Action::Select, Object::Table("t"))), "ok");
        assert_eq!(said(may(&ann, Action::SelectAll, Object::Table("t"))), "permission denied: t shows ann some of its rows only (a filter on its rows in a grant): read it with SELECT");
        assert_eq!(said(may(&as_("ann", &every), Action::SelectAll, Object::Table("t"))), "ok");
        // (what a listing calls whole, `Scope::reads_all`, is what `may`'s SelectAll lets: every column and every row)
        let part = as_("ann", &access(vec![Grant { privilege: "select".into(), on: t(), columns: vec!["a".into()], rows: None }]));
        for (who, table) in [(&ann, "t"), (&as_("ann", &every), "t"), (&as_("ann", &plain), "t"), (&as_("ann", &plain), "u"), (&part, "t")] {
            assert_eq!(who.scope.reads_all(table), may(who, Action::SelectAll, Object::Table(table)).is_ok(), "{table}");
        }
        assert!(!part.scope.reads_all("t") && as_("ann", &plain).scope.reads_all("t") && Principal::node().scope.reads_all("t"));
        let writer = as_("ann", &access(vec![grant("select", t(), Some("owner = current_user")), grant("insert", t(), None), grant("update", t(), None), grant("delete", t(), None)]));
        for action in [Action::Update, Action::Delete] {
            assert_eq!(said(may(&writer, action, Object::Table("t"))), "permission denied: t shows ann some of its rows only (a filter on its rows in a grant): change them with SQL's UPDATE, DELETE, MERGE or INSERT … ON CONFLICT", "a load's rows replace or delete rows by their key, unread");
            assert_eq!(said(may_in(&writer.name, writer.role, &writer.scope, action, Object::Table("t"), Via::Sql)), "ok", "SQL's change reads them through the filter");
        }
        assert_eq!(said(may(&writer, Action::Insert, Object::Table("t"))), "ok", "a load's new rows change no row");

        // (UPDATE's and DELETE's filters, piece 5c-1: a write reads its rows with SELECT's and its own together)
        let editor = as_("ann", &access(vec![grant("select", t(), Some("dept = 'x'")), grant("update", t(), Some("owner = current_user")), grant("delete", t(), None)]));
        let writing = editor.scope.writing(&Privilege::Update, "t");
        assert_eq!(writing.rows(&Privilege::Select, "t").as_deref(), Some("(dept = 'x') AND (owner = 'ann')"));
        assert_eq!(writing.rows(&Privilege::Select, "u"), None, "another table's reads are as before");
        assert_eq!(writing.rows(&Privilege::Update, "t").as_deref(), Some("owner = 'ann'"));
        assert_ne!(writing.key(), editor.scope.key(), "no answer is shared with a read's");
        assert_eq!(editor.scope.writing(&Privilege::Delete, "t").key(), editor.scope.key(), "no filter on DELETE's rows: the scope itself");
        let updater = as_("ann", &access(vec![grant("select", t(), None), grant("update", t(), Some("owner = current_user"))]));
        assert_eq!(updater.scope.writing(&Privilege::Update, "t").rows(&Privilege::Select, "t").as_deref(), Some("owner = 'ann'"));
        assert!(editor.scope.filtered("t") && updater.scope.filtered("t") && !updater.scope.filtered("u") && !Principal::node().scope.filtered("t"));
        assert_eq!(said(may(&updater, Action::Update, Object::Table("t"))), "permission denied: t lets ann update some of its rows only (a filter on its rows in a grant): change them with SQL's UPDATE, DELETE, MERGE or INSERT … ON CONFLICT");
        assert_eq!(said(may_in(&updater.name, updater.role, &updater.scope, Action::Update, Object::Table("t"), Via::Sql)), "ok");
        // (INSERT's, piece 5c-2 and step 9 2a: a door that takes a table whole is refused; SQL's INSERT and a row door's
        // writer check each row, `Writer::shape`)
        let inserter = as_("ann", &access(vec![grant("select", t(), None), grant("insert", t(), Some("owner = current_user"))]));
        assert_eq!(said(may(&inserter, Action::Insert, Object::Table("t"))), "permission denied: t lets ann insert some rows only (a filter on its rows in a grant): insert them with SQL's INSERT, COPY, Kafka, Flight's DoPut or /append, which check each");
        assert_eq!(said(may_in(&inserter.name, inserter.role, &inserter.scope, Action::Insert, Object::Table("t"), Via::Sql)), "ok");
        assert_eq!(said(may_in(&inserter.name, inserter.role, &inserter.scope, Action::Insert, Object::Table("t"), Via::Writer)), "ok", "a row door's writer checks each batch");
        assert_eq!(said(may_in(&writer.name, writer.role, &writer.scope, Action::Update, Object::Table("t"), Via::Writer)), "permission denied: t shows ann some of its rows only (a filter on its rows in a grant): change them with SQL's UPDATE, DELETE, MERGE or INSERT … ON CONFLICT", "a load's rows replace rows unread, through a writer too");
        assert!(inserter.scope.filtered("t"));
        assert!(!ann.scope.reads("t", ["owner"].into_iter()), "a key lookup: SQL answers it, through its filter");
        assert!(as_("ann", &plain).scope.reads("t", ["owner"].into_iter()));
    }

    /// A write asks of its table what SQL's own would, and rows written ask UPDATE and DELETE as they need them.
    #[test]
    fn writes_ask_their_privileges() {
        assert_eq!(changing(false, false).collect::<Vec<_>>(), vec![]);
        assert_eq!(changing(true, true).collect::<Vec<_>>(), vec![Action::Update, Action::Delete]);
        assert_eq!(changing(false, true).collect::<Vec<_>>(), vec![Action::Delete]);
        assert_eq!(asks(&Stmt::Delete("public.t".into(), None)), ("t".to_string(), vec![Action::Delete]));
        assert_eq!(asks(&Stmt::Ddl(vec![])), (String::new(), vec![Action::Define]));
    }

    /// A session's functions read whom it asks for through its slot (`Asking`): one made before `onto` is told by it, one
    /// made after reads the session's scope at once, and before any it is nothing, never whole. Each session has its own.
    #[test]
    fn a_sessions_slot_says_whom_it_asks_for() {
        let ctx = datafusion::prelude::SessionContext::new();
        let before = Asking::of(&ctx);
        assert!(before.scope().asker().is_none() && !before.scope().whole(), "no scope yet: nothing");
        Principal::of(Role::Write).scope.onto(&ctx);
        assert!(before.scope().writer(), "told by onto");
        assert!(std::sync::Arc::ptr_eq(&before, &Asking::of(&ctx)), "one slot a session");
        let other = datafusion::prelude::SessionContext::new();
        Principal::of(Role::Read).scope.onto(&other);
        assert!(!Asking::of(&other).scope().writer() && before.scope().writer(), "made after onto: its session's; another session's apart");
        assert!(Scope::of_session(ctx.state().config()).writer(), "and planning reads the session's");
    }

    /// A reading door's principal marks its scope (`Principal::reading`).
    #[test]
    fn a_reading_door_marks_the_scope() {
        assert!(!Principal::of(Role::Read).scope.reads_only_door());
        assert!(Principal::of(Role::Read).reading().reads);
        assert!(Principal::of(Role::Read).reading().scope.reads_only_door());
        assert!(!Principal::of(Role::Write).scope.reads_only_door());
        assert!(Principal::of(Role::Write).scope.writer() && !Principal::of(Role::Read).scope.writer());
    }

    /// `may_scoped` decides as `may` does, for a token and a user with grants; a scope with no asker is refused.
    #[test]
    fn may_scoped_decides_as_may_does() {
        let ann = user(&[("select", On::Table("t".into()), &[]), ("insert", On::Table("t".into()), &[])]).asking(); // (a door's principal: its scope knows whom it is for)
        let cases = [
            (ann.clone(), Action::Insert, Object::Table("t")),
            (ann.clone(), Action::Delete, Object::Table("t")),
            (Principal::token(Role::Read), Action::Insert, Object::Table("t")),
            (Principal::token(Role::Write), Action::Define, Object::Lake),
        ];
        for (p, action, object) in cases {
            assert_eq!(said(may(&p, action, object)), said(may_scoped(&p.scope, action, object)), "{action:?}");
        }
        assert_eq!(said(may_scoped(&ann.scope, Action::Insert, Object::Table("t"))), "ok");
        assert_eq!(said(may_scoped(&ann.scope, Action::Delete, Object::Table("t"))), said(may(&ann, Action::Delete, Object::Table("t"))));
        assert_eq!(said(may_scoped(&Scope::nothing(), Action::Select, Object::Table("t"))), "permission denied: no one asks");
    }

    /// What a scope costs a statement: `onto`, and its functions' slot (`Asking::of`). A measure run by hand, never a check:
    /// `cargo test --release --lib what_a_scope_costs -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore]
    async fn what_a_scope_costs() -> anyhow::Result<()> {
        async move {
            let dir = std::env::temp_dir().join(format!("pondra-scope-costs-{}", uuid::Uuid::new_v4()));
            let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            const N: u32 = 4000;
            let sessions: Vec<_> = (0..N).map(|_| lake.session()).collect(); // (each a statement's: its sequences' slot made)
            let scope = Principal::of(Role::Write).scope;
            let t = std::time::Instant::now();
            for ctx in &sessions {
                scope.onto(ctx);
            }
            let ns = t.elapsed().as_nanos() as f64 / N as f64;
            println!("onto, a lake.session()'s sequences told: {ns:.0} ns each");
            let _ = std::fs::remove_dir_all(&dir);
            Ok(())
        }
        .await
    }
}
