//! `pondra status` with no environment named (on main, or with no branch) or with `--all`: every stage pondra.toml
//! declares, one line each. It reads only: a database is never made (nothing is asked that would make it, and a
//! database not listed is "not made yet"), and nothing is written. Each stage's questions run in turn; the stages
//! run at the same time, and one that doesn't answer keeps its own line.

use crate::ci::{ci_user_of, layout, project_name};
use crate::envs::{clone_of, database_of, in_range, BRANCH, LOCAL};
use crate::objects::{ident, literal};
use crate::project::{across, address, ask_body, commit, files, first_line, git, lake_of, node_at, node_saved, read_toml, section, shown, Node, Toml, Where, MISSING};
use anyhow::{ensure, Result};
use futures::future::{join, join_all};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

/// One stage's line: what `table` shows. `answered` is false when the stage's own database didn't (`pondra status` exits 1).
struct Stage {
    name: String,
    database: String,
    applied: String,
    behind: String,
    differs: String,
    notes: Vec<String>,
    answered: bool,
    /// The server's root (`root(addr)`), and the Pondra version it answers `/whoami` with (None: an older server, or no sign-in).
    server: String,
    version: Option<String>,
    /// What is wrong in the setup under the table, a line each (`setup_block`).
    setup: Vec<String>,
}

impl Stage {
    fn new(name: &str, database: &str) -> Stage {
        Stage { name: name.into(), database: database.into(), applied: "-".into(), behind: "-".into(), differs: "-".into(), notes: vec![], answered: true, server: String::new(), version: None, setup: vec![] }
    }

    /// The line as cells: the notes joined.
    fn cells(&self) -> [String; 6] {
        [self.name.clone(), self.database.clone(), self.applied.clone(), self.behind.clone(), self.differs.clone(), self.notes.join(", ")]
    }

    /// A stage whose own database didn't answer: its columns are `-`, and the error's first line is its note.
    fn unanswered(mut self, why: String) -> Stage {
        self.answered = false;
        self.notes.push(why);
        self
    }
}

/// Where a stage's database is: in this machine's lake (not opened), at an address (its url, or its database on its
/// server), or nowhere pondra.toml says.
enum Place {
    Lake,
    Address { addr: String, url: bool },
    Nowhere,
}

/// What every stage is asked with, read once for all of them.
struct Ctx<'a> {
    at: &'a Where,
    toml: &'a Toml,
    dir: &'a Path,
    files: &'a BTreeMap<String, String>,
    commit: &'a Option<String>,
    /// Each server's token is its own (`saved`), not `--token` or PONDRA_TOKEN, when the stages are on more than one.
    one: bool,
    /// Each server's databases, as `GET /databases` answered (None: it didn't).
    listed: &'a [(String, Option<Vec<String>>)],
    /// Whether the Git root has the workflow `pondra ci init` writes for the project (check 3 asks only then).
    workflow: bool,
}

/// `pondra status` over every stage: the table, and whether each stage's database answered.
pub(crate) async fn all(at: &Where) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let names = order(&toml);
    ensure!(!names.is_empty(), "pondra.toml declares no environment to list: [env.NAME] with a url, a server or a lake");
    let places: Vec<(String, Place)> = names.iter().map(|n| (n.clone(), place(at, &toml, n))).collect();
    let mut servers: Vec<String> = vec![];
    let mut listed_roots: Vec<String> = vec![];
    for (_, p) in &places {
        if let Place::Address { addr, url } = p {
            push_unique(&mut servers, root(addr));
            if !url {
                push_unique(&mut listed_roots, root(addr));
            }
        }
    }
    let one = servers.len() <= 1;
    ensure!(one || at.token.is_none(), "--token is one server's: pondra login keeps one for each");
    let listed = join_all(listed_roots.iter().map(|r| listing(at, r, one))).await;
    let project_files = files(dir)?;
    let project_commit = commit(dir);
    let cx = Ctx { at, toml: &toml, dir, files: &project_files, commit: &project_commit, one, listed: &listed, workflow: workflow_here(dir, &toml) };
    let stages = join_all(places.iter().map(|(name, p)| {
        let db = database_of(&toml, name);
        let cx = &cx;
        async move {
            within(stage(cx, name, p)).await.unwrap_or_else(|| Stage::new(name, &db).unanswered(format!("didn't answer in {PATIENCE} s")))
        }
    }));
    let (stages, branch) = join(stages, within(unattached(&cx, BRANCH))).await;
    let answered = stages.iter().all(|s| s.answered);
    let mut setup = version_lines(at, &toml, &stages);
    setup.extend(stages.iter().flat_map(|s| s.setup.iter().cloned()));
    setup.extend(branch.flatten());
    Ok((format!("{}{}", table(&stages), setup_block(&setup)), answered))
}

/// How long a server is waited for, in seconds: one may take two minutes to start a database.
const PATIENCE: u64 = 130;

/// What `f` gives, or None once a server has been waited for long enough.
async fn within<T>(f: impl std::future::Future<Output = T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(PATIENCE), f).await.ok()
}

fn push_unique(v: &mut Vec<String>, item: String) {
    if !v.contains(&item) {
        v.push(item);
    }
}

/// A server's address without its database: `https://host` for `https://host/db/prod`.
fn root(addr: &str) -> String {
    addr.split("/db/").next().unwrap_or(addr).to_string()
}

fn place(at: &Where, toml: &Toml, name: &str) -> Place {
    if lake_of(at, toml, name).is_some() {
        return Place::Lake;
    }
    match address(at, toml, name) {
        Some(addr) => Place::Address { addr, url: toml.env.get(name).is_some_and(|e| e.url.is_some()) },
        None => Place::Nowhere,
    }
}

/// `GET /databases` on a server, once: the names it has, or None when it doesn't answer (the stages go on without it).
async fn listing(at: &Where, base: &str, one: bool) -> (String, Option<Vec<String>>) {
    let node = node_for(at, base.to_string(), one);
    let names = within(node.get("/databases")).await.and_then(Result::ok).map(|v| {
        v.as_array().into_iter().flatten().filter_map(|d| d["name"].as_str().map(String::from)).collect()
    });
    (base.to_string(), names)
}

/// A node for a stage's server: `pondra login`'s token for that server when the stages are on several, else as usual.
fn node_for(at: &Where, base: String, one: bool) -> Node {
    if one {
        node_at(at, base)
    } else {
        node_saved(base)
    }
}

/// The stages pondra.toml declares, in the order `[project] release` gives them, then the others by name. `local` is one
/// only when declared with an address (its url or server); `[branch]` never is.
fn order(toml: &Toml) -> Vec<String> {
    let stage = |k: &str| toml.env.get(k).is_some_and(|e| k != LOCAL || e.url.is_some() || e.server.is_some());
    let mut out: Vec<String> = vec![];
    for k in toml.project.release.iter().flatten().map(String::as_str).chain(toml.env.keys().map(String::as_str)) {
        if stage(k) && !out.iter().any(|o| o == k) {
            out.push(k.to_string());
        }
    }
    out
}

/// Milliseconds since `then`, now.
fn elapsed(then: u64) -> u64 {
    crate::clock::wall_ms().saturating_sub(then)
}

/// The first row of an answer, or null.
fn first(rows: Value) -> Value {
    rows.get(0).cloned().unwrap_or(Value::Null)
}

/// One stage's line. Its own questions in turn: its database's row, its last apply, its newest finished record, its newest
/// emergency, its plans that wait; then its status, asked with the files as they are (`ask_body`).
async fn stage(cx: &Ctx<'_>, name: &str, place: &Place) -> Stage {
    let db = database_of(cx.toml, name);
    let mut s = Stage::new(name, &db);
    let (addr, url) = match place {
        Place::Lake => {
            s.notes.push(format!("on this machine: pondra status {name}"));
            return s;
        }
        Place::Nowhere => return s.unanswered("no server: [project] server, or [env.NAME] url, in pondra.toml".into()),
        Place::Address { addr, url } => (addr.clone(), *url),
    };
    s.server = root(&addr);
    // (a server's databases are listed once: a database not there is not made yet, and nothing is asked of it)
    let listed = if url { None } else { cx.listed.iter().find(|(r, _)| *r == root(&addr)).and_then(|(_, l)| l.as_ref()) };
    if listed.is_some_and(|names| !names.contains(&db)) {
        return not_made(cx, s).await;
    }
    let node = node_for(cx.at, addr, cx.one);
    let who = who_am_i(&node).await;
    s.version = who.version.clone();
    let project = literal(&cx.toml.project.name);
    let scope = format!("project = {project} AND env = {}", literal(&section(cx.toml, name).unwrap_or_else(|| name.to_string())));
    let own = match node.sql("SELECT base, epoch_ms(branched_at) AS made, binding, protected, approval FROM pondra.databases WHERE name = current_database()").await {
        Ok(rows) => first(rows),
        Err(e) if format!("{e:#}").contains(MISSING) && listed.is_none() => return not_made(cx, s).await,
        Err(e) => return s.unanswered(first_line(&e)), // (listed but missing: dropped since the listing)
    };
    let last = format!("SELECT commit, tag, caller, epoch_ms(COALESCE(ended, started)) AS ms FROM pondra.applies WHERE {scope} AND status IN ('ok', 'tests_failed') ORDER BY id DESC LIMIT 1");
    let applied = match node.sql(&last).await {
        Ok(rows) => first(rows),
        Err(e) => return s.unanswered(first_line(&e)),
    };
    s.setup = setup_of(cx, &node, &who, name, &own, !applied.is_null()).await;
    let finished = node.sql(&format!("SELECT status FROM pondra.applies WHERE {scope} AND status <> 'running' ORDER BY id DESC LIMIT 1")).await.map(first).unwrap_or(Value::Null);
    let emergency = node.sql(&format!("SELECT reason, epoch_ms(COALESCE(ended, started)) AS ms FROM pondra.applies WHERE {scope} AND kind = 'emergency' ORDER BY id DESC LIMIT 1")).await.map(first).unwrap_or(Value::Null);
    let waiting = node.sql(&format!("SELECT count(*) AS n FROM pondra.plans WHERE {scope} AND approved_by IS NULL")).await.map(first).unwrap_or(Value::Null);
    set_applied(cx, &mut s, &applied);
    set_notes(&mut s, &own, &finished, &emergency, &waiting);
    let answer = match ask_body(cx.files, cx.commit, cx.toml, name, &[], false) {
        Ok(body) => node.post("/status", body).await,
        Err(e) => Err(e), // (a secret whose value isn't `env:VARIABLE`: this stage's differs, and no other column)
    };
    match answer {
        Ok(v) => {
            s.differs = differs(&v["status"]);
            s.notes.extend(v["status"]["notes"].as_array().into_iter().flatten().filter_map(Value::as_str).map(String::from));
        }
        Err(e) => {
            s.differs = "?".into();
            s.notes.push(first_line(&e));
        }
    }
    s
}

/// A stage whose database isn't made yet: its note, and the line for its base when its server doesn't attach that (`unattached`).
async fn not_made(cx: &Ctx<'_>, mut s: Stage) -> Stage {
    s.notes.push("not made yet".into());
    let line = unattached(cx, &s.name).await;
    s.setup.extend(line);
    s
}

/// What `/whoami` says of the sign-in a stage's node is asked with (`who_am_i`).
struct Who {
    version: Option<String>,
    superuser: bool,
    open: bool,
}

/// `GET /whoami` on a stage's node, asked once: its version, whether the sign-in is a superuser's, and whether the server is open.
async fn who_am_i(node: &Node) -> Who {
    let v = node.get("/whoami").await.unwrap_or(Value::Null);
    Who { version: v["version"].as_str().map(String::from), superuser: v["superuser"] == true, open: v["open"] == true }
}

/// Whether the Git root has the workflow `pondra ci init` writes for the project (`.github/workflows/pondra-NAME.yml`).
fn workflow_here(dir: &Path, toml: &Toml) -> bool {
    let Ok(name) = project_name(toml) else { return false };
    layout(dir).0.join(format!(".github/workflows/pondra-{name}.yml")).exists()
}

/// The privilege's grantees on this database, from `pondra.grants` (which a superuser reads whole); None when it doesn't answer.
async fn grantees(node: &Node, privilege: &str) -> Option<Vec<String>> {
    let sql = format!("SELECT grantee FROM pondra.grants WHERE privilege = {} AND on_kind = 'database' AND on_name = current_database()", literal(privilege));
    let rows = node.sql(&sql).await.ok()?;
    Some(rows.as_array().into_iter().flatten().filter_map(|r| r["grantee"].as_str().map(String::from)).collect())
}

/// The setup lines a stage's own answers give (checks 2 to 4): APPROVE's holders and CI's user are read where the sign-in is
/// a superuser's, and not on an open server (check 2); the protection is read from the row (check 4).
async fn setup_of(cx: &Ctx<'_>, node: &Node, who: &Who, name: &str, own: &Value, applied: bool) -> Vec<String> {
    let db = database_of(cx.toml, name);
    let (protected, approval) = cx.toml.env.get(name).map_or((false, false), |e| (e.protected, e.approval));
    let mut out: Vec<String> = protection_line(name, protected, approval, own, applied).into_iter().collect();
    if !who.superuser {
        return out;
    }
    if !who.open && own["approval"] == true {
        let Some(holders) = grantees(node, "APPROVE").await else { return out };
        out.extend(approver_line(name, &db, &holders));
    }
    if name == "prod" && cx.workflow {
        out.extend(ci_line(cx, node, &db).await);
    }
    out
}

/// Check 3, on prod: the user CI signs in as is there, and may APPLY (`ci_user_line`).
async fn ci_line(cx: &Ctx<'_>, node: &Node, db: &str) -> Option<String> {
    let user = ci_user_of(cx.toml, "prod").ok()?;
    let row = first(node.sql(&format!("SELECT name, superuser, member_of FROM pondra.users WHERE name = {}", literal(&user))).await.ok()?);
    let holders = grantees(node, "APPLY").await?;
    ci_user_line("prod", &user, db, &row, &holders)
}

/// Check 5: a stage (or `[branch]`, as BRANCH) whose base is on another server, which doesn't attach the base's database. Asked
/// of that server's root only where its `/databases` listed a database, so a server that answered nothing says nothing.
async fn unattached(cx: &Ctx<'_>, name: &str) -> Option<String> {
    if name == BRANCH && cx.toml.branch.is_none() {
        return None;
    }
    let src = clone_of(cx.toml, name)?;
    let server = root(&across(cx.at, cx.toml, name, &src)?);
    let base = database_of(cx.toml, &src);
    let listed = cx.listed.iter().find(|(r, _)| *r == server)?.1.as_ref()?;
    if listed.is_empty() {
        return None;
    }
    let sql = format!("SELECT count(*) AS n FROM pondra.databases WHERE name = {}", literal(&base));
    let rows = node_for(cx.at, server.clone(), cx.one).sql(&sql).await.ok()?;
    unattached_line(name, &server, &base, first(rows)["n"].as_u64()? == 0)
}

/// Check 1, for each stage whose base is on another server: its server's version (`older_line`).
fn version_lines(at: &Where, toml: &Toml, stages: &[Stage]) -> Vec<String> {
    stages
        .iter()
        .filter_map(|s| {
            let src = clone_of(toml, &s.name)?;
            across(at, toml, &s.name, &src)?;
            let base = stages.iter().find(|b| b.name == src)?;
            older_line(&s.server, s.version.as_deref()?, &src, base.version.as_deref()?)
        })
        .collect()
}

/// Check 1: a server older than its base's server may not open what the base's Pondra wrote. `mine` and `theirs` are versions
/// (`in_range` compares them as numbers); a malformed one says nothing.
fn older_line(server: &str, mine: &str, base: &str, theirs: &str) -> Option<String> {
    in_range(&format!("<{theirs}"), mine).unwrap_or(false).then(|| format!("{server} runs Pondra {mine} and {base}'s server {theirs}: upgrade it, as it may not open what a newer Pondra wrote"))
}

/// Check 2: a stage whose plans wait for an approval, on a database no one holds APPROVE on (`holders`: any grantee at all).
fn approver_line(stage: &str, db: &str, holders: &[String]) -> Option<String> {
    holders.is_empty().then(|| format!("{stage} waits for an approval and nobody there holds APPROVE: GRANT APPROVE ON DATABASE {} TO …", ident(db)))
}

/// Check 3: the user CI signs in as is there (`row`, the `pondra.users` row, Null when it isn't), and may APPLY on the database:
/// by being a superuser, a member of a role, or through its own grant or `public`'s (`applies`, the APPLY grantees).
fn ci_user_line(stage: &str, user: &str, db: &str, row: &Value, applies: &[String]) -> Option<String> {
    if row.is_null() {
        return Some(format!("{stage} has no user {user}, which pondra ci init makes"));
    }
    let may = row["superuser"] == true || row["member_of"].is_string() || applies.iter().any(|g| g == user || g == "public");
    (!may).then(|| format!("{user} may not APPLY on {stage}'s database: GRANT APPLY ON DATABASE {} TO {}", ident(db), ident(user)))
}

/// Check 4: pondra.toml asks for an approval (which protects too), or for protection, of a stage that has had an apply, and its
/// database has not got it (the row's `protected` is true for either).
fn protection_line(stage: &str, protected: bool, approval: bool, own: &Value, applied: bool) -> Option<String> {
    if !applied {
        return None;
    }
    let turn_on = format!("pondra apply {stage} turns it on");
    if approval && own["approval"] != true {
        return Some(format!("pondra.toml says {stage} needs approval and its database doesn't: {turn_on}"));
    }
    (protected && !approval && own["protected"] != true).then(|| format!("pondra.toml says {stage} is protected and its database isn't: {turn_on}"))
}

/// Check 5's line: `server` doesn't attach `base` (missing), so `name` can't be cloned from it. A branch and `test` run
/// `pondra ci init`; another stage attaches it there.
fn unattached_line(name: &str, server: &str, base: &str, missing: bool) -> Option<String> {
    let remedy = if name == BRANCH || name == "test" { "pondra ci init says what to run" } else { "ATTACH it there" };
    let who = if name == BRANCH { "branches" } else { name };
    missing.then(|| format!("{server} doesn't attach {}, so {who} can't be cloned from it: {remedy}", ident(base)))
}

/// The setup part under the table: a heading and a line each, `✗`. Nothing when nothing is wrong.
fn setup_block(lines: &[String]) -> String {
    if lines.is_empty() {
        return String::new();
    }
    let body: String = lines.iter().map(|l| format!("  ✗ {l}\n")).collect();
    format!("\nsetup\n{body}")
}

/// The applied and behind columns, from the last apply that made the files true.
fn set_applied(cx: &Ctx<'_>, s: &mut Stage, applied: &Value) {
    if applied.is_null() {
        s.applied = "never".into();
        return;
    }
    let what = match applied["commit"].as_str() {
        Some(c) if is_hex(c) => shown(cx.dir, c),
        Some(c) => c.chars().take(7).collect(), // (a commit from a server goes to git only when it is hex)
        None => "no commit".into(),
    };
    let tag = applied["tag"].as_str().map(|t| format!(" {t}")).unwrap_or_default();
    let when = applied["ms"].as_u64().map(|ms| ago(elapsed(ms))).unwrap_or_else(|| "?".into());
    s.applied = format!("{what}{tag} · {when}, {}", applied["caller"].as_str().unwrap_or("?"));
    s.behind = match applied["commit"].as_str() {
        Some(c) => behind(cx.dir, c),
        None => "-".into(),
    };
}

/// The notes a stage's database gives, in the order they are read: a copy's base and age, a binding, protection, approval,
/// the plans that wait, the newest finished apply's failure, and an emergency apply of the last 30 days.
fn set_notes(s: &mut Stage, own: &Value, finished: &Value, emergency: &Value, waiting: &Value) {
    if let Some(base) = own["base"].as_str() {
        let short = base.rsplit('/').next().unwrap_or(base);
        s.notes.push(match own["made"].as_u64() {
            Some(ms) => format!("a copy of {short} from {}", ago(elapsed(ms))),
            None => format!("a copy of {short}"),
        });
    }
    if let Some(b) = own["binding"].as_str() {
        s.notes.push(format!("bound to {b}"));
    }
    if own["protected"] == true {
        s.notes.push("protected".into());
    }
    if own["approval"] == true {
        s.notes.push("needs approval".into());
    }
    match waiting["n"].as_u64().unwrap_or(0) {
        0 => {}
        1 => s.notes.push("1 plan waits".into()),
        n => s.notes.push(format!("{n} plans wait")),
    }
    match finished["status"].as_str() {
        Some("tests_failed") => s.notes.push("tests failed".into()),
        Some("ok") | None => {}
        Some(_) => s.notes.push("the last apply failed".into()),
    }
    if let Some(ms) = emergency["ms"].as_u64().filter(|ms| elapsed(*ms) < 30 * 86_400_000) {
        s.notes.push(format!("an emergency apply {}: {}", ago(elapsed(ms)), emergency["reason"].as_str().unwrap_or_default()));
    }
}

/// `git rev-list --count COMMIT..HEAD` (the commit without `-dirty`): `?` when git doesn't have it, or there is no git.
fn behind(dir: &Path, commit: &str) -> String {
    let id = commit.strip_suffix("-dirty").unwrap_or(commit);
    is_hex(id).then(|| git(dir, &["rev-list", "--count", &format!("{id}..HEAD")])).flatten().unwrap_or_else(|| "?".into())
}

/// Whether a commit is a hex id (what git takes): a server's text is not given to git otherwise.
fn is_hex(commit: &str) -> bool {
    let id = commit.strip_suffix("-dirty").unwrap_or(commit);
    !id.is_empty() && id.chars().all(|c| c.is_ascii_hexdigit())
}

/// The differs column, from a status answer: each count that isn't 0, or `nothing`.
fn differs(status: &Value) -> String {
    let count = |state: &str| status["lines"].as_array().into_iter().flatten().filter(|l| l["state"] == state).count();
    let refused = status["refused"].as_array().map_or(0, Vec::len);
    let parts: Vec<String> = [(count("apply"), "to apply"), (count("changed"), "changed there"), (count("untracked"), "untracked"), (refused, "refused")]
        .into_iter()
        .filter(|(n, _)| *n > 0)
        .map(|(n, what)| format!("{n} {what}"))
        .collect();
    if !parts.is_empty() {
        parts.join(", ")
    } else if status["notes"].as_array().is_some_and(|n| !n.is_empty()) {
        "?".into() // (a note says what this machine can't tell: not "nothing")
    } else {
        "nothing".into()
    }
}

/// How long ago, in one unit: `just now`, `5 minutes ago`, `1 hour ago`, `3 days ago`.
fn ago(ms: u64) -> String {
    let minutes = ms / 60_000;
    let (n, unit) = match minutes {
        0 => return "just now".into(),
        m if m < 60 => (m, "minute"),
        m if m < 1440 => (m / 60, "hour"),
        m => (m / 1440, "day"),
    };
    format!("{n} {unit}{} ago", if n == 1 { "" } else { "s" })
}

/// The table: a header, then a line each. Each column is as wide as its longest cell; the last is not padded, and no
/// line ends in blanks.
fn table(stages: &[Stage]) -> String {
    let head = ["stage", "database", "applied", "behind", "differs", "notes"].map(String::from);
    let rows: Vec<[String; 6]> = std::iter::once(head).chain(stages.iter().map(Stage::cells)).collect();
    let mut wide = [0usize; 5]; // (the notes column is the last: never padded)
    for r in &rows {
        for i in 0..5 {
            wide[i] = wide[i].max(r[i].chars().count());
        }
    }
    rows.iter()
        .map(|r| {
            let mut line = String::new();
            for i in 0..5 {
                line.push_str(&format!("{:<w$}  ", r[i], w = wide[i]));
            }
            line.push_str(&r[5]);
            format!("{}\n", line.trim_end())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stage(name: &str, applied: &str, notes: &[&str]) -> Stage {
        Stage { name: name.into(), database: name.into(), applied: applied.into(), behind: "0".into(), differs: "nothing".into(), notes: notes.iter().map(|n| n.to_string()).collect(), answered: true, server: String::new(), version: None, setup: vec![] }
    }

    #[test]
    fn release_first_then_the_others_and_no_branch() {
        let toml: Toml = crate::envs::read("[project]\nrelease = [\"test\", \"prod\"]\n\n[env.dev]\n\n[env.prod]\n\n[env.test]\nclone = \"prod\"\n\n[env.local]\nurl = \"http://127.0.0.1:8080\"\n\n[env.offline]\nlake = \"lake\"\n\n[branch]\nclone = \"prod\"\n").unwrap();
        assert_eq!(order(&toml), ["test", "prod", "dev", "local", "offline"], "a lake's stage is listed too: it is only not opened");
        let plain: Toml = crate::envs::read("[env.prod]\n\n[env.local]\nlake = \"lake\"\n\n[branch]\n").unwrap();
        assert_eq!(order(&plain), ["prod"], "local with no address is not a stage, and a branch never is");
    }

    #[test]
    fn the_table_is_aligned_with_no_trailing_blanks() {
        let stages = [stage("dev", "4f2a9c1 · 2 hours ago, ann", &["a copy of prod from 3 days ago"]), stage("prod", "1b22e07 v1.4 · 5 days ago, ci", &["protected"])];
        let text = table(&stages);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3);
        assert!(lines.iter().all(|l| l == &l.trim_end()), "{text:?}");
        // (columns counted in characters: the applied cell has a `·`)
        let col = |line: &str, what: &str| line.find(what).map(|b| line[..b].chars().count());
        assert_eq!(col(lines[0], "differs"), col(lines[1], "nothing"));
        assert_eq!(col(lines[0], "notes"), col(lines[1], "a copy"));
        assert_eq!(col(lines[0], "notes"), col(lines[2], "protected"), "the notes column starts at one place");
        assert_eq!(col(lines[0], "behind"), col(lines[1], "0 "), "the behind column is as wide as its header");
    }

    #[test]
    fn ago_in_each_unit_and_singular() {
        assert_eq!(ago(0), "just now");
        assert_eq!(ago(59_999), "just now");
        assert_eq!(ago(60_000), "1 minute ago");
        assert_eq!(ago(5 * 60_000), "5 minutes ago");
        assert_eq!(ago(3_600_000), "1 hour ago");
        assert_eq!(ago(2 * 3_600_000), "2 hours ago");
        assert_eq!(ago(86_400_000), "1 day ago");
        assert_eq!(ago(3 * 86_400_000), "3 days ago");
    }

    #[test]
    fn differs_says_each_count_that_is_not_zero() {
        let status = serde_json::json!({"lines": [{"state": "apply"}, {"state": "apply"}, {"state": "changed"}], "refused": []});
        assert_eq!(differs(&status), "2 to apply, 1 changed there");
        assert_eq!(differs(&serde_json::json!({"lines": [], "refused": ["x"]})), "1 refused");
        assert_eq!(differs(&serde_json::json!({})), "nothing");
        assert_eq!(differs(&serde_json::json!({"lines": [], "refused": [], "notes": ["x"]})), "?", "a note is not nothing");
    }

    #[test]
    fn an_older_server_than_its_base_is_named_and_a_newer_or_unknown_one_is_not() {
        let line = older_line("http://dev:8080", "0.90.6", "prod", "0.91.0").unwrap();
        assert_eq!(line, "http://dev:8080 runs Pondra 0.90.6 and prod's server 0.91.0: upgrade it, as it may not open what a newer Pondra wrote");
        assert!(older_line("s", "0.91.0", "prod", "0.91.0").is_none(), "the same version says nothing");
        assert!(older_line("s", "0.100.0", "prod", "0.91.0").is_none(), "compared as numbers, not text");
        assert!(older_line("s", "x", "prod", "0.91.0").is_none(), "a version that isn't one says nothing");
    }

    #[test]
    fn approval_with_nobody_holding_approve_is_named_with_the_grant() {
        assert_eq!(approver_line("prod", "sales", &[]).unwrap(), "prod waits for an approval and nobody there holds APPROVE: GRANT APPROVE ON DATABASE sales TO …");
        assert!(approver_line("prod", "sales", &["ann".into()]).is_none());
    }

    #[test]
    fn ci_user_is_named_when_missing_or_without_apply_and_silent_when_it_may_apply() {
        let user = |member: Value| serde_json::json!({"name": "ci_prod_sales", "superuser": false, "member_of": member});
        assert_eq!(ci_user_line("prod", "ci_prod_sales", "sales", &Value::Null, &[]).unwrap(), "prod has no user ci_prod_sales, which pondra ci init makes");
        assert_eq!(ci_user_line("prod", "ci_prod_sales", "sales", &user(Value::Null), &[]).unwrap(), "ci_prod_sales may not APPLY on prod's database: GRANT APPLY ON DATABASE sales TO ci_prod_sales");
        assert!(ci_user_line("prod", "ci_prod_sales", "sales", &user(Value::Null), &["ci_prod_sales".into()]).is_none());
        assert!(ci_user_line("prod", "ci_prod_sales", "sales", &user(Value::Null), &["public".into()]).is_none());
        assert!(ci_user_line("prod", "ci_prod_sales", "sales", &user("ci".into()), &[]).is_none(), "a member of a role may apply");
        let root = serde_json::json!({"name": "ci_prod_sales", "superuser": true, "member_of": null});
        assert!(ci_user_line("prod", "ci_prod_sales", "sales", &root, &[]).is_none(), "a superuser may apply");
    }

    #[test]
    fn protection_asked_and_not_there_is_named_once_an_apply_has_run() {
        let plain = serde_json::json!({"protected": false, "approval": false});
        assert_eq!(protection_line("prod", true, false, &plain, true).unwrap(), "pondra.toml says prod is protected and its database isn't: pondra apply prod turns it on");
        assert!(protection_line("prod", true, false, &plain, false).is_none(), "no apply yet: nothing to turn on");
        let protected = serde_json::json!({"protected": true, "approval": false});
        assert!(protection_line("prod", true, false, &protected, true).is_none());
        let approved = serde_json::json!({"protected": true, "approval": true});
        assert!(protection_line("prod", true, true, &approved, true).is_none());
        assert!(protection_line("prod", true, true, &protected, true).unwrap().contains("needs approval"), "approval is compared with approval");
    }

    #[test]
    fn a_base_not_attached_is_named_with_its_remedy() {
        assert_eq!(unattached_line("dev", "https://pre.acme.com", "sales", true).unwrap(), "https://pre.acme.com doesn't attach sales, so dev can't be cloned from it: ATTACH it there");
        assert!(unattached_line("test", "s", "sales", true).unwrap().ends_with("pondra ci init says what to run"));
        assert!(unattached_line(BRANCH, "s", "sales", true).unwrap().contains("so branches can't be cloned"));
        assert!(unattached_line("dev", "s", "sales", false).is_none(), "attached says nothing");
    }

    #[test]
    fn the_setup_part_is_a_heading_and_a_line_each_or_nothing() {
        assert_eq!(setup_block(&[]), "");
        assert_eq!(setup_block(&["one".into(), "two".into()]), "\nsetup\n  ✗ one\n  ✗ two\n");
    }
}
