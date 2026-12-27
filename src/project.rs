//! A project on the command line (ADR-047 §4, §6): `pondra init`, `login`, `branch`, `plan`,
//! `switch`, `apply`, `test`, `export`, `diff` and `ci init`. A branch is a Git branch and a database of the same
//! name, cloned from prod with no file copied. The folder is read here and sent to the environment's
//! node (`POST /apply`), which plans and applies it (`apply.rs`). An environment is a database, found by
//! `--url` or `--lake`, else by pondra.toml: `[env.prod] url = …` (or `lake = …`), or the server the
//! project (or the environment) names and the database's name (`/db/prod`, `pondra serve --lakes`).
//! A token comes from `--token`, `PONDRA_TOKEN`, or `pondra login`'s (`~/.pondra/login.json`).

use pondra_base::sorts::Sorts;
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
pub(crate) use crate::envs::{clone_of, database, database_of, server_of, Toml};
use crate::envs::{branch_db, declared, is_branch, pull_request, section_of, BRANCH, LOCAL};

#[derive(clap::Subcommand)]
pub enum Command {
    /// Start a project in DIR (default: this folder): pondra.toml, objects/, migrations/, seeds/ and tests/.
    /// `pondra export` writes one from a database instead (pondra init shop).
    Init {
        /// The project's folder, made if it isn't there (default: this one).
        dir: Option<String>,
        /// Its name (default: the folder's).
        #[arg(long)]
        name: Option<String>,
    },
    /// Keep a token for each server, for every command after. With no URL: the servers pondra.toml
    /// names (pondra login https://pondra.acme.com).
    Login {
        /// The server (https://host).
        url: Option<String>,
        /// The project whose pondra.toml names the servers.
        #[arg(long, default_value = ".")]
        project: String,
        /// The token (asked for when neither this nor --user is given).
        #[arg(long)]
        token: Option<String>,
        /// Sign in as a user instead: its password is asked for (or PONDRA_PASSWORD).
        #[arg(long)]
        user: Option<String>,
        /// The identity provider to sign in through, when the server has several (with neither --token
        /// nor --user, a server with one signs in through it, in the browser).
        #[arg(long)]
        provider: Option<String>,
    },
    /// Start a branch: a Git branch and a database of the same name, prod's data with no file
    /// copied (pondra branch add-discounts). With no name, the branches; -d NAME drops one.
    Branch {
        /// Its name: a Git branch and a database of the same name.
        name: Option<String>,
        /// The database it starts as (default: [branch]'s clone, else prod).
        #[arg(long)]
        from: Option<String>,
        /// Drop its database, and its Git branch when git lets it go.
        #[arg(short = 'd', long = "delete", value_name = "NAME", conflicts_with_all = ["name", "from"])]
        delete: Option<String>,
        #[command(flatten)]
        at: Where,
    },
    /// Go to a branch that exists, as `git switch` does, and make its database if it isn't there (pondra switch add-discounts).
    Switch {
        /// The branch to go to.
        name: String,
        #[command(flatten)]
        at: Where,
    },
    /// What an apply would change in an environment, and why anything is refused (pondra plan test).
    Plan {
        /// The environment or branch (default: the git branch's).
        #[arg(value_name = "ENV", conflicts_with = "env")]
        target: Option<String>,
        #[command(flatten)]
        at: Where,
        /// Drop the objects the project no longer declares.
        #[arg(long)]
        prune: bool,
    },
    /// What differs between the project's files and an environment, as `git status` does: what an apply would
    /// change, what was changed in the database outside an apply, and what no project declares (pondra status).
    /// With no environment named on main (or with no branch), every stage, one line each (pondra status --all).
    Status {
        /// The environment or branch (default: the git branch's).
        #[arg(value_name = "ENV", conflicts_with = "env")]
        target: Option<String>,
        #[command(flatten)]
        at: Where,
        /// Every environment pondra.toml declares, one line each.
        #[arg(long, conflicts_with_all = ["target", "env", "url", "lake"])]
        all: bool,
    },
    /// Write what was changed in the database outside an apply into the project's files: each object's statement,
    /// a migration for a renamed table or column (pondra capture sales.memos).
    Capture {
        /// The objects to write, by name (default: all of them).
        names: Vec<String>,
        #[command(flatten)]
        at: Where,
    },
    /// Accept a plan that waits for an approval: someone with APPROVE on the database, or whoever runs the nodes.
    /// Then `pondra apply` runs it, as it was made. With no ID, the plans that wait and what each would do.
    Approve {
        /// The plan's id, as `pondra apply` printed it.
        id: Option<String>,
        /// Why it is accepted, in the approver's words (kept with the plan).
        #[arg(long)]
        note: Option<String>,
        #[command(flatten)]
        at: Where,
    },
    /// Make the project true in an environment: its plan, each step, then its tests (pondra apply test). On a database
    /// that waits for an approval it prints the plan and exits 3: `pondra approve ID`, then this again.
    Apply {
        /// The environment or branch (default: the git branch's).
        #[arg(value_name = "ENV", conflicts_with = "env")]
        target: Option<String>,
        #[command(flatten)]
        at: Where,
        /// Apply again on every save of the project's files (Ctrl-C stops)
        #[arg(long)]
        watch: bool,
        /// Make the database again from the one it is cloned from first (a branch, or [env.test])
        #[arg(long)]
        fresh: bool,
        /// Skip tests/ (they run after every apply otherwise)
        #[arg(long)]
        no_test: bool,
        /// Drop the objects the project no longer declares.
        #[arg(long)]
        prune: bool,
        /// Stop after this many applies (for the tests; with --watch).
        #[arg(long, hide = true)]
        applies: Option<usize>,
        /// The release's tag (default: the tag HEAD is exactly at, when there is one).
        #[arg(long)]
        tag: Option<String>,
        /// The change it makes: a pull request or a ticket (recorded in pondra.applies).
        #[arg(long)]
        change: Option<String>,
        /// Apply with no approval, for this reason: whoever runs the nodes only, and recorded as an emergency.
        #[arg(long, value_name = "REASON")]
        emergency: Option<String>,
    },
    /// Run the project's tests (tests/*.sql: any row back is a failure) in an environment (pondra test test).
    Test {
        /// The environment or branch (default: the git branch's).
        #[arg(value_name = "ENV", conflicts_with = "env")]
        target: Option<String>,
        #[command(flatten)]
        at: Where,
    },
    /// An environment's objects as a project's files, in DIR (default: this folder) (pondra export copy --env prod).
    Export {
        /// The folder the files go in (default: this one).
        dir: Option<String>,
        #[command(flatten)]
        at: Where,
    },
    /// What an environment changes against another: the objects, and the rows of each table both have
    /// (`pondra.diff`). Written as Markdown, for a pull request's summary (pondra diff pr-12).
    Diff {
        /// The environment or branch (default: the git branch's).
        #[arg(value_name = "ENV", conflicts_with = "env")]
        target: Option<String>,
        #[command(flatten)]
        at: Where,
        /// The database it is compared with (default: its clone, else prod).
        #[arg(long)]
        against: Option<String>,
    },
    /// Continuous integration: `pondra ci init` writes a GitHub Actions workflow for the project (pondra ci init).
    Ci {
        #[command(subcommand)]
        cmd: Ci,
    },
}

#[derive(clap::Subcommand)]
pub enum Ci {
    /// Set CI up for the project: the GitHub Actions workflow, prod protected in pondra.toml, the users CI
    /// signs in as, and GitHub's secrets and its test and prod environments (pondra ci init).
    Init {
        /// The project's folder.
        #[arg(long, default_value = ".")]
        project: String,
        /// Write the workflow again when it differs from ours (yours is kept otherwise).
        #[arg(long)]
        force: bool,
        /// Where the repository is hosted: `github`, or `none` for any other (the tokens are printed for your CI,
        /// no workflow file is written). Default: GitHub unless the `origin` remote names another host.
        #[arg(long)]
        host: Option<String>,
        /// Who approves prod's job in GitHub: a team, `org/team` (default: you).
        #[arg(long)]
        approvers: Option<String>,
        /// Make new tokens for CI's users (and GitHub's secrets with them): a user with a token keeps it otherwise.
        #[arg(long)]
        rotate: bool,
    },
}

#[derive(clap::Args, Clone)]
pub struct Where {
    /// The environment or branch (default: PONDRA_ENV, else the git branch's).
    #[arg(long, short)]
    env: Option<String>,
    /// The project's folder.
    #[arg(long, default_value = ".")]
    pub(crate) project: String,
    /// A node to use instead (http://host:8080).
    #[arg(long)]
    url: Option<String>,
    /// A lake to start a node for instead (a folder or s3://bucket/prefix).
    #[arg(long, conflicts_with = "url")]
    lake: Option<String>,
    /// A token for it (also PONDRA_TOKEN).
    #[arg(long)]
    pub(crate) token: Option<String>,
    /// The key of a node this command started (`--watch` reaches it by its address): such a node answers only
    /// the program that started it (`x-pondra-owner`). Never a flag.
    #[arg(skip)]
    owner: Option<String>,
}

impl Where {
    /// The same place, for the environment or branch a command's positional names.
    fn with(self, target: Option<String>) -> Where {
        match target {
            Some(env) => Where { env: Some(env), ..self },
            None => self,
        }
    }
}

pub(crate) fn read_toml(dir: &Path) -> Result<Toml> {
    match std::fs::read_to_string(dir.join("pondra.toml")) {
        Ok(t) => crate::envs::read(&t),
        Err(_) => Ok(Toml::default()),
    }
}

pub(crate) fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new("git").arg("-C").arg(dir).args(args).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim().to_string()).filter(|s| !s.is_empty())
}

/// Runs git in `dir`, and bails with git's own words when it refuses.
fn git_do(dir: &Path, args: &[&str]) -> Result<()> {
    let out = std::process::Command::new("git").arg("-C").arg(dir).args(args).output().context("git isn't installed")?;
    ensure!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr).trim());
    Ok(())
}

/// Whether git in `dir` has this full reference (`refs/heads/NAME`, `refs/remotes/origin/NAME`).
fn git_has_ref(dir: &Path, reference: &str) -> bool {
    git(dir, &["rev-parse", "--verify", "--quiet", reference]).is_some()
}

/// Whether git in `dir` has a branch of this name.
fn git_has_branch(dir: &Path, name: &str) -> bool {
    git_has_ref(dir, &format!("refs/heads/{name}"))
}

/// Whether the branch is here or on origin. When it is neither, origin is asked once, quietly: a fetch that fails
/// (no origin, offline) leaves it unknown, and the branch is started as a new one.
fn git_knows_branch(dir: &Path, name: &str) -> bool {
    let remote = format!("refs/remotes/origin/{name}");
    if git_has_branch(dir, name) || git_has_ref(dir, &remote) {
        return true;
    }
    if git(dir, &["remote", "get-url", "origin"]).is_none() {
        return false;
    }
    let refspec = format!("+refs/heads/{name}:{remote}");
    let _ = git(dir, &["fetch", "--quiet", "origin", refspec.as_str()]); // (its failure is the answer no, as the look below says)
    git_has_ref(dir, &remote)
}

/// Switch to origin's branch, as one here that tracks it (said whole: `git switch NAME` refuses to guess with two remotes).
fn git_track(dir: &Path, name: &str) -> Result<()> {
    git_do(dir, &["switch", "-c", name, "--track", &format!("origin/{name}")])
}

/// The commit an apply is of, as git's full id (the record keeps it whole): `-dirty` when files changed since.
pub(crate) fn commit(dir: &Path) -> Option<String> {
    let id = git(dir, &["rev-parse", "HEAD"])?;
    Some(if git(dir, &["status", "--porcelain"]).is_some() { format!("{id}-dirty") } else { id })
}

/// A commit as people read it: git's short id (as `git log --oneline` shows it), `-dirty` kept. The one place that shortens one.
pub(crate) fn shown(dir: &Path, commit: &str) -> String {
    let (id, dirty) = match commit.strip_suffix("-dirty") {
        Some(id) => (id, "-dirty"),
        None => (commit, ""),
    };
    let short = git(dir, &["rev-parse", "--short", id]).unwrap_or_else(|| id.chars().take(7).collect());
    format!("{short}{dirty}")
}

/// The first line of an error, as the user reads it.
pub(crate) fn first_line(e: &anyhow::Error) -> String {
    format!("{e:#}").lines().next().unwrap_or_default().to_string()
}

// ---------------------------------------------------------------- environments and branches

/// Environments a save never applies to: prod (and git's main lines), and any pondra.toml protects or makes wait for an approval.
fn unwatched(toml: &Toml, env: &str) -> bool {
    matches!(env, "prod" | "main" | "master") || toml.env.get(env).is_some_and(|e| e.protected || e.approval)
}

/// The environment meant: `--env` or the positional, `PONDRA_ENV`, else the git branch's database (refused on
/// main); with no git branch, `local` when `--url` or `--lake` says where, else pondra.toml's one environment.
fn env_of(at: &Where, toml: &Toml, dir: &Path) -> Result<String> {
    if let Some(e) = at.env.clone().or_else(|| crate::env::get("PONDRA_ENV")) {
        return Ok(e);
    }
    match git(dir, &["rev-parse", "--abbrev-ref", "HEAD"]).as_deref() {
        Some(b @ ("main" | "master")) => bail!("on {b}: name the environment (pondra apply test, pondra apply prod; pondra.toml declares {}), or start a branch: pondra branch NAME", declared_envs(toml)),
        Some(b) if b != "HEAD" => Ok(database(b)),
        _ if at.url.is_some() || at.lake.is_some() => Ok(LOCAL.to_string()), // (no git, or a detached HEAD)
        _ => only_env(toml),
    }
}

/// Whether `pondra status` with no environment named lists every stage (`stages::all`) rather than one: on main or master,
/// or with no Git branch (no Git, a detached HEAD) where `only_env` refuses. Never with a --url or --lake.
fn lists_stages(at: &Where, toml: &Toml, dir: &Path) -> bool {
    if named_env(at) || at.url.is_some() || at.lake.is_some() {
        return false;
    }
    match git(dir, &["rev-parse", "--abbrev-ref", "HEAD"]).as_deref() {
        Some("main" | "master") => true,
        Some(b) if b != "HEAD" => false,
        _ => only_env(toml).is_err(),
    }
}

/// `pondra status`: every stage with `--all` (or where `lists_stages` says so), else the one environment. Without any
/// environment declared, the one environment's answer (and its error) as before.
async fn status_cmd(at: &Where, all: bool) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    if !toml.env.is_empty() && (all || lists_stages(at, &toml, dir)) {
        return crate::stages::all(at).await;
    }
    status_env(at).await
}

/// pondra.toml's environment names, joined, for a message: `dev, prod`, or `none`.
fn declared_envs(toml: &Toml) -> String {
    if toml.env.is_empty() { "none".to_string() } else { toml.env.keys().cloned().collect::<Vec<_>>().join(", ") }
}

/// pondra.toml's one environment, when it declares exactly one that a command may pick: not when `[branch]` is there (a
/// branch's commands name their database), nor a protected environment (an apply to it is named, as prod's is).
fn only_env(toml: &Toml) -> Result<String> {
    match &toml.env.iter().collect::<Vec<_>>()[..] {
        [(one, env)] if toml.branch.is_none() && !env.protected => Ok(one.to_string()),
        _ => bail!("which environment? pondra apply prod (or PONDRA_ENV); pondra.toml declares {}", declared_envs(toml)),
    }
}

// ---------------------------------------------------------------- nodes

/// A node to talk to, and the node this command started for a lake, if it did.
pub(crate) struct Node {
    http: reqwest::Client,
    pub(crate) base: String,
    token: Option<String>,
    owner: String,
    child: Option<std::process::Child>,
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(c) = &mut self.child {
            crate::shell::stop(c);
        }
    }
}

impl Node {
    async fn send(&self, r: reqwest::RequestBuilder) -> Result<Value> {
        let r = match &self.token {
            Some(t) => r.bearer_auth(t),
            None => r,
        };
        let r = r.header("x-pondra-owner", &self.owner).send().await.with_context(|| format!("{} doesn't answer", self.base))?;
        let ok = r.status().is_success();
        let text = r.text().await?;
        ensure!(ok, "{}", text.trim());
        Ok(serde_json::from_str(&text).unwrap_or(Value::String(text)))
    }

    pub(crate) async fn post(&self, rel: &str, body: Value) -> Result<Value> { self.send(self.http.post(format!("{}{rel}", self.base)).json(&body)).await }

    pub(crate) async fn get(&self, rel: &str) -> Result<Value> { self.send(self.http.get(format!("{}{rel}", self.base))).await }

    pub(crate) async fn sql(&self, sql: &str) -> Result<Value> { self.post("/sql", json!({"sql": sql})).await }
}

/// The lake an environment's node is started for: `--lake`, or pondra.toml's `lake` unless a `--url` is given
/// (for `local`, the project's `lake/`).
pub(crate) fn lake_of(at: &Where, toml: &Toml, env: &str) -> Option<String> {
    let local = || (env == LOCAL && toml.env.get(LOCAL).is_none_or(|e| e.url.is_none() && e.server.is_none())).then(|| Path::new(&at.project).join("lake").to_string_lossy().into_owned());
    at.lake.clone().or_else(|| toml.env.get(env).and_then(|e| e.lake.clone()).or_else(local).filter(|_| at.url.is_none()))
}

/// Where an environment's node is, started or not: its url, else its database on its server. None for a
/// lake (its node is started for the command) and for an environment given nowhere.
pub(crate) fn address(at: &Where, toml: &Toml, env: &str) -> Option<String> {
    if lake_of(at, toml, env).is_some() {
        return None;
    }
    match at.url.clone().or_else(|| toml.env.get(env).and_then(|e| e.url.clone())) {
        Some(u) => Some(u.trim_end_matches('/').to_string()),
        None => server_of(toml, env).map(|s| format!("{s}/db/{}", database_of(toml, env))),
    }
}

/// Whether pondra.toml gives an environment an address or a lake (its own `url` or `lake`): its database is
/// not on the project's server, and pondra makes nothing there.
fn addressed(toml: &Toml, env: &str) -> bool {
    toml.env.get(env).is_some_and(|e| e.url.is_some() || e.lake.is_some())
}

/// Whether an environment is given by an address or a lake (`--url`, `--lake`, or pondra.toml's own `url` or
/// `lake`). pondra makes no database there.
fn given(at: &Where, toml: &Toml, env: &str) -> bool {
    at.url.is_some() || lake_of(at, toml, env).is_some() || addressed(toml, env)
}

/// A command's token for a node: `--token`, `PONDRA_TOKEN`, else the one `pondra login` kept for the server at
/// `url`. Every command that talks to a node finds it this way (`pondra run`, the project's commands, `pondra
/// workspace`), so a sign-in made once serves them all.
pub(crate) fn token(given: Option<String>, url: Option<&str>) -> Option<String> {
    given.or_else(|| crate::env::get("PONDRA_TOKEN")).or_else(|| url.and_then(saved))
}

/// A node at `base`, as it is. Nothing is started.
pub(crate) fn node_at(at: &Where, base: String) -> Node {
    let token = token(at.token.clone(), Some(&base));
    Node { http: crate::net::process().client(crate::net::Policy::ENDPOINT), base, token, owner: at.owner.clone().unwrap_or_default(), child: None }
}

/// A node at `base` with the token `pondra login` kept for that server, and no other (a command across servers).
pub(crate) fn node_saved(base: String) -> Node {
    let token = saved(&base);
    Node { http: crate::net::process().client(crate::net::Policy::ENDPOINT), base, token, owner: String::new(), child: None }
}

/// The node an environment is served by. A lake's node is started for the command and stopped when it ends.
pub(crate) async fn node(at: &Where, toml: &Toml, env: &str) -> Result<Node> {
    if let Some(lake) = lake_of(at, toml, env) {
        let (mut child, base, owner, log) = crate::shell::start(&lake)?;
        let http = crate::shell::up(&base, &mut child, &log).await?;
        return Ok(Node { http, base, token: token(at.token.clone(), None), owner, child: Some(child) });
    }
    match address(at, toml, env) {
        Some(base) => Ok(node_at(at, base)),
        None => bail!("where is {env}? [env.{env}] url = \"https://…\" or [project] server = \"https://…\" in pondra.toml, or --url"),
    }
}

// ---------------------------------------------------------------- making databases

/// The node that makes `env`'s database as a clone of `src`. On src's own server it is src's node; when
/// env is on another server, it is that server's root, where src is attached (ADR-058). An address the
/// user gave is where they said.
pub(crate) async fn maker(at: &Where, toml: &Toml, env: &str, src: &str) -> Result<Node> {
    match across(at, toml, env, src) {
        Some(server) => Ok(node_at(at, server)),
        None => node(at, toml, src).await,
    }
}

/// env's server, when src is on another (where src is attached, ADR-058). None on one server, or at an
/// address the user gave.
pub(crate) fn across(at: &Where, toml: &Toml, env: &str, src: &str) -> Option<String> {
    if at.url.is_some() || at.lake.is_some() {
        return None;
    }
    let here = server_of(toml, env)?;
    let there = address(at, toml, src).or_else(|| server_of(toml, src)); // (a lake: its server_of, as before)
    let on_here = there.is_some_and(|a| a == here || a.starts_with(&format!("{here}/")));
    (!on_here).then_some(here)
}

/// `CREATE DATABASE IF NOT EXISTS env CLONE src`, sent to the node that makes it (`fresh`: dropped first).
/// The answer has an `attached` key when the database was there already.
async fn clone_db(at: &Where, toml: &Toml, env: &str, src: &str, fresh: bool) -> Result<Value> {
    let m = maker(at, toml, env, src).await?;
    if fresh {
        m.sql(&format!("DROP DATABASE IF EXISTS {}", database_of(toml, env))).await?;
    }
    m.sql(&crate::envs::made_from(&database_of(toml, env), &database_of(toml, src))).await
}

/// Makes `env`'s database when it is a clone and isn't there (again first, with `fresh`). Returns the line
/// to print when it made one. A database of its own is made on its server when a command first asks for it
/// (`ask_node`). `named`: the person named `env` (the positional, `--env` or PONDRA_ENV), so it must be something:
/// see `ensure_named`.
async fn made(at: &Where, toml: &Toml, env: &str, fresh: bool, named: bool) -> Result<Option<String>> {
    if given(at, toml, env) {
        ensure!(!fresh, "--fresh needs a server: {env} is given by url or lake");
        return Ok(None);
    }
    // (a branch whose database is a declared environment's, as a Git branch `finance-test` beside [env.test] database =
    // "finance_test", is that environment's: it is never made or cloned over as a branch)
    let db = database_of(toml, env);
    if let Some(e) = toml.env.keys().find(|e| is_branch(toml, env) && database_of(toml, e) == db) {
        bail!("{env} is the database of [env.{e}]: name the environment, pondra apply {e}");
    }
    let Some(src) = clone_of(toml, env) else {
        ensure!(!fresh, "{env} isn't a clone: --fresh makes clones again ([env.{env}] clone = \"prod\")");
        return Ok(None);
    };
    if named {
        ensure_named(at, toml, env).await?;
    }
    let answer = clone_db(at, toml, env, &src, fresh).await?;
    if answer.get("attached").is_some() && !fresh {
        return Ok(None);
    }
    Ok(Some(format!("{env}: made from {src}, no file copied\n{}", noticed(&answer))))
}

/// What a clone's answer has to say besides (`branch::create`: the tables that came without rows), as a line.
fn noticed(answer: &Value) -> String { answer["notice"].as_str().map(|n| format!("  {n}\n")).unwrap_or_default() }

/// A branch the person named makes no database unless something says it is one: a Git branch of that name (local or
/// remote-tracking), a pull request's name, or a database that is there already, asked of its own node (`pondra.databases`
/// misses one that is not attached). Otherwise refused, with the environment it may have meant: `pondra apply prdo` is not
/// a clone of prod. `pondra branch NAME` starts one. Local is pondra's own database, so it is never asked for.
async fn ensure_named(at: &Where, toml: &Toml, env: &str) -> Result<()> {
    if !is_branch(toml, env) || env == LOCAL || pull_request(env).is_some() || git_knows(Path::new(&at.project), env) {
        return Ok(());
    }
    ensure!(!matches!(env, "main" | "master"), "{env} is git's main line, not a branch: git switch -c a-branch, then pondra branch a-branch");
    match node(at, toml, env).await?.sql("SELECT 1").await {
        Ok(_) => return Ok(()),
        Err(e) if format!("{e:#}").contains("does not exist") => {}
        Err(e) => return Err(e),
    }
    let names: Vec<&str> = toml.env.keys().map(String::as_str).chain(["prod"]).collect();
    match crate::text::nearest(env, names) {
        Some(near) => bail!("no environment, Git branch or database {env}: did you mean {near}? (pondra branch {env} starts a branch)"),
        None => bail!("no environment, Git branch or database {env}: add [env.{env}] to pondra.toml, or pondra branch {env} starts a branch"),
    }
}

/// Whether a Git branch named as `db` is here: a local branch, or a remote-tracking one (`refs/remotes/*/NAME`), each
/// compared as its database's name is spelt.
fn git_knows(dir: &Path, db: &str) -> bool {
    let Some(refs) = git(dir, &["for-each-ref", "--format=%(refname)", "refs/heads", "refs/remotes"]) else { return false };
    refs.lines()
        .filter_map(|r| r.strip_prefix("refs/heads/").or_else(|| r.strip_prefix("refs/remotes/").and_then(|r| r.split_once('/').map(|(_, n)| n))))
        .any(|n| database(n) == database(db))
}

/// Whether the person named the environment: the positional, `--env` or PONDRA_ENV, not the Git branch it came from.
fn named_env(at: &Where) -> bool {
    at.env.is_some() || crate::env::get("PONDRA_ENV").is_some()
}

/// The server a database of its own is made on, when a command finds it missing. None for a url, a lake or a clone.
fn own_server(at: &Where, toml: &Toml, env: &str) -> Option<String> {
    if given(at, toml, env) || clone_of(toml, env).is_some() {
        return None;
    }
    server_of(toml, env)
}

pub(crate) const MISSING: &str = "does not exist (CREATE DATABASE";

/// Asks an environment's node `rel` (a plan, an apply, the tests). A database of its own that isn't there yet
/// is made on its server, and the request asked again; the line returned says so.
async fn ask_node(at: &Where, toml: &Toml, env: &str, node: &Node, rel: &str, body: Value) -> Result<(Value, String)> {
    match node.post(rel, body.clone()).await {
        Err(e) if format!("{e:#}").contains(MISSING) => {
            let Some(server) = own_server(at, toml, env) else { return Err(e) };
            node_at(at, server.clone()).post("/databases", json!({"name": database_of(toml, env)})).await?;
            let line = format!("{env}: a new database on {server}\n");
            Ok((node.post(rel, body).await?, line))
        }
        r => Ok((r?, String::new())),
    }
}

/// Whether a database is protected, or waits for an approval (its `pondra.databases` row says so: approval is protection too,
/// ADR-135). A database not there yet isn't.
async fn is_protected_db(node: &Node, db: &str) -> Result<bool> {
    match node.sql(&format!("SELECT protected, approval FROM pondra.databases WHERE name = '{db}'")).await {
        Ok(rows) => Ok(rows[0]["protected"] == true || rows[0]["approval"] == true),
        Err(e) if format!("{e:#}").contains("does not exist") => Ok(false),
        Err(e) => Err(e),
    }
}

// ---------------------------------------------------------------- login

fn home() -> Result<PathBuf> {
    if let Some(h) = crate::env::os("PONDRA_HOME") {
        return Ok(PathBuf::from(h));
    }
    Ok(crate::env::home().context("no home folder: set PONDRA_HOME")?.join(".pondra"))
}

fn logins() -> BTreeMap<String, String> {
    home().ok().and_then(|h| std::fs::read(h.join("login.json")).ok()).and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
}

/// The token kept for the server that `url` is on (the longest address it starts with).
fn saved(url: &str) -> Option<String> {
    logins().into_iter().filter(|(s, _)| url == s || url.starts_with(&format!("{s}/"))).max_by_key(|(s, _)| s.len()).map(|(_, t)| t)
}

fn ask(prompt: &str, hidden: bool) -> Result<String> {
    use std::io::{IsTerminal, Write};
    eprint!("{prompt}");
    std::io::stderr().flush()?;
    let quiet = hidden && cfg!(unix) && std::io::stdin().is_terminal();
    if quiet {
        let _ = std::process::Command::new("stty").arg("-echo").stdin(std::process::Stdio::inherit()).status();
    }
    let mut line = String::new();
    let read = std::io::stdin().read_line(&mut line);
    if quiet {
        let _ = std::process::Command::new("stty").arg("echo").stdin(std::process::Stdio::inherit()).status();
        eprintln!();
    }
    read?;
    Ok(line.trim().to_string())
}

/// The servers pondra.toml names, each once, in the order `pondra login` signs in to them: the project's
/// server, each environment's server, then each environment's url.
fn servers(toml: &Toml) -> Vec<String> {
    let names = toml.project.server.iter().chain(toml.env.values().chain(toml.branch.iter()).filter_map(|e| e.server.as_ref())).chain(toml.env.values().filter_map(|e| e.url.as_ref()));
    let mut out: Vec<String> = vec![];
    for name in names {
        let base = name.trim_end_matches('/').to_string();
        if !out.contains(&base) {
            out.push(base);
        }
    }
    out
}

/// The databases a server's sign-in may answer at, when its root can't: the environments on it that are
/// databases of their own first, then the clones; prod when pondra.toml names none there. An environment
/// given by its own url or lake isn't on the server, so it is left out.
fn sign_in_dbs(toml: &Toml, base: &str) -> Vec<String> {
    let on_server = |e: &&String| !addressed(toml, e) && server_of(toml, e).as_deref() == Some(base);
    let mut envs: Vec<&String> = toml.env.keys().filter(on_server).collect();
    envs.order_by_key(|e| clone_of(toml, e).is_some());
    let mut dbs: Vec<String> = envs.into_iter().map(|e| database_of(toml, e)).collect();
    if dbs.is_empty() {
        dbs.push(database_of(toml, "prod"));
    }
    dbs
}

/// `pondra login [URL]`: a token kept for one server, or for each server pondra.toml names.
async fn login(url: Option<String>, project: &str, token: Option<String>, user: Option<String>, provider: Option<String>) -> Result<String> {
    let toml = read_toml(Path::new(project))?;
    let bases = match url {
        Some(u) => vec![u.trim_end_matches('/').to_string()],
        None => {
            let names = servers(&toml);
            ensure!(!names.is_empty(), "which server? pondra login https://pondra.acme.com");
            names
        }
    };
    let mut said = vec![];
    for base in bases {
        let dbs = sign_in_dbs(&toml, &base);
        said.push(sign_in(&base, &dbs, token.clone(), user.clone(), provider.as_deref()).await.with_context(|| format!("signing in to {base}"))?);
    }
    Ok(said.join("\n"))
}

/// Signs in to the server at `base` and keeps its token under `base`, so every database there finds it. A
/// server with several databases and no default answers 404 at its root: the sign-in then goes to the first of
/// `dbs` that answers.
async fn sign_in(base: &str, dbs: &[String], token: Option<String>, user: Option<String>, provider: Option<&str>) -> Result<String> {
    let http = crate::net::process().client(crate::net::Policy::ENDPOINT);
    let api = answering(&http, base, dbs).await?;
    let token = match (token, user) {
        (Some(t), _) => t,
        (None, Some(u)) => password_token(&http, &api, base, &u).await?,
        (None, None) => match browser_token(&http, &api, provider).await? {
            Some(t) => t,
            None => ask(&format!("token for {base}: "), true)?,
        },
    };
    let r = http.get(format!("{api}/whoami")).bearer_auth(&token).send().await.with_context(|| format!("{base} doesn't answer"))?;
    ensure!(r.status().is_success(), "{}", r.text().await?.trim());
    let me: Value = r.json().await?;
    ensure!(me["role"] != "none", "{base} doesn't take that token");
    keep_login(base, token)?;
    let who = me["user"].as_str().filter(|u| !u.is_empty()).map(|u| format!("{u}, ")).unwrap_or_default();
    Ok(format!("signed in to {base} ({who}{})", me["role"].as_str().unwrap_or_default()))
}

/// A session through the server's identity provider (ADR-074 §6), when it has one (or `provider` names one):
/// the browser goes to the provider and back to this process's own loopback address (RFC 8252), with a code
/// that only the verifier made here redeems (`POST /sso/token`). None: the server has no provider.
async fn browser_token(http: &reqwest::Client, api: &str, provider: Option<&str>) -> Result<Option<String>> {
    let listed: Value = http.get(format!("{api}/sso")).send().await?.json().await.unwrap_or_default();
    let names: Vec<&str> = listed["providers"].as_array().into_iter().flatten().filter_map(|p| p["name"].as_str()).collect();
    let name = match (provider, names.as_slice()) {
        (Some(p), _) if names.contains(&p) => p,
        (Some(p), _) => bail!("{api} has no identity provider {p}{}", if names.is_empty() { String::new() } else { format!(" ({})", names.join(", ")) }),
        (None, []) => return Ok(None),
        (None, [one]) => one,
        (None, many) => bail!("which identity provider? pondra login --provider {} ({})", many[0], many.join(", ")),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let back = format!("http://127.0.0.1:{}/", listener.local_addr()?.port());
    let mut secret = [0u8; 32];
    crate::crypto::random(&mut secret)?;
    let verifier = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, secret);
    let challenge = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, crate::crypto::sha256(verifier.as_bytes()));
    let mut start = reqwest::Url::parse(&format!("{api}/sso/{name}/start"))?;
    start.query_pairs_mut().append_pair("to", &back).append_pair("challenge", &challenge);
    eprintln!("signing in through {name} in your browser: {start}\n(once you are signed in there, the page asks you to continue to this command line)");
    open_browser(start.as_str());
    let answer = tokio::time::timeout(std::time::Duration::from_secs(300), came_back(&listener)).await.context("no sign-in within five minutes")??;
    if let Some(e) = answer.get("error") {
        bail!("{e}");
    }
    let code = answer.get("code").context("the sign-in came back with no code")?;
    let r = http.post(format!("{api}/sso/token")).json(&json!({"code": code, "verifier": verifier})).send().await?;
    ensure!(r.status().is_success(), "{}", r.text().await?.trim());
    Ok(Some(r.json::<Value>().await?["token"].as_str().context("no token")?.to_string()))
}

/// The query the browser comes back to this process's loopback address with (a code, or an error), answered
/// with a page saying so. Anything else asked of it (a browser's icon) is a 404, and the wait goes on.
async fn came_back(listener: &tokio::net::TcpListener) -> Result<BTreeMap<String, String>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    loop {
        let (mut conn, _) = listener.accept().await?;
        let mut head = vec![0u8; 8192];
        // (a browser may open a connection ahead and send nothing on it: given 2 s, then answered 404, so the one
        // that carries the code is read next)
        let n = tokio::time::timeout(std::time::Duration::from_secs(2), conn.read(&mut head)).await.ok().and_then(Result::ok).unwrap_or(0);
        let line = String::from_utf8_lossy(&head[..n]).lines().next().unwrap_or_default().to_string();
        let target = line.split(' ').nth(1).unwrap_or_default();
        let query: BTreeMap<String, String> = target.split_once('?').map(|(_, q)| url::form_urlencoded::parse(q.as_bytes()).into_owned().collect()).unwrap_or_default();
        if !line.starts_with("GET /") || !(query.contains_key("code") || query.contains_key("error")) {
            let _ = conn.write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await;
            continue;
        }
        let said = match query.get("error") {
            Some(e) => crate::sso_flow::html(e), // ("not signed in through …: why")
            None => "Signed in. You can close this tab and go back to the terminal.".to_string(),
        };
        let page = format!("<!doctype html><meta charset=utf-8><title>Pondra</title><p style=\"font:16px system-ui;margin:3em\">{said}</p>");
        let _ = conn.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: text/html; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{page}", page.len()).as_bytes()).await;
        return Ok(query);
    }
}

/// Opens `url` in the user's browser: `PONDRA_BROWSER` (a program given the URL), else the system's own way.
/// When none opens, the URL printed above is the way.
fn open_browser(url: &str) {
    let (program, args): (String, Vec<&str>) = match crate::env::get("PONDRA_BROWSER") {
        Some(b) => (b, vec![url]),
        None if cfg!(target_os = "macos") => ("open".into(), vec![url]),
        None if cfg!(windows) => ("rundll32".into(), vec!["url.dll,FileProtocolHandler", url]), // (not `cmd /c start`: cmd reads `&` as its own)
        None => ("xdg-open".into(), vec![url]),
    };
    let spawned = std::process::Command::new(&program).args(args).stdin(std::process::Stdio::null()).stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null()).spawn();
    if let Err(e) = spawned {
        eprintln!("({program} didn't open: {e}; open the address above yourself)");
    }
}

/// The token a user's password gets at `api`: asked for (or PONDRA_PASSWORD), then `POST /login`.
async fn password_token(http: &reqwest::Client, api: &str, base: &str, user: &str) -> Result<String> {
    let password = match crate::env::get("PONDRA_PASSWORD") {
        Some(p) => p,
        None => ask(&format!("{user}'s password for {base}: "), true)?,
    };
    let r = http.post(format!("{api}/login")).json(&json!({"user": user, "password": password})).send().await?;
    ensure!(r.status().is_success(), "{}", r.text().await?.trim());
    Ok(r.json::<Value>().await?["token"].as_str().context("no token")?.to_string())
}

/// The address sign-in answers at: the server's root, or, when the root is a 404, the first of `dbs` that answers.
async fn answering(http: &reqwest::Client, base: &str, dbs: &[String]) -> Result<String> {
    let root = http.get(format!("{base}/whoami")).send().await.with_context(|| format!("{base} doesn't answer"))?;
    if root.status() != reqwest::StatusCode::NOT_FOUND {
        return Ok(base.to_string());
    }
    for d in dbs {
        let db = format!("{base}/db/{d}");
        if answers(http, &db).await {
            return Ok(db);
        }
    }
    bail!("{base} has no default database, and none of {} answers there", dbs.join(", "))
}

/// Whether a database's `/whoami` is answered (anything but a 404).
async fn answers(http: &reqwest::Client, at: &str) -> bool {
    http.get(format!("{at}/whoami")).send().await.is_ok_and(|r| r.status() != reqwest::StatusCode::NOT_FOUND)
}

/// Writes the token for `base` into the logins file (owner-only on unix).
fn keep_login(base: &str, token: String) -> Result<()> {
    let dir = home()?;
    std::fs::create_dir_all(&dir)?;
    let mut all = logins();
    all.insert(base.to_string(), token);
    let at = dir.join("login.json");
    std::fs::write(&at, serde_json::to_vec_pretty(&all)?)?;
    #[cfg(unix)]
    std::fs::set_permissions(&at, std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
    Ok(())
}

// ---------------------------------------------------------------- the project's files

/// The files an apply reads: pondra.toml, objects/**/*.sql, migrations/*.sql, seeds/*.sql, tests/*.sql, and the YAML and
/// Python files under objects/ (listed by name, not read: apply refuses them, `apply::later_object`).
pub(crate) fn files(dir: &Path) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    let toml = dir.join("pondra.toml");
    ensure!(toml.exists(), "{} holds no pondra.toml: pondra init starts a project, pondra export writes one from a database", dir.display());
    out.insert("pondra.toml".into(), std::fs::read_to_string(&toml)?);
    fn walk(root: &Path, at: &Path, deep: bool, later: bool, out: &mut BTreeMap<String, String>) -> Result<()> {
        let Ok(entries) = std::fs::read_dir(at) else { return Ok(()) };
        for e in entries {
            let p = e?.path();
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or_default();
            if name.starts_with('.') {
                continue;
            }
            if p.is_dir() {
                if deep {
                    walk(root, &p, deep, later, out)?;
                }
            } else {
                let rel = p.strip_prefix(root)?.components().map(|c| c.as_os_str().to_string_lossy().to_string()).collect::<Vec<_>>().join("/");
                if name.ends_with(".sql") {
                    out.insert(rel, std::fs::read_to_string(&p).with_context(|| p.display().to_string())?);
                } else if later && crate::apply::later_object(&rel).is_some() {
                    out.insert(rel, String::new()); // (listed, not read: apply refuses it by name, as the SQL door does)
                }
            }
        }
        Ok(())
    }
    walk(dir, &dir.join("objects"), true, true, &mut out)?; // (the only walk that lists what 0.80 refuses: under objects/)
    walk(dir, &dir.join("migrations"), false, false, &mut out)?;
    walk(dir, &dir.join("seeds"), false, false, &mut out)?;
    walk(dir, &dir.join("tests"), false, false, &mut out)?;
    Ok(out)
}

/// The `secrets` of `env`'s own section (never another environment's): their values, from this machine's
/// environment, bound into statements and never kept.
fn secrets(toml: &Toml, env: &str) -> Result<BTreeMap<String, String>> {
    section_of(toml, env).into_iter().flat_map(|s| s.secrets.iter()).map(|(name, from)| {
        let var = from.strip_prefix("env:").with_context(|| format!("[env.{env}.secrets] {name} = \"env:VARIABLE\": its value comes from this machine's environment"))?;
        Ok((name.clone(), crate::env::var(var).with_context(|| format!("secret {name}: set {var}"))?))
    }).collect()
}

/// The name pondra.toml's section a database takes its values from is sent as: its own environment's, else `branch` for
/// a branch (`[branch]`, when the file has one).
pub(crate) fn section(toml: &Toml, env: &str) -> Option<String> {
    if toml.env.contains_key(env) {
        Some(env.to_string())
    } else if is_branch(toml, env) && toml.branch.is_some() {
        Some(BRANCH.to_string())
    } else {
        None
    }
}

fn steps_text(steps: &[Value]) -> String {
    let wide = steps.iter().map(|s| s["name"].as_str().unwrap_or_default().chars().count()).max().unwrap_or(0).clamp(8, 40);
    steps.iter().map(|s| format!("  {} {:<10} {:<wide$}  {}\n", s["mark"].as_str().unwrap_or(" "), s["kind"].as_str().unwrap_or_default(), s["name"].as_str().unwrap_or_default(), s["what"].as_str().unwrap_or_default())).collect()
}

fn tests_text(tests: &[Value]) -> (String, bool) {
    let failed: Vec<&Value> = tests.iter().filter(|t| t["ok"] != true).collect();
    let mut out = match (tests.len(), failed.len()) {
        (0, _) => "  ✓ tests      none in tests/\n".to_string(),
        (n, 0) => format!("  ✓ tests      {n} passed\n"),
        (n, f) => format!("  ✗ tests      {f} of {n} failed\n"),
    };
    for t in &failed {
        let why = match (&t["error"], &t["rows"]) {
            (Value::String(e), _) => e.clone(),
            (_, n) => format!("{n} rows back: {}", t["first"]),
        };
        out.push_str(&format!("      {}: {why}\n", t["test"].as_str().unwrap_or_default()));
    }
    (out, failed.is_empty())
}

// ---------------------------------------------------------------- the commands

/// An apply that waits for an approval (ADR-135): what it printed, and the command exits 3, not 1, so a script can tell it
/// from a failure (`pondra apply` documents it).
#[derive(Debug)]
pub struct Waiting(String);

impl std::fmt::Display for Waiting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for Waiting {}

pub async fn command(cmd: Command) -> Result<()> {
    let (said, ok) = match run(cmd).await {
        Ok(done) => done,
        Err(e) => match e.downcast::<Waiting>() {
            Ok(waiting) => {
                print!("{waiting}");
                std::process::exit(3);
            }
            Err(e) => return Err(e),
        },
    };
    print!("{said}");
    if !ok {
        std::process::exit(1);
    }
    Ok(())
}

async fn run(cmd: Command) -> Result<(String, bool)> {
    match cmd {
        Command::Init { dir, name } => init(dir.as_deref().unwrap_or("."), name).map(|s| (s, true)),
        Command::Login { url, project, token, user, provider } => login(url, &project, token, user, provider).await.map(|s| (s + "\n", true)),
        Command::Branch { name, from, delete, at } => branch_cmd(&at, name, from, delete).await,
        Command::Plan { target, at, prune } => apply_env(&at.with(target), Run { apply: false, test: false, prune, fresh: false, release: Release::default() }).await,
        Command::Status { target, at, all } => status_cmd(&at.with(target), all).await,
        Command::Capture { names, at } => capture_env(&at, &names).await,
        Command::Switch { name, at } => switch_cmd(&at, &name).await,
        Command::Apply { target, at, watch, fresh, no_test, prune, applies, tag, change, emergency } => {
            let at = at.with(target);
            let run = Run { apply: true, test: !no_test, prune, fresh, release: Release { tag, change, emergency } };
            match watch {
                true => watch_env(&at, run, applies).await.map(|()| (String::new(), true)),
                false => apply_env(&at, run).await,
            }
        }
        Command::Approve { id, note, at } => approve_env(&at, id.as_deref(), note).await,
        Command::Test { target, at } => tests(&at.with(target)).await,
        Command::Export { dir, at } => export(dir.as_deref().unwrap_or("."), &at).await.map(|s| (s, true)),
        Command::Diff { target, at, against } => diff(&at.with(target), against).await,
        Command::Ci { cmd: Ci::Init { project, force, host, approvers, rotate } } => {
            let at = Where { env: None, project, url: None, lake: None, token: None, owner: None };
            let opts = crate::ci::Opts { force, host, approvers, rotate };
            crate::ci::init(&at, &opts).await.map(|()| (String::new(), true)) // (its lines are printed as each step is done)
        }
    }
}

/// The test `pondra init` writes: each materialized view that runs its whole query again as its tables change fails it,
/// by name and why; one on a SCHEDULE or AFTER a task runs when that says, and is left out (M17).
const KEPT_TEST: (&str, &str) = ("views_kept_from_the_change.sql", "-- Fails on each materialized view that runs its whole query again as its tables change, rather than being kept from each change, naming it and why (pondra.flows). One on a SCHEDULE or AFTER a task runs when that says, so it is left out. To allow one that has to run whole, delete this file.\nSELECT name, reason FROM pondra.flows WHERE refresh = 'full' AND moves IS NULL\n");

fn init(dir: &str, name: Option<String>) -> Result<String> {
    let dir = Path::new(dir);
    ensure!(!dir.join("pondra.toml").exists(), "{} is a project already (pondra.toml)", dir.display());
    std::fs::create_dir_all(dir)?;
    let name = name.unwrap_or_else(|| std::fs::canonicalize(dir).ok().and_then(|d| d.file_name().map(|n| n.to_string_lossy().to_string())).unwrap_or_else(|| "project".into()));
    let toml = format!(
        "[project]\nname = \"{}\"\n# server = \"https://pondra.example.com\"   # where its databases are (pondra serve --lakes)\n# pondra = \">=0.90\"                   # the Pondra versions it needs\n\n[env.prod]\n# url = \"https://prod.example.com\"     # a database served on its own\n# values = {{ min_order = 10 }}          # $name values its statements are given\n# protected = true                     # its objects change only by an apply (GRANT APPLY ON DATABASE prod TO ci)\n# secrets = {{ crm_token = \"env:CRM_TOKEN\" }}  # a $name's value from the applying machine's environment, this environment's own\n\n[branch]                              # what every branch takes: its own database, cloned from prod\n# clone = \"prod\"                      # the database a branch starts as (the default)\n\n# [env.local]                          # pondra apply local: this machine's own database, in lake/ (or lake = \"…\")\n",
        database(&name)
    );
    std::fs::write(dir.join("pondra.toml"), toml)?;
    for (d, keep) in [("objects", "CREATE TABLE, VIEW, MATERIALIZED VIEW, FUNCTION, PROCEDURE, TASK, ROLE, GRANT: what every object is, in any layout.\n"), ("migrations", "One-off steps (a rename, a backfill), each run once in each database, in name order. A new database is made as objects/ says now: there they are recorded as run, not run.\n"), ("seeds", "Rows a new database starts with (INSERT …), loaded once when an apply makes it, in name order. A clone has its base's rows instead.\n"), ("tests", "Queries: any row back is a failure.\n")] {
        std::fs::create_dir_all(dir.join(d))?;
        let readme = dir.join(d).join("README.md");
        if !readme.exists() {
            std::fs::write(readme, keep)?;
        }
    }
    let kept = dir.join("tests").join(KEPT_TEST.0);
    if !kept.exists() {
        std::fs::write(kept, KEPT_TEST.1)?;
    }
    // (`pondra apply local` makes this machine's database in lake/: rows, never the project's files)
    let ignore = dir.join(".gitignore");
    let had = std::fs::read_to_string(&ignore).unwrap_or_default();
    if !had.lines().any(|l| matches!(l.trim(), "lake/" | "/lake/" | "lake" | "/lake")) {
        let gap = if had.is_empty() || had.ends_with('\n') { "" } else { "\n" };
        std::fs::write(&ignore, format!("{had}{gap}/lake/\n"))?;
    }
    Ok(format!("a project in {}: pondra.toml, objects/, migrations/, seeds/, tests/{}, .gitignore\n", dir.display(), KEPT_TEST.0))
}

// ---------------------------------------------------------------- branches

/// `pondra branch`: a branch started (NAME), dropped (-d NAME), or listed (no name).
async fn branch_cmd(at: &Where, name: Option<String>, from: Option<String>, delete: Option<String>) -> Result<(String, bool)> {
    let said = match (delete, name) {
        (Some(d), _) => drop_branch(at, &d).await?,
        (None, Some(n)) => start_branch(at, &n, from).await?,
        (None, None) => {
            ensure!(from.is_none(), "--from goes with a name: pondra branch NAME --from DB");
            list_branches(at).await?
        }
    };
    Ok((said, true))
}

/// `pondra branch NAME [--from DB]`: a database named NAME, cloned from DB (default: the environment's clone,
/// else prod) with no file copied, and the Git branch of that name switched to.
async fn start_branch(at: &Where, name: &str, from: Option<String>) -> Result<String> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let db = branch_db(&toml, name)?;
    let src = from.or_else(|| clone_of(&toml, &db)).unwrap_or_else(|| "prod".into());
    ensure!(db != database_of(&toml, &src), "{db} is the database it would start as");
    let answer = clone_db(at, &toml, &db, &src, false).await?;
    let in_git = git(dir, &["rev-parse", "--git-dir"]).is_some();
    let mut from_origin = "";
    if in_git {
        let switched = match git_has_branch(dir, name) {
            true => git_do(dir, &["switch", name]),
            false if git_knows_branch(dir, name) => {
                from_origin = " (origin's branch)";
                git_track(dir, name)
            }
            false => git_do(dir, &["switch", "-c", name]),
        };
        switched.with_context(|| format!("{db} is made, but git couldn't switch"))?;
    }
    let mut out = match answer.get("attached") {
        Some(_) => format!("{name}{from_origin}: its database was there already"),
        None => format!("{name}{from_origin}: a branch with {src}'s data as it is now, no file copied"),
    };
    if !in_git {
        out.push_str(" (a database only: no git repository here)");
    }
    out.push('\n');
    out.push_str(&noticed(&answer));
    out.push_str("  next: pondra apply (or pondra apply --watch to apply on every save)\n");
    if let Some(base) = address(at, &toml, &db) {
        out.push_str(&format!("  console: {base}/\n"));
    }
    Ok(out)
}

/// `pondra switch NAME`: goes to a branch that exists, as `git switch` does, and makes its database if it
/// isn't there, as `pondra apply` would, so a branch is never checked out without its database. The
/// checked-out Git branch is what picks the database, so nothing is kept here.
///
/// ```text
/// pondra switch add-discounts
/// ```
async fn switch_cmd(at: &Where, name: &str) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    // (main and master are git's lines, not branches: they have no database, and `apply` names an environment)
    let db = match matches!(name, "main" | "master") {
        true => None,
        false => Some(branch_db(&toml, name)?),
    };
    ensure!(git_knows_branch(dir, name), "no branch {name}: pondra branch {name} starts one");
    let from_origin = match git_has_branch(dir, name) {
        true => git_do(dir, &["switch", name]).map(|_| "")?,
        false => git_track(dir, name).map(|_| " (origin's branch)")?,
    };
    let Some(db) = db else {
        return Ok((format!("{name}{from_origin}: apply to an environment with pondra apply test or pondra apply prod\n"), true));
    };
    let new_db = made(at, &toml, &db, false, false).await?.is_some();
    let mut out = match new_db {
        true => format!("{name}{from_origin}: switched to it, its database made from {} with no file copied\n", clone_of(&toml, &db).unwrap_or_default()),
        false => format!("{name}{from_origin}: switched to it, its database was there already\n"),
    };
    out.push_str("  next: pondra apply (or pondra apply --watch to apply on every save)\n");
    if let Some(base) = address(at, &toml, &db) {
        out.push_str(&format!("  console: {base}/\n"));
    }
    Ok((out, true))
}

/// `pondra branch -d NAME`: its database dropped, and its Git branch with it when git lets it go.
async fn drop_branch(at: &Where, name: &str) -> Result<String> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let db = branch_db(&toml, name)?;
    let src = clone_of(&toml, &db).unwrap_or_else(|| "prod".into());
    maker(at, &toml, &db, &src).await?.sql(&format!("DROP DATABASE IF EXISTS {db}")).await?;
    let mut out = format!("{name}: its database dropped");
    if git(dir, &["rev-parse", "--git-dir"]).is_some() && git_has_branch(dir, name) {
        match git_do(dir, &["branch", "-d", name]) {
            Ok(()) => out.push_str(", and its git branch"),
            Err(e) => out.push_str(&format!("\n  the git branch stays: {}", first_line(&e))),
        }
    }
    Ok(out + "\n")
}

/// `pondra branch` with no name: the branch databases on the server branches are made on, the current Git
/// branch's marked with `*`.
async fn list_branches(at: &Where) -> Result<String> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let src = clone_of(&toml, BRANCH).unwrap_or_else(|| "prod".into());
    let rows = maker(at, &toml, BRANCH, &src).await?.sql("SELECT * FROM pondra.databases WHERE base IS NOT NULL ORDER BY name").await?;
    let now = git(dir, &["rev-parse", "--abbrev-ref", "HEAD"]).map(|b| database_of(&toml, &b));
    let shown: Vec<&Value> = rows.as_array().map(|a| a.iter().filter(|r| !declared(&toml, r["name"].as_str().unwrap_or_default())).collect()).unwrap_or_default();
    if shown.is_empty() {
        return Ok("no branches yet: pondra branch NAME starts one\n".into());
    }
    let width = shown.iter().map(|r| r["name"].as_str().unwrap_or_default().chars().count()).max().unwrap_or(0);
    let mut out = String::new();
    for r in shown {
        let name = r["name"].as_str().unwrap_or_default();
        let mark = if now.as_deref() == Some(name) { "*" } else { " " };
        let when: String = r["branched_at"].as_str().unwrap_or_default().replace('T', " ").chars().take(16).collect();
        let owner = r["owner"].as_str().map(|o| format!("  {o}")).unwrap_or_default();
        out.push_str(&format!("{mark} {name:<width$}  from {}  {when}{owner}\n", r["base"].as_str().unwrap_or_default()));
    }
    Ok(out)
}

// ---------------------------------------------------------------- plans, applies and tests

/// What a run does to an environment. `apply` false is a plan only; `test` runs tests/ after; `fresh` makes a
/// clone's database again first; `prune` drops the objects the project no longer declares.
#[derive(Clone)]
struct Run {
    apply: bool,
    test: bool,
    prune: bool,
    fresh: bool,
    /// What an apply says of its release (`--tag`, `--change`, `--emergency`): sent with `/apply` only.
    release: Release,
}

/// What an apply is for, as the caller words it: sent in its ask (`Ask.kind`, `tag`, `run`, `change`, `reason`).
#[derive(Clone, Default)]
struct Release {
    tag: Option<String>,
    change: Option<String>,
    emergency: Option<String>,
}

/// Makes the project true in an environment, or shows what it would change: the plan, then each step, then the
/// tests. Prints the line for a database it made, and the console's address on success.
async fn apply_env(at: &Where, run: Run) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let env = env_of(at, &toml, dir)?;
    let head = made(at, &toml, &env, run.fresh, named_env(at)).await?.unwrap_or_default();
    let node = node(at, &toml, &env).await?;
    let commit = commit(dir);
    let mut ask = json!({"files": files(dir)?, "env": section(&toml, &env), "commit": commit, "secrets": secrets(&toml, &env)?, "prune": run.prune});
    // (an emergency's kind and reason go with the plan too: the plan's id leaves them out, `apply::asked`, so `released` can skip the path)
    for (k, v) in release_of(&run.release, dir).as_object().into_iter().flatten() {
        ask[k] = v.clone();
    }
    let (plan, line) = ask_node(at, &toml, &env, &node, "/plan", ask.clone()).await?;
    let steps = plan["plan"]["steps"].as_array().cloned().unwrap_or_default();
    let refused: Vec<String> = serde_json::from_value(plan["plan"]["refused"].clone()).unwrap_or_default();
    let after = plan["plan"]["after"].as_u64().unwrap_or(0);
    let git = commit.as_deref().map(|c| format!(" · git {}", shown(dir, c))).unwrap_or_default();
    let mut out = format!("{head}{line}{env}: {}{git}\n", if after == 0 { "first apply".to_string() } else { format!("after apply {after}") });
    out.push_str(&if steps.is_empty() { "  nothing to change\n".to_string() } else { steps_text(&steps) });
    for note in plan["plan"]["notes"].as_array().into_iter().flatten().filter_map(Value::as_str) {
        out.push_str(&format!("  {note}\n"));
    }
    for r in &refused {
        out.push_str(&format!("  ✗ refused    {r}\n"));
    }
    if !refused.is_empty() || !run.apply {
        return Ok((out, refused.is_empty()));
    }
    ask["test"] = json!(run.test);
    ask["plan"] = plan["plan"]["id"].clone();
    let done = node.post("/apply", ask).await?;
    if let Some(id) = done["waiting"].as_str() {
        let waiting = done["steps"].as_array().cloned().unwrap_or_default();
        let mut out = format!("{head}{line}{env}: waiting for approval{git}\n");
        out.push_str(&if waiting.is_empty() { "  nothing to change\n".to_string() } else { steps_text(&waiting) });
        // (the node's message says why it waits, and when the approved plan before it failed: `applies::spent`)
        let said = done["message"].as_str().map_or_else(|| format!("waiting for approval: plan {id}"), String::from);
        out.push_str(&format!("{said}. Someone with APPROVE runs: pondra approve {id} --env {env}, then run this again\n"));
        return Err(Waiting(out).into());
    }
    let ran = done["steps"].as_array().cloned().unwrap_or_default();
    let mut out = format!("{head}{line}{env}: apply {}{git}\n", done["apply"]);
    out.push_str(&if ran.is_empty() { "  nothing to change\n".to_string() } else { steps_text(&ran) });
    let mut ok = done["ok"] == true;
    if run.test {
        let (t, passed) = tests_text(done["tests"].as_array().map(Vec::as_slice).unwrap_or_default());
        out.push_str(&t);
        ok &= passed;
    }
    if ok && node.child.is_none() {
        out.push_str(&format!("  console: {}/\n", node.base));
    }
    Ok((out, ok))
}

/// What an apply sends of its release (`/apply` only: the plan's id is made of what was asked, not of this). The tag defaults to
/// the one git's HEAD is exactly at; the run is the CI job's link, from GitHub's variables when they are all set, else GitLab's.
/// An emergency is kind `emergency` with its reason.
fn release_of(release: &Release, dir: &Path) -> Value {
    let tag = release.tag.clone().or_else(|| git(dir, &["describe", "--tags", "--exact-match"]));
    let kind = release.emergency.as_ref().map(|_| "emergency");
    json!({"kind": kind, "reason": release.emergency, "tag": tag, "change": release.change, "run": run_link()})
}

/// The CI job's link: GitHub's run when its variables are all set, else GitLab's job (`CI_JOB_URL`); none outside CI.
fn run_link() -> Option<String> {
    match ["GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID"].map(crate::env::get) {
        [Some(server), Some(repo), Some(id)] => Some(format!("{server}/{repo}/actions/runs/{id}")),
        _ => crate::env::get("CI_JOB_URL"),
    }
}

/// `pondra approve [ID]`: what the plan does, as the node keeps it (`pondra.plans`), then the node accepts it (`POST /approve`,
/// as `CALL approve`), as the approver's sign-in says: a plan that can't be shown isn't approved. Then `pondra apply` runs it.
/// With no id, each plan that waits.
async fn approve_env(at: &Where, id: Option<&str>, note: Option<String>) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let env = env_of(at, &toml, dir)?;
    let node = node(at, &toml, &env).await?;
    let which = id.map_or("approved_by IS NULL".to_string(), |id| format!("id = '{}'", id.replace('\'', "''")));
    let plans = node.sql(&format!("SELECT id, caller, commit, steps, passed FROM pondra.plans WHERE {which} ORDER BY at")).await?;
    let mut out = String::new();
    for p in plans.as_array().into_iter().flatten() {
        let git = p["commit"].as_str().map(|c| format!(" · git {}", shown(dir, c))).unwrap_or_default();
        let passed = p["passed"].as_str().map(|w| format!(" · {w}")).unwrap_or_default(); // (what let it through a release path: ADR-136)
        let steps: Vec<Value> = serde_json::from_str(p["steps"].as_str().unwrap_or("[]"))?;
        out.push_str(&format!("{env}: plan {}{git}{passed} · asked by {}\n{}", p["id"].as_str().unwrap_or_default(), p["caller"].as_str().unwrap_or_default(), steps_text(&steps)));
    }
    let Some(id) = id else {
        return Ok((if out.is_empty() { format!("{env}: no plan waits for an approval\n") } else { out }, true));
    };
    node.post("/approve", json!({"plan": id, "note": note})).await?;
    out.push_str(&format!("{env}: plan {id} approved: pondra apply --env {env} runs it\n"));
    Ok((out, true))
}

/// Asks an environment's node `rel` with the project's files, as `pondra plan` does (a database that is a clone is
/// made first). Returns the environment, what was said when it was made, and the answer.
async fn ask_files(at: &Where, rel: &str, names: &[String]) -> Result<(String, String, Value)> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let env = env_of(at, &toml, dir)?;
    let head = made(at, &toml, &env, false, named_env(at)).await?.unwrap_or_default();
    let node = node(at, &toml, &env).await?;
    let body = ask_body(&files(dir)?, &commit(dir), &toml, &env, names)?;
    let (answer, line) = ask_node(at, &toml, &env, &node, rel, body).await?;
    Ok((env, head + &line, answer))
}

/// The body a plan, status, capture or test asks a node with: the project's files and commit, the environment's section and
/// secrets, and the names asked of (`ask_files`, and each stage of `stages::all`, which builds its own after its reads).
pub(crate) fn ask_body(files: &BTreeMap<String, String>, commit: &Option<String>, toml: &Toml, env: &str, names: &[String]) -> Result<Value> {
    Ok(json!({"files": files, "env": section(toml, env), "commit": commit, "secrets": secrets(toml, env)?, "names": names}))
}

/// `pondra status`: what an apply would change, what changed outside one, and what no project declares, as lines
/// (`status.rs`). Exit 0 unless something is refused.
async fn status_env(at: &Where) -> Result<(String, bool)> {
    let (env, head, answer) = ask_files(at, "/status", &[]).await?;
    let st = &answer["status"];
    let lines: Vec<Value> = st["lines"].as_array().cloned().unwrap_or_default();
    let refused: Vec<String> = serde_json::from_value(st["refused"].clone()).unwrap_or_default();
    let after = st["after"].as_u64().unwrap_or(0);
    let dir = Path::new(&at.project);
    let git = commit(dir).map(|c| format!(" · git {}", shown(dir, &c))).unwrap_or_default();
    let mut out = format!("{head}{env}: {}{git}\n", if after == 0 { "first apply".to_string() } else { format!("after apply {after}") });
    out.push_str(&if lines.is_empty() { "  nothing differs: the database is the files\n".to_string() } else { status_text(&lines) });
    for r in &refused {
        out.push_str(&format!("  ✗ refused    {r}\n"));
    }
    Ok((out, refused.is_empty()))
}

/// The lines of `pondra status`, in the groups an apply, a change outside one, and an untracked object make.
fn status_text(lines: &[Value]) -> String {
    let wide = lines.iter().map(|l| l["name"].as_str().unwrap_or_default().chars().count()).max().unwrap_or(0).clamp(8, 40);
    let groups = [
        ("apply", "To apply (pondra apply):"),
        ("changed", "Changed outside an apply (pondra capture NAME writes it into the files, pondra apply puts it back):"),
        ("untracked", "Untracked (pondra capture NAME):"),
    ];
    let mut out = String::new();
    for (state, title) in groups {
        let mine: Vec<&Value> = lines.iter().filter(|l| l["state"] == state).collect();
        if mine.is_empty() {
            continue;
        }
        out.push_str(&format!("{title}\n"));
        for l in mine {
            // (an apply's line says where it is declared; a change says what and who, and when)
            let tail = match (state, l["who"].as_str(), l["at"].as_str()) {
                ("apply", _, _) => l["file"].as_str().or(l["what"].as_str()).unwrap_or_default().to_string(),
                (_, who, Some(at)) => format!("{} · {}{at}", l["what"].as_str().unwrap_or_default(), who.map(|w| format!("{w}, ")).unwrap_or_default()),
                _ => l["what"].as_str().unwrap_or_default().to_string(),
            };
            out.push_str(&format!("  {} {:<10} {:<wide$}  {tail}\n", l["mark"].as_str().unwrap_or(" "), l["kind"].as_str().unwrap_or_default(), l["name"].as_str().unwrap_or_default()));
        }
    }
    out
}

/// `pondra capture [NAME…]`: writes what was changed in the database outside an apply into the project's files,
/// and the migrations a rename needs (recorded as run in the database, which has the change). Exit 1 if anything
/// was refused.
async fn capture_env(at: &Where, names: &[String]) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let (env, head, answer) = ask_files(at, "/capture", names).await?;
    let db = database_of(&read_toml(dir)?, &env);
    let migrations: Vec<String> = serde_json::from_value(answer["migrations"].clone()).unwrap_or_default();
    let wrote = answer["files"].as_object().is_some_and(|f| !f.is_empty());
    let refused = answer["refused"].as_array().is_some_and(|r| !r.is_empty());
    let mut out = head + &match (wrote, refused) {
        (true, _) => format!("{env}: captured into the files\n"),
        (false, true) => format!("{env}: nothing captured\n"),
        (false, false) => format!("{env}: nothing to capture: the database is the files\n"),
    };
    for (path, text) in answer["files"].as_object().into_iter().flatten() {
        // (only a path inside the project: the answer comes from a server)
        ensure!(Path::new(path).components().all(|c| matches!(c, std::path::Component::Normal(_))), "{path}: not a path in the project");
        let target = dir.join(path);
        match text.as_str() {
            Some(t) => {
                std::fs::create_dir_all(target.parent().unwrap_or(dir))?;
                std::fs::write(&target, t)?;
                let recorded = path.strip_prefix("migrations/").is_some_and(|f| migrations.iter().any(|m| m == f));
                out.push_str(&match recorded {
                    true => format!("  wrote {path} (recorded as run in {db})\n"),
                    false => format!("  wrote {path}\n"),
                });
            }
            None => {
                let _ = std::fs::remove_file(&target);
                out.push_str(&format!("  removed {path}\n"));
            }
        }
    }
    for r in answer["refused"].as_array().into_iter().flatten() {
        out.push_str(&format!("  ✗ refused    {}\n", r.as_str().unwrap_or_default()));
    }
    if wrote {
        out.push_str("  git diff shows the change; commit it, and pondra apply makes it everywhere else\n");
    }
    Ok((out, answer["ok"] == true))
}

/// `pondra test`: the project's tests in an environment.
async fn tests(at: &Where) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let env = env_of(at, &toml, dir)?;
    let head = made(at, &toml, &env, false, named_env(at)).await?.unwrap_or_default();
    let node = node(at, &toml, &env).await?;
    let body = json!({"files": files(dir)?, "env": section(&toml, &env), "secrets": secrets(&toml, &env)?});
    let (said, line) = ask_node(at, &toml, &env, &node, "/test", body).await?;
    let (t, ok) = tests_text(said["tests"].as_array().map(Vec::as_slice).unwrap_or_default());
    Ok((format!("{head}{line}{env}:\n{t}"), ok))
}

/// `pondra apply --watch`: the environment applied and tested now, then again after each save of the
/// project's files. An apply that fails is printed and the watch goes on; Ctrl-C ends it.
async fn watch_env(at: &Where, run: Run, applies: Option<usize>) -> Result<()> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let env = env_of(at, &toml, dir)?;
    if named_env(at) {
        ensure_named(at, &toml, &env).await?; // (checked once, before the loop: a name nobody declared is refused here too)
    }
    let node = node(at, &toml, &env).await?;
    let protected = unwatched(&toml, &env) || is_protected_db(&node, &database_of(&toml, &env)).await?;
    ensure!(!protected, "pondra apply --watch applies on every save: not to {env}. git switch -c a-branch first");
    say(&format!("{env}: watching the project's files: each save is applied and tested (Ctrl-C stops)\n"));
    // (a lake's node is started once and kept while it watches: each apply goes to it by its address, and its
    // console stays up at the address printed)
    let target = match node.child {
        Some(_) => Where { env: Some(env.clone()), url: Some(node.base.clone()), lake: None, owner: Some(node.owner.clone()), ..at.clone() },
        None => Where { env: Some(env.clone()), ..at.clone() },
    };
    let mut last = files(dir)?; // (what the last apply was of)
    let mut count = 0;
    loop {
        // (--fresh applies to the first apply only: a save never makes the database again)
        apply_say(&target, Run { fresh: run.fresh && count == 0, ..run.clone() }).await;
        count += 1;
        if applies.is_some_and(|n| count >= n) || !settled(dir, &mut last).await {
            return Ok(());
        }
    }
}

/// One apply_env with its tests, printed. A failure is printed too, and the watch goes on.
async fn apply_say(at: &Where, run: Run) {
    match apply_env(at, run).await {
        Ok((text, _)) => say(&text),
        Err(e) => say(&format!("{e:#}\n")),
    }
}

/// Waits until the files differ from `last` and have stopped changing for 300 ms, then makes `last`
/// what they are; false when Ctrl-C comes first. A save of several files is one change, one apply.
async fn settled(dir: &Path, last: &mut BTreeMap<String, String>) -> bool {
    loop {
        if !pause(500).await {
            return false;
        }
        let Ok(mut now) = files(dir) else { continue };
        if now == *last {
            continue;
        }
        loop {
            if !pause(300).await {
                return false;
            }
            match files(dir) {
                Ok(next) if next == now => break,
                Ok(next) => now = next,
                Err(_) => {}
            }
        }
        say(&format!("{} changed: {}\n", clock(), changed(last, &now)));
        *last = now;
        return true;
    }
}

/// Sleeps `ms`: false if Ctrl-C comes first.
async fn pause(ms: u64) -> bool {
    tokio::select! {
        _ = tokio::signal::ctrl_c() => false,
        _ = tokio::time::sleep(std::time::Duration::from_millis(ms)) => true,
    }
}

/// The names of the files that differ between two snapshots, sorted.
fn changed(a: &BTreeMap<String, String>, b: &BTreeMap<String, String>) -> String {
    let mut names: Vec<&String> = a.keys().chain(b.keys()).filter(|k| a.get(*k) != b.get(*k)).collect();
    names.sort();
    names.dedup();
    names.iter().map(|n| n.as_str()).collect::<Vec<_>>().join(", ")
}

/// The time of day in UTC as HH:MM:SS (chrono is built without a clock, so it is worked out here).
fn clock() -> String {
    let s = (crate::clock::wall_ms() / 1000) % 86_400;
    format!("{:02}:{:02}:{:02}", s / 3600, s % 3600 / 60, s % 60)
}

/// Prints now, not when the buffer fills: a watch's lines show as they happen.
pub(crate) fn say(text: &str) {
    use std::io::Write;
    print!("{text}");
    let _ = std::io::stdout().flush();
}

// ---------------------------------------------------------------- export and diff

async fn export(dir: &str, at: &Where) -> Result<String> {
    let project = Path::new(&at.project);
    let toml = read_toml(project)?;
    let env = env_of(at, &toml, project)?;
    let node = node(at, &toml, &env).await?;
    let files: BTreeMap<String, String> = serde_json::from_value(node.get("/export").await?)?;
    let dir = Path::new(dir);
    let mut written = 0;
    for (rel, text) in &files {
        let path = dir.join(rel);
        if rel == "pondra.toml" && path.exists() {
            continue; // (a project's own is kept)
        }
        std::fs::create_dir_all(path.parent().unwrap_or(dir))?;
        std::fs::write(&path, text)?;
        written += 1;
    }
    Ok(format!("{env}: {written} files in {}\n", dir.display()))
}

/// A table's name from its file's place: `objects/sales/orders.sql` is `sales.orders`.
fn table_of(path: &str) -> Option<String> {
    let rel = path.strip_prefix("objects/")?.strip_suffix(".sql")?;
    Some(rel.replace('/', "."))
}

/// Is this object file a table's definition.
fn is_table(text: &str) -> bool {
    text.trim_start().starts_with("CREATE TABLE")
}

/// A node's `/export`: each object file's path and text.
async fn exported(node: &Node) -> Result<BTreeMap<String, String>> {
    Ok(serde_json::from_value(node.get("/export").await?)?)
}

/// The objects that differ between two exports (`objects/` files only): `+` new, `-` gone, `~` changed.
fn objects_diff(a: &BTreeMap<String, String>, b: &BTreeMap<String, String>) -> String {
    let paths: std::collections::BTreeSet<&String> = a.keys().chain(b.keys()).filter(|p| p.starts_with("objects/")).collect();
    let lines: Vec<String> = paths.into_iter().filter_map(|p| match (a.get(p), b.get(p)) {
        (None, Some(_)) => Some(format!("- `+` {p}\n")),
        (Some(_), None) => Some(format!("- `-` {p}\n")),
        (Some(x), Some(y)) if x != y => Some(format!("- `~` {p}\n")),
        _ => None,
    }).collect();
    if lines.is_empty() { "Objects: the same.\n\n".to_string() } else { format!("Objects:\n\n{}\n", lines.concat()) }
}

/// The objects `b` changed or dropped against `a` (`~` and `-` in `objects_diff`), by name (`table_of`).
fn changed_names(a: &BTreeMap<String, String>, b: &BTreeMap<String, String>) -> Vec<String> {
    a.iter().filter(|(p, x)| p.starts_with("objects/") && b.get(*p) != Some(*x)).filter_map(|(p, _)| table_of(p)).collect()
}

/// The workspace files `node`'s lake says use one of `names` (`pondra.lineage`'s `file` rows, `file_uses.rs`), each to the
/// names it uses of them.
async fn file_users(node: &Node, names: &[String]) -> Result<BTreeMap<String, std::collections::BTreeSet<String>>> {
    let mut out: BTreeMap<String, std::collections::BTreeSet<String>> = BTreeMap::new();
    let Value::Array(found) = node.sql("SELECT DISTINCT source, target FROM pondra.lineage WHERE how = 'file'").await? else { return Ok(out) };
    for r in &found {
        let (Some(source), Some(file)) = (r["source"].as_str(), r["target"].as_str()) else { continue };
        if names.iter().any(|n| n.eq_ignore_ascii_case(source)) {
            out.entry(file.to_string()).or_default().insert(source.to_string());
        }
    }
    Ok(out)
}

/// `diff`'s files part: each file that uses what changed, and the names it uses.
fn files_said(users: &BTreeMap<String, std::collections::BTreeSet<String>>) -> String {
    if users.is_empty() {
        return "Files: none uses what changed.\n\n".to_string();
    }
    let lines: String = users.iter().map(|(file, names)| format!("- `{file}` uses {}\n", names.iter().cloned().collect::<Vec<_>>().join(", "))).collect();
    format!("Files that use what changed:\n\n{lines}\n")
}

/// The rows each table has changed against `against`, as Markdown rows: inserted, changed, deleted, asked of
/// `node` as `pondra.diff('{against}.t', '{mine}t')`. The first table `against` can't be read from there stops it.
async fn row_diffs(node: &Node, against: &str, mine: &str, tables: &[String]) -> Result<Vec<String>> {
    let mut rows = vec![];
    for t in tables {
        let sql = format!("SELECT _change_type AS c, count(*) AS n FROM pondra.diff('{against}.{t}', '{mine}{t}') GROUP BY 1");
        let Value::Array(found) = node.sql(&sql).await? else { continue };
        if !found.is_empty() {
            let n = |c: &str| found.iter().filter(|r| r["c"] == c).map(|r| r["n"].as_u64().unwrap_or(0)).sum::<u64>();
            rows.push(format!("| {t} | {} | {} | {} |\n", n("insert"), n("update_postimage"), n("delete")));
        }
    }
    Ok(rows)
}

/// `pondra diff`: what an environment changes against another. When the other can't be read from here, the
/// objects are left out and the rows still come.
async fn diff(at: &Where, against: Option<String>) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = read_toml(dir)?;
    let env = env_of(at, &toml, dir)?;
    let head = made(at, &toml, &env, false, named_env(at)).await?.unwrap_or_default();
    let against = against.unwrap_or_else(|| clone_of(&toml, &env).unwrap_or_else(|| "prod".into()));
    let mine = node(at, &toml, &env).await?;
    let b = exported(&mine).await?;
    // (against on another server is read where it is attached: env's server's own database, ADR-058; else at its own node)
    let (there, direct) = match across(at, &toml, &env, &against) {
        Some(server) => (Some(node_at(at, server)), None),
        None => (None, Some(node(&Where { env: Some(against.clone()), url: None, lake: None, ..at.clone() }, &toml, &against).await?)),
    };
    let theirs = match (&there, &direct) {
        (Some(n), _) => n.get(&format!("/export?database={}", database_of(&toml, &against))).await.and_then(|v| Ok(serde_json::from_value(v)?)),
        (None, n) => exported(n.as_ref().expect("against's own node, when not across")).await,
    };
    let mut out = format!("{head}### {} against {}\n\n", database_of(&toml, &env), database_of(&toml, &against));
    match &theirs {
        Ok(a) => out.push_str(&objects_diff(a, &b)),
        Err(e) => out.push_str(&format!("Objects: {against} can't be read from here ({}).\n\n", first_line(e))),
    }
    // (the workspace files that use an object changed or dropped here: this database's, made with its base's files and
    // their uses, and against's own when its node is reached)
    let changed = theirs.as_ref().map(|a| changed_names(a, &b)).unwrap_or_default();
    if !changed.is_empty() {
        let users = match (file_users(&mine, &changed).await, &direct) {
            (Ok(mut u), Some(n)) => file_users(n, &changed).await.map(|theirs| {
                theirs.into_iter().for_each(|(f, names)| u.entry(f).or_default().extend(names));
                u
            }),
            (users, _) => users,
        };
        out.push_str(&match users {
            Ok(users) => files_said(&users),
            Err(e) => format!("Files: not compared from here ({}).\n\n", first_line(&e)),
        });
    }
    drop(direct); // (against's own node, a lake's started for the command, stops before the rows are read through this one)
    // (a table both sides define; when the other can't be read, every table here)
    let tables: Vec<String> = b.iter().filter(|(p, t)| is_table(t) && theirs.as_ref().ok().is_none_or(|a| a.get(*p).is_some_and(|x| is_table(x)))).filter_map(|(p, _)| table_of(p)).collect();
    let rows = match &there {
        Some(n) => row_diffs(n, &database_of(&toml, &against), &format!("{}.", database_of(&toml, &env)), &tables).await,
        None => row_diffs(&mine, &against, "", &tables).await,
    };
    out.push_str(&match rows {
        Ok(rows) if rows.is_empty() => "Rows: the same in every table both have.\n".to_string(),
        Ok(rows) => format!("Rows:\n\n| table | inserted | changed | deleted |\n|---|---:|---:|---:|\n{}", rows.concat()),
        Err(e) => format!("Rows: not compared from here ({}).\n", first_line(&e)),
    });
    Ok((out, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envs::{is_branch, BRANCH};

    fn parse(text: &str) -> Toml {
        crate::envs::read(text).unwrap()
    }

    #[test]
    fn names() {
        assert_eq!(database("pr-123"), "pr_123");
        assert_eq!(database("Feature/Orders-By-Channel"), "feature_orders_by_channel");
        assert_eq!(database("123"), "_123");
        assert_eq!(table_of("objects/sales/orders.sql").as_deref(), Some("sales.orders"));
        assert_eq!(table_of("objects/k.sql").as_deref(), Some("k"));
    }

    #[test]
    fn the_files_that_use_what_a_branch_changed() {
        let export = |files: &[(&str, &str)]| files.iter().map(|(p, t)| (p.to_string(), t.to_string())).collect::<BTreeMap<_, _>>();
        let prod = export(&[("objects/sales/big.sql", "v1"), ("objects/sales/gone.sql", "g"), ("objects/sales/same.sql", "s"), ("pondra.toml", "a")]);
        let mine = export(&[("objects/sales/big.sql", "v2"), ("objects/sales/same.sql", "s"), ("objects/sales/new.sql", "n"), ("pondra.toml", "b")]);
        assert_eq!(changed_names(&prod, &mine), ["sales.big", "sales.gone"], "changed and dropped; a new one no file of the base can use");
        assert_eq!(files_said(&BTreeMap::new()), "Files: none uses what changed.\n\n");
        let users = BTreeMap::from([("files/skills/big/SKILL.md".to_string(), ["sales.big".to_string(), "sales.gone".to_string()].into())]);
        assert_eq!(files_said(&users), "Files that use what changed:\n\n- `files/skills/big/SKILL.md` uses sales.big, sales.gone\n\n");
    }

    #[test]
    fn local_is_the_projects_lake() {
        let at = |url: Option<&str>| Where { env: None, project: "proj".into(), url: url.map(String::from), lake: None, token: None, owner: None };
        let t = parse("[project]\nserver = \"https://pondra.acme.com\"\n");
        assert_eq!(lake_of(&at(None), &t, LOCAL), Some(Path::new("proj").join("lake").to_string_lossy().into_owned()));
        assert!(given(&at(None), &t, LOCAL)); // (nothing made on the server: no clone of prod)
        assert_eq!(lake_of(&at(Some("http://127.0.0.1:9")), &t, LOCAL), None);
        assert_eq!(lake_of(&at(None), &t, "add-discounts"), None);
        let declared = parse("[env.local]\nurl = \"http://127.0.0.1:8080\"\n");
        assert_eq!(lake_of(&at(None), &declared, LOCAL), None); // (pondra.toml says where it is)
        let values = parse("[env.local]\nvalues = { min_order = 0 }\n");
        assert!(lake_of(&at(None), &values, LOCAL).is_some()); // (values alone: still lake/)
        assert!(branch_db(&t, "local").is_err());
    }

    #[test]
    fn one_server_for_all_environments() {
        // (Layout A: the project names one server; prod is protected; test is a clone of prod)
        let t = parse("[project]\nserver = \"https://pondra.acme.com/\"\n\n[env.prod]\nprotected = true\n\n[env.test]\nclone = \"prod\"\n");
        assert!(!is_branch(&t, "prod") && !is_branch(&t, "test"));
        assert!(is_branch(&t, "add-discounts") && is_branch(&t, "dev"));
        assert_eq!(clone_of(&t, "test").as_deref(), Some("prod"));
        assert_eq!(clone_of(&t, "prod"), None);
        assert_eq!(clone_of(&t, "add-discounts").as_deref(), Some("prod"));
        assert_eq!(server_of(&t, "test").as_deref(), Some("https://pondra.acme.com"));
        assert_eq!(server_of(&t, "add-discounts").as_deref(), Some("https://pondra.acme.com"));
    }

    #[test]
    fn a_server_for_each_environment() {
        // (Layout B: each environment on its own server; a branch's server is dev's; `base` reads as clone)
        let t = parse("[env.prod]\nserver = \"https://prod.acme.com\"\n\n[env.test]\nserver = \"https://test.acme.com\"\nclone = \"prod\"\n\n[branch]\nserver = \"https://dev.acme.com\"\nclone = \"prod\"\n");
        assert_eq!(server_of(&t, "prod").as_deref(), Some("https://prod.acme.com"));
        assert_eq!(server_of(&t, "test").as_deref(), Some("https://test.acme.com"));
        assert_eq!(server_of(&t, "add-discounts").as_deref(), Some("https://dev.acme.com"));
        assert_eq!(clone_of(&t, BRANCH).as_deref(), Some("prod"));
        assert_eq!(clone_of(&t, "add-discounts").as_deref(), Some("prod"));
    }

    #[test]
    fn an_undeclared_prod_is_not_a_clone_of_itself() {
        let t = parse("[project]\nserver = \"https://x\"\n");
        assert_eq!(clone_of(&t, "prod"), None);
        assert!(!is_branch(&t, "prod"), "prod is never a branch, declared or not");
        assert_eq!(clone_of(&t, "pr-1").as_deref(), Some("prod"));
    }

    #[test]
    fn branch_names_refuse_environments() {
        let t = parse("[env.prod]\n\n[env.test]\nclone = \"prod\"\n");
        assert!(branch_db(&t, "add-discounts").is_ok());
        assert!(branch_db(&t, "dev").is_ok(), "dev is a branch's name, like any other");
        assert!(branch_db(&t, "test").is_err());
        assert!(branch_db(&t, "prod").is_err());
        assert!(branch_db(&t, "main").is_err());
    }

    #[test]
    fn servers_and_sign_in_databases() {
        let t = parse("[project]\nserver = \"https://a/\"\n\n[env.prod]\nurl = \"https://b\"\n\n[env.test]\nclone = \"prod\"\n\n[branch]\nclone = \"prod\"\n");
        assert_eq!(servers(&t), vec!["https://a", "https://b"]);
        // (a branch's server is named too: `pondra login` signs in to it)
        let on = parse("[project]\nserver = \"https://a/\"\n\n[branch]\nserver = \"https://dev.acme.com/\"\n");
        assert_eq!(servers(&on), vec!["https://a", "https://dev.acme.com"]);
        // (prod is given by its own url, so it is not on a's server: only test is)
        assert_eq!(sign_in_dbs(&t, "https://a"), vec!["test"]);
        assert_eq!(sign_in_dbs(&t, "https://zz"), vec!["prod"]);
    }

    #[test]
    fn a_url_named_base_is_cloned_on_the_branchs_server() {
        let at = |url: Option<&str>| Where { env: None, project: "proj".into(), url: url.map(String::from), lake: None, token: None, owner: None };
        let t = parse("[project]\nserver = \"https://dev.acme.com\"\n\n[env.prod]\nurl = \"https://prod.acme.com/db/prod\"\n");
        assert_eq!(across(&at(None), &t, "add-discounts", "prod").as_deref(), Some("https://dev.acme.com"));
        let same = parse("[project]\nserver = \"https://dev.acme.com\"\n\n[env.prod]\nurl = \"https://dev.acme.com/db/prod\"\n");
        assert_eq!(across(&at(None), &same, "add-discounts", "prod"), None);
        assert_eq!(across(&at(Some("http://127.0.0.1:9")), &t, "add-discounts", "prod"), None);
        let one = parse("[project]\nserver = \"https://pondra.acme.com/\"\n\n[env.prod]\nprotected = true\n\n[env.test]\nclone = \"prod\"\n");
        assert_eq!(across(&at(None), &one, "test", "prod"), None);
    }

    #[test]
    fn only_env_never_picks_a_branch_or_a_protected_environment() {
        assert_eq!(only_env(&parse("[env.test]\n")).unwrap(), "test");
        assert!(only_env(&parse("[env.prod]\nprotected = true\n")).is_err(), "a protected one is named");
        let refused = only_env(&parse("[env.prod]\n[branch]\n")).unwrap_err().to_string();
        assert!(refused.contains("which environment?"), "{refused}");
    }

    #[test]
    fn the_environment_with_a_url_is_the_checked_out_branchs() {
        let at = |url: Option<&str>| Where { env: None, project: "proj".into(), url: url.map(String::from), lake: None, token: None, owner: None };
        let t = parse("[env.prod]\n\n[branch]\n");
        let dir = std::env::temp_dir().join(format!("pondra-env-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        if git(&dir, &["rev-parse", "--git-dir"]).is_none() {
            assert_eq!(env_of(&at(Some("https://x.acme.com/db/prod")), &t, &dir).unwrap(), "local");
        }
        git_do(&dir, &["init", "-q", "-b", "main"]).unwrap();
        git_do(&dir, &["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "x"]).unwrap();
        let on_main = env_of(&at(Some("https://x.acme.com/db/prod")), &t, &dir).unwrap_err().to_string();
        assert!(on_main.contains("pondra apply prod") && on_main.contains("declares prod"), "{on_main}");
        git_do(&dir, &["switch", "-q", "-c", "add-discounts"]).unwrap();
        assert_eq!(env_of(&at(Some("https://x.acme.com/db/prod")), &t, &dir).unwrap(), "add_discounts");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M17c: pondra init writes the test that fails on a view that runs whole (one comment line, then its query), and
    /// its answer names it.
    #[test]
    fn init_writes_the_test_of_how_views_are_kept() {
        let dir = std::env::temp_dir().join(format!("pondra-init-{}", uuid::Uuid::new_v4().simple()));
        let said = init(dir.to_str().unwrap(), Some("shop".into())).unwrap();
        assert!(said.contains(&format!("tests/{}", KEPT_TEST.0)), "{said}");
        let test = std::fs::read_to_string(dir.join("tests").join(KEPT_TEST.0)).unwrap();
        assert!(test.starts_with("-- ") && test.contains("delete this file") && test.ends_with("SELECT name, reason FROM pondra.flows WHERE refresh = 'full' AND moves IS NULL\n"), "{test}");
        assert_eq!(test.lines().count(), 2, "one comment line, then its query");
        std::fs::remove_dir_all(&dir).ok();
    }
}
