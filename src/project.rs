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
use crate::envs::{branch_db, declared, is_branch, pull_request, section_of, source, BRANCH, LOCAL, LOCAL_DB};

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
        /// Replace what someone else changed by hand, outside an apply: pondra status lists it (ADR-207). A plan says it refuses it.
        #[arg(long)]
        force: bool,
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
    /// A pull request's copy of prod: made fresh, applied and tested, then what it changes, told on the pull request as one
    /// comment (pondra ci pull-request 12). `--closed` drops the copy (the pull request was closed).
    PullRequest {
        /// The pull request's number (default: the number the CI host gives the job).
        number: Option<u64>,
        /// Drop its copy instead: the pull request was closed.
        #[arg(long)]
        closed: bool,
        #[command(flatten)]
        at: Where,
    },
    /// What CI does next for a stage: applies it, or where it waits for an approval, keeps the plan and says who runs
    /// `pondra approve`, then it ends well (pondra ci release prod).
    Release {
        /// The environment (test, prod).
        target: String,
        #[command(flatten)]
        at: Where,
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
    pub(crate) fn with(self, target: Option<String>) -> Where {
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

/// The project's pondra.toml as a command at `at` sees it. A project that names no place is local (`Toml.local`), but a
/// `--url` or `--lake` on the command line names one, so it is not local then (ADR-206).
pub(crate) fn toml_of(at: &Where) -> Result<Toml> {
    let mut toml = read_toml(Path::new(&at.project))?;
    toml.local &= at.url.is_none() && at.lake.is_none();
    Ok(toml)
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

/// Text that isn't ours, as code in a Markdown line: in backticks that a backtick in it can't close, a line break
/// made a space. GitHub reads no mention, link or image inside code, so none of it pings or links.
pub(crate) fn code(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    let flat = text.replace(|c: char| c == '\n' || c == '\r', " ");
    let fence = "`".repeat(flat.split(|c: char| c != '`').map(str::len).max().unwrap_or(0) + 1);
    let pad = if flat.starts_with('`') || flat.ends_with('`') { " " } else { "" }; // (a backtick at an end would run into the fence)
    format!("{fence}{pad}{flat}{pad}{fence}")
}

/// `code` in a table's cell, which a pipe would end.
pub(crate) fn cell(text: &str) -> String { code(text).replace('|', "\\|") }

/// Why a table, view or file can't be read, as the Markdown says it: the engine's first line in code. A key held twice says so in
/// words only, as its words hold row values (`once_each`, diff.rs).
fn why(e: &anyhow::Error) -> String {
    if format!("{e:#}").contains("on more than one row") {
        return "its key is on more than one row".to_string();
    }
    code(&first_line(e))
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
        Some("main" | "master") if toml.local => Ok(LOCAL.to_string()), // (a project with no place: its database is local's)
        Some(b @ ("main" | "master")) => bail!("on {b}: name the environment (pondra apply test, pondra apply prod; pondra.toml declares {}), or start a branch: pondra branch NAME", declared_envs(toml)),
        Some(b) if b != "HEAD" => Ok(database(b)),
        _ if toml.local || at.url.is_some() || at.lake.is_some() => Ok(LOCAL.to_string()), // (no git, or a detached HEAD)
        _ => only_env(toml),
    }
}

/// Whether `pondra status` with no environment named lists every stage (`stages::all`) rather than one: on main or master,
/// or with no Git branch (no Git, a detached HEAD) where `only_env` refuses. Never with a --url or --lake.
fn lists_stages(at: &Where, toml: &Toml, dir: &Path) -> bool {
    if toml.local || named_env(at) || at.url.is_some() || at.lake.is_some() {
        return false; // (a local project has one database: `--all` still lists its stages)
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
    let toml = toml_of(at)?;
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
    let branch = || local_branch(toml, env).then(|| branch_folder(at, toml, env).to_string_lossy().into_owned());
    at.lake.clone().or_else(|| toml.env.get(env).and_then(|e| e.lake.clone()).or_else(local).or_else(branch).filter(|_| at.url.is_none()))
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
    at.url.is_some() || addressed(toml, env) || (lake_of(at, toml, env).is_some() && !local_branch(toml, env))
}

/// A branch of a local project (ADR-206): its database is made beside `lake/`, in `lake.branches/`, from `local`. Never `local`.
fn local_branch(toml: &Toml, env: &str) -> bool {
    toml.local && env != LOCAL && is_branch(toml, env)
}

/// The folder a local project's branches are made in: `lake.branches/`, under the project's folder as an absolute path (a
/// database's LOCATION keeps it, so it must not depend on where the command ran from).
fn branches_dir(at: &Where) -> PathBuf {
    std::fs::canonicalize(&at.project).unwrap_or_else(|_| PathBuf::from(&at.project)).join("lake.branches")
}

/// A local branch's database folder: `lake.branches/NAME`.
fn branch_folder(at: &Where, toml: &Toml, env: &str) -> PathBuf {
    branches_dir(at).join(database_of(toml, env))
}

/// Whether a local branch's database is there: a catalog in its folder, and not one dropped and kept (`undrop::lake_kept`).
/// Only its clone makes the folder, so a node is never started on a folder that isn't a lake yet.
async fn branch_there(at: &Where, toml: &Toml, env: &str) -> Result<bool> {
    let folder = branch_folder(at, toml, env).to_string_lossy().into_owned();
    Ok(crate::ddl::has_catalog(&folder, None).await? && crate::undrop::lake_kept(&folder, None).await?.is_none())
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
        // (a local branch's folder is made by its clone only: no node is started on a folder that isn't a lake yet)
        ensure!(!local_branch(toml, env) || branch_there(at, toml, env).await?, "no database for the branch {env} yet: pondra branch {env}, or pondra apply {env}");
        let (mut child, base, owner, log) = crate::shell::start(&lake)?;
        let http = crate::shell::up(&base, &mut child, &log).await?;
        return Ok(Node { http, base, token: token(at.token.clone(), None), owner, child: Some(child) });
    }
    match address(at, toml, env) {
        Some(base) => Ok(node_at(at, base)),
        None => bail!(no_place(toml, env)),
    }
}

/// What a command says of an environment that is nowhere: the ways to name its place.
fn no_place(toml: &Toml, env: &str) -> String {
    let local = if toml.local { "; pondra apply local needs no server" } else { "" };
    format!("where is {env}? [env.{env}] url = \"https://…\" or [project] server = \"https://…\" in pondra.toml, or --url{local}")
}

// ---------------------------------------------------------------- making databases

/// The node that makes `env`'s database as a clone of `src`. On src's own server it is src's node; when
/// env is on another server, it is that server's root, where src is attached (ADR-058). An address the
/// user gave is where they said.
pub(crate) async fn maker(at: &Where, toml: &Toml, env: &str, src: &str) -> Result<Node> {
    if local_branch(toml, env) {
        return node(at, toml, LOCAL).await; // (whatever it starts as: every local branch is attached to lake/, where it is listed, compared and dropped)
    }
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
    let local = local_branch(toml, env);
    if local {
        // (`lake/` is the source of a local branch: without it nothing is made, and `lake.branches/` is made with its own .gitignore)
        ensure!(Path::new(&at.project).join("lake").is_dir(), "there is no local database yet, which {env} would start as: pondra apply local first");
        if !fresh && branch_there(at, toml, env).await? {
            return Ok(json!({"attached": true})); // (there already, as `CREATE … IF NOT EXISTS` says)
        }
        std::fs::create_dir_all(branches_dir(at))?;
        let ignore = branches_dir(at).join(".gitignore");
        if !ignore.exists() {
            std::fs::write(&ignore, "*\n")?;
        }
    }
    let m = maker(at, toml, env, src).await?;
    if fresh {
        m.sql(&format!("DROP DATABASE IF EXISTS {}", database_of(toml, env))).await?;
    }
    let location = local.then(|| branch_folder(at, toml, env).to_string_lossy().into_owned());
    let answer = m.sql(&crate::envs::made_from(&database_of(toml, env), &database_of(toml, src), location.as_deref())).await?;
    // (lake/ was removed and made again since: the DROP found nothing attached, and the folder's rows are read from files that are gone)
    ensure!(!local || !fresh || answer.get("attached").is_none(), "{} was made from another lake/: remove it to make {env} again", location.unwrap_or_default());
    Ok(answer)
}

/// Makes `env`'s database when it is a clone and isn't there (again first, with `fresh`). Returns the line
/// to print when it made one. A database of its own is made on its server when a command first asks for it
/// (`ask_node`). `named`: the person named `env` (the positional, `--env` or PONDRA_ENV), so it must be something:
/// see `ensure_named`.
async fn made(at: &Where, toml: &Toml, env: &str, fresh: bool, named: bool) -> Result<Option<String>> {
    if given(at, toml, env) {
        ensure!(!fresh || !(toml.local && env == LOCAL), "--fresh starts the local database again by removing lake/: remove it, then apply");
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
    ensure!(!toml.local || local_branch(toml, env), no_place(toml, env)); // (a stage, which a project with no server has nowhere to make)
    if local_branch(toml, env) && !fresh && branch_there(at, toml, env).await? {
        return Ok(None); // (a local branch that is there is used as it is: its folder is not asked of a node each time)
    }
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
    let there = match local_branch(toml, env) {
        true => branch_there(at, toml, env).await?,
        false => asked(at, toml, env).await?,
    };
    if there {
        return Ok(());
    }
    let names: Vec<&str> = toml.env.keys().map(String::as_str).chain(["prod"]).collect();
    match crate::text::nearest(env, names) {
        Some(near) => bail!("no environment, Git branch or database {env}: did you mean {near}? (pondra branch {env} starts a branch)"),
        None => bail!("no environment, Git branch or database {env}: add [env.{env}] to pondra.toml, or pondra branch {env} starts a branch"),
    }
}

/// Whether the database `env` is there, asked of its own node: `pondra.databases` misses one that is not attached.
async fn asked(at: &Where, toml: &Toml, env: &str) -> Result<bool> {
    let node = node(at, toml, env).await?;
    let said = node.sql("SELECT 1").await;
    match said {
        Ok(_) => Ok(true),
        Err(e) if format!("{e:#}").contains("does not exist") => Ok(false),
        Err(e) => Err(e),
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

/// The `secrets` of `env`'s own section (never another environment's) that this machine has, as their values, and the names
/// it doesn't have. A plan and a status go on without the unset ones; the node says which are unset (`Project.unset`).
pub(crate) fn secrets_here(toml: &Toml, env: &str) -> Result<(BTreeMap<String, String>, Vec<String>)> {
    let (mut values, mut unset) = (BTreeMap::new(), vec![]);
    for (name, from) in section_of(toml, env).into_iter().flat_map(|s| s.secrets.iter()) {
        let var = from.strip_prefix("env:").with_context(|| format!("[env.{env}.secrets] {name} = \"env:VARIABLE\": its value comes from this machine's environment"))?;
        match crate::env::var(var) {
            Some(value) => {
                values.insert(name.clone(), value);
            }
            None => unset.push(name.clone()),
        }
    }
    Ok((values, unset))
}

/// The `secrets` an apply, a test or a capture is sent with: every one of `env`'s section, their values bound into statements and
/// never kept. One that this machine doesn't have is refused by name, with the variable to set.
pub(crate) fn secrets(toml: &Toml, env: &str) -> Result<BTreeMap<String, String>> {
    let (values, unset) = secrets_here(toml, env)?;
    if let Some(name) = unset.first() {
        let var = section_of(toml, env).into_iter().flat_map(|s| s.secrets.get(name)).find_map(|from| from.strip_prefix("env:")).unwrap_or_default();
        bail!("secret {name}: set {var}");
    }
    Ok(values)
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
        Command::Apply { target, at, watch, fresh, no_test, prune, applies, tag, change, emergency, force } => {
            let at = at.with(target);
            let run = Run { apply: true, test: !no_test, prune, fresh, release: Release { tag, change, emergency, force } };
            match watch {
                true => watch_env(&at, run, applies).await.map(|()| (String::new(), true)),
                false => apply_env(&at, run).await,
            }
        }
        Command::Approve { id, note, at } => approve_env(&at, id.as_deref(), note).await,
        Command::Test { target, at } => tests(&at.with(target)).await,
        Command::Export { dir, at } => export(dir.as_deref().unwrap_or("."), &at).await.map(|s| (s, true)),
        Command::Diff { target, at, against } => diff(&at.with(target), against).await,
        Command::Ci { cmd: Ci::PullRequest { number, closed, at } } => crate::ci_run::pull_request(&at, number, closed).await,
        Command::Ci { cmd: Ci::Release { target, at } } => crate::ci_run::release(&at, &target).await,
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
        "[project]\nname = \"{}\"\n# server = \"https://pondra.example.com\"   # where its databases are (pondra serve --lakes)\n# pondra = \">=0.90\"                   # the Pondra versions it needs\n\n[env.prod]\n# url = \"https://prod.example.com\"     # a database served on its own\n# values = {{ min_order = 10 }}          # $name values its statements are given\n# protected = true                     # its objects change only by an apply (GRANT APPLY ON DATABASE prod TO ci)\n# secrets = {{ crm_token = \"env:CRM_TOKEN\" }}  # a $name's value from the applying machine's environment, this environment's own\n\n[branch]                              # what every branch takes: its own database, cloned from prod\n# clone = \"prod\"                      # the database a branch starts as (the default; with no server, local: its lake/ beside lake.branches/)\n\n# [env.local]                          # pondra apply local: this machine's own database, in lake/ (or lake = \"…\")\n",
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
    let toml = toml_of(at)?;
    let db = branch_db(&toml, name)?;
    let src = from.or_else(|| clone_of(&toml, &db)).unwrap_or_else(|| source(&toml, "prod"));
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
    let toml = toml_of(at)?;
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
pub(crate) async fn drop_branch(at: &Where, name: &str) -> Result<String> {
    let dir = Path::new(&at.project);
    let toml = toml_of(at)?;
    let db = branch_db(&toml, name)?;
    let src = clone_of(&toml, &db).unwrap_or_else(|| source(&toml, "prod"));
    let answer = maker(at, &toml, &db, &src).await?.sql(&format!("DROP DATABASE IF EXISTS {db}")).await?;
    if answer["dropped"] == false {
        // (a local branch's folder can stay with no database attached to lake/: one made from another lake/, or dropped already)
        let folder = branch_folder(at, &toml, name);
        let there = match folder.is_dir() {
            true => format!(", and its folder {} is still there", folder.display()),
            false => String::new(),
        };
        return Ok(format!("{name}: no database of {db} is attached to lake/{there}\n"));
    }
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
    let toml = toml_of(at)?;
    // (a local project with no lake/ yet has no branches: there is no database to list them from)
    if toml.local && !dir.join("lake").is_dir() {
        return Ok("no branches yet: pondra branch NAME starts one\n".into());
    }
    let src = clone_of(&toml, BRANCH).unwrap_or_else(|| source(&toml, "prod"));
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
        // (a local project's own database is `local` in every command, and `lake` only in SQL)
        let from = match r["base"].as_str().unwrap_or_default() {
            LOCAL_DB if toml.local => LOCAL,
            base => base,
        };
        out.push_str(&format!("{mark} {name:<width$}  from {from}  {when}{owner}\n"));
    }
    Ok(out)
}

// ---------------------------------------------------------------- plans, applies and tests

/// What a run does to an environment. `apply` false is a plan only; `test` runs tests/ after; `fresh` makes a
/// clone's database again first; `prune` drops the objects the project no longer declares.
#[derive(Clone)]
pub(crate) struct Run {
    pub(crate) apply: bool,
    pub(crate) test: bool,
    pub(crate) prune: bool,
    pub(crate) fresh: bool,
    /// What an apply says of its release (`--tag`, `--change`, `--emergency`): sent with `/apply` only.
    pub(crate) release: Release,
}

/// What an apply is for, as the caller words it: sent in its ask (`Ask.kind`, `tag`, `run`, `change`, `reason`).
#[derive(Clone, Default)]
pub(crate) struct Release {
    pub(crate) tag: Option<String>,
    pub(crate) change: Option<String>,
    pub(crate) emergency: Option<String>,
    /// `--force`: replace what someone else changed by hand (ADR-207). Sent with the plan too, so the plan says what it does.
    pub(crate) force: bool,
}

/// What an apply (or a plan) of an environment says, as the fields the command prints and a report is made of (ADR-204).
/// `head` is the first line(s), `title` that line's words after "env: "; `ran` is whether the node was asked to apply (a plan
/// that waits counts), which is when notes and refusals are not printed.
#[derive(Clone)]
pub(crate) struct Applied {
    pub head: String,
    pub title: String,
    pub steps: Vec<Value>,
    pub notes: Vec<String>,
    pub refused: Vec<String>,
    pub tests: Option<Vec<Value>>,
    /// The sentence that says who runs what, when the plan waits for an approval.
    pub waiting: Option<String>,
    pub console: Option<String>,
    pub ok: bool,
    pub ran: bool,
}

impl Applied {
    /// What the command prints: the first line, the steps, the notes and refusals of a plan that didn't apply, the tests, the
    /// console, and for a waiting plan who runs what. Byte for byte what `apply` printed before `Applied` existed.
    pub(crate) fn text(&self) -> String {
        let mut out = self.head.clone();
        out.push_str(&if self.steps.is_empty() { "  nothing to change\n".to_string() } else { steps_text(&self.steps) });
        if !self.ran {
            for note in &self.notes {
                out.push_str(&format!("  {note}\n"));
            }
            for r in &self.refused {
                out.push_str(&format!("  ✗ refused    {r}\n"));
            }
        }
        if let Some(tests) = &self.tests {
            out.push_str(&tests_text(tests).0);
        }
        if let Some(console) = &self.console {
            out.push_str(console);
        }
        if let Some(waiting) = &self.waiting {
            out.push_str(waiting);
        }
        out
    }
}

/// Makes the project true in an environment, or shows what it would change: the plan, then each step, then the
/// tests. Prints the line for a database it made, and the console's address on success.
async fn apply_env(at: &Where, run: Run) -> Result<(String, bool)> {
    let a = applied(at, run).await?;
    if a.waiting.is_some() {
        return Err(Waiting(a.text()).into());
    }
    Ok((a.text(), a.ok))
}

/// Makes the project true in an environment, or shows what it would change: the plan, then each step, then the tests, as
/// `Applied`'s fields (`apply_env` prints them; ADR-204's report is made of them too).
pub(crate) async fn applied(at: &Where, run: Run) -> Result<Applied> {
    let dir = Path::new(&at.project);
    let toml = toml_of(at)?;
    let env = env_of(at, &toml, dir)?;
    let head = made(at, &toml, &env, run.fresh, named_env(at)).await?.unwrap_or_default();
    let node = node(at, &toml, &env).await?;
    let commit = commit(dir);
    // (a plan goes on without the values this machine lacks: the node says which are unset, and refuses an apply that needs them)
    let values = if run.apply { secrets(&toml, &env)? } else { secrets_here(&toml, &env)?.0 };
    let mut ask = json!({"files": files(dir)?, "env": section(&toml, &env), "commit": commit, "secrets": values, "prune": run.prune});
    // (an emergency's kind and reason go with the plan too: the plan's id leaves them out, `apply::asked`, so `released` can skip the path)
    for (k, v) in release_of(&run.release, dir).as_object().into_iter().flatten() {
        ask[k] = v.clone();
    }
    let (plan, line) = ask_node(at, &toml, &env, &node, "/plan", ask.clone()).await?;
    let steps = plan["plan"]["steps"].as_array().cloned().unwrap_or_default();
    let refused: Vec<String> = serde_json::from_value(plan["plan"]["refused"].clone()).unwrap_or_default();
    let after = plan["plan"]["after"].as_u64().unwrap_or(0);
    let notes: Vec<String> = plan["plan"]["notes"].as_array().into_iter().flatten().filter_map(Value::as_str).map(String::from).collect();
    let git = commit.as_deref().map(|c| format!(" · git {}", shown(dir, c))).unwrap_or_default();
    let title = format!("{}{git}", if after == 0 { "first apply".to_string() } else { format!("after apply {after}") });
    let mut a = Applied { head: format!("{head}{line}{env}: {title}\n"), title, steps, notes, refused, tests: None, waiting: None, console: None, ok: false, ran: false };
    if !a.refused.is_empty() || !run.apply {
        a.ok = a.refused.is_empty();
        return Ok(a);
    }
    ask["test"] = json!(run.test);
    ask["plan"] = plan["plan"]["id"].clone();
    let done = node.post("/apply", ask).await?;
    a.ran = true;
    if let Some(id) = done["waiting"].as_str() {
        // (the node's message says why it waits, and when the approved plan before it failed: `applies::spent`)
        let said = done["message"].as_str().map_or_else(|| format!("waiting for approval: plan {id}"), String::from);
        a.title = format!("waiting for approval{git}");
        a.head = format!("{head}{line}{env}: {}\n", a.title);
        a.steps = done["steps"].as_array().cloned().unwrap_or_default();
        a.waiting = Some(format!("{said}. Someone with APPROVE runs: pondra approve {id} --env {env}, then run this again\n"));
        return Ok(a);
    }
    a.title = format!("apply {}{git}", done["apply"]);
    a.head = format!("{head}{line}{env}: {}\n", a.title);
    a.steps = done["steps"].as_array().cloned().unwrap_or_default();
    a.ok = done["ok"] == true;
    if run.test {
        let tests = done["tests"].as_array().cloned().unwrap_or_default();
        a.ok &= tests.iter().all(|t| t["ok"] == true);
        a.tests = Some(tests);
    }
    if a.ok && node.child.is_none() {
        a.console = Some(format!("  console: {}/\n", node.base));
    }
    Ok(a)
}

/// What an apply sends of its release (`/apply` only: the plan's id is made of what was asked, not of this). The tag defaults to
/// the one git's HEAD is exactly at; the run is the CI job's link, from GitHub's variables when they are all set, else GitLab's.
/// An emergency is kind `emergency` with its reason.
fn release_of(release: &Release, dir: &Path) -> Value {
    let tag = release.tag.clone().or_else(|| git(dir, &["describe", "--tags", "--exact-match"]));
    let kind = release.emergency.as_ref().map(|_| "emergency");
    json!({"kind": kind, "reason": release.emergency, "tag": tag, "change": release.change, "run": crate::ci_run::Job::link(), "force": release.force})
}

/// `pondra approve [ID]`: what the plan does, as the node keeps it (`pondra.plans`), then the node accepts it (`POST /approve`,
/// as `CALL approve`), as the approver's sign-in says: a plan that can't be shown isn't approved. Then `pondra apply` runs it.
/// With no id, each plan that waits.
async fn approve_env(at: &Where, id: Option<&str>, note: Option<String>) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = toml_of(at)?;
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
async fn ask_files(at: &Where, rel: &str, names: &[String], strict: bool) -> Result<(String, String, Value)> {
    let dir = Path::new(&at.project);
    let toml = toml_of(at)?;
    let env = env_of(at, &toml, dir)?;
    let head = made(at, &toml, &env, false, named_env(at)).await?.unwrap_or_default();
    let node = node(at, &toml, &env).await?;
    let body = ask_body(&files(dir)?, &commit(dir), &toml, &env, names, strict)?;
    let (answer, line) = ask_node(at, &toml, &env, &node, rel, body).await?;
    Ok((env, head + &line, answer))
}

/// The body a plan, status, capture or test asks a node with: the project's files and commit, the environment's section and
/// secrets, and the names asked of (`ask_files`, and each stage of `stages::all`, which builds its own after its reads). A read
/// (`strict` false: a status) goes on without the values this machine lacks, as a plan does; a `strict` one needs them all.
pub(crate) fn ask_body(files: &BTreeMap<String, String>, commit: &Option<String>, toml: &Toml, env: &str, names: &[String], strict: bool) -> Result<Value> {
    let values = if strict { secrets(toml, env)? } else { secrets_here(toml, env)?.0 };
    Ok(json!({"files": files, "env": section(toml, env), "commit": commit, "secrets": values, "names": names}))
}

/// `pondra status`: what an apply would change, what changed outside one, and what no project declares, as lines
/// (`status.rs`). Exit 0 unless something is refused.
async fn status_env(at: &Where) -> Result<(String, bool)> {
    let (env, head, answer) = ask_files(at, "/status", &[], false).await?;
    let st = &answer["status"];
    let lines: Vec<Value> = st["lines"].as_array().cloned().unwrap_or_default();
    let refused: Vec<String> = serde_json::from_value(st["refused"].clone()).unwrap_or_default();
    let after = st["after"].as_u64().unwrap_or(0);
    let dir = Path::new(&at.project);
    let git = commit(dir).map(|c| format!(" · git {}", shown(dir, &c))).unwrap_or_default();
    let notes: Vec<String> = st["notes"].as_array().into_iter().flatten().filter_map(Value::as_str).map(String::from).collect();
    let mut out = format!("{head}{env}: {}{git}\n", if after == 0 { "first apply".to_string() } else { format!("after apply {after}") });
    out.push_str(&status_body(&lines, &notes));
    for r in &refused {
        out.push_str(&format!("  ✗ refused    {r}\n"));
    }
    Ok((out, refused.is_empty()))
}

/// What `pondra status` prints of its lines and notes: "nothing differs" only when there is neither a line nor a note (a note says
/// what this machine can't tell, ADR-209), then the notes, one a line each.
fn status_body(lines: &[Value], notes: &[String]) -> String {
    let mut out = if lines.is_empty() && notes.is_empty() { "  nothing differs: the database is the files\n".to_string() } else { status_text(lines) };
    for note in notes {
        out.push_str(&format!("  {note}\n"));
    }
    out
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
    let (env, head, answer) = ask_files(at, "/capture", names, true).await?;
    let db = database_of(&toml_of(at)?, &env);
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
    let toml = toml_of(at)?;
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
    let toml = toml_of(at)?;
    let env = env_of(at, &toml, dir)?;
    let refuse = || format!("pondra apply --watch applies on every save: not to {env}. git switch -c a-branch first");
    ensure!(!unwatched(&toml, &env), refuse());
    // (made once, before the loop: a name nobody declared is refused here too. A local branch is made, or made again, before its node
    // starts: the loop then goes to that node by its address, which makes nothing)
    let local = local_branch(&toml, &env);
    say(&made(at, &toml, &env, run.fresh && local, named_env(at)).await?.unwrap_or_default());
    let node = node(at, &toml, &env).await?;
    ensure!(!is_protected_db(&node, &database_of(&toml, &env)).await?, refuse());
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
        let release = Release { force: run.release.force && count == 0, ..run.release.clone() };
        apply_say(&target, Run { fresh: run.fresh && !local && count == 0, release, ..run.clone() }).await;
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
    let toml = toml_of(at)?;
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

/// What an object file defines, from its first words: `table`, `view`, `materialized view`, or "" for anything else.
fn kind_of(text: &str) -> &'static str {
    let up = text.trim_start().to_ascii_uppercase();
    let words = up.strip_prefix("CREATE ").unwrap_or_default().trim_start_matches("OR REPLACE ");
    if words.starts_with("TABLE") {
        "table"
    } else if words.starts_with("MATERIALIZED VIEW") {
        "materialized view"
    } else if words.starts_with("VIEW") {
        "view"
    } else {
        ""
    }
}

/// A node's `/export`: each object file's path and text.
async fn exported(node: &Node) -> Result<BTreeMap<String, String>> {
    Ok(serde_json::from_value(node.get("/export").await?)?)
}

/// The objects that differ between two exports (`objects/` files only): `+` new, `-` gone, `~` changed.
fn objects_diff(a: &BTreeMap<String, String>, b: &BTreeMap<String, String>) -> String {
    let paths: std::collections::BTreeSet<&String> = a.keys().chain(b.keys()).filter(|p| p.starts_with("objects/")).collect();
    let lines: Vec<String> = paths.into_iter().filter_map(|p| match (a.get(p), b.get(p)) {
        (None, Some(_)) => Some(format!("- `+` {}\n", code(p))),
        (Some(_), None) => Some(format!("- `-` {}\n", code(p))),
        (Some(x), Some(y)) if x != y => Some(format!("- `~` {}\n", code(p))),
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
    let lines: String = users.iter().map(|(file, names)| format!("- {} uses {}\n", code(file), names.iter().map(|n| code(n)).collect::<Vec<_>>().join(", "))).collect();
    format!("Files that use what changed:\n\n{lines}\n")
}

/// A relation's edge in `pondra.depends`: a name, a reader of it, and the reader's kind (`view`, `materialized view`).
type Edge = (String, String, String);

/// Who reads what on `node`: each edge of `pondra.depends` but the writes and the targets (none on a node without the table).
async fn reads(node: &Node) -> Vec<Edge> {
    let Ok(Value::Array(found)) = node.sql("SELECT name, reader, reader_kind FROM pondra.depends WHERE name IS NOT NULL AND how NOT IN ('writes', 'target')").await else { return vec![] };
    found.iter().filter_map(|r| Some((r["name"].as_str()?.to_string(), r["reader"].as_str()?.to_string(), r["reader_kind"].as_str()?.to_string()))).collect()
}

/// The tables the copy has no rows of: `pondra.databases`' `without_rows` (joined with ", "; none on a node without the column).
async fn without_rows(node: &Node) -> Vec<String> {
    let Ok(Value::Array(found)) = node.sql("SELECT without_rows FROM pondra.databases WHERE name = current_database()").await else { return vec![] };
    found.first().and_then(|r| r["without_rows"].as_str()).map(|w| w.split(", ").map(String::from).collect::<Vec<String>>()).unwrap_or_default()
}

/// The names that read `from`, breadth first, each once, with its kind. `from` itself is never in the answer: a changed name that
/// reads another changed one is followed, not listed. A cycle ends the walk.
fn readers(edges: &[Edge], from: &[String]) -> Vec<(String, String)> {
    let mut seen: std::collections::BTreeSet<String> = from.iter().cloned().collect();
    let mut queue: std::collections::VecDeque<String> = from.iter().cloned().collect();
    let mut out = vec![];
    while let Some(name) = queue.pop_front() {
        for (_, reader, kind) in edges.iter().filter(|(n, _, _)| *n == name) {
            if seen.insert(reader.clone()) {
                out.push((reader.clone(), kind.clone()));
                queue.push_back(reader.clone());
            }
        }
    }
    out
}

/// `diff`'s readers part: what reads a changed name, one line each (at most 50, then a count).
fn reading_said(found: &[(String, String)]) -> String {
    if found.is_empty() {
        return String::new();
    }
    let mut lines: String = found.iter().take(50).map(|(name, kind)| format!("- {kind} {}\n", code(name))).collect();
    if found.len() > 50 {
        lines.push_str(&format!("- and {} more\n", found.len() - 50));
    }
    format!("What reads what changed:\n\n{lines}\n")
}

/// What `diff` compares, and what it leaves out, as `row_diffs` takes it: each table both sides have, and each view or materialized
/// view both have whose definition changed (a plain view is flagged: it runs over the copy's tables). A table the copy has no rows of
/// is left out, and so is each view that reads one (`readers`): it would read every row deleted. Those views come back with why.
fn compared(b: &BTreeMap<String, String>, theirs: Option<&BTreeMap<String, String>>, without: &[String], edges: &[Edge]) -> (Vec<(String, bool)>, Vec<(String, String)>) {
    let mut tables = vec![];
    for (p, text) in b {
        let Some(name) = table_of(p) else { continue };
        let kind = kind_of(text);
        let there = theirs.map(|a| a.get(p));
        let include = match (kind, there) {
            ("table", None) => true, // (their objects can't be read: every table here)
            ("table", Some(Some(x))) => kind_of(x) == "table",
            (k, Some(Some(x))) if k.ends_with("view") => kind_of(x) == k && x != text,
            _ => false,
        };
        if include && !without.contains(&name) {
            tables.push((name, kind == "view"));
        }
    }
    let stuck: Vec<String> = readers(edges, without).into_iter().filter(|(_, k)| k.ends_with("view")).map(|(n, _)| n).collect();
    let (mut kept, mut left) = (vec![], vec![]);
    for (name, plain) in tables {
        match stuck.contains(&name) {
            true => left.push((name, "reads a table the copy has no rows of".to_string())),
            false => kept.push((name, plain)),
        }
    }
    (kept, left)
}

/// What `row_diffs` found: each table or view with changed rows as a Markdown row, how many it compared, and those it couldn't.
#[derive(Default)]
struct Rows {
    lines: Vec<String>,
    compared: usize,
    failed: Vec<(String, String)>,
    made: Option<String>, // (compared with the rows the copy was made with, at this time: `rows_since_made`)
}

/// The rows each table or view has changed against `against`, asked of `node` as `pondra.diff('{against}.t', '{mine}t')`. A plain
/// view (flagged) runs both definitions over the copy's tables (`data =>`): only the code moves its rows.
async fn row_diffs(node: &Node, against: &str, mine: &str, copy: &str, tables: &[(String, bool)], stop: bool) -> Result<Rows> {
    let calls = tables.iter().map(|(t, plain)| {
        let data = if *plain { format!(", data => {}", crate::objects::literal(copy)) } else { String::new() };
        (t.clone(), format!("{}, {}{data}", crate::objects::literal(&format!("{against}.{t}")), crate::objects::literal(&format!("{mine}{t}"))))
    });
    rows_of(node, calls.collect(), stop).await
}

/// The rows each of the copy's tables has changed since the copy was made, asked of the copy's own node (`mine`): it holds its base's
/// rows as they were then, so this needs no right on the base, which is on another server. None where it is no copy.
async fn rows_since_made(mine: &Node, tables: &[String]) -> Option<Rows> {
    let Ok(Value::Array(found)) = mine.sql("SELECT CAST(branched_at AS VARCHAR) AS at FROM pondra.databases WHERE name = current_database()").await else { return None };
    let at = found.first()?["at"].as_str()?.to_string();
    let calls = tables.iter().map(|t| (t.clone(), format!("(SELECT * FROM {} AT (TIMESTAMP => TIMESTAMPTZ {})), {}", crate::objects::name_sql(t), crate::objects::literal(&at), crate::objects::literal(t))));
    let rows = rows_of(mine, calls.collect(), false).await.ok()?;
    Some(Rows { made: Some(at.replace('T', " ").chars().take(16).collect()), ..rows })
}

/// What each `pondra.diff` call (a table's name, the call's arguments) finds on `node`. One that can't be compared is named and the
/// others go on; `stop` (the other side's objects couldn't be read) ends it at the first, with its error.
async fn rows_of(node: &Node, calls: Vec<(String, String)>, stop: bool) -> Result<Rows> {
    let mut rows = Rows::default();
    for (t, call) in &calls {
        let found = match node.sql(&format!("SELECT _change_type AS c, count(*) AS n FROM pondra.diff({call}) GROUP BY 1")).await {
            Ok(Value::Array(found)) => found,
            Ok(_) => continue,
            Err(e) if stop => return Err(e),
            Err(e) => {
                rows.failed.push((t.clone(), why(&e)));
                continue;
            }
        };
        rows.compared += 1;
        if found.is_empty() {
            continue;
        }
        let n = |c: &str| found.iter().filter(|r| r["c"] == c).map(|r| r["n"].as_u64().unwrap_or(0)).sum::<u64>();
        rows.lines.push(format!("| {} | {} | {} | {} |\n", cell(t), n("insert"), n("update_postimage"), n("delete")));
    }
    Ok(rows)
}

/// Which rows of `against` a comparison read: those it has now, or those the copy was made with.
fn when(against: &str, rows: &Rows) -> String {
    match &rows.made {
        None => format!("{} as it is now", code(against)),
        Some(at) => format!("{} as it was when the copy was made ({at} UTC)", code(against)),
    }
}

/// `diff`'s rows part: the table of what changed, a line for what is the same, then each table or view that isn't compared with why
/// (`Not compared`, at most 20 then a count). Rows that can't be read from here at all (`rows` an error) are the one line.
fn rows_said(against: &str, rows: Result<Rows>, without: &[String], left: &[(String, String)]) -> String {
    let rows = match rows {
        Ok(rows) => rows,
        Err(e) => return format!("Rows: not compared from here ({}).\n", why(&e)),
    };
    let quiet = rows.failed.is_empty() && left.is_empty() && without.is_empty();
    let mut out = String::new();
    if !rows.lines.is_empty() {
        out.push_str(&format!("Rows, against {}:\n\n| table | inserted | changed | deleted |\n|---|---:|---:|---:|\n{}\n", when(against, &rows), rows.lines.concat()));
    } else if quiet {
        out.push_str("Rows: the same in every table both have.\n");
    } else if rows.compared > 0 {
        out.push_str(&format!("Rows: the same in the {} compared.\n", rows.compared));
    } else if let Some((_, reason)) = rows.failed.first() {
        out.push_str(&format!("Rows: not compared from here ({reason}).\n"));
    } else {
        out.push_str("Rows: none compared.\n");
    }
    if !without.is_empty() {
        let names: Vec<String> = without.iter().map(|t| code(t)).collect();
        out.push_str(&format!("\nNot compared, as the copy has no rows of them: {}\n", names.join(", ")));
    }
    // (none compared: the line above gave the first's reason, so only those with another are named)
    let told = rows.failed.first().filter(|_| rows.compared == 0).map(|(_, reason)| reason);
    let all: Vec<&(String, String)> = rows.failed.iter().filter(|(_, reason)| Some(reason) != told).chain(left).collect();
    if !all.is_empty() {
        out.push('\n');
    }
    for (name, reason) in all.iter().take(20) {
        out.push_str(&format!("- Not compared: {} ({reason})\n", code(name)));
    }
    if all.len() > 20 {
        out.push_str(&format!("- and {} more\n", all.len() - 20));
    }
    out
}

/// `diff`'s files part: the workspace files that use what changed, on this node and, when it is reached, on the other side's.
async fn files_part(mine: &Node, direct: &Option<Node>, changed: &[String]) -> String {
    let users = match (file_users(mine, changed).await, direct) {
        (Ok(mut u), Some(n)) => file_users(n, changed).await.map(|theirs| {
            theirs.into_iter().for_each(|(f, names)| u.entry(f).or_default().extend(names));
            u
        }),
        (users, _) => users,
    };
    match users {
        Ok(users) => files_said(&users),
        Err(e) => format!("Files: not compared from here ({}).\n\n", why(&e)),
    }
}

/// `pondra diff`: what an environment changes against another: the objects, the files and the names that read what changed, and the
/// rows (`compared`). When the other can't be read from here, the objects are left out and the rows still come.
pub(crate) async fn diff(at: &Where, against: Option<String>) -> Result<(String, bool)> {
    let dir = Path::new(&at.project);
    let toml = toml_of(at)?;
    let env = env_of(at, &toml, dir)?;
    let head = made(at, &toml, &env, false, named_env(at)).await?.unwrap_or_default();
    if toml.local && env == LOCAL && against.is_none() {
        return Ok((format!("{head}{LOCAL}: nothing to compare with: name the database with --against\n"), true));
    }
    let against = against.unwrap_or_else(|| clone_of(&toml, &env).unwrap_or_else(|| source(&toml, "prod")));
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
    let (copy, other) = (database_of(&toml, &env), database_of(&toml, &against));
    let mut out = format!("{head}### {} against {}\n\n", code(&copy), code(&other));
    match &theirs {
        Ok(a) => out.push_str(&objects_diff(a, &b)),
        Err(e) => out.push_str(&format!("Objects: {} can't be read from here ({}).\n\n", code(&against), why(e))),
    }
    // (the workspace files that use an object changed or dropped here, and the objects that read one: one walk of `pondra.depends`)
    let edges = reads(&mine).await;
    let changed = theirs.as_ref().map(|a| changed_names(a, &b)).unwrap_or_default();
    if !changed.is_empty() {
        out.push_str(&files_part(&mine, &direct, &changed).await);
        out.push_str(&reading_said(&readers(&edges, &changed)));
    }
    drop(direct); // (against's own node, a lake's started for the command, stops before the rows are read through this one)
    let without = without_rows(&mine).await;
    let (tables, mut left) = compared(&b, theirs.as_ref().ok(), &without, &edges);
    // (a local branch's rows are read where it is attached: local's node, whatever `--against` is)
    let local_node = match local_branch(&toml, &env) {
        true => Some(node(at, &toml, LOCAL).await?),
        false => None,
    };
    let rows = match (&local_node, &there) {
        (Some(n), _) | (None, Some(n)) => row_diffs(n, &other, &format!("{copy}."), &copy, &tables, theirs.is_err()).await,
        (None, None) => row_diffs(&mine, &other, "", &copy, &tables, theirs.is_err()).await,
    };
    // (a copy with users of its own can't be read through the server it is on: nothing was compared, so it is asked itself)
    let none = rows.as_ref().map_or(true, |r| r.compared == 0 && !r.failed.is_empty());
    let own: Vec<String> = tables.iter().filter(|(t, _)| b.iter().any(|(p, text)| kind_of(text) == "table" && table_of(p).as_ref() == Some(t))).map(|(t, _)| t.clone()).collect();
    let since = match &there {
        Some(_) if none => rows_since_made(&mine, &own).await,
        _ => None,
    };
    let rows = match since {
        Some(since) => {
            let other_server = "a view's rows aren't compared with another server's";
            left.extend(tables.iter().filter(|(t, _)| !own.contains(t)).map(|(t, _)| (t.clone(), other_server.to_string())));
            Ok(since)
        }
        None => rows,
    };
    out.push_str(&rows_said(&other, rows, &without, &left));
    Ok((out, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envs::{is_branch, BRANCH};

    /// A secret this machine lacks is named by the lenient reader and refused, with the variable to set, by the strict one (ADR-209).
    #[test]
    fn a_secret_that_isnt_set_is_named_and_refused_only_where_every_one_is_needed() {
        let t = parse("[project]\nname = \"sales\"\n[env.prod.secrets]\ncrm = \"env:PONDRA_TEST_CRM_UNSET\"\n");
        let (values, unset) = secrets_here(&t, "prod").unwrap();
        assert!(values.is_empty() && unset == ["crm"], "{unset:?}");
        assert!(secrets(&t, "prod").unwrap_err().to_string().contains("secret crm: set PONDRA_TEST_CRM_UNSET"));
    }

    /// A status with an unset secret's note is never "nothing differs" (ADR-209), and one with neither line nor note is.
    #[test]
    fn a_status_with_a_note_never_says_nothing_differs() {
        let note = "view sales.v: $crm isn't set here, so whether its value changed isn't known".to_string();
        assert!(!status_body(&[], std::slice::from_ref(&note)).contains("nothing differs"));
        assert!(status_body(&[], &[]).contains("nothing differs"));
    }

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
        assert_eq!(files_said(&users), "Files that use what changed:\n\n- `files/skills/big/SKILL.md` uses `sales.big`, `sales.gone`\n\n");
    }

    #[test]
    fn a_name_is_code_whatever_it_holds() {
        assert_eq!(code("sales.big"), "`sales.big`");
        assert_eq!((code("a|b"), cell("a|b")), ("`a|b`".into(), "`a\\|b`".into()));
        assert_eq!(code("a`b\nc"), "``a`b c``");
        assert_eq!(code("`x`"), "`` `x` ``");
        assert_eq!(code("@ana [x](y)"), "`@ana [x](y)`");
        assert_eq!(code(""), "");
    }

    #[test]
    fn what_an_object_file_defines_and_who_reads_what() {
        assert_eq!(kind_of("CREATE TABLE sales.t (a int)"), "table");
        assert_eq!(kind_of("CREATE OR REPLACE VIEW v AS SELECT 1"), "view");
        assert_eq!(kind_of("create materialized view m as select 1"), "materialized view");
        assert_eq!(kind_of("CREATE FUNCTION f()"), "");
        let edges: Vec<Edge> = [("t", "v", "view"), ("v", "m", "materialized view"), ("m", "v", "view"), ("x", "y", "view")].map(|(a, b, k)| (a.to_string(), b.to_string(), k.to_string())).to_vec();
        // breadth first, each once; the cycle through v ends; `t` itself is never listed
        assert_eq!(readers(&edges, &["t".to_string()]), [("v".to_string(), "view".to_string()), ("m".to_string(), "materialized view".to_string())]);
        assert!(readers(&edges, &["z".to_string()]).is_empty());
    }

    #[test]
    fn rows_are_compared_only_where_the_copy_has_them() {
        let side = |v: &str| [("objects/hr/pay.sql", "CREATE TABLE hr.pay (id BIGINT)"), ("objects/hr/dept.sql", "CREATE TABLE hr.dept (id BIGINT)"), ("objects/hr/total.sql", &format!("CREATE VIEW hr.total AS SELECT {v} FROM hr.pay")), ("objects/hr/depts.sql", &format!("CREATE VIEW hr.depts AS SELECT {v} FROM hr.dept")), ("objects/hr/same.sql", "CREATE VIEW hr.same AS SELECT 1")]
            .map(|(p, t)| (p.to_string(), t.to_string())).into_iter().collect::<BTreeMap<_, _>>();
        let edges: Vec<Edge> = [("hr.pay", "hr.total"), ("hr.dept", "hr.depts")].map(|(a, b)| (a.to_string(), b.to_string(), "view".to_string())).to_vec();
        let (kept, left) = compared(&side("1"), Some(&side("2")), &["hr.pay".to_string()], &edges);
        // a table, and a view that changed, but not one that didn't; hr.pay came with no rows, so what reads it is named, not counted
        assert_eq!(kept, [("hr.dept".to_string(), false), ("hr.depts".to_string(), true)]);
        assert_eq!(left.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["hr.total"]);
        // the other side can't be read: every table here that has its rows, and no view
        assert_eq!(compared(&side("1"), None, &["hr.pay".to_string()], &edges).0, [("hr.dept".to_string(), false)]);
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
        let t = Toml { local: false, ..parse("[env.prod]\n\n[branch]\n") }; // (as `toml_of` has it with a --url)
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
