//! `pondra ci init` (ADR-060 §6): the workflow each pull request, merge and approval runs, prod protected in
//! pondra.toml, the users CI signs in as with fresh tokens, and those tokens stored in GitHub through `gh`.
//!
//! A pull request runs the workflow file from its own head, with the repository's secrets. So the repository holds
//! only the token of `ci`, which makes pull requests' databases. Test's token (`ci_test`, a user of its own) and
//! prod's (`ci_prod`) are secrets of GitHub environments that only jobs of `main` may use: a pull request that names
//! one is refused before it runs, and prod's reviewer is asked only for a merge's job.
//!
//! What the host offers is asked before anything changes (team workflow design §2 rule 5, T8): GitHub keeps
//! environments of a private repository for Pro, Team and Enterprise, and their required reviewers for Enterprise, so
//! on a plan without them the tokens are printed for the person to place, and what didn't take effect is named. A
//! token is never made and then lost: whatever gh didn't take is printed once. Another host (`--host none`, or an
//! `origin` remote elsewhere) gets no GitHub file and host-neutral words (T10). Grants and links follow each stage's
//! `clone` (T9), and a protected stage CI applies gets APPLY there (E6).

use crate::envs::{database_of, BRANCH};
use crate::project::{maker, node, read_toml, say, server_of, Node, Toml, Where};
use anyhow::{ensure, Context, Result};
use serde_json::json;
use std::path::Path;

/// The workflow `pondra ci init` writes, in three parts: the pull requests and the merge's test job
/// (in `workflow`), then prod, which waits for test when there is one. `@VERSION@` is this pondra.
const WORKFLOW_TOP: &str = r##"# Pondra (pondra ci init): each pull request gets a branch of prod with its code applied and
# tested, and the diff on the pull request; a merge to main applies to test; an approval in
# GitHub's "prod" environment applies the same commit to prod.
name: pondra
on:
  pull_request:
    types: [opened, synchronize, reopened, closed]
  push:
    branches: [main]
concurrency: pondra-${{ github.event.pull_request.number || github.ref }}
jobs:
  pull-request:
    if: github.event_name == 'pull_request' && github.event.action != 'closed'
    runs-on: ubuntu-latest
    env:
      PONDRA_TOKEN: ${{ secrets.PONDRA_DEV_TOKEN }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - run: pondra apply pr-${{ github.event.number }} --fresh
      - run: pondra diff pr-${{ github.event.number }} >> "$GITHUB_STEP_SUMMARY"
  closed:
    if: github.event_name == 'pull_request' && github.event.action == 'closed'
    runs-on: ubuntu-latest
    env:
      PONDRA_TOKEN: ${{ secrets.PONDRA_DEV_TOKEN }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - run: pondra branch -d pr-${{ github.event.number }}
"##;

const WORKFLOW_TEST: &str = r##"  test:
    if: github.event_name == 'push'
    runs-on: ubuntu-latest
    environment: test
    env:
      PONDRA_TOKEN: ${{ secrets.PONDRA_TEST_TOKEN }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - run: pondra apply test
"##;

const WORKFLOW_PROD: &str = r##"    runs-on: ubuntu-latest
    environment: prod
    env:
      PONDRA_TOKEN: ${{ secrets.PONDRA_PROD_TOKEN }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - run: pondra apply prod
"##;

/// The whole workflow for this pondra; the test job and prod's `needs` only when pondra.toml has [env.test].
fn workflow(version: &str, test: bool) -> String {
    let mut y = String::from(WORKFLOW_TOP);
    if test {
        y.push_str(WORKFLOW_TEST);
    }
    y.push_str("  prod:\n    if: github.event_name == 'push'\n");
    if test {
        y.push_str("    needs: test\n");
    }
    y.push_str(WORKFLOW_PROD);
    y.replace("@VERSION@", version)
}

/// `pondra ci init`'s choices: `--force`, `--host`, `--approvers`.
pub struct Opts {
    pub force: bool,
    pub host: Option<String>,
    pub approvers: Option<String>,
}

/// Where the repository is hosted, as far as CI's set-up goes: GitHub (through gh when it is signed in and names the
/// repository), or any other host, whose CI is given the tokens in host-neutral words.
enum Host {
    GitHub(Option<GitHub>),
    Other,
}

/// A GitHub repository gh reaches, and what it offers there (`offers`), asked before anything changes.
struct GitHub {
    repo: String,
    envs: bool,      // environments, their secrets and branch policies (a private repository: Pro, Team, Enterprise)
    reviewers: bool, // an environment's required reviewers (a private repository: Enterprise)
    plan: String,    // what said so: "public", or the plan's name ("" when it couldn't be read)
    approvers: Vec<serde_json::Value>, // prod's reviewers: the team `--approvers` names, else the person running this
    writers: usize,  // people who can push (a self-review is prevented once there are two)
}

/// `pondra ci init`: sets CI up for the project, one step at a time, each line printed as its step is done. What the
/// host offers is asked first; a step that fails stops here with the steps before it done, and running it again is
/// safe: each one does what it did, or rotates what it made. A token made is never lost: one gh didn't take is printed.
pub async fn init(at: &Where, opts: &Opts) -> Result<()> {
    let dir = Path::new(&at.project);
    ensure!(dir.join("pondra.toml").exists(), "no pondra.toml here: pondra init first");
    let host = host(dir, opts)?;
    match &host {
        Host::GitHub(_) => write_workflow(dir, opts.force)?,
        Host::Other => {
            let test = match read_toml(dir)?.env.contains_key("test") {
                true => "`pondra apply test` with PONDRA_TEST_TOKEN, then, once approved, ",
                false => "once approved, ",
            };
            say(&format!("• no CI file written (not GitHub): a pull request's job runs `pondra apply pr-N --fresh` and `pondra diff pr-N` with PONDRA_DEV_TOKEN, and when it closes `pondra branch -d pr-N`; a merge to main runs {test}`pondra apply prod` with PONDRA_PROD_TOKEN\n"));
        }
    }
    protect_file(dir)?;
    let toml = read_toml(dir)?;
    let tokens = ci_users(at, &toml).await.context("the users CI signs in as weren't all made (the steps above are done)")?;
    let next = if matches!(host, Host::GitHub(_)) { "git add .github pondra.toml" } else { "git add pondra.toml" };
    match host {
        Host::GitHub(Some(gh)) => github(dir, &gh, &tokens).context("GitHub wasn't all set up (the steps above are done, and the tokens it didn't take are printed above)")?,
        Host::GitHub(None) => shown(&tokens, true),
        Host::Other => shown(&tokens, false),
    }
    say(&format!("next: {next} && git commit -m \"Pondra CI\" && git push\n"));
    Ok(())
}

/// The host, and on GitHub what it offers, before anything changes: `--host`, else GitHub unless the `origin` remote
/// names another host. gh signed in and naming the repository: asked what it offers (`offers`); `--approvers` that
/// names no team is refused here, with nothing changed yet.
fn host(dir: &Path, opts: &Opts) -> Result<Host> {
    let github = match opts.host.as_deref() {
        Some("github") => true,
        Some("none") => false,
        Some(other) => anyhow::bail!("--host {other}: github, or none for any other host"),
        None => remote(dir).is_none_or(|url| url.contains("github")), // (github.com, or a GitHub Enterprise host)
    };
    if !github {
        ensure!(opts.approvers.is_none(), "--approvers names who approves in GitHub: on another host, give your CI's own approval to prod's job");
        return Ok(Host::Other);
    }
    let Some(repo) = repo_of(dir) else {
        ensure!(opts.approvers.is_none(), "--approvers needs gh signed in to GitHub (gh auth login), naming this folder's repository");
        return Ok(Host::GitHub(None));
    };
    Ok(Host::GitHub(Some(offers(dir, repo, opts.approvers.as_deref())?)))
}

/// The URL of the folder's `origin` remote, when it has one.
fn remote(dir: &Path) -> Option<String> {
    let out = std::process::Command::new("git").arg("-C").arg(dir).args(["remote", "get-url", "origin"]).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim().to_string()).filter(|s| !s.is_empty())
}

/// What GitHub offers `repo` (read only: nothing changes). A public repository has environments and required reviewers on
/// every plan; a private one has environments on Pro, Team and Enterprise, and required reviewers on Enterprise
/// (GitHub's docs, "Managing environments for deployment"). A plan that can't be read is tried: what gh refuses then is
/// named, and its tokens printed (`github`).
fn offers(dir: &Path, repo: String, approvers: Option<&str>) -> Result<GitHub> {
    let about = gh(dir, &["api", &format!("repos/{repo}"), "-q", r#"[(.private | tostring), .owner.type, .owner.login] | join(" ")"#], None)?;
    let mut words = about.split_whitespace();
    let (private, kind, owner) = (words.next() == Some("true"), words.next().unwrap_or(""), words.next().unwrap_or(""));
    let plan = match private {
        false => "public".to_string(),
        true if kind == "Organization" => gh(dir, &["api", &format!("orgs/{owner}"), "-q", ".plan.name // \"\""], None).unwrap_or_default(),
        true => {
            let me = gh(dir, &["api", "user", "-q", r#".login + " " + (.plan.name // "")"#], None).unwrap_or_default();
            me.split_once(' ').filter(|(login, _)| login.eq_ignore_ascii_case(owner)).map(|(_, plan)| plan.trim().to_string()).unwrap_or_default()
        }
    };
    let (envs, reviewers) = match plan.to_lowercase().as_str() {
        "public" => (true, true),
        "free" => (false, false),
        "pro" | "team" => (true, false),
        _ => (true, true), // (Enterprise, or a plan gh can't read: tried, and a refusal named)
    };
    let approvers = match approvers {
        Some(team) => {
            let (org, slug) = team.split_once('/').with_context(|| format!("--approvers {team}: a team as org/team"))?;
            let id = gh(dir, &["api", &format!("orgs/{org}/teams/{slug}"), "-q", ".id"], None).with_context(|| format!("--approvers {team}: no such team that gh can see"))?;
            vec![json!({"type": "Team", "id": id.parse::<u64>().with_context(|| format!("team {team}'s id: {id}"))?})]
        }
        None => {
            let me = gh(dir, &["api", "user", "-q", ".id"], None)?;
            vec![json!({"type": "User", "id": me.parse::<u64>().with_context(|| format!("gh's user id: {me}"))?})]
        }
    };
    // (the people who can push, from the first page: two are enough to prevent a self-review)
    let writers = gh(dir, &["api", &format!("repos/{repo}/collaborators?per_page=100"), "-q", "[.[] | select(.permissions.push)] | length"], None)
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(1);
    Ok(GitHub { repo, envs, reviewers, plan, approvers, writers })
}

/// Step 1: .github/workflows/pondra.yml. A file that is ours already is said to be; one that differs is kept
/// (and said so) unless `force` writes ours over it.
fn write_workflow(project: &Path, force: bool) -> Result<()> {
    let path = project.join(".github/workflows/pondra.yml");
    let ours = workflow(env!("CARGO_PKG_VERSION"), read_toml(project)?.env.contains_key("test"));
    let shown = ".github/workflows/pondra.yml";
    let there = match std::fs::read_to_string(&path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e).with_context(|| path.display().to_string()),
    };
    match there {
        Some(text) if text == ours => say(&format!("✓ {shown} (as it was)\n")),
        Some(_) if !force => say(&format!("• kept {shown}: yours differs (--force writes ours)\n")),
        _ => {
            std::fs::create_dir_all(path.parent().unwrap_or(project))?;
            std::fs::write(&path, ours)?;
            say(&format!("✓ {shown}\n"));
        }
    }
    Ok(())
}

/// Step 2: prod protected in pondra.toml, so the first apply protects it. Said only when the file changes.
fn protect_file(project: &Path) -> Result<()> {
    let path = project.join("pondra.toml");
    let text = std::fs::read_to_string(&path).with_context(|| path.display().to_string())?;
    if let Some(edited) = protect_prod(&text) {
        std::fs::write(&path, edited)?;
        say("✓ pondra.toml: prod is protected\n");
    }
    Ok(())
}

/// pondra.toml's text with `protected = true` under `[env.prod]`, edited in place (the rest of the file stays as
/// it is): a `protected = false` there is changed, a missing key is added under the header, and a missing section
/// is appended. None when prod is protected already.
fn protect_prod(text: &str) -> Option<String> {
    let mut lines: Vec<String> = text.split('\n').map(str::to_string).collect();
    let Some(head) = lines.iter().position(|l| l.trim().starts_with("[env.prod]")) else {
        let gap = if text.is_empty() || text.ends_with('\n') { "" } else { "\n" };
        return Some(format!("{text}{gap}\n[env.prod]\nprotected = true\n"));
    };
    // (the section runs to the next header: a `protected` key past it belongs to another section)
    let end = lines[head + 1..].iter().position(|l| l.trim_start().starts_with('[')).map_or(lines.len(), |i| head + 1 + i);
    let key_at = lines[head + 1..end].iter().position(|l| key_of(l) == Some("protected")).map(|i| head + 1 + i);
    match key_at {
        Some(at) => {
            let is_false = lines[at].split_once('=').is_some_and(|(_, v)| v.trim_start().starts_with("false"));
            if !is_false {
                return None;
            }
            lines[at] = lines[at].replacen("false", "true", 1);
        }
        None => lines.insert(head + 1, "protected = true".to_string()),
    }
    Some(lines.join("\n"))
}

/// The key a line of TOML sets (`protected = true` gives `protected`); None for a comment, a header or a blank line.
fn key_of(line: &str) -> Option<&str> {
    let line = line.trim_start();
    if line.starts_with('#') || line.starts_with('[') {
        return None;
    }
    line.split_once('=').map(|(key, _)| key.trim_end())
}

/// The CI tokens one `ci init` made, each for the secret of its name.
struct Tokens {
    dev: Option<String>,  // PONDRA_DEV_TOKEN: ci, on the server branches are made on (a repository secret)
    test: Option<String>, // PONDRA_TEST_TOKEN: ci_test, on test's server (the test environment's)
    prod: String,         // PONDRA_PROD_TOKEN: ci_prod, for the prod environment
}

/// Steps 3 and 4: the users CI signs in as, each with a fresh token. ci_prod applies to prod; ci may clone the database
/// branches start from (`[branch]`'s clone, prod unless it says) on the server branches are made on; ci_test may clone
/// test's base (`[env.test] clone`) on test's server, makes test, and applies to it when it is protected (E6). Test's
/// user is never ci, even on the branches' server: ci's token is in every pull request's job, and the user that makes a
/// database owns it. A server that doesn't attach the base yet, or attaches it from where it no longer is (a failover
/// moved it), gets no user: its notice (step 4) says what to run there, and ci init again after that.
async fn ci_users(at: &Where, toml: &Toml) -> Result<Tokens> {
    let prod = node(at, toml, "prod").await?;
    let prod_token = ci_user(&prod, "ci_prod").await?;
    prod.sql(&format!("GRANT APPLY ON DATABASE {} TO ci_prod", database_of(toml, "prod"))).await?;
    let mut waiting = vec![]; // (the servers that don't attach their base as it is yet)
    let dev = ci_on(at, toml, BRANCH, "ci", &mut waiting).await?;
    let test = match toml.env.contains_key("test") {
        true => ci_on(at, toml, "test", "ci_test", &mut waiting).await?,
        false => None,
    };
    let mut said = vec![format!("ci_prod on {}", server_name(toml, "prod", &prod.base))];
    if dev.is_some() {
        said.push(format!("ci on {}", server_name(toml, BRANCH, &prod.base)));
    }
    if test.is_some() {
        said.push(format!("ci_test on {}", server_name(toml, "test", &prod.base)));
    }
    say(&format!("✓ users: {}\n", said.join(", ")));
    for w in &waiting {
        link(at, toml, w).await?;
    }
    Ok(Tokens { dev, test, prod: prod_token })
}

/// A server that doesn't attach the database its stage clones as it is: the server's name, the base's, and where the
/// server attaches it from now (None: not at all).
struct Waiting {
    server: String,
    base: String,
    stale: Option<String>,
}

/// The database `env`'s branches (dev) or `env` itself start from: its `clone` (T9), prod when dev names none. None for
/// a stage made empty, which clones nothing.
fn base_of(toml: &Toml, env: &str) -> Option<String> {
    match env {
        BRANCH => Some(crate::project::clone_of(toml, BRANCH).unwrap_or_else(|| "prod".into())),
        _ => crate::project::clone_of(toml, env),
    }
}

/// Makes `user` on the server `env`'s branches (or test) are made on, with CLONE on the database they start from
/// there (T9), and APPLY on `env` when pondra.toml protects it (E6), and gives back its token. A server that doesn't
/// attach that database, or attaches it from where it no longer is, gets no user: it is named in `waiting` for step 4.
async fn ci_on(at: &Where, toml: &Toml, env: &str, user: &str, waiting: &mut Vec<Waiting>) -> Result<Option<String>> {
    let base = base_of(toml, env);
    let n = match &base {
        Some(b) => maker(at, toml, env, b).await?,
        None => node(at, toml, env).await?,
    };
    // (on another server than its base's: that server reads the base where it is, as `maker` goes)
    if let Some(b) = base.as_ref().filter(|b| server_of(toml, env).is_some_and(|s| server_of(toml, b).as_deref() != Some(s.as_str()))) {
        let home = node(at, toml, b).await?;
        let db = database_of(toml, b);
        let (here, there) = (location(&n, &db).await?, location(&home, &db).await?);
        if here.is_none() || here != there {
            let server = server_name(toml, env, &home.base);
            if !waiting.iter().any(|w| w.server == server && w.base == *b) {
                waiting.push(Waiting { server, base: b.clone(), stale: here });
            }
            return Ok(None);
        }
    }
    let token = ci_user(&n, user).await?;
    if let Some(b) = &base {
        n.sql(&format!("GRANT CLONE ON DATABASE {} TO {user}", database_of(toml, b))).await?;
    }
    // (a protected stage CI applies: APPLY there, as ci_prod's on prod, run on the stage's own database. Not there yet:
    // CI's first apply makes it, and its maker owns it)
    if toml.env.get(env).is_some_and(|e| e.protected) && location(&n, &database_of(toml, env)).await?.is_some() {
        node(at, toml, env).await?.sql(&format!("GRANT APPLY ON DATABASE {} TO {user}", database_of(toml, env))).await?;
    }
    Ok(Some(token))
}

/// The server an environment's users are made on, as the notices and the users line name it: its server, else
/// prod's address (a database given by its own url).
fn server_name(toml: &Toml, env: &str, prod_base: &str) -> String {
    server_of(toml, env).unwrap_or_else(|| prod_base.to_string())
}

/// Where the server a node is on has database `db` from: its location in `pondra.databases` (attached or its own);
/// None when it hasn't it. After a failover a server can attach a base from where it no longer is: the location tells
/// them apart, which the name alone doesn't (T10).
async fn location(node: &Node, db: &str) -> Result<Option<String>> {
    let rows = node.sql(&format!("SELECT location FROM pondra.databases WHERE name = '{}'", crate::project::database(db))).await?;
    Ok(rows.as_array().and_then(|r| r.first()).and_then(|r| r["location"].as_str()).map(str::to_string))
}

/// Makes `user` on `node` if it isn't there, and gives it a fresh token named `github`: the old one is dropped
/// first, so running ci init again rotates it. Returns the new token.
async fn ci_user(node: &Node, user: &str) -> Result<String> {
    node.sql(&format!("CREATE USER IF NOT EXISTS {user}")).await?;
    // (the first run has no token to drop: that is not an error)
    if let Err(e) = node.sql(&format!("DROP TOKEN github FOR USER {user}")).await {
        ensure!(format!("{e:#}").contains("has no token"), "{e:#}");
    }
    let made = node.sql(&format!("CREATE TOKEN github FOR USER {user}")).await?;
    Ok(made["token"].as_str().context("CREATE TOKEN gave no token")?.to_string())
}

/// The link user of one server, on the base's server: `ci_link_` and the server's name, so each server's link is its own
/// and rotating one touches no other (S1).
fn link_user(server: &str) -> String {
    let host = server.split("://").last().unwrap_or(server);
    let slug: String = host.to_lowercase().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    format!("ci_link_{}", slug.trim_matches('_'))
}

/// Step 4: for a server that doesn't attach its base as it is yet, the statements that attach it, with a token of
/// that server's own link user (CLONE on the base) that lets its branches clone it. The token is printed here, and only
/// here. prod_read carries an S3-compatible store's ENDPOINT and URL_STYLE (MinIO, Ceph), to fill in or leave out (T10).
async fn link(at: &Where, toml: &Toml, w: &Waiting) -> Result<()> {
    let home = node(at, toml, &w.base).await?;
    let db = database_of(toml, &w.base);
    let user = link_user(&w.server);
    let token = ci_user(&home, &user).await?;
    home.sql(&format!("GRANT CLONE ON DATABASE {db} TO {user}")).await?;
    let location = location(&home, &db).await?.with_context(|| format!("{db}'s location on {}", home.base))?;
    let base = &home.base; // (the base's own address: its database's URL on its server)
    let (read, linked) = (format!("{db}_read"), format!("{db}_link"));
    let first = match &w.stale {
        None => format!("• {} doesn't attach {db} yet.", w.server),
        Some(old) => format!("• {} attaches {db} from {old}, but {db} is at {location} now (moved?): DETACH {db} there first.", w.server),
    };
    let store = match location.split_once("://").map(|(scheme, _)| scheme) {
        Some("gs") => "TYPE gcs, KEY_ID '…', SECRET '…'",
        Some("az" | "abfs" | "abfss" | "azure") => "TYPE azure, CONNECTION_STRING '…'",
        _ => "TYPE s3, KEY_ID '…', SECRET '…', REGION '…', ENDPOINT '…', URL_STYLE '…'",
    };
    say(&format!(
        "{first} Run this there with a key of {db}'s bucket that only reads (on AWS leave ENDPOINT and URL_STYLE out; MinIO and Ceph take URL_STYLE 'path'), then pondra ci init again:\n    CREATE SECRET {read} ({store}, SCOPE '{location}');\n    CREATE SECRET {linked} (TYPE pondra, TOKEN '{token}', SCOPE '{base}');\n    ATTACH '{location}' AS {db} (READ_ONLY, ENDPOINT '{base}');\n  The token is {user}'s, for {} alone, and shown this once.\n",
        w.server
    ));
    Ok(())
}

/// The tokens printed for the person to place, where gh can't (shown once): on GitHub with gh missing, or for another
/// host's CI, in words that host's CI understands.
fn shown(tokens: &Tokens, github: bool) {
    let mut all: Vec<String> = tokens.dev.iter().map(|t| format!("PONDRA_DEV_TOKEN={t}")).collect();
    all.extend(tokens.test.iter().map(|t| format!("PONDRA_TEST_TOKEN={t}")));
    all.push(format!("PONDRA_PROD_TOKEN={}", tokens.prod));
    match github {
        true => {
            say(&format!("• add these to GitHub (shown once): {}\n", all.join(" ")));
            say("  PONDRA_DEV_TOKEN as a repository secret; each other one as the secret of its environment (Settings → Environments → test, → prod), each limited to the main branch (Deployment branches and tags), prod with required reviewers\n");
        }
        false => {
            say(&format!("• store these as your CI's secrets (shown once): {}\n", all.join(" ")));
            say("  PONDRA_DEV_TOKEN for every job; PONDRA_TEST_TOKEN and PONDRA_PROD_TOKEN only for jobs of main, PONDRA_PROD_TOKEN only once a person has approved the release\n");
        }
    }
}

/// Step 5: GitHub's secrets and environments, set through gh (each value on gh's standard input), as far as the
/// repository's plan offers them (`offers`). The repository's secret is ci's alone. Test's and prod's tokens are their
/// environments' secrets, and both environments take jobs of `main` only (a deployment branch policy): a pull request
/// runs its own head's workflow with the repository's secrets, and could otherwise name either environment. Prod's is
/// reviewed by `--approvers`' team or the person running this, and once two people can push, not by whoever started
/// the job (T11). Whatever doesn't take effect is named, and a token gh didn't take is printed once (T8).
fn github(dir: &Path, gh_at: &GitHub, tokens: &Tokens) -> Result<()> {
    let repo = &gh_at.repo;
    let mut unplaced: Vec<String> = vec![]; // (NAME=value, each a token gh didn't take)
    let mut missing: Vec<String> = vec![]; // (what didn't take effect)
    let mut placed: Vec<String> = vec![];
    let mut failed: Option<anyhow::Error> = None;
    if let Some(t) = &tokens.dev {
        match gh(dir, &["secret", "set", "PONDRA_DEV_TOKEN"], Some(t.as_str())) {
            Ok(_) => placed.push("PONDRA_DEV_TOKEN".into()),
            Err(e) => {
                unplaced.push(format!("PONDRA_DEV_TOKEN={t}"));
                failed = Some(e);
            }
        }
    }
    let mut envs: Vec<(&str, &str, &str)> = vec![]; // (environment, secret, value)
    if let Some(t) = &tokens.test {
        envs.push(("test", "PONDRA_TEST_TOKEN", t.as_str()));
    }
    envs.push(("prod", "PONDRA_PROD_TOKEN", tokens.prod.as_str()));
    for &(env, name, value) in &envs {
        if !gh_at.envs || failed.is_some() {
            unplaced.push(format!("{name}={value}"));
            continue;
        }
        let reviewers = (env == "prod" && gh_at.reviewers).then_some(&gh_at.approvers[..]);
        let set = || -> Result<()> {
            gh(dir, &["api", "-X", "PUT", &format!("repos/{repo}/environments/{env}"), "--input", "-"], Some(environment(reviewers, gh_at.writers).as_str()))?;
            let policies = format!("repos/{repo}/environments/{env}/deployment-branch-policies");
            let named = gh(dir, &["api", policies.as_str(), "-q", ".branch_policies[].name"], None)?;
            if !named.lines().any(|n| n.trim() == "main") {
                // (once: ci init again finds main named already)
                gh(dir, &["api", "-X", "POST", policies.as_str(), "--input", "-"], Some(r#"{"name":"main","type":"branch"}"#))?;
            }
            gh(dir, &["secret", "set", name, "--env", env], Some(value))?;
            Ok(())
        };
        match set() {
            Ok(()) => placed.push(format!("{name} (in {env})")),
            Err(e) => {
                unplaced.push(format!("{name}={value}"));
                missing.push(format!("the {env} environment ({e:#})"));
                failed = Some(e);
            }
        }
    }
    let mut name = gh_at.plan.chars();
    let plan = name.next().map_or("this plan".to_string(), |c| format!("GitHub {}{}", c.to_uppercase(), name.as_str())); // (GitHub Free)
    if !gh_at.envs {
        missing.push(format!("environments: {plan} keeps them for public repositories (Pro, Team or Enterprise for a private one), so test's and prod's tokens aren't in GitHub: store each where only main's jobs read it, prod's behind an approval"));
    } else if !gh_at.reviewers && failed.is_none() {
        missing.push(format!("prod's required reviewers: {plan} keeps them for public repositories (Enterprise for a private one), so a merge's prod job runs without an approval in GitHub"));
    }
    if !placed.is_empty() {
        // (the dev token is the repository's, for every job; an environment's for main's jobs alone)
        let (every, main): (Vec<&String>, Vec<&String>) = placed.iter().partition(|p| !p.contains(" (in "));
        let reviewed = match (placed.iter().any(|p| p.starts_with("PONDRA_PROD_TOKEN")) && gh_at.reviewers, gh_at.approvers.first().and_then(|a| a["type"].as_str())) {
            (true, Some("Team")) => "; prod's job waits for your team's approval",
            (true, _) => "; prod's job waits for your approval",
            (false, _) => "",
        };
        let selfless = if !reviewed.is_empty() && gh_at.writers > 1 { ", not its own starter's" } else { "" };
        let list = |v: &[&String]| v.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ");
        let said: Vec<String> = [(list(&every), " for every job"), (list(&main), " for main's jobs only")]
            .into_iter()
            .filter(|(l, _)| !l.is_empty())
            .map(|(l, w)| format!("{l}{w}"))
            .collect();
        say(&format!("✓ GitHub {repo}: {}{reviewed}{selfless}\n", said.join("; ")));
    }
    for m in &missing {
        say(&format!("• not set up in GitHub: {m}\n"));
    }
    if !unplaced.is_empty() {
        say(&format!("• not stored in GitHub (shown once): {}\n", unplaced.join(" ")));
    }
    match failed {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// The body that sets a GitHub environment up: jobs of the branches its policies name only (`main`, added after it),
/// and for prod, `reviewers`' approval first, which whoever started the job can't give once `writers` is two or more.
fn environment(reviewers: Option<&[serde_json::Value]>, writers: usize) -> String {
    let mut body = json!({"deployment_branch_policy": {"protected_branches": false, "custom_branch_policies": true}});
    if let Some(r) = reviewers {
        body["reviewers"] = json!(r);
        if writers > 1 {
            body["prevent_self_review"] = json!(true);
        }
    }
    body.to_string()
}

/// The GitHub repository gh names for this folder, when gh is signed in to GitHub.
fn repo_of(dir: &Path) -> Option<String> {
    gh(dir, &["auth", "status"], None).ok()?;
    gh(dir, &["repo", "view", "--json", "nameWithOwner", "-q", ".nameWithOwner"], None).ok().filter(|r| !r.is_empty())
}

/// Runs gh in `dir` with `input` on its standard input: a token goes there, never on the command line, where `ps`
/// shows it. Bails with gh's own words when it refuses.
fn gh(dir: &Path, args: &[&str], input: Option<&str>) -> Result<String> {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let mut child = Command::new("gh")
        .args(args)
        .current_dir(dir)
        .stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("gh isn't installed (https://cli.github.com), or not on PATH")?;
    if let Some(text) = input {
        child.stdin.take().context("gh's standard input")?.write_all(text.as_bytes())?;
    }
    let out = child.wait_with_output()?;
    ensure!(out.status.success(), "gh {}: {}", args.join(" "), String::from_utf8_lossy(&out.stderr).trim());
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pull_request_s_job_holds_no_token_of_test_or_prod() {
        let flow = workflow("0.0.0", true);
        // A job is its header's line and the more deeply indented lines under it.
        let jobs = |name: &str| {
            let head = format!("  {name}:");
            flow.lines().skip_while(|l| *l != head).skip(1).take_while(|l| l.starts_with("    ")).collect::<Vec<_>>().join("\n")
        };
        let (pr, closed, test, prod) = (jobs("pull-request"), jobs("closed"), jobs("test"), jobs("prod"));
        assert!(pr.contains("secrets.PONDRA_DEV_TOKEN") && closed.contains("secrets.PONDRA_DEV_TOKEN"), "{flow}");
        assert!(test.contains("environment: test") && test.contains("secrets.PONDRA_TEST_TOKEN"), "test's token is its environment's: {test}");
        assert!(prod.contains("environment: prod") && prod.contains("secrets.PONDRA_PROD_TOKEN"), "{prod}");
        // Both environments take jobs of main only; prod's is reviewed too.
        let me = [json!({"type": "User", "id": 42})];
        let (t, p): (serde_json::Value, serde_json::Value) = (serde_json::from_str(&environment(None, 1)).unwrap(), serde_json::from_str(&environment(Some(&me), 1)).unwrap());
        for body in [&t, &p] {
            assert_eq!(body["deployment_branch_policy"], json!({"protected_branches": false, "custom_branch_policies": true}));
        }
        assert_eq!(p["reviewers"], json!([{"type": "User", "id": 42}]));
        assert!(t.get("reviewers").is_none() && p.get("prevent_self_review").is_none(), "one writer may approve their own release");
        // Two people who can push: whoever started prod's job can't approve it (T11).
        let two: serde_json::Value = serde_json::from_str(&environment(Some(&me), 2)).unwrap();
        assert_eq!(two["prevent_self_review"], json!(true));
    }

    #[test]
    fn protect_prod_edits_the_text_in_place() {
        // no section: appended after a blank line (with or without a final newline)
        assert_eq!(protect_prod("[project]\nname = \"x\"\n").as_deref(), Some("[project]\nname = \"x\"\n\n[env.prod]\nprotected = true\n"));
        assert_eq!(protect_prod("[project]\nname = \"x\"").as_deref(), Some("[project]\nname = \"x\"\n\n[env.prod]\nprotected = true\n"));
        // a false is changed, and what follows it on the line stays
        assert_eq!(protect_prod("[env.prod]\nprotected = false  # for now\nvalues = {}\n").as_deref(), Some("[env.prod]\nprotected = true  # for now\nvalues = {}\n"));
        // already true: nothing to change
        assert_eq!(protect_prod("[env.prod]\nprotected = true\n"), None);
        // no key: added under the header, which may carry a comment of its own
        assert_eq!(protect_prod("[env.prod]  # the live one\nvalues = {}\n").as_deref(), Some("[env.prod]  # the live one\nprotected = true\nvalues = {}\n"));
        // another section's key is not prod's, and a commented-out key is not a key
        assert_eq!(protect_prod("[env.test]\nprotected = false\n# protected = false\n[env.prod]\n").as_deref(), Some("[env.test]\nprotected = false\n# protected = false\n[env.prod]\nprotected = true\n"));
    }
}
