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

use crate::envs::{database, database_of, BRANCH};
use crate::project::{maker, node, say, server_of, toml_of, Node, Toml, Where};
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

/// The workflow `pondra ci init` writes for project `name`, in one file of its own (`pondra-{name}.yml`): the pull requests
/// and the merge's test job, then prod, which waits for test when there is one. `sub` is the project's folder under the Git
/// root ("" at the root): its jobs run there, and the workflow runs only for changes in it. The jobs only call `pondra ci`:
/// what they do, and whether a stage waits for an approval, is the program's (ADR-204).
fn workflow(name: &str, version: &str, sub: &str, test: bool) -> String {
    let (paths, defaults) = folder_parts(sub);
    let (needs, cond) = match test {
        true => ("    needs: test\n", "github.event_name == 'push' && needs.test.outputs.waiting != 'true'"), // (a stage that waits stops the ones after it)
        false => ("", "github.event_name == 'push'"),
    };
    let mut y = WORKFLOW_TOP.replace("@PATHS@", &paths).replace("@DEFAULTS@", &defaults);
    if test {
        y.push_str(WORKFLOW_TEST);
    }
    y.push_str(WORKFLOW_PROD);
    y.replace("@IF@", cond).replace("@NAME@", name).replace("@DEV@", &dev_secret(name)).replace("@VERSION@", version).replace("@NEEDS@", needs)
}

/// The `paths` a trigger names and the `defaults` a job runs in, for a project in a folder of its Git root (`sub`); both empty at the root.
fn folder_parts(sub: &str) -> (String, String) {
    match sub {
        "" => (String::new(), String::new()),
        _ => (format!("\n    paths: [\"{sub}/**\"]"), format!("defaults:\n  run:\n    working-directory: {sub}\n")),
    }
}

/// The workflow of a project that names no server (ADR-206): the pull request job alone, with no token and no secret, since
/// there is no server to sign in to. `ci init` replaces it once a server is named (`same_workflow`).
fn local_workflow(name: &str, version: &str, sub: &str) -> String {
    let (paths, defaults) = folder_parts(sub);
    WORKFLOW_LOCAL.replace("@PATHS@", &paths).replace("@DEFAULTS@", &defaults).replace("@NAME@", name).replace("@VERSION@", version)
}

/// Whether two workflows are one but for the Pondra they install: `ci init` replaces its own local one, unless it was edited.
fn same_workflow(a: &str, b: &str) -> bool {
    let but_version = |t: &str| t.lines().filter(|l| !l.contains("pip install pondra==")).map(String::from).collect::<Vec<_>>();
    but_version(a) == but_version(b)
}

const WORKFLOW_LOCAL: &str = r##"# Pondra with no server (pondra ci init): each pull request's job applies the project to a new local database on the runner, tests it,
# and tells the report on the pull request, which has no base to compare with. Name a server in pondra.toml, then run pondra ci init again.
name: pondra @NAME@
on:
  pull_request:
    types: [opened, synchronize, reopened]@PATHS@
concurrency: pondra-@NAME@-${{ github.event.pull_request.number }}
@DEFAULTS@jobs:
  pull-request:
    runs-on: ubuntu-latest
    permissions:
      contents: read
      pull-requests: write
    env:
      GH_TOKEN: ${{ github.token }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - run: pondra ci pull-request ${{ github.event.number }}
"##;

/// The workflow's top (the pull requests and the merge's trigger) and its jobs, filled in by `workflow`: `@NAME@` the
/// project's name, `@DEV@` its pull requests' secret, `@VERSION@` this pondra, `@PATHS@` and `@DEFAULTS@` the folder's,
/// `@IF@` and `@NEEDS@` prod's condition and dependency.
const WORKFLOW_TOP: &str = r##"# Pondra (pondra ci init): each pull request gets a branch of prod with its code applied and tested, and the report on the
# pull request (one comment); a merge to main applies to test; an approval in GitHub's "@NAME@-prod" environment applies the
# same commit to prod (or, with an approval in Pondra, prod's plan waits for `pondra approve`).
name: pondra @NAME@
on:
  pull_request:
    types: [opened, synchronize, reopened, closed]@PATHS@
  push:
    branches: [main]@PATHS@
concurrency: pondra-@NAME@-${{ github.event.pull_request.number || github.ref }}
@DEFAULTS@jobs:
  pull-request:
    if: github.event_name == 'pull_request' && github.event.action != 'closed'
    runs-on: ubuntu-latest
    permissions:
      contents: read
      pull-requests: write
    env:
      PONDRA_TOKEN: ${{ secrets.@DEV@ }}
      GH_TOKEN: ${{ github.token }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - run: pondra ci pull-request ${{ github.event.number }}
  closed:
    if: github.event_name == 'pull_request' && github.event.action == 'closed'
    runs-on: ubuntu-latest
    env:
      PONDRA_TOKEN: ${{ secrets.@DEV@ }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - run: pondra ci pull-request ${{ github.event.number }} --closed
"##;

const WORKFLOW_TEST: &str = r##"  test:
    if: github.event_name == 'push'
    runs-on: ubuntu-latest
    environment: @NAME@-test
    outputs:
      waiting: ${{ steps.release.outputs.waiting }}
    env:
      PONDRA_TOKEN: ${{ secrets.PONDRA_TEST_TOKEN }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - id: release
        run: pondra ci release test
"##;

const WORKFLOW_PROD: &str = r##"  prod:
    if: @IF@
@NEEDS@    runs-on: ubuntu-latest
    environment: @NAME@-prod
    env:
      PONDRA_TOKEN: ${{ secrets.PONDRA_PROD_TOKEN }}
    steps:
      - uses: actions/checkout@v4
      - run: pip install pondra==@VERSION@
      - run: pondra ci release prod
"##;

/// `pondra ci init`'s choices: `--force`, `--host`, `--approvers`, `--rotate`.
pub struct Opts {
    pub force: bool,
    pub host: Option<String>,
    pub approvers: Option<String>,
    pub rotate: bool,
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
    let toml = toml_of(at)?;
    let name = project_name(&toml)?; // (refused before anything changes: the users and the workflow carry it)
    let host = host(dir, opts)?;
    if toml.local {
        return init_local(dir, &name, &host, opts);
    }
    let (root, sub) = layout(dir);
    let mut wrote = vec![];
    match &host {
        Host::GitHub(_) => {
            let ours = workflow(&name, env!("CARGO_PKG_VERSION"), &sub, toml.env.contains_key("test"));
            wrote = write_workflow(&root, &name, &ours, &local_workflow(&name, "", &sub), opts.force)?;
        }
        Host::Other => {
            let test = match toml.env.contains_key("test") {
                true => "`pondra ci release test` with PONDRA_TEST_TOKEN, then ",
                false => "",
            };
            say(&format!("• no CI file written (not GitHub): a pull request's job runs `pondra ci pull-request N` with {}, and when it closes `pondra ci pull-request N --closed`; a merge to main runs {test}`pondra ci release prod` with PONDRA_PROD_TOKEN\n", dev_secret(&name)));
        }
    }
    protect_file(dir)?;
    let toml = toml_of(at)?;
    if prod_approves(&toml) {
        say(&format!("✓ prod's plan is approved in Pondra (GRANT APPROVE ON DATABASE {} TO …), so GitHub asks nobody\n", database_of(&toml, "prod")));
    }
    let mut run = Run { rotate: opts.rotate, tokens: Tokens::default(), waiting: vec![], before: vec![], said: vec![], granted: vec![] };
    run.granted = match pr_schemas(at, &toml, dir).await {
        Ok(g) => g,
        Err(e) => return Err(e.context("the schemas a pull request may clone weren't worked out (nothing is changed)")),
    };
    if let Err(e) = ci_users(at, &toml, &mut run).await {
        // (the tokens made before the failure are printed, not lost: a token made is never dropped without being shown)
        shown(&run.tokens, &toml, matches!(host, Host::GitHub(_)));
        return Err(e.context("the users CI signs in as weren't all made (the steps above are done, and the tokens made are printed above)"));
    }
    wrote.push(dir.join("pondra.toml"));
    let add: Vec<String> = wrote.iter().map(|p| from_here(p)).collect();
    match host {
        Host::GitHub(Some(gh)) => github(dir, &gh, &toml, &run.tokens).context("GitHub wasn't all set up (the steps above are done, and the tokens it didn't take are printed above)")?,
        Host::GitHub(None) => shown(&run.tokens, &toml, true),
        Host::Other => shown(&run.tokens, &toml, false),
    }
    say(&format!("next: git add {} && git commit -m \"Pondra CI\" && git push\n", add.join(" ")));
    Ok(())
}

/// `pondra ci init` in a project that names no server (ADR-206): the pull request job's workflow alone, with no token, no user, no
/// secret and no change to pondra.toml, since there is no server a token could be of. Naming one and running this again adds the rest.
fn init_local(dir: &Path, name: &str, host: &Host, opts: &Opts) -> Result<()> {
    let mut wrote = vec![];
    match host {
        Host::GitHub(_) => {
            let (root, sub) = layout(dir);
            wrote = write_workflow(&root, name, &local_workflow(name, env!("CARGO_PKG_VERSION"), &sub), "", opts.force)?;
        }
        Host::Other => say("• no CI file written (not GitHub): a pull request's job runs `pondra ci pull-request N` with no token, as the project names no server\n"),
    }
    say("• name a server in pondra.toml, then run pondra ci init again for test and prod\n");
    if !wrote.is_empty() {
        let add: Vec<String> = wrote.iter().map(|p| from_here(p)).collect();
        say(&format!("next: git add {} && git commit -m \"Pondra CI\" && git push\n", add.join(" ")));
    }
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

/// Step 1: `.github/workflows/pondra-{name}.yml` under the Git root (GitHub reads the root's workflows only). A file that is
/// ours already is said to be; one that differs is kept (and said so) unless `force` writes ours over it, or it is `before`, the one
/// ci init wrote until now (a local project's). The workflow of
/// before, `pondra.yml`, is named and left. Returns the files this step wrote, for the `git add` that follows.
fn write_workflow(root: &Path, name: &str, ours: &str, before: &str, force: bool) -> Result<Vec<PathBuf>> {
    let dir = root.join(".github/workflows");
    let path = dir.join(format!("pondra-{name}.yml"));
    let shown = format!(".github/workflows/pondra-{name}.yml");
    let there = match std::fs::read_to_string(&path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e).with_context(|| path.display().to_string()),
    };
    let mut touched = vec![];
    match there {
        Some(text) if text == ours => say(&format!("✓ {shown} (as it was)\n")),
        Some(text) if !force && !same_workflow(&text, before) => say(&format!("• kept {shown}: yours differs (--force writes ours)\n")),
        _ => {
            std::fs::create_dir_all(&dir)?;
            std::fs::write(&path, ours)?;
            say(&format!("✓ {shown}\n"));
            touched.push(path.clone());
        }
    }
    if dir.join("pondra.yml").exists() {
        say("• .github/workflows/pondra.yml is from before the workflow carried the project's name: both would run, so remove it once it has nothing of yours\n");
    }
    Ok(touched)
}

/// The Git root the workflow goes under, and the project's folder relative to it ("" at the root, or with no Git yet).
pub(crate) fn layout(dir: &Path) -> (PathBuf, String) {
    match (git_text(dir, &["rev-parse", "--show-toplevel"]), git_text(dir, &["rev-parse", "--show-prefix"])) {
        (Some(top), Some(sub)) => (PathBuf::from(top), sub.trim_end_matches('/').to_string()),
        _ => (dir.to_path_buf(), String::new()),
    }
}

/// What git in `dir` prints for `args`, when it succeeds (its trailing newline dropped; "" is an answer too).
fn git_text(dir: &Path, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new("git").arg("-C").arg(dir).args(args).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim_end().to_string())
}

/// `path` as the folder the person runs this from names it: a relative path `git add` takes there.
fn from_here(path: &Path) -> String {
    let (Ok(here), Some(folder), Some(file)) = (std::env::current_dir().and_then(|d| d.canonicalize()), path.parent(), path.file_name()) else {
        return path.display().to_string();
    };
    let Ok(folder) = folder.canonicalize() else { return path.display().to_string() };
    let there = folder.join(file);
    let common = here.components().zip(there.components()).take_while(|(a, b)| a == b).count();
    let mut parts = vec!["..".to_string(); here.components().count() - common];
    parts.extend(there.components().skip(common).map(|c| c.as_os_str().to_string_lossy().into_owned()));
    parts.join("/")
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

/// The CI tokens one `ci init` made, each for the secret of its name; None is a token this run didn't make (its user
/// keeps the one it has, `--rotate` makes new ones).
#[derive(Default)]
struct Tokens {
    dev: Option<String>,  // the pull requests' secret: ci_pr_{p}, on the server branches are made on (a repository secret)
    test: Option<String>, // the test secret: ci_test_{p}, on test's server (the test environment's)
    prod: Option<String>, // the prod secret: ci_prod_{p}, for the prod environment
}

/// One `ci init` run: whether to rotate, the tokens made so far (a failure still prints them), the servers that don't attach
/// their base yet, the users of the old names that the servers hold, and what was said about each user.
struct Run {
    rotate: bool,
    tokens: Tokens,
    waiting: Vec<Waiting>,
    before: Vec<String>,
    said: Vec<String>,
    granted: Vec<String>, // (the schemas a pull request's clone may take: `pr_schemas`)
}

/// The schemas CI may clone for a pull request (C), sorted: those the project's SQL names that the base has, and `public` always
/// (every author of a pull request may read them). Named but not granted: a schema the base lacks, which a pull request that
/// uses it fails on. A view or materialized view in a granted schema that reads one outside the set is named too: it fails in a
/// pull request, and naming the grant is how to allow it (its rows would be the other schema's).
async fn pr_schemas(at: &Where, toml: &Toml, dir: &Path) -> Result<Vec<String>> {
    let base = base_of(toml, BRANCH).unwrap_or_else(|| "prod".into());
    let home = node(at, toml, &base).await?;
    let there: Vec<String> = home.sql("SHOW SCHEMAS").await?.as_array().map(|r| r.iter().filter_map(|x| x["name"].as_str().map(str::to_string)).collect()).unwrap_or_default();
    let files: Vec<(String, String)> = crate::project::files(dir)?.into_iter().filter(|(p, _)| p.ends_with(".sql")).collect();
    let named = crate::apply::named_in(&files)?;
    let user = ci_user_of(toml, "pr")?;
    let mut granted: std::collections::BTreeSet<String> = named.iter().filter(|n| there.contains(n)).cloned().collect();
    granted.insert(crate::text::PUBLIC.to_string());
    let not_made: Vec<&String> = named.iter().filter(|n| !there.contains(n) && n.as_str() != crate::text::PUBLIC).collect();
    if !not_made.is_empty() {
        say(&format!("• {} named by the project, but {base} has no such schema: not granted to {user}, so a pull request that uses {} fails (make it in {base}, then ci init again)\n", list(&not_made.iter().map(|s| s.to_string()).collect::<Vec<_>>()), if not_made.len() == 1 { "it" } else { "them" }));
    }
    // (a view of the base's, in a schema granted, that reads one outside the set: the base's own, not a file's, since a project's
    // files name every schema they read, so `granted` holds it already)
    for o in home.get("/objects").await?["objects"].as_array().cloned().unwrap_or_default() {
        let (kind, schema, name, sql) = (o["kind"].as_str().unwrap_or_default(), o["schema"].as_str().unwrap_or_default(), o["name"].as_str().unwrap_or_default(), o["sql"].as_str().unwrap_or_default());
        if !(kind == "view" || kind == "materialized view") || !granted.contains(schema) {
            continue;
        }
        let reads: Vec<String> = crate::apply::named_in(&[(name.to_string(), sql.to_string())])?.into_iter().filter(|s| !granted.contains(s) && there.contains(s)).collect();
        for s in reads {
            say(&format!("• {schema}.{name} reads {s}, which CI may not clone: it fails in pull requests. To allow it: GRANT CLONE ON SCHEMA {s} TO {user} (run on {base})\n"));
        }
    }
    Ok(granted.into_iter().collect())
}

/// A list of names as prose: `a`, `a and b`, `a, b and c`.
fn list(names: &[String]) -> String {
    match names.len() {
        0 => String::new(),
        1 => names[0].clone(),
        n => format!("{} and {}", names[..n - 1].join(", "), names[n - 1]),
    }
}

/// CI's clone of the base's schemas for `user` (C) on `node`, the base's server: each granted schema's CLONE, and SELECT, since a
/// table its maker may not read comes without rows (ADR-162), the new ones first,
/// then the REVOKEs of what it held and may not any more: a schema that is gone too (REVOKE takes one that is gone, and a
/// schema made again under that name would otherwise be readable), and CLONE ON DATABASE, which a pull request may not hold
/// here. A branch made before keeps what it had (said).
async fn grant_clones(node: &Node, db: &str, user: &str, granted: &[String]) -> Result<()> {
    let held = node.sql(&format!("SELECT privilege, on_kind, on_name FROM pondra.grants WHERE grantee = '{user}' AND privilege IN ('CLONE', 'SELECT')")).await?;
    let rows = held.as_array().cloned().unwrap_or_default();
    let whole = rows.iter().any(|r| r["privilege"] == "CLONE" && r["on_kind"] == "database");
    let mut gone = vec![];
    for p in ["CLONE", "SELECT"] {
        let held: Vec<String> = rows.iter().filter(|r| r["privilege"] == p && r["on_kind"] == "schema").filter_map(|r| r["on_name"].as_str().map(str::to_string)).collect();
        for s in granted.iter().filter(|s| !held.contains(s)) {
            node.sql(&format!("GRANT {p} ON SCHEMA {} TO {user}", crate::objects::ident(s))).await?;
        }
        gone.extend(held.into_iter().filter(|s| !granted.contains(s)).map(|s| format!("REVOKE {p} ON SCHEMA {} FROM {user}", crate::objects::ident(&s))));
    }
    for revoke in gone {
        node.sql(&revoke).await?;
    }
    if whole {
        node.sql(&format!("REVOKE CLONE ON DATABASE {db} FROM {user}")).await?;
        say(&format!("• open pull requests' databases keep all of {db} until they are made again\n"));
    }
    say(&format!("✓ {user} may clone {} (public always, all of it): every author of a pull request may read them\n", list(granted)));
    Ok(())
}

/// What a stage's user came to on its server: the token made (None: kept), or the server doesn't attach its base yet.
enum Made {
    On(Option<String>),
    Waiting,
}

/// The project's name as CI's users, secret, environments and workflow file carry it, spelled as a database's: refused when
/// pondra.toml has none.
pub(crate) fn project_name(toml: &Toml) -> Result<String> {
    ensure!(!toml.project.name.is_empty(), "pondra.toml's [project] name is empty: CI's users carry it");
    Ok(database(&toml.project.name))
}

/// Whether pondra.toml asks for an approval on prod (`[env.prod] approval = true`): its plans wait for one in Pondra.
fn prod_approves(toml: &Toml) -> bool {
    toml.env.get("prod").is_some_and(|e| e.approval)
}

/// The user CI signs in as at one stage (`pr`, `test`, `prod`): `ci_{stage}_{p}`, p the project's database name. The stage
/// comes first, so project `sales`'s test user is never project `sales_test`'s.
pub(crate) fn ci_user_of(toml: &Toml, stage: &str) -> Result<String> {
    Ok(format!("ci_{stage}_{}", project_name(toml)?))
}

/// The repository's secret of the pull requests' token: every project of a repository shares its secrets, so it has the
/// project's name (`PONDRA_DEV_TOKEN_SALES`).
fn dev_secret(name: &str) -> String {
    format!("PONDRA_DEV_TOKEN_{}", name.to_uppercase())
}

/// Steps 3 and 4: the users CI signs in as, `ci_prod_{p}` for prod, `ci_pr_{p}` on the server branches are made on (it may
/// clone the database branches start from, `[branch]`'s clone, prod unless it says), and `ci_test_{p}` on test's server
/// (it may clone test's base, `[env.test] clone`, makes test, and applies to it when it is protected (E6)). Test's user is
/// never the pull requests' one, even on the branches' server: that token is in every pull request's job, and the user that
/// makes a database owns it. A user with a token named `github` keeps it unless `--rotate`. A server that doesn't attach the
/// base yet, or attaches it from where it no longer is (a failover moved it), gets no user: its notice (step 4) says what to
/// run there, and ci init again after that.
async fn ci_users(at: &Where, toml: &Toml, run: &mut Run) -> Result<()> {
    let prod = node(at, toml, "prod").await?;
    let prod_user = ci_user_of(toml, "prod")?;
    run.before.extend(old_users(&prod).await?);
    run.tokens.prod = ci_user(&prod, &prod_user, run.rotate).await?;
    prod.sql(&format!("GRANT APPLY ON DATABASE {} TO {prod_user}", database_of(toml, "prod"))).await?;
    run.said.push(format!("{prod_user} on {}", server_name(toml, "prod", &prod.base)));
    let mut stages = vec![(BRANCH, ci_user_of(toml, "pr")?)];
    if toml.env.contains_key("test") {
        stages.push(("test", ci_user_of(toml, "test")?));
    }
    for (env, user) in stages {
        match ci_on(at, toml, env, &user, run).await? {
            Made::Waiting => {}
            Made::On(token) => {
                match env {
                    BRANCH => run.tokens.dev = token,
                    _ => run.tokens.test = token,
                }
                run.said.push(format!("{user} on {}", server_name(toml, env, &prod.base)));
            }
        }
    }
    say(&format!("✓ users: {}\n", run.said.join(", ")));
    for w in &run.waiting {
        link(at, toml, w, &run.granted).await?;
    }
    // (the old names: a database of theirs is theirs until someone drops it, and the names still sign in)
    let mut old = std::mem::take(&mut run.before);
    old.sort();
    old.dedup();
    if !old.is_empty() {
        let list = match old.len() {
            1 => old[0].clone(),
            _ => format!("{} and {}", old[..old.len() - 1].join(", "), old[old.len() - 1]),
        };
        let drops = old.iter().map(|u| format!("DROP USER {u}")).collect::<Vec<_>>().join("; ");
        say(&format!(
            "• {list} {} from before CI's users carried the project. Until you run {drops} (and gh secret delete PONDRA_DEV_TOKEN), every pull request can still clone all of {}. Databases they made (test, open pull requests') stay theirs: drop each once, CI makes it again. Keep them if another project here still uses them.\n",
            if old.len() == 1 { "is" } else { "are" },
            database_of(toml, "prod"),
        ));
    }
    Ok(())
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

/// Makes `user` for stage `env` (dev's branches' or test's) and gives back its token (`Made::On`, None when it keeps one).
/// The user is made on its base's server, where it may clone (CLONE on the base, T9), and that token is the one CI signs in
/// with: `apply` asks the base for the clone every time, and a database made from it copies its users, token included. A
/// stage that is there was cloned before, so it holds the users its base had then: a token made now is not in it, and
/// until an admin drops it, CI's sign-in there is refused. That is said, and nothing is made on the stage's database except
/// APPLY for a protected one that knows the user (E6). A server that doesn't attach that base, or attaches it from where it
/// no longer is, gets no user: it is named in `run.waiting` for step 4.
async fn ci_on(at: &Where, toml: &Toml, env: &str, user: &str, run: &mut Run) -> Result<Made> {
    let base = base_of(toml, env);
    let n = match &base {
        Some(b) => maker(at, toml, env, b).await?,
        None => node(at, toml, env).await?,
    };
    run.before.extend(old_users(&n).await?);
    // (on another server than its base's: that server reads the base where it is, as `maker` goes)
    if let Some(b) = base.as_ref().filter(|b| server_of(toml, env).is_some_and(|s| server_of(toml, b).as_deref() != Some(s.as_str()))) {
        let home = node(at, toml, b).await?;
        let db = database_of(toml, b);
        let (here, there) = (location(&n, &db).await?, location(&home, &db).await?);
        if here.is_none() || here != there {
            let server = server_name(toml, env, &home.base);
            if !run.waiting.iter().any(|w| w.server == server && w.base == *b) {
                run.waiting.push(Waiting { server, base: b.clone(), stale: here });
            }
            return Ok(Made::Waiting);
        }
    }
    let token = ci_user(&n, user, run.rotate).await?;
    if let Some(b) = &base {
        let across = server_of(toml, env).is_some_and(|s| server_of(toml, b).as_deref() != Some(s.as_str()));
        match env == BRANCH && !across {
            // (a pull request's clone takes the schemas its project names, not all of the base: `grant_clones`)
            true => grant_clones(&n, &database_of(toml, b), user, &run.granted).await?,
            // (on the branches' server, across from the base: CLONE ON DATABASE there means all the link may, `link`)
            false => {
                n.sql(&format!("GRANT CLONE ON DATABASE {} TO {user}", database_of(toml, b))).await?;
                match across {
                    true if env == BRANCH || server_of(toml, env) != server_of(toml, BRANCH) => linked(at, toml, b, &link_user(&server_name(toml, env, "")), &run.granted).await?,
                    true => {} // (the branches' server: said once)
                    false => drop(n.sql(&format!("GRANT SELECT ON ALL TABLES TO {user}")).await?), // (test is made of all its rows)
                }
            }
        }
    }
    let db = database_of(toml, env);
    if env != BRANCH && location(&n, &db).await?.is_some() {
        let on = node(at, toml, env).await?;
        let knows = on.sql(&format!("SELECT name FROM pondra.users WHERE name = '{user}'")).await?.as_array().is_some_and(|r| !r.is_empty());
        if run.rotate && env == "test" {
            say(&format!("• {db} keeps the token it was made with: an admin runs DROP DATABASE {db}, and CI's next run makes it again with the new one\n"));
        }
        match knows {
            true if toml.env.get(env).is_some_and(|e| e.protected) => {
                on.sql(&format!("GRANT APPLY ON DATABASE {db} TO {user}")).await?;
            }
            true => {}
            false => say(&format!("• {db} was cloned before {user} existed: an admin runs DROP DATABASE {db}, and CI's next run makes it again\n")),
        }
    }
    Ok(Made::On(token))
}

/// Says what to grant the link user `link` of a server that attached `base` before a clone's rows went by SELECT (ADR-162): until
/// then the branches made there come without rows. A link made now has it (`link`).
async fn linked(at: &Where, toml: &Toml, base: &str, link: &str, granted: &[String]) -> Result<()> {
    let home = node(at, toml, base).await?;
    let held = home.sql(&format!("SELECT privilege, on_kind, on_name FROM pondra.grants WHERE grantee = '{link}' AND privilege IN ('CLONE', 'SELECT')")).await?;
    let (clones, held): (Vec<Value>, Vec<Value>) = held.as_array().cloned().unwrap_or_default().into_iter().partition(|r| r["privilege"] == "CLONE");
    // (no CLONE: the server attached the base with a token of the admin's own choosing, and the clone's notice names its user)
    if clones.is_empty() || held.iter().any(|r| r["on_kind"] == "lake") {
        return Ok(());
    }
    let missing: Vec<String> = granted.iter().filter(|s| !held.iter().any(|r| r["on_kind"] == "schema" && r["on_name"] == s.as_str())).map(|s| format!("GRANT SELECT ON SCHEMA {} TO {link};", crate::objects::ident(s))).collect();
    if !missing.is_empty() {
        say(&format!("• {link} may clone {base}, but not read all of it, so branches made with it have tables without rows. Run on {base}: {}\n", missing.join(" ")));
    }
    Ok(())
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

/// Makes `user` on `node` if it isn't there. Its token named `github` is made when it has none, or with `rotate` in place of
/// the one it has (dropped first). Without `rotate`, a user that has its token keeps it: None, and that is said.
async fn ci_user(node: &Node, user: &str, rotate: bool) -> Result<Option<String>> {
    node.sql(&format!("CREATE USER IF NOT EXISTS {user}")).await?;
    let held = node.sql(&format!("SELECT tokens FROM pondra.users WHERE name = '{user}'")).await?;
    let named = held.as_array().and_then(|r| r.first()).and_then(|r| r["tokens"].as_str()).is_some_and(|t| t.split(", ").any(|n| n == "github"));
    if named && !rotate {
        say(&format!("• {user} keeps its token (pondra ci init --rotate makes new ones)\n"));
        return Ok(None);
    }
    if named {
        node.sql(&format!("DROP TOKEN github FOR USER {user}")).await?;
    }
    let made = node.sql(&format!("CREATE TOKEN github FOR USER {user}")).await?;
    Ok(Some(made["token"].as_str().context("CREATE TOKEN gave no token")?.to_string()))
}

/// The users of the old names (`ci`, `ci_test`, `ci_prod`: from before CI's users carried the project) that `node` holds.
async fn old_users(node: &Node) -> Result<Vec<String>> {
    let rows = node.sql("SELECT name FROM pondra.users WHERE name IN ('ci', 'ci_test', 'ci_prod')").await?;
    Ok(rows.as_array().map(|r| r.iter().filter_map(|x| x["name"].as_str().map(str::to_string)).collect()).unwrap_or_default())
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
async fn link(at: &Where, toml: &Toml, w: &Waiting, granted: &[String]) -> Result<()> {
    let home = node(at, toml, &w.base).await?;
    let db = database_of(toml, &w.base);
    let user = link_user(&w.server);
    let token = ci_user(&home, &user, true).await?.context("a link's token is always made")?;
    // (the link's schemas are added to, never revoked: other projects on this server use the same link. Not CLONE ON DATABASE:
    // the branches' server's pull requests may clone only what this link may, `grant_clones`)
    for s in granted {
        for p in ["CLONE", "SELECT"] {
            home.sql(&format!("GRANT {p} ON SCHEMA {} TO {user}", crate::objects::ident(s))).await?; // (SELECT: its rows come, ADR-162)
        }
    }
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
/// host's CI, in words that host's CI understands. A token this run didn't make isn't printed: its secret stays as it is.
fn shown(tokens: &Tokens, toml: &Toml, github: bool) {
    let name = project_name(toml).unwrap_or_default(); // (refused by `init` before anything changed)
    let dev = dev_secret(&name);
    let gate = if prod_approves(toml) { "prod's plan is approved in Pondra" } else { "prod with required reviewers" };
    let all: Vec<String> = [(dev.as_str(), &tokens.dev), ("PONDRA_TEST_TOKEN", &tokens.test), ("PONDRA_PROD_TOKEN", &tokens.prod)]
        .into_iter()
        .filter_map(|(secret, token)| token.as_ref().map(|t| format!("{secret}={t}")))
        .collect();
    if all.is_empty() {
        return;
    }
    match github {
        true => {
            say(&format!("• add these to GitHub (shown once): {}\n", all.join(" ")));
            say(&format!("  {dev} as a repository secret; each other one as the secret of its environment (Settings → Environments → {name}-test, → {name}-prod), each limited to the main branch (Deployment branches and tags), {gate}\n"));
        }
        false => {
            say(&format!("• store these as your CI's secrets (shown once): {}\n", all.join(" ")));
            say(&format!("  {dev} for every job; PONDRA_TEST_TOKEN and PONDRA_PROD_TOKEN only for jobs of main, PONDRA_PROD_TOKEN only once a person has approved the release\n"));
        }
    }
}

/// Step 5: GitHub's secrets and environments, set through gh (each value on gh's standard input), as far as the
/// repository's plan offers them (`offers`). The repository's secret is the pull requests' alone, named for the project.
/// Test's and prod's tokens are their environments' secrets (`{name}-test`, `{name}-prod`), and both environments take jobs
/// of `main` only (a deployment branch policy): a pull request runs its own head's workflow with the repository's secrets,
/// and could otherwise name either environment. Prod's is reviewed by `--approvers`' team or the person running this, and
/// once two people can push, not by whoever started the job (T11). A token this run didn't make leaves its secret as it is;
/// the environment itself is still set. Whatever doesn't take effect is named, and a token gh didn't take is printed once (T8).
fn github(dir: &Path, gh_at: &GitHub, toml: &Toml, tokens: &Tokens) -> Result<()> {
    let repo = &gh_at.repo;
    let name = project_name(toml)?;
    let approved = prod_approves(toml); // (its approval is in Pondra: GitHub asks nobody, one approval not two)
    let dev = dev_secret(&name);
    let prod_env = format!("{name}-prod");
    let mut unplaced: Vec<String> = vec![]; // (NAME=value, each a token gh didn't take)
    let mut missing: Vec<String> = vec![]; // (what didn't take effect)
    let mut placed: Vec<String> = vec![];
    let mut failed: Option<anyhow::Error> = None;
    if let Some(t) = &tokens.dev {
        match gh(dir, &["secret", "set", dev.as_str()], Some(t.as_str())) {
            Ok(_) => placed.push(dev.clone()),
            Err(e) => {
                unplaced.push(format!("{dev}={t}"));
                failed = Some(e);
            }
        }
    }
    // (each environment: its name in GitHub, its secret, and the token this run made for it, if it made one)
    let mut envs: Vec<(String, &str, Option<&str>)> = vec![];
    if toml.env.contains_key("test") {
        envs.push((format!("{name}-test"), "PONDRA_TEST_TOKEN", tokens.test.as_deref()));
    }
    envs.push((prod_env.clone(), "PONDRA_PROD_TOKEN", tokens.prod.as_deref()));
    for (env, secret, value) in &envs {
        if !gh_at.envs || failed.is_some() {
            if let Some(v) = value {
                unplaced.push(format!("{secret}={v}"));
            }
            continue;
        }
        let reviewers = (*env == prod_env && gh_at.reviewers && !approved).then_some(&gh_at.approvers[..]);
        let set = || -> Result<()> {
            gh(dir, &["api", "-X", "PUT", &format!("repos/{repo}/environments/{env}"), "--input", "-"], Some(environment(reviewers, gh_at.writers).as_str()))?;
            let policies = format!("repos/{repo}/environments/{env}/deployment-branch-policies");
            let named = gh(dir, &["api", policies.as_str(), "-q", ".branch_policies[].name"], None)?;
            if !named.lines().any(|n| n.trim() == "main") {
                // (once: ci init again finds main named already)
                gh(dir, &["api", "-X", "POST", policies.as_str(), "--input", "-"], Some(r#"{"name":"main","type":"branch"}"#))?;
            }
            if let Some(v) = value {
                gh(dir, &["secret", "set", secret, "--env", env], Some(v))?;
            }
            Ok(())
        };
        match set() {
            Ok(()) if value.is_some() => placed.push(format!("{secret} (in {env})")),
            Ok(()) => {}
            Err(e) => {
                if let Some(v) = value {
                    unplaced.push(format!("{secret}={v}"));
                }
                missing.push(format!("the {env} environment ({e:#})"));
                failed = Some(e);
            }
        }
    }
    let mut name_plan = gh_at.plan.chars();
    let plan = name_plan.next().map_or("this plan".to_string(), |c| format!("GitHub {}{}", c.to_uppercase(), name_plan.as_str())); // (GitHub Free)
    if !gh_at.envs {
        missing.push(format!("environments: {plan} keeps them for public repositories (Pro, Team or Enterprise for a private one), so test's and prod's tokens aren't in GitHub: store each where only main's jobs read it, prod's behind an approval"));
    } else if !gh_at.reviewers && !approved && failed.is_none() {
        missing.push(format!("prod's required reviewers: {plan} keeps them for public repositories (Enterprise for a private one), so a merge's prod job runs without an approval in GitHub"));
    }
    if !placed.is_empty() {
        // (the dev token is the repository's, for every job; an environment's for main's jobs alone)
        let (every, main): (Vec<&String>, Vec<&String>) = placed.iter().partition(|p| !p.contains(" (in "));
        let reviewed = match (placed.iter().any(|p| p.starts_with("PONDRA_PROD_TOKEN")) && gh_at.reviewers && !approved, gh_at.approvers.first().and_then(|a| a["type"].as_str())) {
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
pub(crate) fn gh(dir: &Path, args: &[&str], input: Option<&str>) -> Result<String> {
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
    fn a_projects_users_never_meet_another_s() {
        let toml = |name: &str| Toml { project: crate::envs::Section { name: name.into(), ..Default::default() }, ..Default::default() };
        let (sales, sales_test) = (toml("sales"), toml("sales_test"));
        assert_eq!(ci_user_of(&sales, "test").unwrap(), "ci_test_sales");
        assert_eq!(ci_user_of(&sales, "pr").unwrap(), "ci_pr_sales");
        assert_eq!(ci_user_of(&sales_test, "prod").unwrap(), "ci_prod_sales_test");
        // the stage comes first: project sales's test user is not sales_test's prod one, nor its test one
        assert_ne!(ci_user_of(&sales, "test").unwrap(), ci_user_of(&sales_test, "test").unwrap());
        assert_eq!(dev_secret(&project_name(&toml("Sales Team")).unwrap()), "PONDRA_DEV_TOKEN_SALES_TEAM");
        let err = ci_user_of(&toml(""), "prod").unwrap_err();
        assert_eq!(format!("{err:#}"), "pondra.toml's [project] name is empty: CI's users carry it");
    }

    #[test]
    fn the_workflow_is_named_for_its_project_and_folder() {
        let flat = workflow("sales", "0.0.0", "", true);
        assert!(flat.starts_with("# Pondra (pondra ci init)") && flat.contains("\nname: pondra sales\n"), "{flat}");
        assert!(flat.contains("concurrency: pondra-sales-${{") && flat.contains("environment: sales-test") && flat.contains("environment: sales-prod"));
        assert!(flat.contains("secrets.PONDRA_DEV_TOKEN_SALES") && !flat.contains("defaults:") && !flat.contains("paths:"), "{flat}");
        assert!(flat.contains("    needs: test\n") && flat.contains("      - run: pondra ci release prod\n"), "{flat}");
        // the jobs only call the program: no apply, no diff, no shell script of approvals
        assert!(flat.contains("      - run: pondra ci pull-request ${{ github.event.number }}\n"), "{flat}");
        assert!(flat.contains("      - run: pondra ci pull-request ${{ github.event.number }} --closed\n"), "{flat}");
        assert!(flat.contains("run: pondra ci release test\n") && !flat.contains("pondra apply") && !flat.contains("pondra diff") && !flat.contains("code=$?"), "{flat}");
        // no test job: prod has no `needs`, and the test job is not there
        let bare = workflow("sales", "0.0.0", "", false);
        assert!(!bare.contains("needs:") && !bare.contains("  test:") && !bare.contains("sales-test"), "{bare}");
        assert!(bare.contains("    if: github.event_name == 'push'\n") && !bare.contains("needs.test"), "{bare}");
        // a folder under the Git root: its jobs run there, and the workflow runs only for its changes, both triggers
        let sub = workflow("sales", "0.0.0", "shops/eu", true);
        assert!(sub.contains("defaults:\n  run:\n    working-directory: shops/eu\n"), "{sub}");
        assert_eq!(sub.matches("paths: [\"shops/eu/**\"]").count(), 2, "{sub}");
    }

    #[test]
    fn a_stage_that_waits_stops_the_stages_after_it() {
        let flow = workflow("sales", "0.0.0", "", true);
        // the test job's release step names its outputs; prod waits for test's, which says it waits
        assert!(flow.contains("    outputs:\n      waiting: ${{ steps.release.outputs.waiting }}\n"), "{flow}");
        assert!(flow.contains("      - id: release\n        run: pondra ci release test\n"), "{flow}");
        assert!(flow.contains("  prod:\n    if: github.event_name == 'push' && needs.test.outputs.waiting != 'true'\n    needs: test\n"), "{flow}");
        // without a test job there is nothing to wait for
        let bare = workflow("sales", "0.0.0", "", false);
        assert!(!bare.contains("outputs:") && !bare.contains("needs.test"), "{bare}");
    }

    #[test]
    fn a_pull_request_s_job_holds_no_token_of_test_or_prod() {
        let flow = workflow("sales", "0.0.0", "", true);
        // A job is its header's line and the more deeply indented lines under it.
        let jobs = |name: &str| {
            let head = format!("  {name}:");
            flow.lines().skip_while(|l| *l != head).skip(1).take_while(|l| l.starts_with("    ")).collect::<Vec<_>>().join("\n")
        };
        let (pr, closed, test, prod) = (jobs("pull-request"), jobs("closed"), jobs("test"), jobs("prod"));
        assert!(pr.contains("secrets.PONDRA_DEV_TOKEN") && closed.contains("secrets.PONDRA_DEV_TOKEN"), "{flow}");
        // the pull request's job may comment and nothing more; its GitHub token is the job's own (ADR-204, Security)
        assert!(pr.contains("pull-requests: write") && pr.contains("GH_TOKEN: ${{ github.token }}") && !closed.contains("pull-requests"), "{pr}");
        assert!(!pr.contains("PONDRA_TEST_TOKEN") && !pr.contains("PONDRA_PROD_TOKEN"), "{pr}");
        assert!(test.contains("environment: sales-test") && test.contains("secrets.PONDRA_TEST_TOKEN"), "test's token is its environment's: {test}");
        assert!(prod.contains("environment: sales-prod") && prod.contains("secrets.PONDRA_PROD_TOKEN"), "{prod}");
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
