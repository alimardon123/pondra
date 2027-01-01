//! Git folders (ADR-060 §8): a folder of the workspace (`files/<folder>/`) paired with a branch of a
//! GitHub repository, so the console can commit to it and open pull requests. The node talks to the
//! host's REST API itself: no `git` program is needed, so it runs in the distroless image and as a
//! Windows service. The folder's record (`.pondra-git.json`) names the repository, the branch, the
//! commit the folder matches and each file's git blob id as of that commit. A blob id is git's own
//! (SHA-1 of `blob <size>\0` and the bytes), so local changes come from the folder's files and the
//! record alone, with no network.

use pondra_base::sorts::Sorts;
use crate::ext;
use crate::files::{APPLIES, VERSIONS};
use crate::lake_files::under_files;
use crate::answer::Answer;
use crate::routines::Who;
use crate::app::App;
use crate::store::{missing, Changed, Lake};
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::sql::sqlparser::ast::FunctionArg;
use futures::TryStreamExt;
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const RECORD: &str = ".pondra-git.json";

/// A Git folder's record: what it is paired with, and each file's blob id as of its commit.
#[derive(Serialize, Deserialize, Clone, Default)]
struct Record {
    repository: String,
    branch: String,
    commit: String,
    files: BTreeMap<String, String>,
    /// The tag its files were checked out at (`git_checkout('sales', tag => 'v1.4.0')`): its commit, which no commit or
    /// pull moves. None on a branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tag: Option<String>,
}

// ---------------------------------------------------------------- the host

/// What the procedures ask of Git itself, which every host and a bare repository have (layer 1 of three: review pick
/// ezs1207/Z8). Each call is one or two REST requests (`GitHub`); a plain Git remote would answer the same.
#[async_trait::async_trait]
pub trait Git: Send + Sync {
    async fn default_branch(&self) -> Result<String>;
    /// The commit a branch points at; None when the repository has no such branch.
    async fn head(&self, branch: &str) -> Result<Option<String>>;
    /// The commit a tag names (an annotated tag's own commit); None when the repository has no such tag.
    async fn tag(&self, name: &str) -> Result<Option<String>>;
    /// Every file of a commit: path → blob id.
    async fn files(&self, commit: &str) -> Result<BTreeMap<String, String>>;
    async fn blob(&self, id: &str) -> Result<Vec<u8>>;
    /// A commit on top of `parent` that writes or (None) deletes each path, moved onto `branch`.
    /// None when the branch moved on since `parent` (GitHub's refusal to fast-forward).
    async fn commit_on(&self, branch: &str, parent: &str, message: &str, changes: &[(String, Option<Vec<u8>>)]) -> Result<Option<String>>;
    async fn make_branch(&self, name: &str, commit: &str) -> Result<()>;
}

/// What only a host offers beside Git (layer 3, Z8): one small entry per host, and optional, so a repository a host
/// offers none for still checks out, commits and pulls.
#[async_trait::async_trait]
pub trait Extras: Send + Sync {
    /// Opens a pull request; its number and its web address.
    async fn pull_request(&self, title: &str, head: &str, base: &str, body: &str) -> Result<(u64, String)>;
}

/// A repository as the procedures reach it: Git, and its host's extras where it has them.
pub trait Host: Git {
    fn extras(&self) -> Option<&dyn Extras> { None }
}

/// The host a provider's repositories are reached through: one arm per provider. `http`: the client it is reached with.
pub fn host(provider: &str, repository: &str, token: &str, http: reqwest::Client) -> Result<Box<dyn Host>> {
    match provider {
        "github" => Ok(Box::new(GitHub::new(repository, token, http)?)),
        "gitlab" => bail!(crate::codes::coded("0A000", "GitLab isn't spoken to yet: use PROVIDER 'github'")),
        other => bail!(crate::codes::coded("0A000", format!("{other} isn't spoken to yet: use PROVIDER 'github'"))),
    }
}

/// GitHub's REST API for one repository, with a token of its own.
pub struct GitHub {
    api: String,
    repo: String,
    token: String,
    http: reqwest::Client,
}

impl GitHub {
    fn new(repository: &str, token: &str, http: reqwest::Client) -> Result<Self> {
        let (api, repo) = api_of(repository)?;
        Ok(Self { api, repo, token: token.to_string(), http })
    }

    /// One request under the repository's path: GitHub's status and its JSON answer.
    async fn send(&self, method: Method, path: &str, body: Option<Value>) -> Result<(StatusCode, Value)> {
        let url = format!("{}/repos/{}{path}", self.api, self.repo);
        let mut req = crate::net::timeout(self.http.request(method, url.as_str()), std::time::Duration::from_secs(60)).bearer_auth(&self.token).header("accept", "application/vnd.github+json").header("user-agent", "pondra").header("x-github-api-version", "2022-11-28");
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = crate::fetch::send(req).await.with_context(|| format!("reaching GitHub at {}", self.api))?;
        let status = resp.status();
        let text = resp.text().await?;
        Ok((status, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }

    /// A request that must succeed.
    async fn ok(&self, what: &str, method: Method, path: &str, body: Option<Value>) -> Result<Value> {
        let (status, v) = self.send(method, path, body).await?;
        if !status.is_success() {
            return Err(refused(status, &v, what));
        }
        Ok(v)
    }

    async fn tree_of(&self, commit: &str, what: &str) -> Result<String> {
        let c = self.ok(what, Method::GET, &format!("/git/commits/{commit}"), None).await?;
        Ok(c["tree"]["sha"].as_str().context("GitHub: a commit without its tree")?.to_string())
    }

    async fn put_blob(&self, bytes: &[u8]) -> Result<String> {
        let body = json!({"content": B64.encode(bytes), "encoding": "base64"});
        let v = self.ok(&format!("writing a blob to {}", self.repo), Method::POST, "/git/blobs", Some(body)).await?;
        Ok(v["sha"].as_str().context("GitHub: a blob without its id")?.to_string())
    }
}

/// GitHub's refusal in its own words: `GitHub: 401 Bad credentials (reading main of acme/sales)`.
fn refused(status: StatusCode, v: &Value, what: &str) -> anyhow::Error {
    let code = match status.as_u16() {
        401 | 403 => "42501", // (insufficient_privilege: the token's)
        404 => "42704",
        409 | 422 => "55000", // (a branch that moved, a pull request that is there)
        _ => "58030",
    };
    crate::codes::coded(code, format!("GitHub: {} {} ({what})", status.as_u16(), v["message"].as_str().or(status.canonical_reason()).unwrap_or("no answer")))
}

impl Host for GitHub {
    fn extras(&self) -> Option<&dyn Extras> { Some(self) }
}

#[async_trait::async_trait]
impl Git for GitHub {
    async fn default_branch(&self) -> Result<String> {
        let v = self.ok(&format!("reading {}", self.repo), Method::GET, "", None).await?;
        Ok(v["default_branch"].as_str().context("GitHub: a repository without a default branch")?.to_string())
    }

    async fn head(&self, branch: &str) -> Result<Option<String>> {
        let (status, v) = self.send(Method::GET, &format!("/git/ref/heads/{branch}"), None).await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(refused(status, &v, &format!("reading {branch} of {}", self.repo)));
        }
        Ok(v["object"]["sha"].as_str().map(String::from))
    }

    async fn tag(&self, name: &str) -> Result<Option<String>> {
        let (status, v) = self.send(Method::GET, &format!("/git/ref/tags/{name}"), None).await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let what = format!("reading the tag {name} of {}", self.repo);
        if !status.is_success() {
            return Err(refused(status, &v, &what));
        }
        let sha = v["object"]["sha"].as_str().context("GitHub: a tag without its object")?;
        if v["object"]["type"] != "tag" {
            return Ok(Some(sha.to_string()));
        }
        // (an annotated tag names a tag object, which names the commit)
        let t = self.ok(&what, Method::GET, &format!("/git/tags/{sha}"), None).await?;
        Ok(t["object"]["sha"].as_str().map(String::from))
    }

    async fn files(&self, commit: &str) -> Result<BTreeMap<String, String>> {
        let what = format!("reading {commit} of {}", self.repo);
        let tree = self.tree_of(commit, &what).await?;
        let t = self.ok(&what, Method::GET, &format!("/git/trees/{tree}?recursive=1"), None).await?;
        ensure!(t["truncated"] != true, crate::codes::coded("54000", format!("GitHub: {} is too big to list in one answer", self.repo)));
        Ok(t["tree"].as_array().into_iter().flatten().filter(|e| e["type"] == "blob").filter_map(|e| Some((e["path"].as_str()?.to_string(), e["sha"].as_str()?.to_string()))).collect())
    }

    async fn blob(&self, id: &str) -> Result<Vec<u8>> {
        let v = self.ok(&format!("reading a blob of {}", self.repo), Method::GET, &format!("/git/blobs/{id}"), None).await?;
        let text: String = v["content"].as_str().context("GitHub: a blob without content")?.split_whitespace().collect(); // (GitHub wraps its base64)
        Ok(B64.decode(text)?)
    }

    async fn commit_on(&self, branch: &str, parent: &str, message: &str, changes: &[(String, Option<Vec<u8>>)]) -> Result<Option<String>> {
        let what = format!("committing to {branch} of {}", self.repo);
        let mut tree = vec![];
        for (path, bytes) in changes {
            let sha = match bytes {
                Some(b) => Some(self.put_blob(b).await?),
                None => None, // (a deleted path: `sha` null removes it from the tree)
            };
            tree.push(json!({"path": path, "mode": "100644", "type": "blob", "sha": sha}));
        }
        let base = self.tree_of(parent, &what).await?;
        let t = self.ok(&what, Method::POST, "/git/trees", Some(json!({"base_tree": base, "tree": tree}))).await?;
        let c = self.ok(&what, Method::POST, "/git/commits", Some(json!({"message": message, "tree": t["sha"], "parents": [parent]}))).await?;
        let commit = c["sha"].as_str().context("GitHub: a commit without its id")?.to_string();
        let (status, v) = self.send(Method::PATCH, &format!("/git/refs/heads/{branch}"), Some(json!({"sha": commit, "force": false}))).await?;
        match status.as_u16() {
            200..=299 => Ok(Some(commit)),
            422 => Ok(None), // (not a fast-forward: the branch moved on)
            _ => Err(refused(status, &v, &what)),
        }
    }

    async fn make_branch(&self, name: &str, commit: &str) -> Result<()> {
        let body = json!({"ref": format!("refs/heads/{name}"), "sha": commit});
        self.ok(&format!("making {name} in {}", self.repo), Method::POST, "/git/refs", Some(body)).await.map(drop)
    }
}

#[async_trait::async_trait]
impl Extras for GitHub {
    async fn pull_request(&self, title: &str, head: &str, base: &str, body: &str) -> Result<(u64, String)> {
        let b = json!({"title": title, "head": head, "base": base, "body": body});
        let v = self.ok(&format!("opening a pull request in {}", self.repo), Method::POST, "/pulls", Some(b)).await?;
        Ok((v["number"].as_u64().context("GitHub: a pull request without its number")?, v["html_url"].as_str().unwrap_or_default().to_string()))
    }
}

/// A repository URL as it is kept: no trailing `/`, no `.git`.
fn normal(url: &str) -> String {
    let u = url.trim().trim_end_matches('/');
    u.strip_suffix(".git").unwrap_or(u).trim_end_matches('/').to_string()
}

/// A repository URL as its API's base and `owner/repo`: github.com's API is at api.github.com,
/// another host's (GitHub Enterprise) at its `/api/v3`. A token goes only over https, or to this machine.
/// The URL is checked as written (no `..`, no user part), since a secret's SCOPE is matched against it.
fn api_of(url: &str) -> Result<(String, String)> {
    let url = normal(url);
    let usage = "a repository's URL: https://github.com/owner/repo";
    let (scheme, rest) = url.split_once("://").context(usage)?;
    let (site, repo) = rest.split_once('/').context(usage)?;
    let parts: Vec<&str> = repo.split('/').collect();
    let named = |p: &&str| clean(p) && p.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c));
    ensure!(parts.len() == 2 && parts.iter().all(named) && site.chars().all(|c| c.is_ascii_alphanumeric() || ".-:[]".contains(c)), "{url}: {usage}");
    let host = site.rsplit_once(':').filter(|(_, port)| port.chars().all(|c| c.is_ascii_digit())).map_or(site, |(h, _)| h);
    ensure!(scheme == "https" || (scheme == "http" && matches!(host, "127.0.0.1" | "localhost" | "[::1]")), crate::codes::coded("22023", format!("a git token goes over https only: {url}")));
    let api = match site {
        "github.com" => "https://api.github.com".to_string(),
        _ => format!("{scheme}://{site}/api/v3"),
    };
    Ok((api, repo.to_string()))
}

/// A relative path with no empty, `.` or `..` part.
fn clean(path: &str) -> bool { path.split('/').all(|p| !p.is_empty() && p != "." && p != "..") }

// ---------------------------------------------------------------- the secret

/// A repository's git secret: the one named, else the one whose SCOPE is the longest covering the
/// repository; either must be one the caller may use (USAGE) and must cover it, so a token goes only
/// where an admin said it may. Returns the secret's name, its token and its provider.
pub async fn git_token(lake: &Lake, repository: &str, name: Option<&str>, scope: &crate::rights::Scope) -> Result<(String, String, String)> {
    let all = ext::list(lake).await?;
    let mut covering: Vec<(&String, usize)> = all.iter().filter(|(n, s)| s.kind == "git" && ext::usable(n, s, scope)).filter_map(|(n, s)| {
        s.scope.as_deref().filter(|scope| within(scope, repository)).map(|scope| (n, scope.trim_end_matches('/').len()))
    }).collect();
    covering.order_by_key(|(_, len)| std::cmp::Reverse(*len));
    let name = match name {
        Some(n) => {
            ensure!(covering.iter().any(|(m, _)| *m == n), crate::codes::coded("42501", format!("git secret {n} doesn't cover {repository} for you: its SCOPE must, and you need USAGE on it")));
            n.to_string()
        }
        None => {
            let Some(&(best, len)) = covering.first() else {
                bail!(crate::codes::coded("42704", format!("no git secret covers {repository}: an admin makes one (CREATE SECRET name (TYPE git, TOKEN '…', SCOPE '{repository}')) and grants USAGE on it")));
            };
            let tied: Vec<&String> = covering.iter().filter(|(_, l)| *l == len).map(|(n, _)| *n).collect();
            ensure!(tied.len() == 1, crate::codes::coded("22023", format!("{} and {} cover {repository} alike: say which: secret => '…'", tied[0], tied[1])));
            best.clone()
        }
    };
    let values = ext::reveal(lake, &name, scope).await?;
    let token = values.get("token").cloned().ok_or_else(|| crate::codes::coded("42704", format!("git secret {name} has no TOKEN")))?;
    let provider = values.get("provider").cloned().unwrap_or_else(|| "github".into());
    Ok((name, token, provider))
}

/// Whether a scope covers a URL: the same, or below it at a `/` (`…/acme` covers `…/acme/sales`, not `…/acme-x`).
fn within(scope: &str, url: &str) -> bool {
    let scope = scope.trim_end_matches('/');
    url == scope || url.starts_with(&format!("{scope}/"))
}

async fn host_for(lake: &Lake, repository: &str, secret: Option<&str>, scope: &crate::rights::Scope) -> Result<Box<dyn Host>> {
    let (_, token, provider) = git_token(lake, repository, secret, scope).await?;
    // (a service the admin named: a git secret's token goes only where its SCOPE, an admin's, says)
    host(&provider, repository, &token, lake.node.net.client(crate::net::Policy::ENDPOINT))
}

// ---------------------------------------------------------------- the folder

/// git's id of a blob: SHA-1 of `blob <size>\0` and the bytes (what `git hash-object` prints).
pub fn blob_id(bytes: &[u8]) -> String {
    crate::text::hex(&crate::crypto::sha1(&[format!("blob {}\0", bytes.len()).as_bytes(), bytes]))
}

/// `'sales'` or `'files/sales'`: the folder of the workspace it names. The workspace itself, and the
/// folders the platform keeps (versions, deploys), are refused.
pub fn folder_of(name: &str) -> Result<String> {
    let raw = name.trim().trim_matches('/');
    ensure!(!raw.is_empty() && raw != "files" && clean(raw), "{name}: a folder of the workspace ('sales'), not the workspace itself");
    let folder = under_files(raw)?;
    ensure!(![VERSIONS, APPLIES].iter().any(|d| format!("{folder}/").starts_with(d)), crate::codes::coded("55000", format!("{name}: the workspace keeps its own versions and deploys there")));
    Ok(folder)
}

fn short(folder: &str) -> &str { folder.strip_prefix("files/").unwrap_or(folder) }

/// The name a user's file was put under, from where the store keeps it (`store::file_place`): `a%23b.sql` is `a#b.sql`, and `%C3%A9.sql`,
/// put before 12-22, `é.sql`.
fn put_as(kept: &str) -> String {
    let name = percent_encoding::percent_decode_str(kept).decode_utf8_lossy();
    match [crate::store::file_place(&name), object_store::path::Path::from(&*name)].iter().any(|p| p.as_ref() == kept) {
        true => name.into_owned(),
        false => kept.to_string(),
    }
}

/// The folder's files (paths relative to it, `/`), the record left out.
async fn listed(lake: &Lake, folder: &str) -> Result<Vec<String>> {
    let prefix = format!("{folder}/");
    let all: Vec<object_store::ObjectMeta> = lake.store.list(Some(&crate::store::file_place(&prefix))).try_collect().await?;
    Ok(all.into_iter().filter_map(|o| put_as(o.location.as_ref()).strip_prefix(prefix.as_str()).map(String::from)).filter(|p| p != RECORD).collect())
}

/// Each of the folder's files' blob ids, as they are now.
async fn ids_of(lake: &Lake, folder: &str) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    for path in listed(lake, folder).await? {
        let (bytes, _) = lake.file(&format!("{folder}/{path}")).await?;
        out.insert(path, blob_id(&bytes));
    }
    Ok(out)
}

/// The record and the version it was read at (None: not a Git folder).
async fn record_of(lake: &Lake, folder: &str) -> Result<Option<(Record, String)>> {
    match lake.file(&format!("{folder}/{RECORD}")).await {
        Ok((bytes, version)) => Ok(Some((serde_json::from_slice(&bytes).with_context(|| format!("{folder}/{RECORD} doesn't read"))?, version))),
        Err(e) if missing(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The commit a Git folder's files are of, with `-dirty` at its end when they changed since (as `project.rs`'s
/// `commit()` marks an apply's): None when the folder isn't a Git folder. The commit is the folder's own record's, so
/// an apply names what the folder was checked out at, not what a caller says.
pub(crate) async fn commit_of(lake: &Lake, folder: &str) -> Result<Option<String>> {
    let Some((record, _)) = record_of(lake, folder).await? else { return Ok(None) };
    let dirty = !changes(&record.files, &ids_of(lake, folder).await?).is_empty();
    Ok(Some(if dirty { format!("{}-dirty", record.commit) } else { record.commit }))
}

async fn need_record(lake: &Lake, folder: &str) -> Result<(Record, String)> {
    record_of(lake, folder).await?.ok_or_else(|| crate::codes::coded("55000", format!("{folder} is not a Git folder: CALL git_checkout('{}', repository => …, branch => …) first", short(folder))))
}

/// Which paths differ from the record (`added`, `modified`, `deleted`), by path.
fn changes(recorded: &BTreeMap<String, String>, here: &BTreeMap<String, String>) -> Vec<(String, &'static str)> {
    let mut out: Vec<(String, &'static str)> = here.iter().filter_map(|(p, id)| match recorded.get(p) {
        None => Some((p.clone(), "added")),
        Some(old) => (old != id).then(|| (p.clone(), "modified")),
    }).collect();
    out.extend(recorded.keys().filter(|p| !here.contains_key(*p)).map(|p| (p.clone(), "deleted")));
    out.sort();
    out
}

/// `pondra.git_status`'s and `CALL git_status`'s rows: path, change, branch, commit.
async fn status(lake: &Lake, folder: &str) -> Result<Vec<[String; 4]>> {
    let (record, _) = need_record(lake, folder).await?;
    let here = ids_of(lake, folder).await?;
    let at = record.tag.as_ref().map_or_else(|| record.branch.clone(), |t| format!("tags/{t}")); // (a tag's checkout: where it is, as git describes it)
    Ok(changes(&record.files, &here).into_iter().map(|(p, c)| [p, c.to_string(), at.clone(), record.commit.clone()]).collect())
}

/// The rows as a batch of four string columns (empty, with its columns, when there are none).
fn batch(rows: &[[String; 4]]) -> Result<RecordBatch> {
    let col = |i: usize| Arc::new(rows.iter().map(|r| Some(r[i].as_str())).collect::<StringArray>()) as ArrayRef;
    Ok(RecordBatch::try_from_iter([("path", col(0)), ("change", col(1)), ("branch", col(2)), ("commit", col(3))])?)
}

/// `pondra.git_status('sales')` in a query: the folder's rows, put in its place where SQL comes in
/// (as `workspace::parameters_in` puts a file's parameters).
pub async fn status_in(lake: &Lake, sql: &str) -> Result<Option<String>> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    if !crate::text::contains_ci(sql, "git_status") { // (one automaton's read: a bulk INSERT's text is long)
        return Ok(None);
    }
    let calls = crate::find::calls_of(sql, "git_status");
    if calls.is_empty() {
        return Ok(None); // (the text as it was: a bulk INSERT's isn't copied)
    }
    let mut out = String::new();
    let mut last = 0;
    for (at, args) in calls {
        let [Token::SingleQuotedString(folder)] = &args[..] else {
            return Err(crate::codes::coded("42601", "pondra.git_status('folder'): the folder, in quotes"));
        };
        let rows = status(lake, &folder_of(folder)?).await?;
        out.push_str(&sql[last..at.start]);
        out.push_str(&values(&rows));
        last = at.end;
    }
    out.push_str(&sql[last..]);
    Ok(Some(out))
}

/// The rows as a subquery of VALUES; with none, its columns and no rows.
fn values(rows: &[[String; 4]]) -> String {
    let lit = |s: &str| format!("CAST('{}' AS VARCHAR)", s.replace('\'', "''"));
    let none = "CAST(NULL AS VARCHAR)";
    let body = match rows.is_empty() {
        true => format!("({none}, {none}, {none}, {none})"),
        false => rows.iter().map(|r| format!("({})", r.iter().map(|s| lit(s)).collect::<Vec<_>>().join(", "))).collect::<Vec<_>>().join(", "),
    };
    let only = if rows.is_empty() { " WHERE false" } else { "" };
    format!("(SELECT * FROM (VALUES {body}) AS git_status(path, change, branch, commit){only})")
}

// ---------------------------------------------------------------- writing the folder

/// Keep a save as a version (`files::keep`), by `by` (the caller's name): one that can't be kept is said, not failed.
async fn kept(lake: &Lake, path: &str, bytes: &bytes::Bytes, by: &str) {
    if let Err(e) = crate::files::keep(lake, path, bytes, by).await {
        eprintln!("{path}: saved, but not kept as a version: {e:#}");
    }
}

/// Save a workspace file as `PUT /files` does: over its version when it exists, kept as a version.
async fn save(lake: &Lake, path: &str, bytes: Vec<u8>, by: &str, scope: &crate::rights::Scope) -> Result<()> {
    let bytes = bytes::Bytes::from(bytes); // (shared by the save and its version, not copied for each)
    let version = match lake.version(path).await {
        Ok(v) => lake.replace(path, bytes.clone(), &v).await?,
        Err(e) if missing(&e) => {
            lake.put(path, bytes.clone()).await?;
            lake.version(path).await?
        }
        Err(e) => return Err(e),
    };
    kept(lake, path, &bytes, by).await;
    crate::file_uses::saved_quietly(lake, path, &bytes, &version, scope).await;
    Ok(())
}

/// Save the record over the version it was read at (`read_at`), so two commits of one folder at
/// once can't both record. The first record of a folder is made new (`None`).
async fn save_record(lake: &Lake, folder: &str, record: &Record, read_at: Option<&str>, by: &str) -> Result<()> {
    let path = format!("{folder}/{RECORD}");
    let bytes = bytes::Bytes::from(serde_json::to_vec_pretty(record)?);
    let written = match read_at {
        Some(v) => lake.replace(&path, bytes.clone(), v).await.map(drop),
        None => lake.put(&path, bytes.clone()).await,
    };
    if let Err(e) = &written {
        ensure!(!e.is::<Changed>(), crate::codes::coded("40001", format!("{folder} changed while it was committed: try again")));
    }
    written?;
    kept(lake, &path, &bytes, by).await;
    Ok(())
}

/// Make the folder's files match `to`, given it matched `from`: the files that differ are written,
/// those `to` lacks are removed. A repository's own record is refused, never written over.
async fn move_files(lake: &Lake, host: &dyn Host, folder: &str, from: &BTreeMap<String, String>, to: &BTreeMap<String, String>, by: &str, scope: &crate::rights::Scope) -> Result<()> {
    ensure!(!to.contains_key(RECORD), "the repository has a file named {RECORD}: the folder's own record");
    if let Some(p) = to.keys().find(|p| !clean(p)) {
        bail!("the repository names a file outside its folder: {p}");
    }
    for (path, id) in to.iter().filter(|(p, id)| from.get(*p) != Some(*id)) {
        save(lake, &format!("{folder}/{path}"), host.blob(id.as_str()).await?, by, scope).await?;
    }
    for path in from.keys().filter(|p| !to.contains_key(*p)) {
        let path = format!("{folder}/{path}");
        match lake.remove_file(&path).await {
            Err(e) if !missing(&e) => return Err(e),
            _ => crate::file_uses::removed(lake, &path).await, // (gone, or already gone: deleted here too)
        }
    }
    Ok(())
}

/// Up to five paths, by name: `a.sql, b.sql and 3 more`.
fn names(changed: &[(String, &str)]) -> String {
    let mut s = changed.iter().take(5).map(|(p, _)| p.as_str()).collect::<Vec<_>>().join(", ");
    if changed.len() > 5 {
        s += &format!(" and {} more", changed.len() - 5);
    }
    s
}

fn moved_on(record: &Record, folder: &str) -> String {
    format!("{} moved on since {} (the folder's commit): git_pull('{}') first", record.branch, record.commit.get(..7).unwrap_or(record.commit.as_str()), short(folder))
}

/// A branch's name as git allows it and a URL names it: parts of letters, digits and `- _ .`, none
/// starting with `.`, joined by `/`.
fn branch_ok(b: &str) -> bool { !b.contains("..") && b.split('/').all(|p| !p.is_empty() && !p.starts_with('.') && p.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))) }

/// A procedure's text argument, if it was given.
fn text(v: &Value, key: &str) -> Option<String> { v[key].as_str().map(String::from) }

/// `paths => ['a.sql']` (a list, or one path as text).
fn paths_of(v: &Value) -> Option<Vec<String>> {
    match &v["paths"] {
        Value::Array(a) => Some(a.iter().filter_map(|p| p.as_str().map(String::from)).collect()),
        Value::String(s) => Some(vec![s.clone()]),
        _ => None,
    }
}

// ---------------------------------------------------------------- the procedures

/// `CALL git_checkout('sales', …)` and the other four: Pondra's own procedures (`routines::OwnProcedures`).
pub const PROCEDURES: crate::routines::OwnProcedure = crate::routines::OwnProcedure {
    names: crate::routines::GIT_NAMES,
    reserved: "git_checkout, git_status, git_commit, git_pull and git_pull_request are Pondra's own procedures (CALL git_commit('sales', 'message'))",
    call: |app, name, args, who, _, _| Box::pin(call(app, name, args, who)),
    start: None,
};

/// The named arguments each procedure takes (`secret` is every one's).
fn named_by(verb: &str) -> &'static [&'static str] {
    match verb {
        "git_checkout" => &["repository", "branch", "tag", "secret"],
        "git_commit" => &["message", "paths", "secret"],
        "git_pull_request" => &["title", "base", "body", "secret"],
        _ => &["secret"],
    }
}

/// Runs one of the five as its caller: the folder by position, the rest by name (`git_commit`'s
/// message may come second, as in `git_commit('sales', 'Discounts by channel')`).
pub async fn call(app: &App, name: &str, args: &[FunctionArg], who: Who) -> Result<Answer> {
    let lower = name.to_ascii_lowercase();
    let verb = lower.rsplit('.').next().unwrap_or_default();
    let a = crate::text::own_args(name, args)?;
    let given = &a.given;
    let message_second = verb == "git_commit";
    ensure!(given.len() == 1 || (message_second && given.len() == 2), crate::codes::coded("42601", format!("{name}('sales'{}): the folder by position, the rest by name", if message_second { ", 'message'" } else { "" })));
    if let Some((n, _)) = a.named.iter().find(|(n, _)| !named_by(verb).contains(&n.as_str())) {
        bail!(crate::codes::coded("42601", format!("{name} has no {n}: by name it takes {}", named_by(verb).join(", "))));
    }
    let mut select = vec![format!("CAST(({}) AS VARCHAR) AS folder", crate::text::print(given[0]))];
    if given.len() == 2 {
        select.push(format!("CAST(({}) AS VARCHAR) AS message", crate::text::print(given[1])));
    }
    select.extend(a.named.iter().map(|(n, e)| format!("({}) AS {n}", crate::text::print(*e))));
    let rows = app.query(&format!("SELECT {}", select.join(", ")), None, &who.scope).await?;
    let v = crate::apply::rows_json(&rows, 1)?.into_iter().next().unwrap_or_default();
    let folder = folder_of(v["folder"].as_str().unwrap_or_default())?;
    if verb != "git_status" {
        crate::rights::may(&who.asker(), crate::rights::Action::Write, crate::rights::Object::Lake)?; // (the workspace's files)
    }
    let (lake, secret) = (&app.lake, text(&v, "secret"));
    Ok(match verb {
        "git_status" => Answer::rows(vec![batch(&status(lake, &folder).await?)?]),
        "git_checkout" => Answer::done(checkout(&Maker { app, who: &who }, &folder, &v, secret).await?),
        "git_commit" => Answer::done(commit(lake, &folder, &v, secret, who.name(), &who.scope).await?),
        "git_pull" => Answer::done(pull(lake, &folder, secret, who.name(), &who.scope).await?),
        _ => Answer::done(pull_request(lake, &folder, &v, secret, &who.scope).await?),
    })
}

/// Who checks a folder out: the node, and the caller, whose rights read the repository and make a branch's database.
struct Maker<'a> {
    app: &'a App,
    who: &'a Who,
}

impl Maker<'_> {
    /// The database a checkout of `branch` goes with (W24: every door ends in the same pair, files on a Git branch and a
    /// database branch), made before any file moves as `pondra branch` makes it (`envs::branch_database`): `CREATE
    /// DATABASE IF NOT EXISTS name CLONE from`, run as the caller, whose rights decide. None for a folder that is no
    /// project's (`toml`, the pondra.toml it will hold: none, or one that doesn't parse, which `CALL plan` names) and for a
    /// name that is no branch's (git's main lines, prod and the declared environments, which an apply changes).
    /// (The answer's `notice` when the folder's pondra.toml can't be read: the checkout goes on without a database, and says why.)
    async fn branch_database(&self, folder: &str, toml: Option<Vec<u8>>, branch: &str) -> Result<(Option<String>, Option<String>)> {
        let (toml, notice) = match toml {
            None => (None, None),
            Some(bytes) => match String::from_utf8(bytes).map_err(anyhow::Error::from).and_then(|t| crate::envs::read(&t)) {
                Ok(t) => (Some(t), None),
                Err(e) => (None, Some(format!("{folder}'s pondra.toml isn't read, so {branch} made no database: {e:#}"))),
            },
        };
        // (a pondra.toml with no server is a server's project here: this node is its place, and holds its prod. But not where the
        // node is the project's own `lake/`: its branches are folders beside that one, which `pondra branch` makes, ADR-206)
        let local = toml.as_ref().is_some_and(|t| t.local) && crate::ddl::lake_name(&self.app.lake) == crate::envs::LOCAL_DB;
        let toml = toml.map(|t| crate::envs::Toml { local: false, ..t });
        let Some((db, from)) = toml.and_then(|t| crate::envs::branch_database(&t, branch)) else { return Ok((None, notice)) };
        if local {
            // (a project with no server makes its branch's database where `lake/` is, with `pondra branch`: a checkout has no such folder)
            return Ok((None, Some(format!("{branch} made no database: pondra branch {branch} makes it (a project with no server)"))));
        }
        let sql = crate::envs::made_from(&db, &from, None);
        let req = crate::routines::Request { sql: sql.clone(), ..Default::default() };
        Box::pin(crate::statement::run_rows(self.app, req, crate::statement::How::NONE, self.who.clone()))
            .await
            .with_context(|| format!("{folder} is left as it was: the branch {branch} goes with the database {db}, made by {sql}"))?;
        Ok((Some(db), notice))
    }
}

/// The pondra.toml a commit's files hold, from the repository: what a checkout of it will put in the folder.
async fn toml_of(host: &dyn Host, files: &BTreeMap<String, String>) -> Result<Option<Vec<u8>>> {
    match files.get("pondra.toml") {
        Some(id) => Ok(Some(host.blob(id).await?)),
        None => Ok(None),
    }
}

/// `git_checkout`: the first checkout of a folder, or (a Git folder) its switch to another branch, or to a tag's files.
async fn checkout(maker: &Maker<'_>, folder: &str, v: &Value, secret: Option<String>) -> Result<Value> {
    let (lake, by, scope) = (&maker.app.lake, maker.who.name(), &maker.who.scope);
    let repository = text(v, "repository").map(|r| normal(&r));
    let (branch, tag) = (text(v, "branch"), text(v, "tag"));
    ensure!(branch.is_none() || tag.is_none(), crate::codes::coded("22023", format!("git_checkout('{}', …) takes a branch or a tag, not both", short(folder))));
    for (name, what) in [(&branch, "branch"), (&tag, "tag")] {
        if let Some(n) = name {
            ensure!(branch_ok(n), crate::codes::coded("22023", format!("{n}: a {what}'s name is letters, digits and - _ . /")));
        }
    }
    match record_of(lake, folder).await? {
        None => first(maker, folder, repository, branch, tag, secret).await,
        Some((record, read_at)) => match tag {
            Some(tag) => to_tag(lake, folder, record, &read_at, repository, tag, secret, by, scope).await,
            None => switch(maker, folder, record, &read_at, repository, branch, secret).await,
        },
    }
}

/// A checkout's answer, with the notice that says what was left undone, when there is one.
fn with_notice(mut answer: Value, notice: Option<String>) -> Value {
    if let Some(n) = notice {
        answer["notice"] = json!(n);
    }
    answer
}

/// A tag's commit, or refused by its name.
async fn tagged(host: &dyn Host, repository: &str, tag: &str) -> Result<String> {
    host.tag(tag).await?.ok_or_else(|| crate::codes::coded("42704", format!("{repository} has no tag {tag}")))
}

/// The first checkout: a branch's database (`branch_database`), the branch's files (or the tag's, the branch then the
/// repository's default), then the record (written last).
async fn first(maker: &Maker<'_>, folder: &str, repository: Option<String>, branch: Option<String>, tag: Option<String>, secret: Option<String>) -> Result<Value> {
    let (lake, by, scope) = (&maker.app.lake, maker.who.name(), &maker.who.scope);
    let repository = repository.ok_or_else(|| crate::codes::coded("22023", "the first checkout names its repository: git_checkout('sales', repository => 'https://github.com/acme/sales')"))?;
    ensure!(listed(lake, folder).await?.is_empty(), crate::codes::coded("55000", format!("{folder} holds files already: check a repository out into an empty folder")));
    let host = host_for(lake, &repository, secret.as_deref(), scope).await?;
    let branch = match branch {
        Some(b) => b,
        None => host.default_branch().await?,
    };
    let commit = match &tag {
        Some(t) => tagged(host.as_ref(), &repository, t).await?,
        None => host.head(&branch).await?.ok_or_else(|| crate::codes::coded("42704", format!("{repository} has no branch {branch}")))?,
    };
    let files = host.files(&commit).await?;
    let (database, notice) = match tag {
        Some(_) => (None, None),
        None => maker.branch_database(folder, toml_of(host.as_ref(), &files).await?, &branch).await?,
    };
    move_files(lake, host.as_ref(), folder, &BTreeMap::new(), &files, by, scope).await?;
    let n = files.len();
    let record = Record { repository: repository.clone(), branch: branch.clone(), commit: commit.clone(), files, tag: tag.clone() };
    save_record(lake, folder, &record, None, by).await?;
    Ok(with_notice(match tag {
        Some(tag) => json!({"folder": folder, "repository": repository, "tag": tag, "commit": commit, "files": n}),
        None => json!({"folder": folder, "repository": repository, "branch": branch, "commit": commit, "files": n, "database": database}),
    }, notice))
}

/// A Git folder's checkout of a tag: the tag's files over the folder (refused with local changes, as a branch's are),
/// its record then at the tag's commit, which `git_commit` and `git_pull` leave alone until a branch is checked out.
#[allow(clippy::too_many_arguments)]
async fn to_tag(lake: &Lake, folder: &str, mut record: Record, read_at: &str, repository: Option<String>, tag: String, secret: Option<String>, by: &str, scope: &crate::rights::Scope) -> Result<Value> {
    if let Some(r) = &repository {
        ensure!(*r == record.repository, crate::codes::coded("55000", format!("{folder} is a Git folder of {}: check {r} out into another folder", record.repository)));
    }
    if record.tag.as_deref() == Some(tag.as_str()) {
        return Ok(json!({"folder": folder, "tag": tag, "unchanged": true}));
    }
    let host = host_for(lake, &record.repository, secret.as_deref(), scope).await?;
    let commit = tagged(host.as_ref(), &record.repository, &tag).await?;
    let local = changes(&record.files, &ids_of(lake, folder).await?);
    ensure!(local.is_empty(), crate::codes::coded("55000", format!("{folder} has changes not committed: {}: git_commit them or put them back first", names(&local))));
    let files = host.files(&commit).await?;
    move_files(lake, host.as_ref(), folder, &record.files, &files, by, scope).await?;
    (record.files, record.commit, record.tag) = (files, commit, Some(tag));
    save_record(lake, folder, &record, Some(read_at), by).await?;
    Ok(json!({"folder": folder, "repository": record.repository, "tag": record.tag, "commit": record.commit, "files": record.files.len()}))
}

/// Refused on a folder checked out at a tag: to `what` (commit, pull) needs a branch, and a tag's commit never moves.
fn on_branch(record: &Record, folder: &str, what: &str) -> Result<()> {
    match &record.tag {
        Some(t) => bail!(crate::codes::coded("55000", format!("{folder} is checked out at the tag {t}, not a branch: git_checkout('{}', branch => '…') to {what}", short(folder)))),
        None => Ok(()),
    }
}

/// A Git folder's checkout: the same branch answers unchanged; another repository is refused; another
/// branch is checked out over the folder (refused with local changes), or made at the record's commit
/// when the repository lacks it, the local changes carried over as `git switch -c` does. Either way its database
/// (`branch_database`) is made first, from the pondra.toml the folder will hold.
async fn switch(maker: &Maker<'_>, folder: &str, mut record: Record, read_at: &str, repository: Option<String>, branch: Option<String>, secret: Option<String>) -> Result<Value> {
    let (lake, by, scope) = (&maker.app.lake, maker.who.name(), &maker.who.scope);
    if let Some(r) = &repository {
        ensure!(*r == record.repository, crate::codes::coded("55000", format!("{folder} is a Git folder of {}: check {r} out into another folder", record.repository)));
    }
    let branch = branch.unwrap_or_else(|| record.branch.clone());
    if branch == record.branch && record.tag.is_none() {
        return Ok(json!({"folder": folder, "branch": branch, "unchanged": true}));
    }
    let host = host_for(lake, &record.repository, secret.as_deref(), scope).await?;
    let (made, database, notice) = match host.head(&branch).await? {
        Some(commit) => {
            let local = changes(&record.files, &ids_of(lake, folder).await?);
            ensure!(local.is_empty(), crate::codes::coded("55000", format!("{folder} has changes not committed: {}: git_commit them or put them back first", names(&local))));
            let files = host.files(&commit).await?;
            let (database, notice) = maker.branch_database(folder, toml_of(host.as_ref(), &files).await?, &branch).await?;
            move_files(lake, host.as_ref(), folder, &record.files, &files, by, scope).await?;
            record.files = files;
            record.commit = commit;
            (false, database, notice)
        }
        None => {
            // (the folder's own pondra.toml, local changes and all: what the new branch holds)
            let toml = match lake.file(&format!("{folder}/pondra.toml")).await {
                Ok((bytes, _)) => Some(bytes.to_vec()),
                Err(e) if missing(&e) => None,
                Err(e) => return Err(e),
            };
            let (database, notice) = maker.branch_database(folder, toml, &branch).await?;
            host.make_branch(&branch, &record.commit).await?;
            (true, database, notice)
        }
    };
    (record.branch, record.tag) = (branch, None);
    save_record(lake, folder, &record, Some(read_at), by).await?;
    Ok(with_notice(json!({"folder": folder, "repository": record.repository, "branch": record.branch, "commit": record.commit, "files": record.files.len(), "made": made, "database": database}), notice))
}

/// `git_commit`: the folder's local changes (or only `paths`) on top of the record's commit, moved
/// onto the branch, fast-forward only. The record then holds the new commit and the committed paths' ids.
async fn commit(lake: &Lake, folder: &str, v: &Value, secret: Option<String>, by: &str, scope: &crate::rights::Scope) -> Result<Value> {
    let message = text(v, "message").context("git_commit('sales', 'what changed'): the message")?;
    let (mut record, read_at) = need_record(lake, folder).await?;
    on_branch(&record, folder, "commit")?;
    let local = changes(&record.files, &ids_of(lake, folder).await?);
    let picked = match paths_of(v) {
        None => local,
        Some(paths) => {
            if let Some(p) = paths.iter().find(|p| !local.iter().any(|(q, _)| q == *p)) {
                bail!(crate::codes::coded("22023", format!("{p} isn't changed in {folder}")));
            }
            local.into_iter().filter(|(q, _)| paths.contains(q)).collect()
        }
    };
    ensure!(!picked.is_empty(), crate::codes::coded("55000", format!("nothing to commit in {folder}")));
    let host = host_for(lake, &record.repository, secret.as_deref(), scope).await?;
    let head = host.head(&record.branch).await?.ok_or_else(|| crate::codes::coded("42704", format!("{} has no branch {}", record.repository, record.branch)))?;
    ensure!(head == record.commit, "{}", moved_on(&record, folder));
    let mut blobs = vec![];
    for (path, change) in picked {
        let bytes = match change {
            "deleted" => None,
            _ => Some(lake.file(&format!("{folder}/{path}")).await?.0.to_vec()),
        };
        blobs.push((path, bytes));
    }
    let Some(commit) = host.commit_on(&record.branch, &record.commit, &message, &blobs).await? else {
        bail!("{}", moved_on(&record, folder));
    };
    for (path, bytes) in &blobs {
        match bytes {
            Some(b) => record.files.insert(path.clone(), blob_id(b)),
            None => record.files.remove(path),
        };
    }
    record.commit = commit.clone();
    save_record(lake, folder, &record, Some(&read_at), by).await?;
    Ok(json!({"commit": commit, "files": blobs.len()}))
}

/// `git_pull`: the branch's new commits written into the folder. A path changed both here and on the
/// branch (to different things) is refused by name, and nothing changes.
async fn pull(lake: &Lake, folder: &str, secret: Option<String>, by: &str, scope: &crate::rights::Scope) -> Result<Value> {
    let (mut record, read_at) = need_record(lake, folder).await?;
    on_branch(&record, folder, "pull")?;
    let host = host_for(lake, &record.repository, secret.as_deref(), scope).await?;
    let head = host.head(&record.branch).await?.ok_or_else(|| crate::codes::coded("42704", format!("{} has no branch {}", record.repository, record.branch)))?;
    if head == record.commit {
        return Ok(json!({"pulled": 0}));
    }
    let theirs = host.files(&head).await?;
    let here = ids_of(lake, folder).await?;
    let all: BTreeSet<&String> = record.files.keys().chain(theirs.keys()).collect();
    let (mut pulled, mut clash) = (0, vec![]);
    for p in all {
        let (base, there, mine) = (record.files.get(p), theirs.get(p), here.get(p));
        if base != there {
            pulled += 1;
            if mine != base && mine != there {
                clash.push(p.clone());
            }
        }
    }
    ensure!(clash.is_empty(), crate::codes::coded("55000", format!("changed here and on {}: {}: commit or undo one side, then pull", record.branch, clash.join(", "))));
    move_files(lake, host.as_ref(), folder, &record.files, &theirs, by, scope).await?;
    record.files = theirs;
    record.commit = head.clone();
    save_record(lake, folder, &record, Some(&read_at), by).await?;
    Ok(json!({"pulled": pulled, "commit": head}))
}

/// `git_pull_request`: a pull request from the record's branch into `base` (the repository's default
/// branch by default).
async fn pull_request(lake: &Lake, folder: &str, v: &Value, secret: Option<String>, scope: &crate::rights::Scope) -> Result<Value> {
    let title = text(v, "title").ok_or_else(|| crate::codes::coded("42601", "git_pull_request('sales', title => '…')"))?;
    let (record, _) = need_record(lake, folder).await?;
    on_branch(&record, folder, "open a pull request")?;
    let host = host_for(lake, &record.repository, secret.as_deref(), scope).await?;
    let extras = host.extras().ok_or_else(|| crate::codes::coded("0A000", format!("{}'s host opens no pull requests from here: open it on the host", record.repository)))?;
    let base = match text(v, "base") {
        Some(b) => b,
        None => host.default_branch().await?,
    };
    let body = text(v, "body").unwrap_or_default();
    let (number, url) = extras.pull_request(&title, &record.branch, &base, &body).await?;
    Ok(json!({"number": number, "url": url}))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A listed file has the name it was put under, which the record and the repository have.
    #[test]
    fn a_listed_file_has_the_name_it_was_put_under() {
        for name in ["files/s/a.sql", "files/s/a#b.sql", "files/s/é.sql", "files/s/a b.sql", "files/s/100% done.sql", "files/s/w*?.sql"] {
            assert_eq!(put_as(crate::store::file_place(name).as_ref()), name);
            assert_eq!(put_as(object_store::path::Path::from(name).as_ref()), name, "as it was kept before 12-22");
        }
    }

    #[test]
    fn a_blob_has_gits_id() {
        assert_eq!(blob_id(b"hello\n"), "ce013625030ba8dba906f756967f9e9ca394464a");
    }

    #[test]
    fn a_repository_is_reached_at_its_api() {
        let api = |u: &str| api_of(u).unwrap();
        assert_eq!(api("https://github.com/acme/sales"), ("https://api.github.com".into(), "acme/sales".into()));
        assert_eq!(api("http://127.0.0.1:9990/acme/sales.git/"), ("http://127.0.0.1:9990/api/v3".into(), "acme/sales".into()));
        assert!(api_of("http://github.com/acme/sales").is_err()); // (a token over https only)
        assert!(api_of("https://github.com/acme").is_err());
        assert!(api_of("http://127.0.0.1.evil.com/acme/sales").is_err()); // (this machine by name, not by prefix)
        assert!(api_of("https://github.com/acme/..").is_err());
        assert!(api_of("https://x@github.com/acme/sales").is_err());
        assert_eq!(api("http://[::1]:9990/acme/.github").1, "acme/.github");
    }

    #[test]
    fn a_scope_covers_its_own_repositories_only() {
        assert!(within("https://github.com/acme", "https://github.com/acme/sales"));
        assert!(!within("https://github.com/acme", "https://github.com/acme-x/sales"));
    }

    #[test]
    fn local_changes_are_added_modified_and_deleted() {
        let rec = BTreeMap::from([("a.sql".to_string(), "1".to_string()), ("b.sql".into(), "2".into())]);
        let here = BTreeMap::from([("a.sql".to_string(), "9".to_string()), ("c.sql".into(), "3".into())]);
        assert_eq!(changes(&rec, &here), vec![("a.sql".to_string(), "modified"), ("b.sql".into(), "deleted"), ("c.sql".into(), "added")]);
    }

    #[test]
    fn folders_are_the_workspace_s_own() {
        assert_eq!(folder_of("sales").unwrap(), "files/sales");
        assert_eq!(folder_of("files/sales/").unwrap(), "files/sales");
        assert!(folder_of("files").is_err());
        assert!(folder_of("files/.versions/x").is_err());
        assert!(folder_of("sales/../t").is_err());
    }
}
