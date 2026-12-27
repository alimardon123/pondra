//! An apply's record, as the lake keeps it (ADR-047 §4): each apply by number (`dp/<n>`), the one under way (`dl`), and
//! the environment a database is bound to (`branch::IDENTITY`). The leader keeps them (`ddl::Ddl::Apply`), `pondra.applies`
//! lists them, and a protected database's checks read them (`protect.rs`), with or without the project extension, which
//! makes them (`apply.rs`). The keys keep the old word, deploy: they are the lake's format.

use crate::branch::{Identity, BRANCH_ENV, IDENTITY};
use crate::store::{json, Lake};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::BTreeMap;

pub(crate) const LOCK: &str = "dl"; // (the apply under way: its number and when it last said it was alive. A stored key keeps the old word: the lake's format is its name)

const STALE_MS: u64 = 120_000;

pub(crate) fn record_key(n: u64) -> String { format!("dp/{n:010}") }

/// A plan that waits for an approval (E3): `pa/<id>`, a `Kept`. Its files are one object beside it (`plan_file`).
pub(crate) fn kept_key(id: &str) -> String { format!("pa/{id}") }

/// A kept plan's files: one object, the map of path to text, written before `pa/<id>`. A keep that fails leaves them (the plan may
/// be kept already, by an ask whose answer was lost). The claim that uses the plan deletes them after its commit.
pub(crate) fn plan_file(id: &str) -> String { format!("{}plan-{id}.json", crate::files::APPLIES) }

/// The folder every kept plan's files are in (`plan_file`), as a branch's listing names it.
pub(crate) fn plan_file_prefix() -> &'static str { "files/.deploys/plan-" }

// (stored keys keep the old word, deploy: "dm" and "df" are the lake's format, and a rename must not move them)
/// A migration a project has run: `dm/project/file`, whose value is the time it ran (a number, as before prints).
pub(crate) fn migration_key(project: &str, file: &str) -> String { format!("dm/{project}/{file}") }

/// A migration's print beside its key: its fingerprint as written (no values, no secrets), and whether `capture` recorded it.
pub(crate) fn migration_print_key(project: &str, file: &str) -> String { format!("df/{project}/{file}") }

/// What the lake keeps of a migration's print (`migration_print_key`): `captured` is set when `capture` recorded the file
/// after the others, which the order rule must not count (it would refuse an earlier migration that is still to run).
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub(crate) struct Print {
    pub(crate) print: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) captured: bool,
}

/// A migration a project has run, by its file name (`ran`): when it ran, and its print. None for one that ran before prints
/// were kept, which is never found edited or renamed (invariant 595).
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Ran {
    pub(crate) at_ms: u64,
    pub(crate) print: Option<String>,
    pub(crate) captured: bool,
}

/// Each migration a project has run, by file name, read as `plan` reads an apply's keys: the times (`dm/`) and the prints (`df/`).
pub(crate) async fn ran(lake: &Lake, project: &str) -> Result<BTreeMap<String, Ran>> {
    let times = lake.cat.scan_raw(&format!("dm/{project}/"), &format!("dm/{project}0")).await?;
    let prints = lake.cat.scan_raw(&format!("df/{project}/"), &format!("df/{project}0")).await?;
    let mut out = BTreeMap::new();
    for (k, raw) in times {
        let file = k[4 + project.len()..].to_string(); // (`dm/project/`: the file's name)
        let at_ms: u64 = serde_json::from_slice(&raw)?;
        let print: Option<Print> = match prints.get(&migration_print_key(project, &file)) {
            Some(raw) => Some(serde_json::from_slice(raw)?),
            None => None,
        };
        out.insert(file, Ran { at_ms, print: print.as_ref().map(|p| p.print.clone()), captured: print.is_some_and(|p| p.captured) });
    }
    Ok(out)
}

/// The one rule for a database's environment and project: `asked` (the env an apply names) is bound by the first apply,
/// and refused for another; `project` (the first project that applies) is recorded when none is. An older release bound
/// a branch's database as `dev`: a record with no project may rebind it to `branch`. `Ok(None)`: nothing to change.
/// Pure: `ask` checks it, `keep` binds it under the lock.
pub(crate) fn bind(db: &str, have: Option<&Identity>, asked: Option<&str>, project: Option<&str>, by: &str, now: u64) -> Result<Option<Identity>> {
    let kept = have.and_then(|h| h.env.clone());
    let unbound = have.is_none_or(|h| h.project.is_none());
    let rebind = kept.as_deref() == Some("dev") && asked == Some(BRANCH_ENV) && unbound;
    if let (Some(env), Some(asked)) = (kept.as_deref(), asked) {
        if !env.eq_ignore_ascii_case(asked) && !rebind {
            return Err(crate::codes::coded("42501", format!("permission denied: {db} is {env}'s database (its first apply named it), so an apply here can't name env => '{asked}': apply {asked} to its own database")));
        }
    }
    if kept.is_none() && have.is_some_and(|h| h.not.iter().any(|n| asked.is_some_and(|a| n.eq_ignore_ascii_case(a)))) {
        let asked = asked.unwrap_or_default();
        return Err(crate::codes::coded("42501", format!("permission denied: {db} was cloned from {asked}'s database, so it is never {asked}: apply it as its own environment (a branch's is {BRANCH_ENV}), and {asked} to its own database")));
    }
    let env = match (kept, asked) {
        (Some(_), _) if rebind => Some(BRANCH_ENV.to_string()),
        (Some(env), _) => Some(env),
        (None, asked) => asked.map(str::to_string),
    };
    let project = have.and_then(|h| h.project.clone()).or_else(|| project.map(str::to_string));
    if env.is_none() && project.is_none() {
        return Ok(None);
    }
    if have.is_some_and(|h| h.env == env && h.project == project) {
        return Ok(None);
    }
    let id = have.map_or_else(|| uuid::Uuid::new_v4().simple().to_string(), |h| h.id.clone());
    let not = have.map(|h| h.not.clone()).unwrap_or_default();
    Ok(Some(Identity { id, env, not, project, at_ms: now, by: by.into() }))
}

/// A table as an apply left it: its folder, which a rename keeps, and each live column's stored name
/// with the name SQL gives it (a rename changes only the second). `status.rs` tells renames from
/// drops by them.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Shape {
    pub folder: String,
    pub columns: Vec<(String, String)>, // (stored, SQL's)
}

/// The stage's apply that let an apply through a release path (ADR-136): the stage before, and the record there that passed.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Passed {
    pub env: String,
    pub id: u64,
}

impl Passed {
    /// The words of it, as `pondra.applies` and `pondra approve` show it: `test 12`.
    pub(crate) fn words(&self) -> String { format!("{} {}", self.env, self.id) }
}

/// An apply as it is kept (`dp/<n>`): who, which commit, the plan, each step, the tests.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Record {
    pub n: u64,
    pub project: String,
    #[serde(default)]
    pub env: Option<String>,
    #[serde(default)]
    pub commit: Option<String>,
    pub who: String,
    pub started_ms: u64,
    #[serde(default)]
    pub ended_ms: Option<u64>,
    pub status: String, // running, ok, failed, tests_failed (as pondra.runs': one word each)
    #[serde(default)]
    pub steps: Vec<Value>,
    #[serde(default)]
    pub tests: Vec<Value>,
    #[serde(default)]
    pub error: Option<String>,
    /// Each object it left declared: its fingerprint as written, and as the database has it after.
    #[serde(default)]
    pub objects: BTreeMap<String, (String, String)>,
    /// Each declared table's shape after it (`Shape`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub shapes: BTreeMap<String, Shape>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub new: bool, // (it made a brand-new database: `new_database`)
    /// The plan id the apply showed (`Ask.plan`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    /// What the apply is, as the caller says (`Ask.kind`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The release's tag (`Ask.tag`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// The CI run that sent the apply (`Ask.run`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    /// The change reference, a pull request or ticket (`Ask.change`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    /// Why, in the caller's words: an emergency apply's reason (`Ask.reason`, E10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The plan's full `asked` (`Kept::asked`): a claim on an approval database is the kept plan's only if it matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked: Option<String>,
    /// Nothing to change: every step keeps what is there, so the apply doesn't wait for an approval (E3, g).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nothing: bool,
    /// Who approved the plan and when: set by the approval step, None until then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<Value>,
    /// The files it applied, as one hash (`apply::files_hash`): what a release path compares (ADR-136). Empty for older records.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub files: String,
    /// Its tests ran and passed here (a project with none: true, when they were asked): what the next stage takes (ADR-136).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tested: bool,
    /// The stage's apply it was let through by, when its project has a release path (`released`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed: Option<Passed>,
    /// The release path the project's file named when this apply ran (`[project] release`); None: none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<Vec<String>>,
    /// The schemas the project's file named when this apply ran (`[project] schemas`, ADR-163): its alone, for another's plan.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schemas: Vec<String>,
}

/// A plan that waits for an approval, as the leader keeps it (`pa/<id>`): what the apply asked, whole. `steps` are the plan's
/// steps as JSON, SQL and all; `secrets` the names only (their values are never kept). `approval` is set by `approve`.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Kept {
    pub id: String,
    pub asked: String, // (the full sha256 of what was asked: `apply::asked`)
    pub project: String,
    pub after: u64,
    #[serde(default)]
    pub env: Option<String>,
    #[serde(default)]
    pub commit: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub tag: Option<String>,
    #[serde(default)]
    pub run: Option<String>,
    #[serde(default)]
    pub change: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub prune: bool,
    #[serde(default)]
    pub test: bool,
    #[serde(default)]
    pub steps: Vec<Value>,
    #[serde(default)]
    pub secrets: Vec<String>,
    #[serde(default)]
    pub who: String, // (who asked it: the sign-in's name, as the leader reads it)
    #[serde(default)]
    pub at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<Approval>,
    /// The files' hash, the stage's pass and the release path, as the plan had them (`Record`'s; ADR-136): the claim copies them.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub files: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed: Option<Passed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<Vec<String>>,
}

/// Who approved a kept plan, when, and with what note (`approve`).
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Approval {
    pub by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub at_ms: u64,
}

/// The name an approval or a kept plan is recorded under: the sign-in's, else the role's (as `apply::caller` words it).
pub(crate) fn by_name(by: &crate::auth::Principal) -> String {
    if by.name.is_empty() { format!("{:?}", by.role).to_lowercase() } else { by.name.clone() }
}

/// The apply entries, newest last.
pub(crate) async fn records(lake: &Lake) -> Result<Vec<Record>> { Ok(crate::records::Of::<Record>::new("dp/").all(&lake.cat).await?.into_iter().map(|(_, r)| r).collect()) }

/// Each project's last finished apply (a record that ended `ok` or `tests_failed`): what it left declared.
pub(crate) fn last_finished(all: &[Record]) -> BTreeMap<String, &Record> {
    let mut last = BTreeMap::new();
    for r in all.iter().filter(|r| r.status == "ok" || r.status == "tests_failed") {
        last.insert(r.project.clone(), r);
    }
    last
}

/// Every object a project's last finished apply left declared, by its key (`table sales.orders`),
/// with the project's name. A protected database changes these only by an apply (`protect.rs`).
pub async fn declared(lake: &Lake) -> Result<BTreeMap<String, String>> {
    let all = records(lake).await?;
    Ok(last_finished(&all).into_iter().flat_map(|(project, r)| r.objects.keys().map(move |k| (k.clone(), project.clone()))).collect())
}

pub(crate) fn split_key(k: &str) -> (&str, &str) {
    match k.strip_prefix("materialized view ") {
        Some(n) => ("materialized view", n),
        None => k.split_once(' ').unwrap_or((k, "")),
    }
}

#[derive(Serialize, Deserialize)]
struct Held {
    n: u64,
    alive_ms: u64,
}

/// A migration's entry, as the caller sends it: its key, its print (none from an older node: `dm/` alone), `was` when the file is
/// a rename of one that ran (the old name), and `captured` (`capture` recorded it).
#[derive(Deserialize)]
struct Entry {
    migration: String,
    #[serde(default)]
    print: Option<String>,
    #[serde(default)]
    was: Option<String>,
    #[serde(default)]
    captured: bool,
}

/// Leader: a migration ran (or is recorded, a new database's or a rename's). Its key and print are written in this one commit,
/// the print's key derived from the migration's here, never taken from the caller. A rename (`was`) moves both keys to the new
/// name with the old one's time, and deletes the old keys in the same commit: the old name can't be run again.
async fn migration(lake: &Lake, e: Entry, now: u64) -> Result<Value> {
    let key = e.migration.clone();
    let (project, file) = key[3..].split_once('/').context("a migration's key is dm/project/file")?;
    let mut at = now;
    let mut captured = e.captured;
    let mut gone: Vec<String> = vec![];
    if let Some(was) = e.was.as_deref() {
        ensure!(!was.contains('/') && was != file, "migrations/{file} can only be renamed from another file's name");
        let old = migration_key(project, was);
        let old_print = migration_print_key(project, was);
        if let Some(t) = lake.cat.get::<u64>(&old).await? {
            (at, gone) = (t, vec![old]);
        }
        if let Some(p) = lake.cat.get::<Print>(&old_print).await? {
            captured |= p.captured; // (a file `capture` recorded stays one: the order rule still doesn't count it)
            gone.push(old_print);
        }
    }
    let mut puts = vec![(key.clone(), json(&at))];
    if let Some(print) = e.print {
        puts.push((migration_print_key(project, file), json(&Print { print, captured })));
    }
    lake.cat.commit(puts, &gone).await?;
    Ok(j!({"migration": key}))
}

/// Leader, under the lake's lock: an apply's entry. A claim (`claim`) takes the next number when
/// the newest apply is still `after` and none is under way; else it writes the record, a
/// migration done, or that the apply under way is alive. Its answer names the number `deploy`: nodes send
/// it to one another, so the key keeps the old word. `by` is the sign-in's name (`by_name`): a plan kept or approved is
/// recorded under it, never under a name the JSON says.
pub async fn keep(lake: &Lake, claim: bool, after: u64, record: &[u8], by: &str) -> Result<Value> {
    let now = crate::log::now_ms();
    let v: Value = serde_json::from_slice(record)?;
    if let Some(k) = v.get("kept") {
        return kept(lake, serde_json::from_value(k.clone())?, by, now).await;
    }
    if let Some(a) = v.get("approve") {
        return approve(lake, serde_json::from_value(a.clone())?, by, now).await;
    }
    if v.get("migration").is_some() {
        let e: Entry = serde_json::from_value(v)?;
        ensure!(e.migration.starts_with("dm/"), "not a migration's entry");
        return migration(lake, e, now).await;
    }
    let mut r: Record = serde_json::from_value(v)?;
    if r.status == "alive" {
        lake.cat.commit(vec![(LOCK.into(), json(&Held { n: r.n, alive_ms: now }))], &[]).await?;
        return Ok(j!({"deploy": r.n}));
    }
    if !claim {
        // (the approval is the leader's: what the stored record says stays, whatever the end sent: E3, d)
        r.approval = lake.cat.get::<Record>(&record_key(r.n)).await?.and_then(|s| s.approval);
        let done = r.status != "running";
        let held: Option<Held> = lake.cat.get(LOCK).await?;
        let free: Vec<String> = if done && held.is_some_and(|h| h.n == r.n) { vec![LOCK.into()] } else { vec![] };
        lake.cat.commit(vec![(record_key(r.n), json(&r))], &free).await?;
        return Ok(j!({"deploy": r.n}));
    }
    let all = records(lake).await?;
    let newest = all.last().map_or(0, |r| r.n);
    if let Some(h) = lake.cat.get::<Held>(LOCK).await? {
        ensure!(now.saturating_sub(h.alive_ms) > STALE_MS, "apply {} is under way: wait for it to end", h.n);
    }
    ensure!(newest == after, "apply {newest} ran since that plan: plan again");
    // (a claim on an approval database runs a plan an approver accepted, and takes it: its kept plans all go with it, since
    // each has an older `after` now)
    let kept_plans: Vec<String> = lake.cat.scan_raw("pa/", "pa0").await?.into_keys().collect();
    claim_approval(lake, &mut r, after, &all).await?;
    let mut puts = vec![];
    if let Some(id) = bind(&crate::ddl::lake_name(lake), lake.cat.get::<Identity>(IDENTITY).await?.as_ref(), r.env.as_deref(), Some(&r.project), &r.who, now)? {
        puts.push((IDENTITY.into(), json(&id)));
    }
    for mut old in all.into_iter().filter(|r| r.status == "running") {
        old.status = "stopped".into(); // (its node went before it ended: what it did is done)
        puts.push((record_key(old.n), json(&old)));
    }
    r.n = newest + 1;
    puts.push((record_key(r.n), json(&r)));
    puts.push((LOCK.into(), json(&Held { n: r.n, alive_ms: now })));
    lake.cat.commit(puts, &kept_plans).await?;
    for key in &kept_plans {
        lake.delete(&plan_file(&key[3..])).await; // (best effort: nothing waits on it, and the plan can't be applied again)
    }
    Ok(j!({"deploy": r.n}))
}

/// The leader's check of an apply's claim (E3, A4, b). On an `approval` database the claim runs the kept plan `r.plan` only if
/// an approver accepted it, it is this project's, after the newest apply, and asked the same (`asked`); the record then takes
/// the kept plan's environment, commit, kind, tag, run, change, reason and approval, whatever the caller sent. An emergency and
/// a claim with nothing to change pass: the node that asked decided them (its `kind`, its `nothing`).
async fn claim_approval(lake: &Lake, r: &mut Record, after: u64, all: &[Record]) -> Result<()> {
    if !crate::protect::approval(lake).await? || r.nothing || r.kind.as_deref() == Some("emergency") {
        return Ok(());
    }
    let db = crate::ddl::lake_name(lake);
    let Some(id) = r.plan.clone() else {
        return Err(crate::codes::coded("42501", format!("permission denied: {db} waits for an approval: an apply runs a plan an approver accepted (CALL approve('<plan>') first)")));
    };
    let note = spent(all, &id);
    let kept: Kept = lake.cat.get(&kept_key(&id)).await?.ok_or_else(|| crate::codes::coded("42501", format!("permission denied: plan {id} isn't kept here, so it isn't approved: plan again and approve it{note}")))?;
    let Some(approval) = kept.approval.clone() else {
        return Err(crate::codes::coded("42501", format!("permission denied: plan {id} isn't approved yet: approve it (CALL approve('{id}'))")));
    };
    if kept.project != r.project || kept.after != after || Some(&kept.asked) != r.asked.as_ref() {
        return Err(crate::codes::coded("42501", format!("permission denied: plan {id} isn't this apply (another project, or what was asked differs): plan again")));
    }
    r.env = kept.env;
    r.commit = kept.commit;
    r.kind = kept.kind;
    r.tag = kept.tag;
    r.run = kept.run;
    r.change = kept.change;
    r.reason = kept.reason;
    r.files = kept.files;
    r.passed = kept.passed;
    r.release = kept.release;
    r.approval = Some(serde_json::to_value(approval)?);
    Ok(())
}

/// Said after a refusal or a wait when the newest apply was an approved one that failed or stopped: its plan is spent (its
/// approval went with its claim), and the new plan needs one of its own. Empty otherwise.
pub(crate) fn spent(all: &[Record], id: &str) -> String {
    match all.last() {
        Some(r) if r.approval.is_some() && matches!(r.status.as_str(), "failed" | "stopped") => format!(": the approved plan was started and failed (apply {}): approve the new plan {id} to finish it", r.n),
        _ => String::new(),
    }
}

/// Leader: a plan that waits is kept (E3, A3), as the apply that asked it was: its files are already in `plan_file`. A plan of
/// this id kept already stays as it is, its approval with it. Only while `after` is still the newest apply.
async fn kept(lake: &Lake, mut k: Kept, by: &str, now: u64) -> Result<Value> {
    if lake.cat.get::<Kept>(&kept_key(&k.id)).await?.is_some() {
        return Ok(j!({"kept": k.id}));
    }
    let newest = records(lake).await?.last().map_or(0, |r| r.n);
    ensure!(newest == k.after, crate::codes::coded("55000", format!("apply {newest} ran since that plan: plan again")));
    k.who = by.into();
    k.at_ms = now;
    k.approval = None;
    lake.cat.commit(vec![(kept_key(&k.id), json(&k))], &[]).await?;
    Ok(j!({"kept": k.id}))
}

/// The body of `{"approve": {id, note}}` (the approver is the sign-in's name, `by`).
#[derive(Deserialize)]
struct Approve {
    id: String,
    #[serde(default)]
    note: Option<String>,
}

/// Leader: an approver accepts a kept plan (E3, A4, A5). Refused when no such plan is kept (42704), when an apply came after it
/// (55000: the database changed since that plan), and when its applier may not approve it (`self_approval = false`, 42501).
/// Approved already: unchanged, not an error.
async fn approve(lake: &Lake, a: Approve, by: &str, now: u64) -> Result<Value> {
    let key = kept_key(&a.id);
    let mut k: Kept = lake.cat.get(&key).await?.ok_or_else(|| crate::codes::coded("42704", format!("no plan {} waits for an approval here: plan again", a.id)))?;
    let newest = records(lake).await?.last().map_or(0, |r| r.n);
    ensure!(newest == k.after, crate::codes::coded("55000", "the database changed since that plan: plan again"));
    if k.approval.is_some() {
        return Ok(j!({"approved": a.id, "unchanged": true}));
    }
    let may_self = crate::protect::of(lake).await?.is_none_or(|p| p.self_approval_allowed());
    ensure!(may_self || k.who != by, crate::codes::coded("42501", format!("permission denied: {by} applied this plan, and {} doesn't let an applier approve its own: another approver accepts it", crate::ddl::lake_name(lake))));
    k.approval = Some(Approval { by: by.into(), note: a.note, at_ms: now });
    lake.cat.commit(vec![(key, json(&k))], &[]).await?;
    Ok(j!({"approved": a.id, "by": by}))
}

/// `pondra.applies`: every apply, newest last.
pub async fn table(lake: &Lake) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
    use std::sync::Arc;
    let all = records(lake).await?;
    let s = |f: &dyn Fn(&Record) -> Option<String>| Arc::new(all.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let at = |f: &dyn Fn(&Record) -> Option<u64>| Arc::new(all.iter().map(|r| f(r).map(|ms| ms as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef;
    Ok(datafusion::arrow::array::RecordBatch::try_from_iter(vec![
        ("id", Arc::new(all.iter().map(|r| Some(r.n as i64)).collect::<Int64Array>()) as ArrayRef),
        ("project", s(&|r| Some(r.project.clone()))),
        ("env", s(&|r| r.env.clone())),
        ("commit", s(&|r| r.commit.clone())),
        ("caller", s(&|r| Some(r.who.clone()))),
        ("started", at(&|r| Some(r.started_ms))),
        ("ended", at(&|r| r.ended_ms)),
        ("status", s(&|r| Some(r.status.clone()))),
        ("steps", s(&|r| Some(serde_json::to_string(&r.steps).unwrap_or_default()))),
        ("tests", s(&|r| Some(serde_json::to_string(&r.tests).unwrap_or_default()))),
        ("error", s(&|r| r.error.clone())),
        ("plan", s(&|r| r.plan.clone())),
        ("kind", s(&|r| r.kind.clone())),
        ("tag", s(&|r| r.tag.clone())),
        ("run", s(&|r| r.run.clone())),
        ("change", s(&|r| r.change.clone())),
        ("reason", s(&|r| r.reason.clone())),
        ("approved_by", s(&|r| r.approval.as_ref().and_then(|a| a["by"].as_str().map(String::from)))),
        ("passed", s(&|r| r.passed.as_ref().map(Passed::words))),
        ("files", s(&|r| (!r.files.is_empty()).then(|| r.files.chars().take(12).collect()))),
    ])?)
}

/// `pondra.plans`: each plan kept waiting or approved (E3): its id, project, environment, commit, who asked and when, its steps
/// (as JSON; their SQL only to whoever is shown code), who approved it, when, and the note. Who may read `pondra.applies` may read it.
pub async fn plans(lake: &Lake, scope: &crate::rights::Scope) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, StringArray, TimestampMicrosecondArray};
    use std::sync::Arc;
    let all: Vec<Kept> = crate::records::Of::<Kept>::new("pa/").all(&lake.cat).await?.into_iter().map(|(_, k)| k).collect();
    let steps = |k: &Kept| -> String {
        let shown: Vec<Value> = k.steps.iter().map(|s| match scope.shows_code() {
            true => s.clone(),
            false => {
                let mut s = s.clone();
                s.as_object_mut().map(|o| o.remove("sql"));
                s
            }
        }).collect();
        serde_json::to_string(&shown).unwrap_or_default()
    };
    let s = |f: &dyn Fn(&Kept) -> Option<String>| Arc::new(all.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let at = |f: &dyn Fn(&Kept) -> Option<u64>| Arc::new(all.iter().map(|k| f(k).map(|ms| ms as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef;
    Ok(datafusion::arrow::array::RecordBatch::try_from_iter(vec![
        ("id", s(&|k| Some(k.id.clone()))),
        ("project", s(&|k| Some(k.project.clone()))),
        ("env", s(&|k| k.env.clone())),
        ("commit", s(&|k| k.commit.clone())),
        ("caller", s(&|k| Some(k.who.clone()))),
        ("at", at(&|k| Some(k.at_ms))),
        ("steps", s(&|k| Some(steps(k)))),
        ("approved_by", s(&|k| k.approval.as_ref().map(|a| a.by.clone()))),
        ("approved_at", at(&|k| k.approval.as_ref().map(|a| a.at_ms))),
        ("note", s(&|k| k.approval.as_ref().and_then(|a| a.note.clone()))),
        ("passed", s(&|k| k.passed.as_ref().map(|p| format!("passed {} (apply {})", p.env, p.id)))),
    ])?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_a_database_is_binds_once() {
        let bound = bind("sales", None, Some("prod"), None, "ann", 1).unwrap().unwrap();
        assert!(bind("sales", Some(&bound), Some("prod"), None, "", 0).unwrap().is_none());
        assert!(bind("sales", Some(&bound), Some("PROD"), None, "", 0).unwrap().is_none());
        assert_eq!(crate::codes::of(&bind("sales", Some(&bound), Some("dev"), None, "", 0).err().expect("refused")), "42501");
        assert!(bind("sales", Some(&bound), None, None, "", 0).unwrap().is_none());
        // a clone never takes its base's environment, and is never its base's name; `dev` is a branch's own
        let clone = Identity::of_clone(Some(bound.clone()), "prod", "", 0);
        assert!(clone.not.iter().any(|n| n == "prod") && clone.env.is_none() && clone.id != bound.id);
        assert_eq!(crate::codes::of(&bind("sales_copy", Some(&clone), Some("prod"), None, "", 0).err().expect("refused")), "42501");
        let dev = bind("sales_copy", Some(&clone), Some("branch"), Some("sales"), "", 0).unwrap().unwrap();
        // a branch of that one still binds dev
        let inner = Identity::of_clone(Some(dev), "add_discounts", "", 0);
        assert!(bind("sales_copy", Some(&inner), Some("branch"), None, "", 0).unwrap().is_some());
        assert_eq!(Identity::of_clone(None, "branch", "", 0).not, Vec::<String>::new(), "a base named branch adds nothing");
    }

    /// An old record (no apply fields) still parses; a record with them keeps them and writes only what is set.
    #[test]
    fn a_record_keeps_the_apply_fields() {
        let old: Record = serde_json::from_value(j!({"n": 1, "project": "sales", "who": "ann", "started_ms": 0, "status": "ok"})).unwrap();
        assert!(old.plan.is_none() && old.change.is_none() && old.approval.is_none());
        assert!(serde_json::to_value(&old).unwrap().get("plan").is_none(), "an unset field is not written");
        let r = Record { plan: Some("p1".into()), kind: Some("hotfix".into()), tag: Some("v1.2".into()), run: Some("https://ci.example/1".into()), change: Some("PR 7".into()), reason: Some("prod is down".into()), ..old.clone() };
        let back: Record = serde_json::from_value(serde_json::to_value(&r).unwrap()).unwrap();
        assert_eq!((back.plan.as_deref(), back.kind.as_deref(), back.tag.as_deref()), (Some("p1"), Some("hotfix"), Some("v1.2")));
        assert_eq!((back.run.as_deref(), back.change.as_deref()), (Some("https://ci.example/1"), Some("PR 7")));
        assert_eq!(back.reason.as_deref(), Some("prod is down"), "an emergency's reason (E10)");
    }
}

/// The leader's side of a plan that waits (E3, A4, A5): a kept plan, an approval, and a claim that runs only what was approved.
#[cfg(test)]
mod approval_tests {
    use super::*;

    async fn lake() -> std::sync::Arc<Lake> {
        Lake::open(&format!("memory://approvals-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap()
    }

    /// A kept plan, as a node sends it (`{"kept": …}`), for `project`, after the apply `after`.
    fn kept(id: &str, project: &str, after: u64, asked: &str) -> Vec<u8> {
        json(&j!({"kept": Kept { id: id.into(), asked: asked.into(), project: project.into(), after, env: Some("prod".into()), steps: vec![j!({"mark": "+", "change": "create"})], ..Default::default() }}))
    }

    /// A claim of `plan` by `project` on `after` (what `apply::claim_to_record` sends).
    fn claim(project: &str, plan: &str, asked: &str) -> Record {
        Record { project: project.into(), who: "bo".into(), started_ms: 1, status: "running".into(), plan: Some(plan.into()), asked: Some(asked.into()), ..Default::default() }
    }

    /// The apply's end, as the node that ran it sends it: its status, and nothing else the leader keeps.
    async fn end(lake: &Lake, n: u64, status: &str) -> Result<Value> {
        keep(lake, false, n, &json(&Record { n, project: "sales".into(), who: "bo".into(), started_ms: 1, status: status.into(), ..Default::default() }), "bo").await
    }

    /// A claim's bytes for `keep`.
    fn bytes(r: &Record) -> Vec<u8> { json(r) }

    #[tokio::test]
    async fn an_approval_database_runs_only_the_plan_an_approver_accepted() {
        let lake = lake().await;
        let here = crate::ddl::lake_name(&lake);
        crate::protect::set_approval(&lake, &here, Some(true), None, "ann").await.unwrap();

        // a kept plan is kept once: a second keep of it leaves the first, approval and all
        assert_eq!(keep(&lake, false, 0, &kept("p1", "sales", 0, "a1"), "bo").await.unwrap()["kept"], "p1");
        assert_eq!(lake.cat.get::<Kept>(&kept_key("p1")).await.unwrap().unwrap().who, "bo", "kept as the sign-in's name");

        // a claim before an approval is refused, as is one of another project or another ask
        let refused = |e: anyhow::Error| crate::codes::of(&e);
        assert_eq!(refused(keep(&lake, true, 0, &bytes(&claim("sales", "p1", "a1")), "bo").await.err().unwrap()), "42501", "unapproved");
        let other = keep(&lake, true, 0, &bytes(&claim("sales", "nope", "a1")), "bo").await.err().unwrap();
        assert_eq!(refused(other), "42501", "a plan that isn't kept");

        // an approval: by the sign-in's name; approving twice is unchanged, not an error
        assert_eq!(keep(&lake, false, 0, &json(&j!({"approve": {"id": "p1", "note": "ok"}})), "ann").await.unwrap()["approved"], "p1");
        assert_eq!(keep(&lake, false, 0, &json(&j!({"approve": {"id": "p1"}})), "dee").await.unwrap()["unchanged"], true);
        assert_eq!(lake.cat.get::<Kept>(&kept_key("p1")).await.unwrap().unwrap().approval.unwrap().by, "ann", "the first approver stands");

        // an approved plan of another project, or of what was asked otherwise, is still refused; a forged approval is dropped
        let mut forged = claim("other", "p1", "a1");
        forged.approval = Some(j!({"by": "mallory"}));
        assert_eq!(refused(keep(&lake, true, 0, &bytes(&forged), "bo").await.err().unwrap()), "42501", "another project");
        assert_eq!(refused(keep(&lake, true, 0, &bytes(&claim("sales", "p1", "other-ask")), "bo").await.err().unwrap()), "42501", "another ask");

        // the claim runs it: its record takes the approval from the kept plan, and every kept plan goes with the claim
        keep(&lake, false, 0, &kept("p2", "sales", 0, "a2"), "bo").await.unwrap();
        let mut run = claim("sales", "p1", "a1");
        run.approval = Some(j!({"by": "mallory"}));
        assert_eq!(keep(&lake, true, 0, &bytes(&run), "bo").await.unwrap()["deploy"], 1);
        let stored = lake.cat.get::<Record>(&record_key(1)).await.unwrap().unwrap();
        assert_eq!(stored.approval.unwrap()["by"], "ann", "the approver is the kept plan's, not the caller's");
        assert_eq!(stored.env.as_deref(), Some("prod"), "the environment is the kept plan's");
        assert!(lake.cat.get::<Kept>(&kept_key("p1")).await.unwrap().is_none() && lake.cat.get::<Kept>(&kept_key("p2")).await.unwrap().is_none(), "the claim deletes the kept plans");

        // the end of the apply keeps the approval, whatever the end sent (d), and frees the lock for the next apply
        assert_eq!(end(&lake, 1, "ok").await.unwrap()["deploy"], 1);
        assert_eq!(lake.cat.get::<Record>(&record_key(1)).await.unwrap().unwrap().approval.unwrap()["by"], "ann");

        // one winner: the approved plan is spent, so a second claim of it is refused
        assert_eq!(refused(keep(&lake, true, 1, &bytes(&claim("sales", "p1", "a1")), "bo").await.err().unwrap()), "42501");
    }

    /// Two claims of one approved plan sent at once (two nodes, one plan): `keep` takes no lock of its own, so they go through the
    /// leader's path, `write::apply_once`, which takes the lake's lock for a `Ddl::Apply` as `ddl_here` does. One claim runs the
    /// plan; the other is refused (its plan is spent, or an apply is under way), and exactly one record is running.
    #[tokio::test]
    async fn two_claims_of_one_approved_plan_leave_one_running() {
        let lake = lake().await;
        let here = crate::ddl::lake_name(&lake);
        crate::protect::set_approval(&lake, &here, Some(true), None, "ann").await.unwrap();
        keep(&lake, false, 0, &kept("p1", "sales", 0, "a1"), "bo").await.unwrap();
        keep(&lake, false, 0, &json(&j!({"approve": {"id": "p1"}})), "ann").await.unwrap();
        let lock = crate::lake_lock::LakeLock::of(&lake);
        let by = crate::auth::Principal::of(crate::auth::Role::Admin);
        let ask = || crate::ddl::Ddl::Apply { claim: true, after: 0, record: bytes(&claim("sales", "p1", "a1")) };
        let (first, second) = tokio::join!(crate::write::apply_once(&lake, &lock, ask(), &by, None), crate::write::apply_once(&lake, &lock, ask(), &by, None));
        assert_eq!([first.is_ok(), second.is_ok()].iter().filter(|ok| **ok).count(), 1, "one claim wins, the other is refused");
        let running = records(&lake).await.unwrap().iter().filter(|r| r.status == "running").count();
        assert_eq!(running, 1, "exactly one record is running");
    }

    #[tokio::test]
    async fn an_emergency_and_nothing_to_change_pass_without_an_approval() {
        let lake = lake().await;
        let here = crate::ddl::lake_name(&lake);
        crate::protect::set_approval(&lake, &here, Some(true), None, "ann").await.unwrap();
        let mut nothing = Record { nothing: true, ..claim("sales", "", "") };
        nothing.plan = None;
        assert_eq!(keep(&lake, true, 0, &bytes(&nothing), "bo").await.unwrap()["deploy"], 1, "nothing to change: no approval needed");
        end(&lake, 1, "ok").await.unwrap();
        let mut emergency = claim("sales", "", "");
        emergency.plan = None;
        emergency.kind = Some("emergency".into());
        emergency.reason = Some("prod is down".into());
        assert_eq!(keep(&lake, true, 1, &bytes(&emergency), "bo").await.unwrap()["deploy"], 2, "an emergency: the node asked decided it");
    }

    #[tokio::test]
    async fn an_applier_approves_its_own_plan_only_when_self_approval_allows_it() {
        let lake = lake().await;
        let here = crate::ddl::lake_name(&lake);
        crate::protect::set_approval(&lake, &here, Some(true), Some(false), "ann").await.unwrap();
        keep(&lake, false, 0, &kept("p1", "sales", 0, "a1"), "bo").await.unwrap();
        let own = keep(&lake, false, 0, &json(&j!({"approve": {"id": "p1"}})), "bo").await.err().unwrap();
        assert_eq!(crate::codes::of(&own), "42501", "bo applied it: self-approval is off");
        assert!(keep(&lake, false, 0, &json(&j!({"approve": {"id": "p1"}})), "cy").await.is_ok(), "another approver accepts it");
        let missing = keep(&lake, false, 0, &json(&j!({"approve": {"id": "nope"}})), "cy").await.err().unwrap();
        assert_eq!(crate::codes::of(&missing), "42704");
    }

    #[tokio::test]
    async fn a_plan_is_kept_and_approved_only_while_its_apply_is_the_newest() {
        let lake = lake().await;
        // an apply came after the plan was made: it is not kept (55000), and a claim takes every kept plan with it (42704 after)
        keep(&lake, true, 0, &bytes(&Record { project: "sales".into(), who: "bo".into(), started_ms: 1, status: "running".into(), ..Default::default() }), "bo").await.unwrap();
        let stale = keep(&lake, false, 0, &kept("p1", "sales", 0, "a1"), "bo").await.err().unwrap();
        assert_eq!(crate::codes::of(&stale), "55000", "kept only while its apply is the newest");
        // a kept plan that is still there after a newer apply (none can be, but a leader that missed the delete): approve refuses it
        let old = Kept { id: "p9".into(), asked: "a9".into(), project: "sales".into(), after: 0, ..Default::default() };
        lake.cat.commit(vec![(kept_key("p9"), json(&old))], &[]).await.unwrap();
        let late = keep(&lake, false, 0, &json(&j!({"approve": {"id": "p9"}})), "ann").await.err().unwrap();
        assert_eq!(crate::codes::of(&late), "55000", "the database changed since that plan");
    }
}
