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
    /// Who approved the plan and when: set by the approval step, None until then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<Value>,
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
/// it to one another, so the key keeps the old word.
pub async fn keep(lake: &Lake, claim: bool, after: u64, record: &[u8]) -> Result<Value> {
    let now = crate::log::now_ms();
    let v: Value = serde_json::from_slice(record)?;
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
    lake.cat.commit(puts, &[]).await?;
    Ok(j!({"deploy": r.n}))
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
