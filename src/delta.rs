//! Open formats, for the tables that ask for them (`TableMeta::publish`): Pondra itself reads
//! the catalog, which is fresher; these are for engines that don't know Pondra — Spark,
//! Databricks, DuckDB, Polars, Trino, Athena, Snowflake. Iceberg is in `iceberg.rs`; Delta here.
//! A table's Parquet files already live in `data/{table}/`; this keeps that folder's
//! `_delta_log/` in step with the catalog: one JSON commit per change to the table's file list,
//! plus a Parquet checkpoint every 10 commits so readers never replay a long log; the last 100
//! versions are kept (`HISTORY`).
//!
//! The catalog stays the source of truth: a commit is derived only from what the catalog has
//! already committed, so a crash can at worst leave the Delta log one step behind. Nothing else is
//! kept: each commit says which version of ours it published (`Said`, in its `commitInfo`), and the
//! next is worked out from it and the table's record (redesign step 14e-3c).
//! Append tables are published every tiering round. Keyed tables (upsert, merge) hold several
//! versions of a key between compactions, so they are published whenever a single file holds
//! exactly one row per key: after each compaction (at most 8 tiering rounds apart).
use crate::store::*;
use crate::write_outside::stat_json;
use anyhow::Result;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
use datafusion::arrow::json as arrow_json;
use datafusion::common::ScalarValue;
use object_store::{path::Path, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

const CHECKPOINT_EVERY: u64 = 10; // as Delta itself does: a reader replays at most 9 JSON commits
const HISTORY: u64 = 100; // versions of the log kept (the files older ones name are gone after --retain-secs)

/// What each commit of a table's log says of itself, in its `commitInfo` (`pondra`, a field Delta leaves to the writer), so
/// the next commit is worked out from the newest one and the table's record alone, with no state kept (redesign step
/// 14e-3c; `x/{table}` before): the version of ours whose files it published (`stamps::newest`), the Delta table id and
/// the table it stands for (`made`: one made in place of it, CREATE OR REPLACE, goes on in the same log under an id of its
/// own, as Delta's own replace keeps its history, so a reader knows the versions before for another table's,
/// `read_delta::shared_version`), its schema (a hash: `said`) and protocol, and whether its files may carry deletion
/// vectors.
#[derive(Serialize, Deserialize, Clone, Default, PartialEq, Debug)]
struct Said {
    c: u64,
    id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    made: Option<(u64, u64)>,
    schema: String,
    protocol: Value,
    #[serde(default)]
    vectors: bool,
}

/// A table's log as its newest commit left it: that commit's version and what it said (None: one written before 14e-3c).
#[derive(Clone, Debug)]
struct Head {
    version: u64,
    said: Option<Said>,
}

/// Another node wrote the log's next commit first: the log is read again (`publish`).
#[derive(Debug)]
struct Taken;

impl std::fmt::Display for Taken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("another node wrote the Delta log's next commit") }
}

impl std::error::Error for Taken {}

/// What a lake keeps of its publishing (invariant 301): its rounds take turns (`one`), and each table's metadata as it was
/// last published, by its key (`seen`), so a table that hasn't changed since is skipped without loading its manifests.
/// Two lakes in one process publish apart: a table of one is never taken as seen by the other's. And for Delta: each
/// table's log as this node last wrote it (`heads`, by folder), read from the log after a restart, another node's
/// commit, a table made anew there or its log deleted (a drop: `forget`); each sealed manifest's newest file and newest deletes (commits, `marks`, by path), so one older than the log's
/// last commit, which holds no file changed since (a manifest never changes), isn't read. Neither is needed to be right.
pub struct Publishing {
    one: tokio::sync::Mutex<()>,
    seen: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    heads: std::sync::Mutex<std::collections::HashMap<String, Head>>,
    marks: std::sync::Mutex<lru::LruCache<String, (u64, u64)>>,
}

impl crate::lake_state::LakeState for Publishing {
    const NAME: &'static str = "published";
    const ABOUT: &'static str = "its tables' metadata as last published in Delta and Iceberg, and its publishing's turn";
    fn make() -> Self {
        let marks = lru::LruCache::new(std::num::NonZeroUsize::new(1 << 16).expect("not 0"));
        Publishing { one: Default::default(), seen: Default::default(), heads: Default::default(), marks: std::sync::Mutex::new(marks) }
    }
}

/// Every table in every format it's published in at once (each is an object-store write or
/// two), then one catalog write that records what was published. One round at a time, each
/// starting from the last one's recorded state: a tiering round and a `CHECKPOINT` publishing at
/// once both wrote an Iceberg table's next version, and the second failed (real R2, round 21).
pub async fn publish_all(lake: &Lake) -> Result<()> { publish_named(lake, &[]).await }

/// `publish_all`, and the version of `named`'s table carries that engine's snapshot id (ADR-028).
pub async fn publish_named(lake: &Lake, named: &[crate::outside::Named<'_>]) -> Result<()> {
    let kept = lake.state::<Publishing>()?;
    let _one = kept.one.lock().await;
    lake.cat.wait_durable(lake.cat.committed()).await; // (replicated acks: publish only what's in the bucket)
    // A table whose metadata is as last published is skipped without loading its manifests (`Publishing::seen`).
    let print = |meta: &TableMeta| std::hash::BuildHasher::hash_one(&std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(), json(meta));
    // Only tables committed since the last call can have changed (`Catalog::written`), and a table that failed to publish
    // is put back for the next: every table is read at the first call and once a sweep (`tier::SWEEP`). A reader reads
    // them all: it commits nothing, so it keeps no list.
    let written = match lake.cat.is_writer() {
        true => lake.cat.written("publish", crate::tier::SWEEP),
        false => None,
    };
    let tables: Vec<(String, TableMeta)> = match &written {
        None => lake.cat.scan::<TableMeta>("t/", "t0").await?,
        Some(names) => {
            let mut names: Vec<String> = names.iter().cloned().chain(named.iter().map(|n| n.table.to_string())).collect();
            (names.sort(), names.dedup());
            let mut tables = vec![];
            for name in names {
                let key = table_key(&name);
                match lake.cat.get::<TableMeta>(&key).await {
                    Ok(Some(meta)) => tables.push((key, meta)),
                    Ok(None) => {} // (dropped since)
                    Err(e) => {
                        lake.cat.missed("publish"); // (the next call reads every table)
                        return Err(e);
                    }
                }
            }
            tables
        }
    };
    // (a staged table of a CREATE OR REPLACE TABLE is published once it has taken the old table's place: `replace::replace`)
    let tables: Vec<_> = tables.into_iter().filter(|(key, _)| crate::sys::staged_for(&key[2..]).is_none()).collect();
    // (the version of ours each table's new version stands for, the newest commit this node's reads include: read after
    // their entries, so every file they name was committed at or before it, and a version restored to it never loses a row
    // the copy showed, L1 12-02)
    let at = lake.visible();
    let changed: Vec<_> = tables.iter().filter(|(key, meta)| named.iter().any(|n| key[2..] == *n.table) || kept.seen.lock().unwrap().get(key) != Some(&print(meta))).collect();
    // Each table's formats publish at once (Delta's PUTs must not add to Iceberg's freshness every
    // round: `freshness.py --s3`), and the table's puts extend together only if all its formats
    // succeed. One table that fails (a bucket error, a schema it can't yet publish) is named and
    // left to the next round, and does not stop the other tables from publishing or being marked
    // seen. The good tables are committed, and the failures are returned, so a caller that must
    // publish (a DDL or a writer's commit) still sees them.
    let done = futures::future::join_all(changed.iter().map(|(key, meta)| async move {
        let table = &key[2..];
        // (each outside format's entry: one that waits for something, Iceberg for its struct files' field ids, publishes later)
        let views = meta.publish.iter().filter(|f| crate::outside::refused(meta, f).is_none()).filter_map(|f| crate::outside::named(f)).filter(|v| !(v.waits)(meta));
        let formats = futures::future::join_all(views.map(|v| (v.publish)(lake, table, meta, named.iter().find(|n| n.table == table), at)))
        .await;
        let mut puts = vec![];
        for r in formats {
            match r {
                Ok(state) => puts.extend(state),
                Err(e) => return ((*key).clone(), meta, Err(format!("{table}: {e:#}"))),
            }
        }
        ((*key).clone(), meta, Ok(puts))
    }))
    .await;
    let (mut puts, mut failed, mut seen, mut again): (Vec<(String, Vec<u8>)>, Vec<String>, Vec<(String, u64)>, Vec<String>) = (vec![], vec![], vec![], vec![]);
    for (key, meta, r) in done {
        match r {
            Ok(p) => { puts.extend(p); seen.push((key, print(meta))); }
            Err(e) => { failed.push(e); again.push(key[2..].to_string()); }
        }
    }
    if !puts.is_empty() {
        if let Err(e) = lake.cat.commit(puts, &[]).await { // (committed before the next round reads it)
            lake.cat.missed("publish"); // (none of them is seen: the next call reads every table)
            return Err(e);
        }
    }
    kept.seen.lock().unwrap().extend(seen); // (only the tables that published: a failed one retries next round)
    if written.is_some() {
        lake.cat.again("publish", again);
    }
    anyhow::ensure!(failed.is_empty(), "{}", failed.join("; "));
    Ok(())
}

/// What another engine should read as the table, if it reads right without Pondra: an append
/// table's sealed manifests (immutable, so what they hold is published once) and its inline
/// files; for a keyed table only a single generation of files (one per partition) with one row
/// per key and no delete markers (a compaction's output, or a first fold of a table without deletes) — between compactions the
/// last published version stays.
///
/// Published in these two parts, a commit costs what changed, not what the table holds: a table
/// of a million files publishes a new manifest's worth, not a million paths (ADR-012).
pub struct Parts {
    pub manifests: Vec<crate::manifest::Manifest>,
    pub inline: Vec<DataFile>,
}

pub async fn publishable(lake: &Lake, meta: &TableMeta) -> Result<Option<Parts>> {
    let deletes = meta.columns().any(|(c, _)| c == "_deleted");
    Ok(match meta.key.is_empty() {
        true => Some(Parts { manifests: crate::manifest::list(lake, meta).await?, inline: meta.files.clone() }),
        // (every generation, its older versions and markers positions: `tier::shadow`)
        false if (meta.shadows || meta.files.is_empty()) && meta.merge.is_empty() && meta.order.is_none() => Some(Parts { manifests: vec![], inline: meta.files.clone() }),
        // (one generation: a compaction's files, one per partition)
        false if meta.files.windows(2).all(|w| w[0].ord == w[1].ord) && !meta.files.is_empty() && meta.files.iter().all(|f| f.whole || !deletes) => Some(Parts { manifests: vec![], inline: meta.files.clone() }),
        false => None,
    })
}

/// The Delta log's records in the catalog (`records`); Iceberg's `i/` is iceberg's.
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "x/", owner: "delta", holds: "a table's published Delta log, as kept before 14e-3c: its version and files (state_key); read no more, it goes with the table" }];

/// The catalog key of a table's published state in `format`: the Delta log's (`x/`) or the Iceberg metadata's (`i/`).
pub fn state_key(table: &str, format: &str) -> String {
    match format {
        "delta" => format!("x/{table}"),
        _ => format!("i/{table}"),
    }
}

/// A table's published copies, as a drop or a replace takes them out: their states (`keys`) go in the caller's commit and
/// their objects (`delete`) after it, so other engines read the copies until the commit, and no state is left naming
/// objects that are gone.
pub struct Copies {
    table: String,
    folder: String,
    formats: Vec<String>,
    states: Vec<String>,
}

impl Copies {
    /// Those of `formats` with objects of the table's in `folder`: each one whose state the catalog holds for `table`, and
    /// each of a table published from its record, which keeps none (`iceberg::told`). A staged table has none: its folder is
    /// its live table's.
    pub async fn of(lake: &Lake, table: &str, folder: &str, formats: &[String]) -> Result<Copies> {
        let (mut found, mut states) = (vec![], vec![]);
        for format in formats {
            let kept = lake.cat.get_raw(&state_key(table, format)).await?.is_some();
            if kept {
                states.push(format.clone());
            }
            if kept || crate::sys::staged_for(table).is_none() {
                found.push(format.clone());
            }
        }
        Ok(Copies { table: table.to_string(), folder: folder.to_string(), formats: found, states })
    }

    /// Their catalog keys, for the caller's commit to delete.
    pub fn keys(&self) -> impl Iterator<Item = String> + '_ { self.states.iter().map(|f| state_key(&self.table, f)) }

    /// Deletes their objects (each format's Delta log or Iceberg metadata), once the commit is in. A failure is logged: no
    /// state names them any more, so they are garbage.
    pub async fn delete(&self, lake: &Lake) {
        forget(lake, &self.folder);
        for format in &self.formats {
            let Some(view) = crate::outside::named(format) else { continue };
            let dir = format!("data/{}/{}", self.folder, view.folder);
            let listed: Result<Vec<_>, _> = futures::TryStreamExt::try_collect(lake.store.list(Some(&Path::from(dir)))).await;
            match listed {
                Ok(objects) => drop(futures::future::join_all(objects.iter().map(|o| lake.delete(o.location.as_ref()))).await),
                Err(e) => eprintln!("{}: deleting its {format} copy: {e:#}", self.table),
            }
        }
    }
}

/// Forgets the Delta log's newest commit this node knows in `folder` (`Publishing::heads`): its log is deleted (a drop), or
/// is to be read again (an undrop: the drop may have been another node's). The next commit there reads the log.
pub fn forget(lake: &Lake, folder: &str) {
    if let Ok(kept) = lake.state::<Publishing>() {
        kept.heads.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&format!("data/{folder}/"));
    }
}

/// Stop publishing a table in `format`: its state goes, then its objects, so no engine reads a stale copy.
pub async fn unpublish(lake: &Lake, table: &str, format: &str) -> Result<()> {
    let copies = Copies::of(lake, table, &crate::store::folder_of(lake, table).await?, &[format.to_string()]).await?;
    let keys: Vec<String> = copies.keys().collect();
    if !keys.is_empty() {
        lake.cat.commit(vec![], &keys).await?;
    }
    copies.delete(lake).await;
    Ok(())
}

/// Delta's logs: open-format files Pondra writes but never reads (`store::Published`).
pub fn delta_log(path: &str) -> bool { path.contains("/_delta_log/") }

/// A Decimal128(p, s) column's precision and scale.
pub fn decimal(t: &str) -> Option<(u8, i8)> {
    let (p, s) = t.strip_prefix("Decimal128(")?.strip_suffix(')')?.split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

/// Delta's log as an outside format (`outside::View`).
pub static VIEW: crate::outside::View = crate::outside::View {
    name: "delta",
    folder: "_delta_log",
    carries: |t| schema_string(&[(String::new(), t.to_string())]).is_some(),
    waits: |_| false,
    publish: publish_view,
    in_use: crate::outside::none_in_use,
};

fn publish_view<'a>(lake: &'a Lake, table: &'a str, meta: &'a TableMeta, _: Option<&'a crate::outside::Named<'a>>, at: u64) -> futures::future::BoxFuture<'a, Result<Option<(String, Vec<u8>)>>> {
    Box::pin(publish(lake, table, meta, at))
}

/// The table's next Delta commit, if its files changed, worked out from the log's newest commit (`Head`, what it `Said`)
/// and the table's record: no state is kept, so it returns none to record. Another node's commit first: the log is read
/// again, once. (`_at`, the version of ours the round read: the commit carries the table's own, `Said::c`.)
async fn publish(lake: &Lake, table: &str, meta: &TableMeta, _at: u64) -> Result<Option<(String, Vec<u8>)>> {
    let Some(parts) = publishable(lake, meta).await? else { return Ok(None) };
    let dir = format!("data/{}/", meta.folder(table));
    let kept = lake.state::<Publishing>()?;
    for again in [false, true] {
        let known = kept.heads.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&dir).cloned();
        let head = match known {
            Some(h) if h.said.as_ref().is_some_and(|s| s.made == meta.made) => Some(h),
            _ => read_head(lake, &dir).await?, // (a table made anew in the folder: its log may be gone with the one before)
        };
        match commit(lake, table, meta, &parts, &dir, head, &kept).await {
            Ok(head) => {
                let mut heads = kept.heads.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                match head {
                    Some(h) => drop(heads.insert(dir, h)),
                    None => drop(heads.remove(&dir)),
                }
                return Ok(None);
            }
            Err(e) => {
                kept.heads.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&dir);
                if again || !e.is::<Taken>() {
                    return Err(e);
                }
            }
        }
    }
    unreachable!("the second try returns")
}

/// The log's newest commit, by a listing of `_delta_log/` (None: no log yet), and what it said.
async fn read_head(lake: &Lake, dir: &str) -> Result<Option<Head>> {
    let listed: Vec<_> = futures::TryStreamExt::try_collect(lake.store.list(Some(&Path::from(format!("{dir}_delta_log"))))).await?;
    let newest = listed.iter().filter_map(|o| o.location.filename()?.strip_suffix(".json")?.parse::<u64>().ok()).max();
    let Some(version) = newest else { return Ok(None) };
    let body = lake.object(&format!("{dir}_delta_log/{version:020}.json")).await?;
    let actions = body.split(|b| *b == b'\n').filter(|l| !l.is_empty()).filter_map(|l| serde_json::from_slice::<Value>(l).ok());
    let said = actions.filter_map(|a| a["commitInfo"].get("pondra").cloned()).find_map(|p| serde_json::from_value(p).ok());
    Ok(Some(Head { version, said }))
}

/// What the log gains (each file with its deletion vector, if rows of it were deleted by position) and loses (each file's
/// path as the log names it, with the vector it went in with: a remove names the same one).
#[derive(Default)]
struct Change {
    adds: Vec<(String, Option<Value>, DataFile)>,
    removes: Vec<(String, Option<Value>)>,
}

/// A file's deletion vector now: the rows deleted from it by position, if any (`f` as of a version: `stamps::as_of`).
async fn vector_of(lake: &Lake, f: &DataFile) -> Result<Option<Value>> {
    Ok(match f.deleted {
        0 => None,
        _ => Some(vector(&crate::lake_scan::deleted_rows(lake, f).await?)),
    })
}

/// The change since version `c` of ours, whose files the log holds: from the record alone (`stamps`), where it tells `c`.
/// A file in since goes in; one whose rows were deleted since goes out with its vector then and back in with its vector now;
/// one let go of since goes out. A sealed manifest older than `c` is skipped unread (`Publishing::marks`).
async fn since(lake: &Lake, meta: &TableMeta, parts: &Parts, dir: &str, c: u64, kept: &Publishing) -> Result<Change> {
    use crate::stamps::{as_of, held_at};
    let (mut came, mut redone): (Vec<DataFile>, Vec<DataFile>) = (vec![], vec![]);
    let mut sort = |f: &DataFile| match () {
        _ if f.since > c => came.push(f.clone()),
        _ if f.deletes_added.iter().any(|(at, ..)| *at > c) => redone.push(f.clone()),
        _ => {}
    };
    for m in &parts.manifests {
        let mark = kept.marks.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&m.path).copied();
        if mark.is_some_and(|(since, deletes)| since <= c && deletes <= c) {
            continue;
        }
        let files = crate::manifest::files(lake, m).await?;
        let newest = |at: &dyn Fn(&DataFile) -> u64| files.iter().map(at).max().unwrap_or(0);
        let mark = (newest(&|f| f.since), newest(&|f| f.deletes_added.iter().map(|(at, ..)| *at).max().unwrap_or(0)));
        kept.marks.lock().unwrap_or_else(std::sync::PoisonError::into_inner).put(m.path.clone(), mark);
        files.iter().for_each(&mut sort);
    }
    parts.inline.iter().for_each(&mut sort);
    let mut change = Change::default();
    for f in came {
        let dv = vector_of(lake, &f).await?;
        change.adds.push((name(dir, &f), dv, f));
    }
    for f in redone {
        change.removes.push((name(dir, &f), vector_of(lake, &as_of(&f, c)).await?));
        let dv = vector_of(lake, &f).await?;
        change.adds.push((name(dir, &f), dv, f));
    }
    for f in meta.replaced.iter().filter(|f| f.gone > c && held_at(f, c)) {
        change.removes.push((name(dir, f), vector_of(lake, &as_of(f, c)).await?));
    }
    Ok(change)
}

/// The change from what the log holds, replayed (its newest checkpoint and the commits after): for a log whose newest
/// commit says nothing (written before 14e-3c), or names a version the record no longer tells (its files' records let go
/// since: `tier::expire`) or another table's (CREATE OR REPLACE). A file whose vector holds as many rows as are deleted from
/// it now is as it was. Also what the log said: its id, schema and protocol.
async fn replayed(lake: &Lake, parts: &Parts, dir: &str, made: Option<(u64, u64)>) -> Result<(Change, Said)> {
    let root = format!("{}/{}", lake.url.trim_end_matches('/'), dir.trim_end_matches('/'));
    let log = crate::read_delta::replay(&crate::ext::Asking { lake, scope: &crate::rights::Scope::nothing() }, &root, None).await?;
    let mut live: BTreeMap<String, (String, Option<Value>)> = log.live().map(|a| {
        let path = a["path"].as_str().unwrap_or_default();
        (crate::read_delta::unescape(path), (path.to_string(), a.get("deletionVector").filter(|d| !d.is_null()).cloned()))
    }).collect();
    let mut change = Change::default();
    let mut now = load(lake, parts.manifests.clone()).await?;
    now.extend(parts.inline.iter().cloned());
    for f in now {
        let p = name(dir, &f);
        match live.remove(&p) {
            Some((_, dv)) if dv.as_ref().map_or(0, |d| d["cardinality"].as_u64().unwrap_or(0)) == f.deleted => {}
            Some((logged, dv)) => {
                change.removes.push((logged, dv));
                let dv = vector_of(lake, &f).await?;
                change.adds.push((p, dv, f));
            }
            None => {
                let dv = vector_of(lake, &f).await?;
                change.adds.push((p, dv, f));
            }
        }
    }
    change.removes.extend(live.into_values());
    let protocol = json!({"protocol": log.protocol});
    let vectors = log.protocol["readerFeatures"].as_array().is_some_and(|f| f.iter().any(|x| x == "deletionVectors"));
    let schema = said(log.metadata["schemaString"].as_str().unwrap_or_default());
    Ok((change, Said { c: 0, id: log.metadata["id"].as_str().unwrap_or_default().to_string(), made, schema, protocol, vectors }))
}

/// A schema's hash, as a commit says it (`Said::schema`).
fn said(schema: &str) -> String { crate::text::hex(&crate::manifest::named_by(schema.as_bytes())[..12]) }

/// The table's next commit to the log at `head` (None: none yet), if its files or schema changed since; the log's newest
/// commit after. A commit says what it published (`Said`), first, in its `commitInfo`. Written once, never overwritten:
/// one there already is another node's (`Taken`).
async fn commit(lake: &Lake, table: &str, meta: &TableMeta, parts: &Parts, dir: &str, head: Option<Head>, kept: &Publishing) -> Result<Option<Head>> {
    let before = head.as_ref().and_then(|h| h.said.clone());
    let told = before.as_ref().filter(|s| s.c > 0 && s.made == meta.made && crate::stamps::files_at(meta, s.c).is_some());
    let (change, was) = match (&head, told) {
        (None, _) => {
            let mut all = load(lake, parts.manifests.clone()).await?;
            all.extend(parts.inline.iter().cloned());
            let mut change = Change::default();
            for f in all {
                let dv = vector_of(lake, &f).await?;
                change.adds.push((name(dir, &f), dv, f));
            }
            (change, Said::default())
        }
        (Some(_), Some(s)) => (since(lake, meta, parts, dir, s.c, kept).await?, s.clone()),
        (Some(_), None) => replayed(lake, parts, dir, before.as_ref().and_then(|s| s.made)).await?,
    };
    // (once a column was renamed or dropped, Delta's column mapping stays on: it can't be turned off)
    let features = |p: &Value| p["protocol"]["readerFeatures"].as_array().is_some_and(|f| f.iter().any(|x| x == "columnMapping"));
    let Some(schema) = table_schema(meta, meta.mapped() || features(&was.protocol)) else { return Ok(head) }; // a type Delta can't carry
    let anew = head.is_some() && was.made.is_some() && was.made != meta.made; // (made in place of the one published)
    let vectors = was.vectors || change.adds.iter().any(|(_, dv, _)| dv.is_some());
    let now = Said {
        c: crate::stamps::newest(meta).unwrap_or(0),
        id: match was.id.is_empty() || anew {
            true => crate::table_formats::outside_id(&lake.url, table, meta.made, "delta"),
            false => was.id.clone(),
        },
        made: meta.made,
        schema: said(&schema),
        protocol: protocol(&schema, vectors),
        vectors,
    };
    if head.is_some() && change.adds.is_empty() && change.removes.is_empty() && was.schema == now.schema && was.protocol == now.protocol && was.vectors == vectors && !anew {
        return Ok(head);
    }
    change.adds.iter().try_for_each(|(_, _, f)| crate::file_formats::published(f))?; // (other engines read Parquet: a file kept from another format holds the commit back)
    // (only rewrote files: every version of ours since moved rows between files, `TableMeta::moved`, which a stream
    // reading the table's changes passes over, Delta's `dataChange: false`)
    let between: Vec<u64> = meta.moments.iter().map(|(m, _)| *m).filter(|m| *m > was.c).collect();
    let data = head.is_none() || was.c == 0 || between.is_empty() || !between.iter().all(|m| meta.moved.contains(m));
    let (version, ms) = (head.as_ref().map_or(0, |h| h.version + 1), crate::log::now_ms());
    let mut actions = vec![json!({"commitInfo": {"timestamp": ms, "operation": "WRITE", "engineInfo": "pondra", "pondra": now}})];
    if head.is_none() || was.protocol != now.protocol {
        actions.push(now.protocol.clone());
    }
    if was.schema != now.schema || was.vectors != vectors || anew {
        actions.push(metadata(&now.id, table, &schema, ms, vectors));
    }
    let cols = columns(meta);
    actions.extend(change.removes.iter().map(|(p, dv)| remove(p, ms, dv.as_ref(), data)));
    actions.extend(change.adds.iter().map(|(p, dv, f)| add(p, f, &cols, ms, dv.as_ref(), data)));
    let body = actions.iter().map(Value::to_string).collect::<Vec<_>>().join("\n");
    if let Err(e) = lake.put(&format!("{dir}_delta_log/{version:020}.json"), body.into_bytes()).await {
        return Err(match e.downcast_ref::<object_store::Error>() {
            Some(object_store::Error::AlreadyExists { .. }) => Taken.into(),
            _ => e,
        });
    }
    if version > 0 && version % CHECKPOINT_EVERY == 0 {
        checkpoint(lake, dir, version, &now, &schema, table, meta).await?;
    }
    Ok(Some(Head { version, said: Some(now) }))
}

/// A file's path inside the table's folder, as Delta lists it.
pub(crate) fn name(dir: &str, f: &DataFile) -> String { f.path.strip_prefix(dir).unwrap_or(&f.path).to_string() }

/// The files of these manifests (a manifest is immutable, so this is read once per manifest).
pub(crate) async fn load(lake: &Lake, manifests: Vec<crate::manifest::Manifest>) -> Result<Vec<DataFile>> {
    let mut out = vec![];
    for m in &manifests {
        out.extend(crate::manifest::files(lake, m).await?);
    }
    Ok(out)
}

/// A Parquet snapshot of the table (protocol, metadata, live files, as version `version` said them: `said`), so a reader
/// starts here instead of replaying every JSON commit. Arrow's JSON reader builds the nested columns from
/// the same action objects the commits use.
async fn checkpoint(lake: &Lake, dir: &str, version: u64, said: &Said, schema: &str, table: &str, meta: &TableMeta) -> Result<()> {
    let cols = columns(meta);
    // The actions are built here, a manifest at a time, and written on a blocking thread: a table
    // of a million files never has all their paths in memory at once.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<Value>>(2);
    let writing = tokio::task::spawn_blocking(move || -> Result<(Vec<u8>, usize)> {
        let (mut buf, mut rows) = (vec![], 0);
        {
            let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(&mut buf, checkpoint_schema(), None)?;
            while let Some(actions) = rx.blocking_recv() {
                rows += actions.len();
                let body = actions.iter().map(Value::to_string).collect::<Vec<_>>().join("\n");
                for b in arrow_json::ReaderBuilder::new(checkpoint_schema()).build(body.as_bytes())? {
                    w.write(&b?)?;
                }
            }
            w.close()?;
        }
        Ok((buf, rows))
    });
    tx.send(vec![said.protocol.clone(), metadata(&said.id, table, schema, 0, said.vectors)]).await?;
    // (each file with its deletion vector now, and the time of the version that put it in)
    let added = async |files: &[DataFile]| -> Result<Vec<Value>> {
        let mut out = Vec::with_capacity(files.len());
        for f in files {
            let at = meta.moments.iter().find(|(c, _)| *c == f.since).map_or(0, |(_, ms)| *ms);
            out.push(add(&name(dir, f), f, &cols, at, vector_of(lake, f).await?.as_ref(), false));
        }
        Ok(out)
    };
    for m in crate::manifest::list(lake, meta).await? {
        tx.send(added(&crate::manifest::files(lake, &m).await?).await?).await?;
    }
    tx.send(added(&meta.files).await?).await?;
    drop(tx);
    let (buf, rows) = writing.await??;
    lake.put(&format!("{dir}_delta_log/{version:020}.checkpoint.parquet"), buf).await.ok(); // (a retry may find it written)
    // The one pointer Delta keeps; readers also find checkpoints by listing, so it is only a hint.
    let last = json!({"version": version, "size": rows}).to_string();
    lake.store.put(&Path::from(format!("{dir}_delta_log/_last_checkpoint")), last.into_bytes().into()).await?;
    // Older history goes, as Delta's own log cleanup would: the checkpoint and commits from
    // before the oldest version kept.
    if let Some(gone) = version.checked_sub(HISTORY + CHECKPOINT_EVERY) {
        lake.delete(&format!("{dir}_delta_log/{gone:020}.checkpoint.parquet")).await;
        for v in gone..gone + CHECKPOINT_EVERY {
            lake.delete(&format!("{dir}_delta_log/{v:020}.json")).await;
        }
    }
    Ok(())
}

/// The protocol a schema needs: `timestamp_ntz` columns take the `timestampNtz` table feature;
/// renamed or dropped columns, `columnMapping` — as a named feature, not reader version 2: a
/// reader that can't map columns then says so (delta-rs's pyarrow reader, Polars) instead of
/// reading them by the wrong names; rows deleted by position (`vectors`), `deletionVectors`.
pub fn protocol(schema: &str, vectors: bool) -> Value {
    let features: Vec<&str> = [("timestampNtz", schema.contains("\"timestamp_ntz\"")), ("columnMapping", schema.contains(MAPPING_ID)), ("deletionVectors", vectors)].iter().filter(|f| f.1).map(|f| f.0).collect();
    match features.is_empty() {
        false => json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": features, "writerFeatures": features}}),
        true => json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
    }
}

pub fn metadata(id: &str, table: &str, schema: &str, now: u64, vectors: bool) -> Value {
    // (column mapping by name: the files' columns are the fields' physical names)
    // (a struct's fields' ids too: `maxColumnId` is past every field's)
    let deepest = |f: &Value| f["metadata"][MAPPING_ID].as_u64().into_iter().chain(f["type"]["fields"].as_array().into_iter().flatten().filter_map(|f| f["metadata"][MAPPING_ID].as_u64())).max();
    let ids = serde_json::from_str::<Value>(schema).ok().and_then(|s| s["fields"].as_array().map(|f| f.iter().filter_map(deepest).max()));
    let mut configuration = match ids.flatten() {
        Some(max) => json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": max.to_string()}),
        None => json!({}),
    };
    if vectors {
        configuration["delta.enableDeletionVectors"] = json!("true");
    }
    json!({"metaData": {"id": id, "name": table, "format": {"provider": "parquet", "options": {}}, "schemaString": schema,
        "partitionColumns": [], "configuration": configuration, "createdTime": now}})
}

const MAPPING_ID: &str = "delta.columnMapping.id";

/// A table's Delta schema: its columns as they are stored, or (`mapped`: ADR-022) the columns SQL
/// sees, under SQL's names, each with its id (its place among the stored columns) and the name
/// the files hold it under — Delta's column mapping, by name.
pub(crate) fn table_schema(meta: &TableMeta, mapped: bool) -> Option<String> {
    // (listed in SQL's order, the column list's: a reader finds a column by its name, or by its physical name when mapped)
    let list = meta.column_list();
    let live: Vec<&crate::column::Column> = list.sql().filter(|c| !meta.marker(&c.stored)).collect();
    if !mapped {
        return schema_string(&live.iter().map(|c| (c.stored.clone(), c.dtype.clone())).collect::<Vec<_>>());
    }
    let mut schema: Value = serde_json::from_str(&schema_string(&live.iter().map(|c| (c.name.clone(), c.dtype.clone())).collect::<Vec<_>>())?).ok()?;
    for (f, c) in schema["fields"].as_array_mut()?.iter_mut().zip(&live) {
        f["metadata"] = json!({(MAPPING_ID): c.id, "delta.columnMapping.physicalName": c.stored});
        // (a struct's fields too, as column mapping asks of every field: their ids `column::field_id`, the files' names theirs)
        for (k, field) in f.get_mut("type").and_then(|t| t.get_mut("fields")).and_then(Value::as_array_mut).into_iter().flatten().enumerate() {
            field["metadata"] = json!({(MAPPING_ID): crate::column::field_id(c.id, k), "delta.columnMapping.physicalName": field["name"].clone()});
        }
    }
    Some(schema.to_string())
}

/// A file into the log, with its rows and statistics (`stats`) and its deletion vector, if rows of
/// it were deleted by position; `change`: false when the commit only rewrote files.
pub(crate) fn add(path: &str, f: &DataFile, cols: &[Column], at: u64, dv: Option<&Value>, change: bool) -> Value {
    let mut a = json!({"add": {"path": path, "partitionValues": {}, "size": f.bytes, "modificationTime": at, "dataChange": change, "stats": stats(f, cols, dv.is_none()).to_string()}});
    if let Some(dv) = dv {
        a["add"]["deletionVector"] = dv.clone();
    }
    a
}

/// A file's statistics, which a reader skips the file by when a filter's values are outside its
/// ranges (so it never fetches the file's footer): its rows, each column's min and max, and the
/// columns it holds no NULL in. Its ranges still cover the rows deleted by its vector, so the
/// bounds are tight only without one.
fn stats(f: &DataFile, cols: &[Column], tight: bool) -> Value {
    let ranges = file_ranges(cols, f);
    let bound = |max: bool| -> serde_json::Map<String, Value> {
        ranges.iter().filter_map(|r| Some((r.name.clone(), stat_json(if max { r.hi.as_ref() } else { r.lo.as_ref() }?, max)?))).collect()
    };
    let no_nulls: serde_json::Map<String, Value> = ranges.iter().filter(|r| r.no_nulls).map(|r| (r.name.clone(), json!(0))).collect();
    json!({"numRecords": f.rows, "minValues": bound(false), "maxValues": bound(true), "nullCount": no_nulls, "tightBounds": tight})
}

/// A table column as the open formats publish it: its place among the stored columns (Iceberg's
/// field id is that place + 1), its stored name (the key of Delta's statistics) and its type.
pub(crate) struct Column {
    pub i: usize,
    pub name: String,
    pub t: DataType,
}

/// A file's range in one column: its min and max (None when the text doesn't parse as the column's
/// type, so that bound is left out), and whether the file holds no NULL in the column.
pub(crate) struct Range {
    pub i: usize,
    pub name: String,
    pub lo: Option<ScalarValue>,
    pub hi: Option<ScalarValue>,
    pub no_nulls: bool,
}

/// The table's columns the formats publish, worked out once per publish. Each keeps its place
/// among ALL the stored columns, counted before the dropped and marker columns are skipped: after a
/// DROP COLUMN, a later column's Iceberg field id must not land on another column's.
/// A column whose type doesn't parse is left out: its files then publish no ranges for it, and the table is still published.
pub(crate) fn columns(meta: &TableMeta) -> Vec<Column> {
    let list = meta.column_list();
    let published = list.stored_order().filter(|c| !meta.marker(&c.stored));
    published.filter_map(|c| Some(Column { i: c.id as usize - 1, name: c.stored.clone(), t: crate::answer::dtype(&c.dtype).ok()? })).collect()
}

/// A file's ranges, for the columns `cols` has a range for in the file's statistics. Both open
/// formats publish these, so a file's bounds are the same in each.
pub(crate) fn file_ranges(cols: &[Column], f: &DataFile) -> Vec<Range> {
    cols.iter().filter_map(|c| {
        let (lo, hi) = crate::bounds::Ranged::range(f, &c.name, &c.t)?;
        Some(Range { i: c.i, name: c.name.clone(), lo: Some(lo), hi: Some(hi), no_nulls: f.nulls.as_ref().is_some_and(|n| !n.contains(&c.name)) })
    }).collect()
}

fn remove(path: &str, at: u64, dv: Option<&Value>, change: bool) -> Value {
    let mut r = json!({"remove": {"path": path, "deletionTimestamp": at, "dataChange": change}});
    if let Some(dv) = dv {
        r["remove"]["deletionVector"] = dv.clone();
    }
    r
}

/// A deletion vector for these rows (positions, sorted), inline in the log: the bitmap in Z85.
pub(crate) fn vector(rows: &[u64]) -> Value {
    let bitmap = crate::scan::roaring_bytes(rows);
    json!({"storageType": "i", "pathOrInlineDv": crate::scan::z85_of(&bitmap), "sizeInBytes": bitmap.len(), "cardinality": rows.len()})
}

/// One Delta type name, for a list's elements.
fn element(t: &str) -> Option<Value> {
    let one = schema_string(&[("x".to_string(), t.to_string())])?;
    let parsed: Value = serde_json::from_str(&one).ok()?;
    Some(parsed["fields"][0]["type"].clone())
}

/// The table's columns as a Delta schema, if every type has a Delta equivalent.
pub fn schema_string(columns: &[(String, String)]) -> Option<String> {
    let fields = columns.iter().map(|(name, t)| {
        if let Some(item) = crate::answer::list_item(t) {
            // A list column (an embedding, say): Delta's array type.
            let element = element(&item)?;
            return Some(json!({"name": name, "type": {"type": "array", "elementType": element, "containsNull": true}, "nullable": true, "metadata": {}}));
        }
        if let Some(fs) = crate::column::struct_fields_of(t) {
            // A struct column (a FILE): Delta's struct type, one level (`column::struct_fields`).
            let each = fs.iter().map(|(n, t, nullable)| Some(json!({"name": n, "type": element(t)?, "nullable": nullable, "metadata": {}})));
            return Some(json!({"name": name, "type": {"type": "struct", "fields": each.collect::<Option<Vec<_>>>()?}, "nullable": true, "metadata": {}}));
        }
        let t = match t.as_str() {
            "Int64" => "long",
            "Int32" => "integer",
            "Int16" => "short",
            "Int8" => "byte",
            "Float64" => "double",
            "Float32" => "float",
            "Utf8" | "LargeUtf8" | "Utf8View" => "string",
            "Boolean" => "boolean",
            "Date32" => "date",
            "Binary" | "LargeBinary" => "binary",
            // (Delta has no fixed width: an INET's 17 bytes are binary to its readers, as Parquet's fixed-length bytes read)
            t if t.starts_with("FixedSizeBinary(") => "binary",
            // (Delta's `timestamp` is an instant; `timestamp_ntz` a wall-clock time)
            t => match t.parse() {
                Ok(DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, tz)) => if tz.is_some() { "timestamp" } else { "timestamp_ntz" },
                _ => return decimal(t).map(|(p, s)| json!({"name": name, "type": format!("decimal({p},{s})"), "nullable": true, "metadata": {}})),
            },
        };
        Some(json!({"name": name, "type": t, "nullable": true, "metadata": {}}))
    });
    Some(json!({"type": "struct", "fields": fields.collect::<Option<Vec<_>>>()?}).to_string())
}

/// Delta's checkpoint columns (the subset of the spec a reader needs: protocol, metadata, files).
fn checkpoint_schema() -> Arc<Schema> {
    let s = |n: &str| Field::new(n, DataType::Utf8, true);
    let i = |n: &str, t: DataType| Field::new(n, t, true);
    let map = |n: &str| Field::new_map(n, "key_value", Field::new("key", DataType::Utf8, false), s("value"), false, true);
    let st = |n: &str, f: Vec<Field>| Field::new(n, DataType::Struct(Fields::from(f)), true);
    let list = |n: &str| Field::new_list(n, Field::new("element", DataType::Utf8, true), true);
    Arc::new(Schema::new(vec![
        st("protocol", vec![i("minReaderVersion", DataType::Int32), i("minWriterVersion", DataType::Int32), list("readerFeatures"), list("writerFeatures")]),
        st("metaData", vec![s("id"), s("name"), s("description"), st("format", vec![s("provider"), map("options")]), s("schemaString"),
            list("partitionColumns"), map("configuration"), i("createdTime", DataType::Int64)]),
        st("add", vec![s("path"), map("partitionValues"), i("size", DataType::Int64), i("modificationTime", DataType::Int64), i("dataChange", DataType::Boolean), s("stats"),
            st("deletionVector", vec![s("storageType"), s("pathOrInlineDv"), i("offset", DataType::Int32), i("sizeInBytes", DataType::Int32), i("cardinality", DataType::Int64)])]),
        st("remove", vec![s("path"), i("deletionTimestamp", DataType::Int64), i("dataChange", DataType::Boolean)]),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Mapped by name, a field carries its column's id (`Column.id`) and the name the files hold it under, listed in
    /// SQL's order; a dropped column leaves the schema.
    #[test]
    fn a_mapped_fields_id_is_its_columns_id() {
        let meta = TableMeta::made(crate::store::Made { columns: vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into()), ("c".into(), "Int64".into()), ("d".into(), "Utf8".into())], names: [("b".to_string(), "bee".to_string())].into(), dropped: vec!["c".into()], shown: vec!["d".into()], ..Default::default() });
        let s: Value = serde_json::from_str(&table_schema(&meta, true).unwrap()).unwrap();
        let got: Vec<(u64, &str, &str)> = s["fields"].as_array().unwrap().iter().map(|f| (f["metadata"][MAPPING_ID].as_u64().unwrap(), f["name"].as_str().unwrap(), f["metadata"]["delta.columnMapping.physicalName"].as_str().unwrap())).collect();
        assert_eq!(got, [(4, "d", "d"), (1, "a", "a"), (2, "bee", "b")]);
    }

    /// A table's Delta log keeps no state in the catalog (14e-3c): each commit says what it published (`Said`), and the next
    /// is worked out from it and the table's record: a file in, files rewritten into one (no data change) after a restart,
    /// from the log alone; nothing changed, no commit; after a commit that says nothing (one before 14e-3c), the log replayed.
    #[tokio::test]
    async fn a_tables_log_says_what_it_published_and_keeps_no_state() {
        let lake = Lake::open(&format!("memory://delta-said-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped)
        let file = |n: usize| DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 3, bytes: 100, ord: n as u64, ..Default::default() };
        let commit = async |meta: &TableMeta| -> TableMeta {
            lake.cat.commit(vec![(table_key("t"), json(meta))], &[]).await.unwrap();
            let meta = (*lake.table_meta_if("t").await.unwrap().unwrap()).clone();
            assert!(publish(&lake, "t", &meta, meta.at).await.unwrap().is_none(), "no state to record");
            meta
        };
        let version = async |v: u64| -> Vec<Value> {
            let body = lake.object(&format!("data/t/_delta_log/{v:020}.json")).await.map(|b| b.to_vec()).unwrap_or_default();
            body.split(|x| *x == b'\n').filter(|l| !l.is_empty()).map(|l| serde_json::from_slice(l).unwrap()).collect()
        };
        let paths = |actions: &[Value], kind: &str| -> Vec<String> {
            let mut v: Vec<String> = actions.iter().filter_map(|a| a[kind]["path"].as_str().map(String::from)).collect();
            v.sort();
            v
        };
        let said = |actions: &[Value]| -> Said { serde_json::from_value(actions[0]["commitInfo"]["pondra"].clone()).unwrap() };
        let forget = || lake.state::<Publishing>().unwrap().heads.lock().unwrap().clear(); // (a restart)
        let mut meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        (meta.publish, meta.files) = (vec!["delta".into()], vec![file(0), file(1)]);
        let mut meta = commit(&meta).await;
        let v0 = version(0).await;
        assert_eq!(paths(&v0, "add"), ["data/f0.parquet", "data/f1.parquet"]);
        assert_eq!((said(&v0).c, said(&v0).made), (crate::stamps::newest(&meta).unwrap(), meta.made));
        assert!(v0.iter().any(|a| a.get("protocol").is_some()) && v0.iter().any(|a| a.get("metaData").is_some()));
        assert!(lake.cat.get_raw(&state_key("t", "delta")).await.unwrap().is_none(), "no state kept");
        // (a file in: it alone, as data)
        meta.files.push(file(2));
        meta.rows_at = meta.at; // (rows in, as a file commit's)
        let mut meta = commit(&meta).await;
        let v1 = version(1).await;
        assert_eq!((paths(&v1, "add"), paths(&v1, "remove")), (vec!["data/f2.parquet".to_string()], vec![]));
        assert!(v1.iter().all(|a| a.get("metaData").is_none() && a.get("protocol").is_none()), "the same schema and protocol");
        assert_eq!((v1[1]["add"]["dataChange"].clone(), said(&v1).c), (json!(true), crate::stamps::newest(&meta).unwrap()));
        // (after a restart, from the log: two files rewritten into one, the rows as they were: no data change)
        forget();
        let gone: Vec<DataFile> = meta.files.drain(1..).collect();
        meta.discard(&gone);
        meta.files.push(file(3));
        let mut meta = commit(&meta).await;
        let v2 = version(2).await;
        assert_eq!((paths(&v2, "add"), paths(&v2, "remove")), (vec!["data/f3.parquet".to_string()], vec!["data/f1.parquet".to_string(), "data/f2.parquet".to_string()]));
        assert!(v2[1..].iter().all(|a| a.as_object().unwrap().values().next().unwrap()["dataChange"] == json!(false)), "only rewritten: {v2:?}");
        // (nothing changed: no commit)
        assert!(publish(&lake, "t", &meta, meta.at).await.unwrap().is_none() && version(3).await.is_empty());
        // (a commit that says nothing, as one before 14e-3c, naming a file the table doesn't hold: the log replayed)
        let old = json!({"add": {"path": "data/old.parquet", "partitionValues": {}, "size": 1, "modificationTime": 0, "dataChange": true}});
        lake.put("data/t/_delta_log/00000000000000000003.json", old.to_string().into_bytes()).await.unwrap();
        forget();
        meta.files.push(file(4));
        meta.rows_at = meta.at;
        commit(&meta).await;
        let v4 = version(4).await;
        assert_eq!((paths(&v4, "add"), paths(&v4, "remove")), (vec!["data/f4.parquet".to_string()], vec!["data/old.parquet".to_string()]));
        assert_eq!(said(&v4).id, said(&v0).id, "its Delta id kept");
        // (the table dropped, its log with it, and one made anew in its folder: a log begun again, not a version 5 after none)
        for v in 0..=4u64 {
            lake.store.delete(&Path::from(format!("data/t/_delta_log/{v:020}.json"))).await.unwrap();
        }
        let mut anew = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        (anew.publish, anew.files, anew.made) = (vec!["delta".into()], vec![file(5)], Some((99, 1)));
        let anew = commit(&anew).await;
        assert_eq!((paths(&version(0).await, "add"), version(5).await.len()), (vec!["data/f5.parquet".to_string()], 0));
        // (that table dropped, its log with it, and undropped as it was: its log begun again, its Delta id kept)
        let id = said(&version(0).await).id;
        Copies::of(&lake, "t", "t", &["delta".to_string()]).await.unwrap().delete(&lake).await;
        assert!(version(0).await.is_empty(), "the log went with the drop");
        commit(&anew).await;
        let again = version(0).await;
        assert_eq!((paths(&again, "add"), said(&again).id, version(1).await.len()), (vec!["data/f5.parquet".to_string()], id, 0));
    }

    /// A table's copies in other formats go with it, though one published from its record keeps no state for them (its
    /// Iceberg metadata, `iceberg::told`); a staged table's folder is its live table's, so it takes none; a state there goes.
    #[tokio::test]
    async fn a_tables_copies_go_though_it_kept_no_state() {
        let lake = Lake::open(&format!("memory://copies-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        for f in ["v3.metadata.json", "version-hint.text", "d-snap-1.avro"] {
            lake.put(&format!("data/u/metadata/{f}"), b"{}".to_vec()).await.unwrap();
        }
        lake.put("data/u/_delta_log/00000000000000000000.json", b"{}".to_vec()).await.unwrap();
        let objects = async |dir: &str| futures::TryStreamExt::try_collect::<Vec<_>>(lake.store.list(Some(&Path::from(dir)))).await.unwrap().len();
        let formats = ["iceberg".to_string(), "delta".to_string()];
        let staged = Copies::of(&lake, "u$new-0123abcd", "u", &formats).await.unwrap();
        staged.delete(&lake).await;
        assert!(staged.keys().next().is_none() && objects("data/u/metadata").await == 3, "a staged table's: none");
        lake.cat.commit(vec![(state_key("u", "delta"), json(&json!({"version": 3})))], &[]).await.unwrap(); // (kept before 14e-3c)
        let copies = Copies::of(&lake, "u", "u", &formats).await.unwrap();
        assert_eq!(copies.keys().collect::<Vec<_>>(), ["x/u"], "the states it kept, for the caller's commit");
        copies.delete(&lake).await;
        assert_eq!((objects("data/u/metadata").await, objects("data/u/_delta_log").await), (0, 0), "both copies gone");
    }
}
