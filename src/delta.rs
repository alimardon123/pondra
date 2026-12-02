//! Open formats, for the tables that ask for them (`TableMeta::publish`): Pondra itself reads
//! the catalog, which is fresher; these are for engines that don't know Pondra — Spark,
//! Databricks, DuckDB, Polars, Trino, Athena, Snowflake. Iceberg is in `iceberg.rs`; Delta here.
//! A table's Parquet files already live in `data/{table}/`; this keeps that folder's
//! `_delta_log/` in step with the catalog: one JSON commit per change to the table's file list,
//! plus a Parquet checkpoint every 10 commits so readers never replay a long log; the last 100
//! versions are kept (`HISTORY`).
//!
//! The catalog stays the source of truth: a commit is derived only from what the catalog has
//! already committed, so a crash can at worst leave the Delta log one step behind.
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

/// What the Delta log says right now (kept in the catalog under `x/{table}`).
#[derive(Serialize, Deserialize, Default)]
struct Published {
    version: Option<u64>,
    id: String,
    schema: String,
    /// The sealed manifests whose files are in the log (path -> how many), and the inline files
    /// (path in the table folder -> (bytes, published at ms)). Both are small: a manifest holds
    /// up to 4,096 files, and only `INLINE` files are listed inline.
    #[serde(default)]
    manifests: BTreeMap<String, u64>,
    #[serde(default, alias = "files")]
    inline: BTreeMap<String, (u64, u64)>,
    /// The files published with a deletion vector (path in the table folder -> its descriptor):
    /// rows deleted by position (ADR-029 §4). Once there is one, the log's protocol says so.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    dvs: BTreeMap<String, Value>,
    #[serde(default)]
    vectors: bool,
    /// The table's rows as of the last commit (`TableMeta::rows_at`, its last purge): a commit whose
    /// files changed but not these only rewrote them (`dataChange: false`, which a stream reading
    /// the table's changes passes over).
    #[serde(default)]
    rows: (u64, u64),
    /// The table's `made` when its log was last written. Another (one made in place of it: CREATE OR REPLACE) goes on
    /// in the same log, as Delta's own replace keeps its history, but under a Delta table id of its own, so a reader
    /// knows the versions before for another table's (`sharing::log_of`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    made: Option<(u64, u64)>,
    /// Each kept Delta version (as many as `HISTORY`) and the version of ours its publish read (`publish_named`'s `at`): the
    /// table as Pondra held it then, which the version showed up to a tier round behind (redesign step 14a).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    ours: BTreeMap<u64, u64>,
}

/// What a lake keeps of its publishing (invariant 301): its rounds take turns (`one`), and each table's metadata as it was
/// last published, by its key (`seen`), so a table that hasn't changed since is skipped without loading its manifests.
/// Two lakes in one process publish apart: a table of one is never taken as seen by the other's.
#[derive(Default)]
pub struct Publishing {
    one: tokio::sync::Mutex<()>,
    seen: std::sync::Mutex<std::collections::HashMap<String, u64>>,
}

impl crate::lake_state::LakeState for Publishing {
    const NAME: &'static str = "published";
    const ABOUT: &'static str = "its tables' metadata as last published in Delta and Iceberg, and its publishing's turn";
    fn make() -> Self {
        Publishing::default()
    }
}

/// Every table in every format it's published in at once (each is an object-store write or
/// two), then one catalog write that records what was published. One round at a time, each
/// starting from the last one's recorded state: a tiering round and a `CHECKPOINT` publishing at
/// once both wrote an Iceberg table's next version, and the second failed (real R2, round 21).
pub async fn publish_all(lake: &Lake) -> Result<()> { publish_named(lake, &[]).await }

/// `publish_all`, and the version of `named`'s table carries that engine's snapshot id (ADR-028).
pub async fn publish_named(lake: &Lake, named: &[crate::iceberg::Named<'_>]) -> Result<()> {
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
        // (not as Iceberg while its struct columns' files wait to be checked for their fields' ids: `tier::unchecked`)
        let formats = futures::future::join_all(meta.publish.iter().filter(|f| refused(meta, f).is_none() && !(*f == "iceberg" && crate::tier::unchecked(meta))).map(|format| async move {
            match format.as_str() {
                "delta" => publish(lake, table, meta, at).await,
                _ => crate::iceberg::publish(lake, table, meta, named.iter().find(|n| n.table == table), at).await,
            }
        }))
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

/// Why `meta` can't be published as `format`, if it can't. Asked wherever publishing is asked for
/// (`write::create_table`, `ALTER SHARE … ADD TABLE`) and refused there by name; the node's own
/// `--publish` leaves such a table out with a notice. A table refused is never published
/// (`publish_named`): another engine would read rows that aren't the table's.
pub fn refused(meta: &TableMeta, format: &str) -> Option<String> {
    if !meta.file_format.is_empty() {
        return Some(format!("its files are written in {} (file_format), and other engines read a published table's as Parquet", meta.file_format));
    }
    if meta.finish.is_some() {
        return Some("its files hold partial rows, finished as they are read (an average, a variance, a HAVING)".into());
    }
    if meta.history.is_some() {
        return Some("a history view's __start_at and __end_at are worked out as it is read".into());
    }
    let carried = |t: &str| match format {
        "delta" => schema_string(&[(String::new(), t.to_string())]).is_some(),
        _ => crate::iceberg::carries(t),
    };
    // (a part is named by the value as its type shows it, an INET's address, which neither format's partition values hold)
    let parted = meta.partition.as_deref().and_then(|p| crate::partition::Spec::parse(p).ok()).map_or(vec![], |s| s.columns().into_iter().map(str::to_string).collect());
    if let Some((_, name, held)) = meta.live().filter(|(s, _, _)| parted.iter().any(|p| p == s)).find_map(|(s, n, _)| Some((s, n, meta.held_of(s).filter(|h| crate::column_types::stored(h).is_some())?))) {
        return Some(format!("it is partitioned by {name}, an {}, whose parts {format} doesn't name yet", held.to_uppercase()));
    }
    let (s, name, t) = meta.live().filter(|(s, _, _)| !meta.marker(s)).find(|(_, _, t)| !carried(t))?;
    let t = meta.held_of(s).filter(|h| crate::column_types::stored(h).is_some()).map_or_else(|| t.to_string(), str::to_uppercase); // (a FILE, not its struct)
    Some(format!("{format} has no type for {name} ({t})"))
}

/// What a new table's maker is told when the node's `--publish` asks for a format `refused` says it
/// can't be published in (it is left out of that format).
pub fn left_out(name: &str, meta: &TableMeta) -> Option<String> {
    let no: Vec<(String, String)> = crate::store::default_publish().into_iter().filter_map(|f| refused(meta, &f).map(|why| (f, why))).collect();
    let (formats, mut whys): (Vec<String>, Vec<String>) = no.into_iter().unzip();
    whys.dedup(); // (a view's reason is the same for both)
    (!formats.is_empty()).then(|| format!("{name} isn't published as {}, though --publish asks for it: {}", formats.join(" or "), whys.join("; ")))
}

/// The Delta log's records in the catalog (`records`); Iceberg's `i/` is iceberg's.
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "x/", owner: "delta", holds: "a table's published Delta log: its version and files (state_key)" }];

/// The catalog key of a table's published state in `format`: the Delta log's (`x/`) or the Iceberg metadata's (`i/`).
pub fn state_key(table: &str, format: &str) -> String {
    match format {
        "delta" => format!("x/{table}"),
        _ => format!("i/{table}"),
    }
}

/// The id a table's copy in `format` is known by (Iceberg's `table-uuid`, Delta's table id), made at its first version there
/// and kept in its record from then on (`x/`, `i/`): a rename moves the record (`ddl::move_entry`), and a CREATE OR REPLACE
/// keeps Iceberg's (`iceberg::reset`). It is worked out, not drawn, from where the lake is, the table's name and when it was
/// made (`TableMeta::made`), so a first version written again (an attempt that crashed before it was recorded, the next
/// leader's) is the same bytes (redesign step 14a). A table from before `made` was kept gets a random one, as before.
pub(crate) fn outside_id(lake: &str, table: &str, made: Option<(u64, u64)>, format: &str) -> String {
    let Some((n, ms)) = made else { return uuid::Uuid::new_v4().to_string() };
    let said = crate::crypto::sha256(format!("{lake}\u{1f}{table}\u{1f}{n}\u{1f}{ms}\u{1f}{format}").as_bytes());
    let bytes: [u8; 16] = said[..16].try_into().expect("16 of 32 bytes");
    uuid::Builder::from_custom_bytes(bytes).into_uuid().to_string()
}

/// A table's published copies, as a drop or a replace takes them out: their states (`keys`) go in the caller's commit and
/// their objects (`delete`) after it, so other engines read the copies until the commit, and no state is left naming
/// objects that are gone.
pub struct Copies {
    table: String,
    folder: String,
    formats: Vec<String>,
}

impl Copies {
    /// Those of `formats` whose state the catalog holds for `table`: only those have objects of the table's in `folder` (a
    /// staged table has none, and its folder is its live table's).
    pub async fn of(lake: &Lake, table: &str, folder: &str, formats: &[String]) -> Result<Copies> {
        let mut found = vec![];
        for format in formats {
            if lake.cat.get_raw(&state_key(table, format)).await?.is_some() {
                found.push(format.clone());
            }
        }
        Ok(Copies { table: table.to_string(), folder: folder.to_string(), formats: found })
    }

    /// Their catalog keys, for the caller's commit to delete.
    pub fn keys(&self) -> impl Iterator<Item = String> + '_ { self.formats.iter().map(|f| state_key(&self.table, f)) }

    /// Deletes their objects (each format's Delta log or Iceberg metadata), once the commit is in. A failure is logged: no
    /// state names them any more, so they are garbage.
    pub async fn delete(&self, lake: &Lake) {
        for format in &self.formats {
            let dir = match format.as_str() {
                "delta" => format!("data/{}/_delta_log", self.folder),
                _ => format!("data/{}/metadata", self.folder),
            };
            let listed: Result<Vec<_>, _> = futures::TryStreamExt::try_collect(lake.store.list(Some(&Path::from(dir)))).await;
            match listed {
                Ok(objects) => drop(futures::future::join_all(objects.iter().map(|o| lake.delete(o.location.as_ref()))).await),
                Err(e) => eprintln!("{}: deleting its {format} copy: {e:#}", self.table),
            }
        }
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

/// The table's next Delta commit, if its files changed; returns the new publish state to record. `at`: the version of ours it
/// stands for (`Published::ours`).
async fn publish(lake: &Lake, table: &str, meta: &TableMeta, at: u64) -> Result<Option<(String, Vec<u8>)>> {
    let Some(parts) = publishable(lake, meta).await? else { return Ok(None) };
    let (dir, key) = (format!("data/{}/", meta.folder(table)), state_key(table, "delta"));
    let mut state: Published = lake.cat.get(&key).await?.unwrap_or_default();
    // (once a column was renamed or dropped, Delta's column mapping stays on: it can't be turned off)
    let mapped = meta.mapped() || state.schema.contains(MAPPING_ID);
    let Some(schema) = table_schema(meta, mapped) else { return Ok(None) }; // a type Delta can't carry
    let cols = columns(meta);
    // Only the manifests that came or went are read: their files are what the log gains or loses.
    let now: BTreeMap<String, u64> = parts.manifests.iter().map(|m| (m.path.clone(), m.files)).collect();
    let came: Vec<&crate::manifest::Manifest> = parts.manifests.iter().filter(|m| !state.manifests.contains_key(&m.path)).collect();
    let went: Vec<crate::manifest::Manifest> = state.manifests.keys().filter(|p| !now.contains_key(*p)).map(|p| crate::manifest::Manifest { path: p.clone(), ..Default::default() }).collect();
    let gained = load(lake, came.into_iter().cloned().collect()).await?;
    let lost = load(lake, went).await?;
    let mut want: BTreeMap<String, &DataFile> = gained.iter().map(|f| (name(&dir, f), f)).collect();
    want.extend(parts.inline.iter().map(|f| (name(&dir, f), f)));
    let lost: BTreeMap<String, u64> = lost.iter().map(|f| (name(&dir, f), f.bytes)).collect();
    let mut gone: BTreeMap<String, u64> = lost.iter().map(|(p, b)| (p.clone(), *b)).collect();
    gone.extend(state.inline.iter().filter(|(p, _)| !want.contains_key(*p)).map(|(p, (b, _))| (p.clone(), *b)));
    // A file with rows deleted by position goes in with its deletion vector (the same one again,
    // unless more of its rows were deleted since); one whose vector changed goes out and back in.
    let mut dvs = BTreeMap::new();
    for (p, f) in want.iter().filter(|(_, f)| f.deleted > 0) {
        let same = state.dvs.get(p).filter(|d| d["cardinality"].as_u64() == Some(f.deleted));
        dvs.insert(p.clone(), match same {
            Some(d) => d.clone(),
            None => vector(&crate::lake_scan::deleted_rows(lake, f).await?),
        });
    }
    let was = |p: &String| state.inline.contains_key(p) || lost.contains_key(p);
    let changed = |p: &String| was(p) && state.dvs.get(p) != dvs.get(p);
    let adds: Vec<(String, &DataFile)> = want.iter().filter(|(p, _)| !was(p) || changed(p)).map(|(p, f)| (p.clone(), *f)).collect();
    adds.iter().try_for_each(|(_, f)| crate::file_formats::published(f))?; // (other engines read Parquet: a file kept from another format holds the commit back)
    let removes: Vec<String> = gone.keys().filter(|p| !want.contains_key(*p)).chain(want.keys().filter(|p| changed(p))).cloned().collect();
    let anew = state.version.is_some() && state.made.is_some() && state.made != meta.made; // (made in place of the one published)
    if state.version.is_some() && adds.is_empty() && removes.is_empty() && state.schema == schema && !anew {
        return Ok(None);
    }
    let (mut version, ms) = (state.version.map_or(0, |v| v + 1), crate::log::now_ms());
    if state.id.is_empty() || anew {
        state.id = outside_id(&lake.url, table, meta.made, "delta");
    }
    state.made = meta.made;
    let vectors = state.vectors || !dvs.is_empty();
    let rows_now = (meta.rows_at, meta.purged());
    let change = state.version.is_none() || state.rows != rows_now;
    let (mut adds, mut removes) = (adds, removes);
    loop {
        let mut actions = vec![];
        if version == 0 || protocol(&state.schema, state.vectors) != protocol(&schema, vectors) {
            actions.push(protocol(&schema, vectors));
        }
        if state.schema != schema || state.vectors != vectors || anew {
            actions.push(metadata(&state.id, table, &schema, ms, vectors));
        }
        actions.extend(removes.iter().map(|p| remove(p, ms, state.dvs.get(p), change)));
        actions.extend(adds.iter().map(|(p, f)| add(p, f, &cols, ms, dvs.get(p), change)));
        let body = actions.iter().map(Value::to_string).collect::<Vec<_>>().join("\n");
        // Written once, never overwritten. If it's already there, an earlier attempt wrote it and
        // crashed before recording it: it was derived from committed state too, so whatever it
        // published counts, and this commit carries only what is left over (usually nothing).
        if lake.put(&format!("{dir}_delta_log/{version:020}.json"), body.into_bytes()).await.is_ok() {
            break;
        }
        let earlier = lake.store.get(&Path::from(format!("{dir}_delta_log/{version:020}.json"))).await?.bytes().await?;
        let (added, removed) = applied(&earlier)?;
        adds.retain(|(p, _)| !added.contains(p));
        removes.retain(|p| !removed.contains(p));
        state.schema = schema.clone();
        version += 1;
        if adds.is_empty() && removes.is_empty() {
            version -= 1; // (nothing left to write: that commit is where the log stands)
            break;
        }
    }
    // (the vectors of the files in the manifests kept stay as they were)
    state.dvs.retain(|p, _| !gone.contains_key(p) && !want.contains_key(p));
    state.dvs.extend(dvs);
    state.vectors = vectors;
    state.rows = rows_now;
    state.version = Some(version);
    state.ours.insert(version, at);
    while state.ours.len() as u64 > HISTORY {
        state.ours.pop_first();
    }
    state.schema = schema;
    state.manifests = now;
    state.inline = parts.inline.iter().map(|f| (name(&dir, f), (f.bytes, ms))).collect();
    if version > 0 && version % CHECKPOINT_EVERY == 0 {
        checkpoint(lake, &dir, version, &state, table, meta).await?;
    }
    Ok(Some((key, json(&state))))
}

/// A file's path inside the table's folder, as Delta lists it.
fn name(dir: &str, f: &DataFile) -> String { f.path.strip_prefix(dir).unwrap_or(&f.path).to_string() }

/// The files of these manifests (a manifest is immutable, so this is read once per manifest).
async fn load(lake: &Lake, manifests: Vec<crate::manifest::Manifest>) -> Result<Vec<DataFile>> {
    let mut out = vec![];
    for m in &manifests {
        out.extend(crate::manifest::files(lake, m).await?);
    }
    Ok(out)
}

/// What a commit added and removed (paths), to take over one an earlier attempt wrote.
fn applied(commit: &[u8]) -> Result<(std::collections::HashSet<String>, std::collections::HashSet<String>)> {
    let (mut added, mut removed) = (std::collections::HashSet::new(), std::collections::HashSet::new());
    for line in commit.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
        let a: Value = serde_json::from_slice(line)?;
        if let Some(p) = a["add"]["path"].as_str() {
            added.insert(p.to_string());
        }
        if let Some(p) = a["remove"]["path"].as_str() {
            removed.insert(p.to_string());
        }
    }
    Ok((added, removed))
}

/// A Parquet snapshot of the table (protocol, metadata, live files), so a reader starts here
/// instead of replaying every JSON commit. Arrow's JSON reader builds the nested columns from
/// the same action objects the commits use.
async fn checkpoint(lake: &Lake, dir: &str, version: u64, state: &Published, table: &str, meta: &TableMeta) -> Result<()> {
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
    tx.send(vec![protocol(&state.schema, state.vectors), metadata(&state.id, table, &state.schema, 0, state.vectors)]).await?;
    for m in crate::manifest::list(lake, meta).await? {
        let files = crate::manifest::files(lake, &m).await?;
        let listed = files.iter().map(|f| (f.path.strip_prefix(dir).unwrap_or(&f.path), f));
        tx.send(listed.map(|(p, f)| add(p, f, &cols, 0, state.dvs.get(p), false)).collect()).await?;
    }
    let inline = meta.files.iter().map(|f| (f.path.strip_prefix(dir).unwrap_or(&f.path), f)); // (as just published: `state.inline`)
    tx.send(inline.map(|(p, f)| add(p, f, &cols, state.inline.get(p).map_or(0, |x| x.1), state.dvs.get(p), false)).collect()).await?;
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
fn table_schema(meta: &TableMeta, mapped: bool) -> Option<String> {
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
fn add(path: &str, f: &DataFile, cols: &[Column], at: u64, dv: Option<&Value>, change: bool) -> Value {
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
fn vector(rows: &[u64]) -> Value {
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

    /// A table's id in another format is worked out from its lake, name and making, so writing its first version again
    /// gives the same one; each format's is its own, a table made again gets another, and one from before `made` a random one.
    #[test]
    fn an_outside_id_is_the_same_for_the_same_table() {
        let id = |lake: &str, table: &str, made: Option<(u64, u64)>, format: &str| outside_id(lake, table, made, format);
        let one = id("s3://b/lake", "sales", Some((7, 1_700_000_000_000)), "iceberg");
        assert_eq!(one, id("s3://b/lake", "sales", Some((7, 1_700_000_000_000)), "iceberg"));
        assert!(uuid::Uuid::parse_str(&one).is_ok(), "{one}");
        for other in [id("s3://b/lake", "sales", Some((7, 1_700_000_000_000)), "delta"), id("s3://b/lake", "sales", Some((9, 1_700_000_000_001)), "iceberg"),
                      id("s3://b/other", "sales", Some((7, 1_700_000_000_000)), "iceberg"), id("s3://b/lake", "orders", Some((7, 1_700_000_000_000)), "iceberg")] {
            assert_ne!(one, other);
        }
        assert_ne!(id("s3://b/lake", "sales", None, "iceberg"), id("s3://b/lake", "sales", None, "iceberg"), "made before `made` was kept: random");
    }
}
