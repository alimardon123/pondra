//! Delta Lake tables, read natively (ADR-026): `delta_scan('s3://…/table')` and the tables of a
//! folder attached `(TYPE delta)`. The log — JSON commits and Parquet checkpoints (classic, in
//! parts, and v2 with sidecars) — replayed to the table's files, schema and features: column
//! mapping (by name and by id), partition values, deletion vectors, statistics that skip files,
//! and an older version (`version => n`). A reader feature not handled here is refused by name,
//! never read wrongly.
//! In the core over `reach::Reach`, so a page reads a lake's published Delta tables too; a node's `TableMeta` is made
//! from what it finds (`ext::table_meta`).
use pondra_base::sorts::Sorts;
use crate::data_file::DataFile;
use crate::ext::Found;
use crate::ledger::ByteLru;
use crate::reach::Reach;
use crate::scan::{Delete, Outside};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::object_store::{path::Path, ObjectMeta, ObjectStoreExt};
use serde_json::value::RawValue;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

/// The `delta` extension's type of connection: a folder of Delta tables, attached as a database (`ATTACH … (TYPE delta)`).
#[cfg(feature = "lake")]
pub static DELTA: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "delta",
    requires: &[],
    register: |r| {
        r.section_mut::<crate::connections::ConnectionTypes>().add(&TABLES);
        r.section_mut::<crate::table_formats::TableFormats>().add(&FORMAT);
        r.section_mut::<crate::records::Prefixes>().add(crate::delta::PREFIXES);
        r.section_mut::<crate::outside::Views>().add(&crate::delta::VIEW);
        r.section_mut::<crate::store::Published>().add("delta logs", crate::delta::delta_log); // (written, never read: `store::published`)
        r.section_mut::<crate::lake_state::Registered>().add::<Logs>();
        r.section_mut::<crate::lake_state::Registered>().add::<crate::delta::Heads>(); // (each table's Delta log as this node last wrote it)
        #[cfg(feature = "doors")] // (how the sharing door reads a shared table: `objects::shared_version`)
        r.section_mut::<crate::objects::SharedReader>().set(shared_version);
    },
};

#[cfg(feature = "lake")]
const TABLES: crate::connections::ConnectionType = {
    use crate::connections::{ConnectionType, Holds, READ_ONLY, SECRET, URL};
    ConnectionType { name: "delta", holds: Holds::Tables, options: &[URL, SECRET, READ_ONLY], schemes: &[], secret_types: &["s3", "r2", "gcs", "azure"], about: "a folder of Delta tables, on the machine or in a bucket: url = 's3://bucket/tables'", open: None }
};

/// The reader features read here (Delta's protocol, reader version 3).
const FEATURES: &[&str] = &["columnMapping", "deletionVectors", "timestampNtz", "typeWidening", "typeWidening-preview", "v2Checkpoint", "vacuumProtocolCheck"];

/// A table as its log says at a version.
#[derive(Default, Clone)]
pub struct Log {
    pub version: i64,
    pub protocol: Value,
    pub metadata: Value,
    files: HashMap<String, Value>, // add actions, by logical file (its path and deletion vector)
    pub txns: HashMap<String, u64>, // the writers' transactions applied (their app ids), by the version that holds each
    tip: Option<Tip>, // its newest commit's file, as it was read: a table deleted and written again at the same place has another
}

/// A commit's file: what its store said of it, and a hash of its bytes where it was read by its name (`commit`), not found in a listing.
#[derive(Clone)]
struct Tip {
    file: ObjectMeta,
    hash: Option<u64>,
}

impl Tip {
    /// Is this file, read again, still that one? By what its store says, or by its bytes: a web server may name another e-tag
    /// each time it answers (two machines behind one name, each with its own).
    fn is(&self, now: &Tip) -> bool { same_file(&self.file, &now.file) || (self.hash.is_some() && self.hash == now.hash) }
}

/// Are these two looks at one name the same file: by its e-tag, or by its time and size where a store gives none.
fn same_file(a: &ObjectMeta, b: &ObjectMeta) -> bool {
    match (&a.e_tag, &b.e_tag) {
        (Some(a), Some(b)) => a == b,
        _ => (a.last_modified, a.size) == (b.last_modified, b.size),
    }
}

impl Log {
    /// About the memory it holds: its actions as parsed, and each writer's transaction.
    fn bytes(&self) -> usize {
        let json = crate::ledger::json_bytes;
        json(&self.protocol) + json(&self.metadata) + self.files.iter().map(|(k, v)| 64 + k.len() + json(v)).sum::<usize>() + self.txns.keys().map(|k| 64 + k.len()).sum::<usize>()
    }

    /// Its newest commit, and the file it was read from, where that is known.
    fn newest(&self) -> Option<(i64, &Tip)> { Some((self.version, self.tip.as_ref()?)) }

    /// The table's files, as their add actions.
    pub fn live(&self) -> impl Iterator<Item = &Value> { self.files.values() }

    /// A version made from these actions, not replayed from a folder: a table served from its record (`served`).
    pub fn of(version: i64, actions: &[Value]) -> Log {
        let mut log = Log { version, ..Default::default() };
        actions.iter().for_each(|a| log.apply(a, version as u64, false));
        log
    }

    /// One action, of the commit (or checkpoint) at version `at`. A checkpoint's removes are tombstones for cleanup: its adds are the table.
    fn apply(&mut self, a: &Value, at: u64, checkpoint: bool) {
        if let Some(p) = a.get("protocol") {
            self.protocol = p.clone();
        }
        if let Some(m) = a.get("metaData") {
            self.metadata = m.clone();
        }
        if let Some(add) = a.get("add") {
            self.files.insert(logical(add), add.clone());
        }
        if let (Some(r), false) = (a.get("remove"), checkpoint) {
            self.files.remove(&logical(r));
        }
        if let Some(id) = a["txn"]["appId"].as_str() {
            self.txns.insert(id.to_string(), at);
        }
    }
}

/// A file's identity: its path and deletion vector (a new vector makes it a new logical file).
fn logical(a: &Value) -> String {
    let dv = &a["deletionVector"];
    format!("{}|{}{}@{}", a["path"].as_str().unwrap_or_default(), dv["storageType"].as_str().unwrap_or_default(), dv["pathOrInlineDv"].as_str().unwrap_or_default(), dv["offset"])
}

/// The Delta logs a lake replayed, by table (its state, `lake_state.rs`): a commit, once written, never changes, so the
/// next statement reads only the commits after the newest it knows, once it sees that one is still there (`Log::tip`: a table
/// deleted and made again starts over at 0, 12-22). The newest 16 tables', each charged its parsed
/// actions (`Log::bytes`) to the lake's line (`cache_bytes{cache="delta_logs"}`), which takes them back when it needs
/// the memory.
pub struct Logs(Mutex<ByteLru<String, Arc<Log>>>);

impl crate::lake_state::LakeState for Logs {
    const NAME: &'static str = "delta_logs";
    const ABOUT: &'static str = "the logs of the Delta tables it read, replayed to their newest version, and of the tables it served as Delta from their record, by table";

    fn make() -> Self { Logs(Mutex::new(ByteLru::new(usize::MAX).with_count(16))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Logs {
    fn held(&self) -> usize { crate::ledger::Charged::held(&self.0) }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::Charged::give_back(&self.0, bytes) }

    fn gives_back(&self) -> bool { true }
}

impl Logs {
    /// The newest log of `root` kept (a table served from its record: `served:` and its name).
    fn known(&self, root: &str) -> Option<Arc<Log>> { self.0.lock().unwrap_or_else(|e| e.into_inner()).get(root).cloned() }

    /// Keeps a replayed log as the newest `root` knows, charged what it holds; what leaves goes after the lock.
    fn seen(&self, root: &str, log: &Arc<Log>) {
        let left = self.0.lock().unwrap_or_else(|e| e.into_inner()).put(root.to_string(), log.clone(), log.bytes());
        drop(left);
    }

    /// Forgets what is kept of `root`.
    fn forget(&self, root: &str) { self.0.lock().unwrap_or_else(|e| e.into_inner()).pop(root); }
}

/// A table's version as Delta, made from its record when a reader asks, with no log written: what the share door serves
/// (`shared_version`). Its newest (`at` None) or the version as of commit `at`, a past one read from the stamps
/// (`stamps::files_at`, its sealed files' own by `held_at`). A version's number is the commit that made it
/// (`stamps::newest`), as an Iceberg table served from its record numbers its snapshot; before the record is stamped,
/// a print of what it holds. A past version is listed with the table's columns now. Each is kept beside the logs
/// replayed (`Logs`) until the record changes, and a file's deletion vector is made again only once more of its rows
/// are deleted. None: a table Delta can't carry (a keyed table's files before they are merged, a type Delta has none of).
pub async fn served(lake: &crate::store::Lake, table: &str, meta: &crate::store::TableMeta, at: Option<u64>) -> anyhow::Result<Option<Arc<Log>>> {
    use crate::delta::{add, load, metadata, name, protocol, table_schema, vector};
    use crate::outside::columns;
    use crate::outside::publishable;
    use crate::stamps::{files_at, held_at, newest, rewound};
    let Some(parts) = publishable(lake, meta).await? else { return Ok(None) };
    let Some(schema) = table_schema(meta, meta.mapped()) else { return Ok(None) };
    let print = || {
        let mut held: Vec<String> = vec![schema.clone(), format!("{:?}", meta.made)];
        held.extend(parts.manifests.iter().map(|m| m.path.clone()));
        held.extend(parts.inline.iter().map(|f| format!("{}\0{}\0{}", f.path, f.bytes, f.deleted)));
        i64::from_str_radix(&crate::users::sha256(&held.join("\0"))[..15], 16).expect("hex digits").max(1)
    };
    let last = newest(meta).map_or_else(print, |c| c as i64);
    let at = at.filter(|c| *c as i64 != last); // (its newest asked by its number: as when not)
    if let Some(c) = at {
        ensure!(meta.key.is_empty(), "a keyed table's past versions are those of the Delta log it publishes");
        ensure!(c <= meta.at, "no version {c} yet: its newest is {last}");
        ensure!(files_at(meta, c).is_some(), "its versions are told from {} on (when it was made, the lake began keeping them, or the files of those before were deleted)", meta.stamped);
    }
    let (logs, key) = (lake.state::<Logs>()?, format!("served:{table}"));
    let asked = at.map_or_else(|| key.clone(), |c| format!("{key}@{c}"));
    let version = at.map_or(last, |c| c as i64);
    let before = logs.known(&asked);
    if let Some(hit) = before.as_ref().filter(|l| l.version == version && l.metadata["schemaString"].as_str() == Some(schema.as_str())) {
        return Ok(Some(hit.clone()));
    }
    let dir = format!("data/{}/", meta.folder(table));
    let files: Vec<DataFile> = match at {
        None => {
            let mut files = load(lake, parts.manifests).await?;
            files.extend(parts.inline);
            files
        }
        Some(c) => {
            let mut files: Vec<DataFile> = load(lake, parts.manifests).await?.into_iter().filter(|f| held_at(f, c)).map(|f| rewound(f, c)).collect();
            files.extend(files_at(meta, c).into_iter().flatten().map(std::borrow::Cow::into_owned));
            files
        }
    };
    files.iter().try_for_each(crate::file_formats::published)?; // (other engines read Parquet)
    // (a file's vector as last served, kept while no more of its rows were deleted: a file's deletes only grow)
    let newest_log = if at.is_some() { logs.known(&key) } else { before };
    let was: HashMap<&str, &Value> = newest_log.iter().flat_map(|l| l.live()).filter_map(|a| Some((a["path"].as_str()?, &a["deletionVector"]))).filter(|(_, d)| !d.is_null()).collect();
    let mut dvs = std::collections::BTreeMap::new();
    for f in files.iter().filter(|f| f.deleted > 0) {
        let p = name(&dir, f);
        let dv = match was.get(p.as_str()).filter(|d| d["cardinality"].as_u64() == Some(f.deleted)) {
            Some(d) => (*d).clone(),
            None => vector(&crate::lake_scan::deleted_rows(lake, f).await?),
        };
        dvs.insert(p, dv);
    }
    let (cols, vectors) = (columns(meta), !dvs.is_empty());
    // (its id and times are the table's own: the same answer on every node, for as long as the table is the one made then)
    let (id, ms) = (crate::table_formats::outside_id(&lake.url, table, meta.made.or(Some((0, 0))), "delta"), meta.made.map_or(0, |m| m.1));
    let mut actions = vec![protocol(&schema, vectors), metadata(&id, table, &schema, ms, vectors)];
    actions.extend(files.iter().map(|f| {
        let p = name(&dir, f);
        add(&p, f, &cols, ms, dvs.get(&p), true)
    }));
    let log = Arc::new(Log::of(version, &actions));
    logs.seen(&asked, &log);
    Ok(Some(log))
}

/// The table at `root` (its latest version, or `version`), as a table of files.
/// Delta's table format (`table_formats`): `delta_scan('…')`, a folder's Delta log. (`USING delta` comes in 1.1.)
#[cfg(feature = "lake")]
pub const FORMAT: crate::table_formats::TableFormat = crate::table_formats::TableFormat {
    name: "delta",
    abilities: &[crate::table_formats::Ability::Read, crate::table_formats::Ability::AsOf, crate::table_formats::Ability::Insert, crate::table_formats::Ability::CopyTo],
    options: &["version"],
    past: &["version"],
    resolve: |lake, spec, scope| {
        Box::pin(async move {
            let found = resolve(&crate::ext::Asking { lake, scope }, &crate::ddl::full(&spec.urls[0])?, crate::ext_names::version(spec)?).await?; // (a folder named relatively: from where the node runs)
            Ok(crate::table_formats::Resolved { meta: crate::ext::table_meta(found), vouched: None, then: None })
        })
    },
    prime: None,
    splits: None,
    first: None,
    given: None,
    upkeep: None,
    hint: None,
    registered: None,
    write: Some(&crate::write_delta::WRITE),
};

pub async fn resolve(reach: &impl Reach, root: &str, version: Option<i64>) -> Result<Found> {
    let log = replay(reach, root, version).await?;
    table(root, &log.protocol, &log.metadata, log.files.values())
}

/// A table of files from a version's protocol, metadata and add actions (a log's, or what a Delta
/// Sharing server answered: `sharing::read`).
pub fn table<'a>(root: &str, protocol: &Value, metadata: &Value, adds: impl Iterator<Item = &'a Value>) -> Result<Found> {
    features(root, protocol)?;
    let (columns, partitions, mapped) = schema(root, metadata)?;
    let types: HashMap<&str, DataType> = columns.iter().map(|(p, _, t)| (p.as_str(), t.clone())).collect();
    let mut files: Vec<DataFile> = adds.map(|add| file(root, add, &partitions, &types)).collect::<Result<_>>()?;
    files.order_by(|a, b| a.path.cmp(&b.path)); // (every node lists them in one order)
    let physical = if mapped { physical_types(metadata)? } else { HashMap::new() }; // (a struct's fields as its files name them)
    let files_type = |p: &String, t: &DataType| crate::answer::type_name(physical.get(p).unwrap_or(t));
    Ok(Found {
        columns: columns.iter().map(|(p, _, t)| (p.clone(), files_type(p, t))).collect(),
        names: columns.iter().filter(|(p, l, _)| mapped && p != l).map(|(p, l, _)| (p.clone(), l.clone())).collect(),
        logical_types: columns.iter().filter(|(p, _, t)| physical.contains_key(p) && files_type(p, t) != crate::answer::type_name(t)).map(|(p, _, t)| (p.clone(), crate::answer::type_name(t))).collect(),
        files,
    })
}

/// A table's version as a share hands it out: its log at `version` replayed from `root`, or, for a table served from its
/// record (`record`: one shared without its history that publishes no Delta log), its newest made from that (`served`).
pub async fn shared(reach: &impl Reach, root: &str, version: Option<i64>, record: Option<(&crate::store::Lake, &str, &crate::store::TableMeta)>) -> Result<Arc<Log>> {
    match record {
        Some((lake, table, meta)) => {
            let at = version.map(|v| u64::try_from(v).map_err(|_| anyhow::anyhow!("no version {v}"))).transpose()?;
            served(lake, table, meta, at).await?.ok_or_else(|| crate::codes::coded("0A000", "Delta has no type for one of its columns: cast it in a materialized view, and share that"))
        }
        None => replay(reach, root, version).await,
    }
}

/// A shared table at `version` (its newest if none), as the sharing door hands it out (`objects::shared_version`): from its
/// entry `meta` as the door has it, then that version (`shared`), and for a past one the newest too. A past version of another Delta
/// table id than the newest's is of the table this one was made in place of (CREATE OR REPLACE: `delta::Said::made`),
/// another table, which the share, granted on the one there now, doesn't serve.
#[cfg(feature = "doors")]
fn shared_version<'a>(lake: &'a crate::store::Lake, table: &'a str, meta: Option<Arc<crate::store::TableMeta>>, version: Option<i64>) -> futures::future::BoxFuture<'a, Result<Arc<dyn crate::objects::SharedVersion>, crate::objects::Unshared>> {
    use crate::objects::Unshared;
    Box::pin(async move {
        // (a recipient is no one here: a share's tables are the lake's own, whose files its own store reads, no
        // secret asked)
        let reach = crate::ext::Asking { lake, scope: &crate::auth::Scope::nothing() };
        let meta = meta.ok_or(Unshared::Gone)?;
        let folder = format!("data/{}", meta.folder(table));
        let root = format!("{}/{folder}", lake.url.trim_end_matches('/'));
        // (a table that publishes no Delta log is served from its record as a recipient asks, nothing written: its
        // newest version, or a past one its stamps tell, for a share WITH HISTORY)
        let record = (!meta.publish.iter().any(|f| f == "delta")).then_some((lake, table, &*meta));
        let at = |version: Option<i64>| {
            let (reach, root) = (&reach, &root);
            async move {
                shared(reach, root, version, record).await.map_err(|e| match version {
                    Some(v) => Unshared::NoVersion(v, e),
                    None => Unshared::Unavailable(record.is_some(), e),
                })
            }
        };
        let log = at(version).await?;
        if let Some(v) = version {
            if log.metadata["id"] != at(None).await?.metadata["id"] {
                return Err(Unshared::Replaced(v));
            }
        }
        Ok(Arc::new(SharedLog { folder, log }) as Arc<dyn crate::objects::SharedVersion>)
    })
}

/// A shared table's version (`shared_version`): its log, and the folder its files are in.
#[cfg(feature = "doors")]
struct SharedLog {
    folder: String,
    log: Arc<Log>,
}

#[cfg(feature = "doors")]
impl crate::objects::SharedVersion for SharedLog {
    fn version(&self) -> i64 { self.log.version }
    fn protocol(&self) -> &Value { &self.log.protocol }
    fn metadata(&self) -> &Value { &self.log.metadata }
    fn live(&self) -> Vec<&Value> { self.log.live().collect() }
    fn key(&self, add: &Value) -> String { format!("{}/{}", self.folder, unescape(add["path"].as_str().unwrap_or_default())) }
}

/// The log replayed to `version` (the newest there is if none): from the newest version already
/// replayed or the newest checkpoint before it, then the commits after.
pub async fn replay(reach: &impl Reach, root: &str, version: Option<i64>) -> Result<Arc<Log>> {
    if matches!(crate::ext_names::scheme(root), Some("http" | "https")) {
        return replay_unlisted(reach, root, version).await; // (a web server lists nothing: the log is read without a listing)
    }
    let (store, dir) = reach.store(&format!("{root}/_delta_log/")).await?;
    let kept = reach.state::<Logs>();
    let known = kept.as_ref().and_then(|k| k.known(root));
    let known = known.filter(|l| version.is_none_or(|w| l.version <= w));
    // Only what's newer than we know (or than a checkpoint): the log is listed from there.
    let from = known.as_ref().map_or(0, |l| l.version);
    let offset = Path::parse(format!("{dir}/{from:020}")).ok();
    let listed = match &offset {
        Some(o) if from > 0 => store.list_with_offset(Some(&dir), o),
        _ => store.list(Some(&dir)),
    };
    let listed: Vec<ObjectMeta> = futures::TryStreamExt::try_collect(listed).await?;
    let names: Vec<String> = listed.iter().map(|o| o.location.filename().unwrap_or_default().to_string()).collect();
    // (the newest commit we know is gone, or another: the log's retention removed it, or the table was deleted and written again)
    if known.as_ref().and_then(|l| l.tip.as_ref()).is_some_and(|t| !listed.iter().any(|o| o.location == t.file.location && same_file(o, &t.file))) {
        return Box::pin(replay_from_start(reach, root, version)).await;
    }
    let mut commits: BTreeMap<i64, String> = BTreeMap::new();
    let mut checkpoints: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    let mut parts: BTreeMap<(i64, usize), Vec<String>> = BTreeMap::new();
    for n in &names {
        let Some((v, rest)) = n.split_once('.').and_then(|(v, r)| Some((v.parse::<i64>().ok().filter(|_| v.len() == 20)?, r))) else { continue };
        match rest.split('.').collect::<Vec<_>>()[..] {
            ["json"] => drop(commits.insert(v, n.clone())),
            ["checkpoint", "parquet"] => checkpoints.entry(v).or_default().push(n.clone()),
            ["checkpoint", id, "json" | "parquet"] if id.len() == 36 => drop(checkpoints.insert(v, vec![n.clone()])), // (v2: one file, sidecars named in it)
            ["checkpoint", part, of, "parquet"] => {
                let of: usize = of.parse().unwrap_or(0);
                let list = parts.entry((v, of)).or_default();
                list.push(n.clone());
                if list.len() == of && part.len() == 10 {
                    checkpoints.insert(v, list.clone()); // (in parts: every part there)
                }
            }
            _ => {}
        }
    }
    let newest = commits.keys().chain(checkpoints.keys()).max().copied().or(known.as_ref().map(|l| l.version));
    let upto = match version {
        Some(v) => v,
        None => newest.ok_or_else(|| crate::codes::coded("42P01", format!("{root}: no Delta table there (no _delta_log/)")))?,
    };
    ensure!(newest.is_some_and(|n| n >= upto), "{root}: the table has no version {upto} yet");
    if let Some(l) = known.as_ref().filter(|l| l.version == upto) {
        return Ok(l.clone());
    }
    let mut log = match known.as_ref().filter(|l| l.version < upto && (l.version + 1..=upto).all(|v| commits.contains_key(&v))) {
        Some(l) => (**l).clone(),
        None => match checkpoints.range(..=upto).next_back() {
            Some((v, files)) => from_checkpoint(reach, root, *v, files).await?,
            None if from > 0 => return Box::pin(replay_from_start(reach, root, version)).await, // (older than what was listed)
            None => Log { version: -1, ..Default::default() },
        },
    };
    for v in log.version + 1..=upto {
        let name = commits.get(&v).ok_or_else(|| crate::codes::coded("22023", format!("{root}: the log has no commit {v} (its retention removed it?)")))?;
        for a in lines(&crate::reach::get(reach, &format!("{root}/_delta_log/{name}")).await?)? {
            log.apply(&a, v as u64, false);
        }
        log.version = v;
    }
    let tip = commits.get(&upto).or_else(|| checkpoints.get(&upto)?.first()); // (a checkpoint outlives its commit)
    log.tip = tip.and_then(|n| listed.iter().find(|o| o.location.filename() == Some(n))).map(|o| Tip { file: o.clone(), hash: None });
    let log = Arc::new(log);
    if let (None, Some(kept)) = (version, &kept) {
        kept.seen(root, &log);
    }
    Ok(log)
}

/// When what was known is older than every commit left, or another table's, from the whole listing.
async fn replay_from_start(reach: &impl Reach, root: &str, version: Option<i64>) -> Result<Arc<Log>> {
    if let Some(kept) = reach.state::<Logs>() {
        kept.forget(root);
    }
    replay(reach, root, version).await
}

/// A log at `version` from a checkpoint's files: its actions applied, with the removes left out (a checkpoint's
/// removes are tombstones for cleanup, and its adds are the table).
async fn from_checkpoint(reach: &impl Reach, root: &str, version: i64, files: &[String]) -> Result<Log> {
    let mut log = Log { version, ..Default::default() };
    for a in checkpoint(reach, root, files).await? {
        log.apply(&a, version as u64, true);
    }
    Ok(log)
}

/// The log of a web root, which can't list `_delta_log/`: it starts from the newest log known (`Logs`) or the
/// checkpoint `_last_checkpoint` names, and reads the commits after its start by name until one isn't there. Only the
/// latest is kept, as a listed read keeps it. A table written again from its start while its log is read is read once more.
async fn replay_unlisted(reach: &impl Reach, root: &str, version: Option<i64>) -> Result<Arc<Log>> {
    for _ in 0..2 {
        if let Some(log) = replay_once(reach, root, version).await? {
            return Ok(log);
        }
        if let Some(kept) = reach.state::<Logs>() {
            kept.forget(root);
        }
    }
    bail!("{root}: the table was written again from its start while its log was read: run the statement again")
}

/// `replay_unlisted`, once: None when the file it started from isn't the one it was any more, so that what it read may be of two
/// tables. A listing would have named every file before any was read; here each commit is asked for when its turn comes.
async fn replay_once(reach: &impl Reach, root: &str, version: Option<i64>) -> Result<Option<Arc<Log>>> {
    let kept = reach.state::<Logs>();
    let known = kept.as_ref().and_then(|k| k.known(root));
    let (last, still) = futures::try_join!(last_checkpoint(reach, root), async { Ok(still_there(reach, root, known.as_deref().and_then(Log::newest)).await) })?;
    let known = known.filter(|_| still);
    if let Some(l) = known.as_ref().filter(|l| Some(l.version) == version) {
        return Ok(Some(l.clone()));
    }
    // (the newest the table is known to have reached: a commit a named version needs and that isn't there is past it)
    let newest = known.as_ref().map_or(-1, |l| l.version).max(last.as_ref().map_or(-1, |(c, _)| *c));
    let mut log = start(reach, root, known.as_ref(), last.as_ref(), version).await?;
    let (from, began) = (log.version, log.newest().map(|(v, tip)| (v, tip.clone())));
    let first = apply_commits(reach, root, &mut log, version, newest).await?;
    let began = began.or_else(|| Some((from + 1, first?)));
    if (log.version > from || known.is_none()) && !still_there(reach, root, began.as_ref().map(|(v, tip)| (*v, tip))).await {
        return Ok(None);
    }
    let log = Arc::new(log);
    if let (None, Some(kept)) = (version, &kept) {
        kept.seen(root, &log);
    }
    Ok(Some(log))
}

/// Is a web root's commit (its version, the file it was read from) still that file? Not when it is gone, or another: the table
/// was deleted and written again. Yes when the server doesn't answer, or none is known: a log is kept, as before.
async fn still_there(reach: &impl Reach, root: &str, known: Option<(i64, &Tip)>) -> bool {
    let Some((v, tip)) = known else { return true };
    if head(reach, &commit_url(root, v)).await.ok().flatten().is_some_and(|now| same_file(&now, &tip.file)) {
        return true;
    }
    // (a server may refuse a HEAD, which reads as no file there, or say its size otherwise than of the bytes: asked as it was read)
    match commit(reach, root, v).await {
        Ok(now) => now.is_some_and(|(now, _)| tip.is(&now)),
        Err(_) => true,
    }
}

fn commit_url(root: &str, v: i64) -> String { format!("{root}/_delta_log/{v:020}.json") }

/// Commit `v`'s file and its bytes, by a GET of its name: none there is None.
async fn commit(reach: &impl Reach, root: &str, v: i64) -> Result<Option<(Tip, bytes::Bytes)>> {
    let Some((file, body)) = crate::reach::found_as(reach, &commit_url(root, v)).await? else { return Ok(None) };
    Ok(Some((Tip { file, hash: Some(crate::text::fnv(&body)) }, body)))
}

/// Where an unlisted read starts: the newest of what's known and a checkpoint, each at or below `version` (any, for the
/// latest). Neither: version -1, and the commits are read from 0.
async fn start(reach: &impl Reach, root: &str, known: Option<&Arc<Log>>, last: Option<&(i64, Vec<String>)>, version: Option<i64>) -> Result<Log> {
    let known = known.filter(|l| version.is_none_or(|v| l.version <= v));
    let at = match (last, version) {
        (Some((c, _)), Some(v)) if *c > v => spaced(reach, root, v).await?, // (the newest is past `version`: the checkpoint at its ten, if there)
        (Some(last), _) => Some(last.clone()),
        (None, _) => None,
    };
    Ok(match (known, at) {
        (Some(l), Some((c, _))) if l.version >= c => (**l).clone(),
        // (its commit's file looked at first: another once the checkpoint is read, and that was maybe another table's)
        (_, Some((c, files))) => {
            let tip = commit(reach, root, c).await.ok().flatten().map(|(tip, _)| tip);
            Log { tip, ..from_checkpoint(reach, root, c, &files).await? }
        }
        (Some(l), None) => (**l).clone(),
        (None, None) => Log { version: -1, ..Default::default() },
    })
}

/// The newest checkpoint a web root names in `_last_checkpoint` (a hint Delta keeps for readers that can't list): its
/// version, and the files its actions are in, as `checkpoint` reads them.
async fn last_checkpoint(reach: &impl Reach, root: &str) -> Result<Option<(i64, Vec<String>)>> {
    let Some(body) = crate::reach::found(reach, &format!("{root}/_delta_log/_last_checkpoint")).await? else { return Ok(None) };
    let last: Value = serde_json::from_slice(&body).with_context(|| format!("{root}: _last_checkpoint isn't JSON"))?;
    let c = last["version"].as_i64().with_context(|| format!("{root}: _last_checkpoint without its version"))?;
    let names = match (last["v2Checkpoint"]["path"].as_str(), last["parts"].as_u64()) {
        (Some(path), _) => {
            ensure!(!crate::lake_files::leaves(path), "{root}: _last_checkpoint names {path}, a file outside its log (a v2 checkpoint is a file of _delta_log/)");
            vec![path.to_string()] // (v2: one file, its sidecars named in it)
        }
        (None, Some(parts)) => (1..=parts).map(|i| format!("{c:020}.checkpoint.{i:010}.{parts:010}.parquet")).collect(),
        (None, None) => vec![format!("{c:020}.checkpoint.parquet")],
    };
    Ok(Some((c, names)))
}

/// The checkpoint at `version`'s ten (Delta and Pondra both checkpoint every ten versions), if it is above 0 and there.
/// A HEAD tells whether it is: a GET would read a whole checkpoint, and the start is read after.
async fn spaced(reach: &impl Reach, root: &str, version: i64) -> Result<Option<(i64, Vec<String>)>> {
    let at = version - version % 10;
    if at <= 0 {
        return Ok(None);
    }
    let name = format!("{at:020}.checkpoint.parquet");
    Ok(head(reach, &format!("{root}/_delta_log/{name}")).await?.map(|_| (at, vec![name])))
}

/// What an object's store says of it, by a HEAD (its bytes aren't read). `Ok(None)`: no object there.
async fn head(reach: &impl Reach, url: &str) -> Result<Option<ObjectMeta>> {
    let (store, path) = reach.store(url).await?;
    match store.head(&path).await {
        Ok(meta) => Ok(Some(meta)),
        Err(datafusion::object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading {url}")),
    }
}

/// Applies the commits after `log`'s version, a GET each: up to `version`, or on a latest read until one isn't there.
/// A commit a named version needs that isn't there is an error that says why: nothing at all is no table; a version past
/// `newest` is not written yet; any other is a log that lost the commit. The first one's file, if it read any.
async fn apply_commits(reach: &impl Reach, root: &str, log: &mut Log, version: Option<i64>, newest: i64) -> Result<Option<Tip>> {
    let (mut k, mut first) = (log.version + 1, None);
    while version.is_none_or(|v| k <= v) {
        let Some((tip, body)) = commit(reach, root, k).await? else {
            return match version {
                _ if k == 0 && newest < 0 => bail!(crate::codes::coded("42P01", format!("{root}: no Delta table there (no _delta_log/)"))),
                None => Ok(first),
                Some(v) if k > newest => bail!("{root}: the table has no version {v} yet"),
                Some(_) => bail!("{root}: the log has no commit {k} (its retention removed it?)"),
            };
        };
        for a in lines(&body)? {
            log.apply(&a, k as u64, false);
        }
        first.get_or_insert_with(|| tip.clone());
        (log.version, log.tip) = (k, Some(tip));
        k += 1;
    }
    Ok(first)
}

/// A checkpoint's actions: its Parquet parts, or a v2 checkpoint's own actions and its sidecars'.
async fn checkpoint(reach: &impl Reach, root: &str, files: &[String]) -> Result<Vec<Value>> {
    let url = |n: &str| format!("{root}/_delta_log/{n}");
    let mut out = match files {
        [one] if one.ends_with(".json") => lines(&crate::reach::get(reach, &url(one)).await?)?,
        _ => parquet_actions(reach, files.iter().map(|n| url(n)).collect()).await?,
    };
    let sidecars: Vec<String> = out.iter().filter_map(|a| a["sidecar"]["path"].as_str()).map(|p| if p.contains("://") { p.to_string() } else { url(&format!("_sidecars/{}", unescape(p))) }).collect();
    let outside: Vec<&str> = sidecars.iter().map(String::as_str).filter(|s| s.strip_prefix(&format!("{root}/")).is_none_or(crate::lake_files::leaves)).collect();
    reach.named(&outside).await?; // (one outside the table, by its whole URL or a `..`: the caller's to read, as the table is)
    if !sidecars.is_empty() {
        out.extend(parquet_actions(reach, sidecars).await?);
    }
    Ok(out)
}

/// Parquet files of actions (checkpoints, sidecars) as JSON actions, as a commit holds them.
async fn parquet_actions(reach: &impl Reach, urls: Vec<String>) -> Result<Vec<Value>> {
    let batches = reach.session().read_parquet(urls, Default::default()).await?.collect().await?;
    crate::answer::json_values(&batches, usize::MAX)
}

fn lines(body: &[u8]) -> Result<Vec<Value>> {
    body.split(|b| *b == b'\n').filter(|l| !l.iter().all(u8::is_ascii_whitespace)).map(|l| Ok(serde_json::from_slice(l)?)).collect()
}

/// One commit's actions, as the log holds them at `version`; None if there is no such commit (the log's retention removed it).
pub async fn commit_at(reach: &impl Reach, root: &str, version: u64) -> Result<Option<Vec<Value>>> {
    commit(reach, root, version as i64).await?.map(|(_, body)| lines(&body)).transpose()
}

/// Refuse a table whose reading needs what isn't done here.
fn features(root: &str, protocol: &Value) -> Result<()> {
    let version = protocol["minReaderVersion"].as_i64().unwrap_or(1);
    ensure!(version <= 3, "{root}: a Delta table of reader version {version}, which Pondra doesn't read yet (1 to 3)");
    for f in protocol["readerFeatures"].as_array().into_iter().flatten().filter_map(Value::as_str) {
        ensure!(FEATURES.contains(&f), "{root}: a Delta table with the reader feature {f}, which Pondra doesn't read yet (it reads {})", FEATURES.join(", "));
    }
    Ok(())
}

/// The table's columns — (physical name, logical name, type), partition columns in their place —
/// its partition columns (physical names), and whether names are mapped (column mapping).
pub fn schema(root: &str, metadata: &Value) -> Result<(Vec<(String, String, DataType)>, Vec<String>, bool)> {
    ensure!(metadata["format"]["provider"].as_str().is_none_or(|p| p == "parquet"), "{root}: a Delta table of {} files (Parquet only)", metadata["format"]["provider"]);
    let mode = metadata["configuration"]["delta.columnMapping.mode"].as_str().unwrap_or("none");
    let s: Value = serde_json::from_str(metadata["schemaString"].as_str().with_context(|| format!("{root}: no schema in the log"))?)?;
    let mut columns = vec![];
    for f in s["fields"].as_array().into_iter().flatten() {
        let logical = f["name"].as_str().context("a field without a name")?.to_string();
        let physical = match mode {
            "none" => logical.clone(),
            _ => f["metadata"]["delta.columnMapping.physicalName"].as_str().unwrap_or(&logical).to_string(),
        };
        columns.push((physical, logical.clone(), arrow_type(&f["type"]).with_context(|| format!("{root}: column {logical}"))?));
    }
    let by_logical: HashMap<&str, &str> = columns.iter().map(|(p, l, _)| (l.as_str(), p.as_str())).collect();
    let partitions = metadata["partitionColumns"].as_array().into_iter().flatten().filter_map(Value::as_str)
        .map(|l| by_logical.get(l).map(|p| p.to_string()).with_context(|| format!("{root}: partition column {l} isn't in the schema")))
        .collect::<Result<Vec<_>>>()?;
    Ok((columns, partitions, mode != "none"))
}

/// A mapped table's columns whose type names a struct's fields: each one's type as its files hold it, every struct field
/// (at any depth, in an array too) under its physical name, by the column's physical name.
fn physical_types(metadata: &Value) -> Result<HashMap<String, DataType>> {
    let s: Value = serde_json::from_str(metadata["schemaString"].as_str().context("no schema in the log")?)?;
    let physical = |f: &Value| f["metadata"]["delta.columnMapping.physicalName"].as_str().or_else(|| f["name"].as_str()).unwrap_or_default().to_string();
    let mut out = HashMap::new();
    for f in s["fields"].as_array().into_iter().flatten() {
        if f["type"].is_object() {
            out.insert(physical(f), type_as(&f["type"], true)?);
        }
    }
    Ok(out)
}

/// A Delta type Pondra doesn't read, and those it does.
fn unread(t: &str) -> String {
    format!("a Delta {t}, which Pondra doesn't read: it reads Delta's numbers, strings, binary, booleans, dates, timestamps, decimals, arrays and structs")
}

/// A Delta type as Arrow's.
fn arrow_type(t: &Value) -> Result<DataType> { type_as(t, false) }

/// A Delta type as Arrow's, a struct's fields under their physical names (`physical`, a mapped table's files) or their
/// names.
fn type_as(t: &Value, physical: bool) -> Result<DataType> {
    let item = |v: &Value, n: &str, nullable: bool| -> Result<Arc<Field>> { Ok(Arc::new(Field::new(n, type_as(v, physical)?, nullable))) };
    fn named(f: &Value, physical: bool) -> &str {
        let name = f["name"].as_str().unwrap_or_default();
        if physical { f["metadata"]["delta.columnMapping.physicalName"].as_str().unwrap_or(name) } else { name }
    }
    Ok(match t {
        Value::String(s) => match s.as_str() {
            "string" => DataType::Utf8,
            "long" => DataType::Int64,
            "integer" => DataType::Int32,
            "short" => DataType::Int16,
            "byte" => DataType::Int8,
            "float" => DataType::Float32,
            "double" => DataType::Float64,
            "boolean" => DataType::Boolean,
            "binary" => DataType::Binary,
            "date" => DataType::Date32,
            "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            "timestamp_ntz" => DataType::Timestamp(TimeUnit::Microsecond, None),
            d if d.starts_with("decimal(") => {
                let (p, s) = d[8..d.len() - 1].split_once(',').context("decimal(p, s)")?;
                DataType::Decimal128(p.trim().parse()?, s.trim().parse()?)
            }
            other => bail!("{}", unread(other)),
        },
        Value::Object(o) => match o.get("type").and_then(Value::as_str) {
            Some("array") => DataType::List(item(&o["elementType"], "element", o["containsNull"].as_bool().unwrap_or(true))?),
            Some("struct") => DataType::Struct(o["fields"].as_array().into_iter().flatten().map(|f| item(&f["type"], named(f, physical), true)).collect::<Result<Vec<_>>>()?.into()),
            Some(other) => bail!("{}", unread(other)),
            None => bail!("a type without a name"),
        },
        other => bail!("a type written as {other}, which Delta's protocol doesn't have"),
    })
}

/// One of the table's files: where, how big, its rows (not counting deleted ones), its columns'
/// ranges and NULLs from its statistics, its partition values, its deletion vector.
fn file(root: &str, add: &Value, partitions: &[String], types: &HashMap<&str, DataType>) -> Result<DataFile> {
    let rel = add["path"].as_str().context("an add without a path")?;
    let path = if rel.contains("://") { unescape(rel) } else { format!("{root}/{}", unescape(rel)) }; // (the object's own name)
    let stats: Stats = add["stats"].as_str().and_then(|s| crate::from_json::read(s).ok()).unwrap_or_default();
    let physical = stats.rows;
    let dv = &add["deletionVector"];
    let gone = dv["cardinality"].as_u64().unwrap_or(0);
    let mut f = DataFile { path, bytes: add["size"].as_u64().unwrap_or_default(), rows: physical.map_or(add["size"].as_u64().unwrap_or_default() / 100, |n| n.saturating_sub(gone)), ..Default::default() };
    let mut nulls = Some(vec![]);
    for (c, t) in types.iter().filter(|(c, _)| !partitions.iter().any(|p| p == *c)) {
        let bound = |raw: Option<&Box<RawValue>>, max: bool| raw.and_then(|r| text(r)).and_then(|s| bound(s, t, max));
        if let (Some(lo), Some(hi)) = (bound(stats.min.get(*c), false), bound(stats.max.get(*c), true)) {
            f.stats.insert(c.to_string(), (lo, hi));
        }
        match (stats.nulls.get(*c).and_then(Value::as_u64), nulls.as_mut()) {
            (Some(0), _) => {}
            (Some(_), Some(n)) => n.push(c.to_string()),
            _ => nulls = None,
        }
    }
    let mut values = vec![];
    for p in partitions {
        let v = add["partitionValues"][p].as_str().filter(|v| !v.is_empty()).map(str::to_string);
        match v.as_deref().and_then(|v| bound(v.to_string(), &types[p.as_str()], false)) {
            Some(text) => drop(f.stats.insert(p.clone(), (text.clone(), text))),
            None => nulls.iter_mut().for_each(|n| n.push(p.clone())), // (NULL's partition: `IS NULL` finds it)
        }
        values.push((p.clone(), v));
    }
    f.nulls = nulls;
    let deletes = match dv["storageType"].as_str() {
        None => vec![],
        Some(kind) => {
            let (at, size) = (dv["offset"].as_u64().unwrap_or(1), dv["sizeInBytes"].as_u64().context("a deletion vector without its size")?);
            let where_ = dv["pathOrInlineDv"].as_str().context("a deletion vector without a place")?;
            vec![match kind {
                "i" => Delete::Inline { z85: where_.to_string(), size },
                "u" => {
                    let (prefix, id) = where_.split_at(where_.len().checked_sub(20).context("a deletion vector's name")?);
                    let u = uuid_text(&crate::scan::z85(id)?)?;
                    let dir = if prefix.is_empty() { String::new() } else { format!("{prefix}/") };
                    Delete::Vector { path: format!("{root}/{dir}deletion_vector_{u}.bin"), offset: at, size }
                }
                "p" => Delete::Vector { path: unescape(where_), offset: at, size },
                k => bail!("{rel}: a deletion vector of storage type '{k}', which Delta's protocol doesn't have (it has 'u', 'i' and 'p')"),
            }]
        }
    };
    if !values.is_empty() || !deletes.is_empty() || physical.is_none() {
        f.outside = Some(Box::new(Outside { values, deletes, rows: physical, guessed: physical.is_none(), ..Default::default() }));
    }
    Ok(f)
}

/// A file's `stats` as the log writes them. Its bounds stay as the text Delta wrote (a `RawValue`), not as a `Value`:
/// serde_json reads a number with a fraction as an f64, which would round a decimal's last digits.
#[derive(serde::Deserialize, Default)]
struct Stats {
    #[serde(default, rename = "numRecords")] rows: Option<u64>,
    #[serde(default, rename = "minValues")] min: HashMap<String, Box<RawValue>>,
    #[serde(default, rename = "maxValues")] max: HashMap<String, Box<RawValue>>,
    #[serde(default, rename = "nullCount")] nulls: HashMap<String, Value>,
}

/// A statistic's text as Delta wrote it: a string unquoted, a number or a boolean as its own digits (so a decimal keeps
/// every one). Null, an object and an array bound nothing.
fn text(raw: &RawValue) -> Option<String> {
    let json = raw.get();
    match json.as_bytes().first()? {
        b'"' => serde_json::from_str(json).ok(),
        b'{' | b'[' | b'n' => None,
        _ => Some(json.to_string()),
    }
}

/// A statistic (or partition value) as a file's range bound in the column's type, or None if it
/// can't bound: floats (NaN), text cut short (Delta keeps 32 characters: a max may be a prefix).
/// Timestamps are kept to the millisecond: a max is widened to the end of its millisecond.
fn bound(text: String, t: &DataType, max: bool) -> Option<String> {
    if t.is_floating() || (max && matches!(t, DataType::Utf8) && text.chars().count() >= 32) {
        return None;
    }
    let mut s = ScalarValue::Utf8(Some(text)).cast_to(t).ok()?;
    if let (true, ScalarValue::TimestampMicrosecond(Some(us), _)) = (max, &mut s) {
        *us += 999;
    }
    crate::data_file::text(&s)
}

/// A path in the log, as the object it names (the log escapes it as a URI).
pub fn unescape(p: &str) -> String { url::form_urlencoded::parse(format!("x={}", p.replace('+', "%2B")).as_bytes()).next().map(|(_, v)| v.into_owned()).unwrap_or_default() }

/// A deletion vector's id (16 bytes) as its file's name writes it: lower-case hex in 8-4-4-4-12 groups, as a UUID is
/// written. Another length is refused by name, since it isn't a UUID at all.
fn uuid_text(bytes: &[u8]) -> Result<String> {
    ensure!(bytes.len() == 16, "a deletion vector's id of {} bytes, not the 16 of a UUID", bytes.len());
    let hex: String = crate::text::hex(bytes);
    Ok(format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]))
}

#[cfg(test)]
mod tests {
    /// A table served from its record (the share door's, for a table shared without its history): every file, sealed
    /// or not, as an add; one version, kept, until the record changes; nothing written to its folder.
    #[tokio::test]
    async fn a_table_is_served_as_delta_from_its_record() {
        use futures::TryStreamExt;
        let lake = crate::store::Lake::open(&format!("memory://served-delta-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let mut meta = crate::store::TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        let file = |n: usize| crate::store::DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 3, bytes: 100, ord: n as u64, ..Default::default() };
        meta.files = (0..crate::manifest::INLINE + 2).map(file).collect();
        assert!(crate::manifest::seal(&lake, "t", &mut meta).await.unwrap(), "its oldest files sealed");
        let paths = |l: &Log| l.live().map(|a| a["path"].as_str().unwrap().to_string()).collect::<std::collections::BTreeSet<_>>();
        let all = |n: usize| (0..n).map(|i| format!("data/f{i}.parquet")).collect::<std::collections::BTreeSet<_>>();
        let one = served(&lake, "t", &meta, None).await.unwrap().expect("a table Delta carries");
        assert_eq!(paths(&one), all(crate::manifest::INLINE + 2), "its sealed files and its newest, by their paths in its folder");
        assert!(one.version > 0 && one.protocol["minReaderVersion"] == serde_json::json!(1) && one.metadata["schemaString"].as_str().unwrap().contains("\"id\""));
        let again = served(&lake, "t", &meta, None).await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&one, &again), "asked again, the version kept");
        meta.files.push(file(crate::manifest::INLINE + 2));
        let next = served(&lake, "t", &meta, None).await.unwrap().unwrap();
        assert!(next.version != one.version && paths(&next) == all(crate::manifest::INLINE + 3), "a new file: a new version, with it");
        assert_eq!(next.metadata["id"], one.metadata["id"], "the same table");
        let written: Vec<String> = lake.store.list(Some(&object_store::path::Path::from("data/t/_delta_log"))).map_ok(|o| o.location.to_string()).try_collect().await.unwrap();
        assert!(written.is_empty(), "and no log written");
    }

    /// A table's past versions served from its stamped record (a share WITH HISTORY): each version's files as its commit
    /// left them, sealed ones too, a file's deletes added later left out; its newest numbered by its last commit.
    #[tokio::test]
    async fn a_past_version_is_served_from_the_stamps() {
        let lake = crate::store::Lake::open(&format!("memory://served-past-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let mut meta = crate::store::TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        let file = |n: usize| crate::store::DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 3, bytes: 100, ord: n as u64, ..Default::default() };
        let write = |meta: &mut crate::store::TableMeta, c: u64, edit: &dyn Fn(&mut crate::store::TableMeta)| {
            let old = meta.clone();
            edit(meta);
            crate::stamps::stamp(Some(&old), meta, c, c, c * 1000, true);
        };
        write(&mut meta, 4, &|m| m.files = (0..crate::manifest::INLINE + 2).map(file).collect());
        let unsealed = meta.clone();
        assert!(crate::manifest::seal(&lake, "t", &mut meta).await.unwrap(), "its oldest files sealed");
        crate::stamps::stamp(Some(&unsealed), &mut meta, 5, 5, 5000, true);
        write(&mut meta, 7, &|m| m.files.push(file(100)));
        write(&mut meta, 9, &|m| {
            let gone: Vec<_> = m.files.drain(m.files.len() - 2..).collect();
            m.discard(&gone);
            m.files.push(file(101));
        });
        let paths = |l: &Log| l.live().map(|a| a["path"].as_str().unwrap().trim_start_matches("data/f").trim_end_matches(".parquet").parse::<usize>().unwrap()).collect::<std::collections::BTreeSet<_>>();
        let first: std::collections::BTreeSet<usize> = (0..crate::manifest::INLINE + 2).collect();
        let now = served(&lake, "t", &meta, None).await.unwrap().unwrap();
        assert_eq!(now.version, 9, "its newest: the commit that last changed its files");
        let at = |c: u64| { let (lake, meta) = (&lake, &meta); async move { served(lake, "t", meta, Some(c)).await } };
        let v4 = at(4).await.unwrap().unwrap();
        assert_eq!((v4.version, paths(&v4)), (4, first.clone()), "as its first write left it, sealed files too");
        let v7 = at(7).await.unwrap().unwrap();
        assert_eq!(paths(&v7), first.iter().copied().chain([100]).collect());
        assert_eq!(at(8).await.unwrap().unwrap().version, 8, "between versions: the one before, as asked");
        assert_eq!(paths(&at(8).await.unwrap().unwrap()), paths(&v7));
        assert!(Arc::ptr_eq(&at(9).await.unwrap().unwrap(), &now), "its newest asked by number: the newest kept");
        let said = |r: Result<Option<Arc<Log>>>| crate::ext::said(&r.err().expect("refused"));
        assert!(said(at(3).await).contains("told from 4"), "before its record was stamped");
        assert!(said(at(10).await).contains("no version 10 yet"));
    }

    use super::*;
    use datafusion::arrow::error::ArrowError;
    use datafusion::arrow::json::{reader::infer_json_schema_from_iterator, ReaderBuilder};
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::object_store::{memory::InMemory, ObjectStore};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::prelude::SessionContext;
    use std::io::Cursor;

    const ROOT: &str = "https://lake.test";
    const PROTOCOL: &str = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
    const METADATA: &str = r#"{"metaData":{"id":"t1","schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true},{\"name\":\"s\",\"type\":\"string\",\"nullable\":true}]}"}}"#;

    /// A web server over memory: a listing (a URL ending in `/`) is refused, so a read passes only through the
    /// list-less path (or a bucket, which `lists`). Its session reads the same store, and it keeps what is read as a lake does (`Reach::state`).
    struct Web {
        ctx: SessionContext,
        store: Arc<InMemory>,
        states: crate::lake_state::States,
        lists: bool,
        /// It names another e-tag and time for a file each time it is asked for one.
        retags: bool,
        /// Once a URL ending so is asked for: the table is written again first, a commit a file (`write_again`).
        then: std::sync::Mutex<Option<(&'static str, Vec<&'static str>)>>,
    }

    impl Reach for Web {
        async fn store(&self, url: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
            let due = self.then.lock().unwrap().take_if(|(at, _)| url.ends_with(*at));
            if let Some((at, files)) = due {
                write_again(self, url.trim_end_matches(at), &files).await;
            }
            if let (true, Ok((store, path))) = (self.retags, self.locate(url)) {
                if let Ok(got) = store.get(&path).await {
                    store.put(&path, got.bytes().await?.into()).await?;
                }
            }
            self.locate(url)
        }
        fn session(&self) -> SessionContext { self.ctx.clone() }
        fn state<P: crate::lake_state::LakeState>(&self) -> Option<Arc<P>> { self.states.get::<P>(None).ok() }
    }

    impl Web {
        fn locate(&self, url: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
            ensure!(self.lists || !url.ends_with('/'), "{url}: a web server lists nothing");
            let store: Arc<dyn ObjectStore> = self.store.clone();
            Ok((store, ListingTableUrl::parse(url)?.prefix().clone()))
        }
    }

    fn web() -> Web {
        let ctx = SessionContext::new();
        let store = Arc::new(InMemory::new());
        ctx.register_object_store(&url::Url::parse(ROOT).unwrap(), store.clone());
        Web { ctx, store, states: Default::default(), lists: false, retags: false, then: Default::default() }
    }

    fn add(path: &str) -> String { format!(r#"{{"add":{{"path":"{path}","size":10,"modificationTime":0,"dataChange":true}}}}"#) }

    fn remove(path: &str) -> String { format!(r#"{{"remove":{{"path":"{path}","deletionTimestamp":0,"dataChange":true}}}}"#) }

    /// The actions of the table's three commits: its protocol and schema with `a.parquet`; then `b.parquet`; then
    /// `a.parquet` removed and `c.parquet` added.
    fn commits() -> Vec<Vec<String>> {
        vec![
            vec![PROTOCOL.into(), METADATA.into(), add("a.parquet")],
            vec![add("b.parquet")],
            vec![remove("a.parquet"), add("c.parquet")],
        ]
    }

    /// A commit's file: one action a line.
    fn commit(actions: &[String]) -> Vec<u8> { actions.iter().map(|a| format!("{a}\n")).collect::<String>().into_bytes() }

    /// Puts `body` at `url` in the test's store.
    async fn put(web: &Web, url: &str, body: Vec<u8>) {
        let (store, path) = web.locate(url).unwrap();
        store.put(&path, body.into()).await.unwrap();
    }

    /// The table under `root` deleted, and written again with a commit for each of `files`.
    async fn write_again(web: &Web, root: &str, files: &[&str]) {
        for v in 0..8 {
            let (store, path) = web.locate(&format!("{root}/_delta_log/{v:020}.json")).unwrap();
            let _ = store.delete(&path).await;
        }
        for (v, file) in files.iter().enumerate() {
            let first = if v == 0 { vec![PROTOCOL.into(), METADATA.into()] } else { vec![] };
            put(web, &format!("{root}/_delta_log/{v:020}.json"), commit(&[first, vec![add(file)]].concat())).await;
        }
    }

    /// Puts the table's three commits under `root`, except the versions in `skip`.
    async fn put_commits(web: &Web, root: &str, skip: &[i64]) {
        for (v, actions) in commits().iter().enumerate().filter(|(v, _)| !skip.contains(&(*v as i64))) {
            put(web, &format!("{root}/_delta_log/{v:020}.json"), commit(actions)).await;
        }
    }

    /// A checkpoint's Parquet file of these actions, written as Delta writes one (a reader gets its rows as JSON).
    fn checkpoint_parquet(actions: &[String]) -> Vec<u8> {
        let values: Vec<Value> = actions.iter().map(|a| serde_json::from_str(a).unwrap()).collect();
        let schema = Arc::new(infer_json_schema_from_iterator(values.iter().map(Ok::<_, ArrowError>)).unwrap());
        let reader = ReaderBuilder::new(schema.clone()).build(Cursor::new(actions.join("\n").into_bytes())).unwrap();
        let mut body = vec![];
        let mut writer = ArrowWriter::try_new(&mut body, schema, None).unwrap();
        for batch in reader {
            writer.write(&batch.unwrap()).unwrap();
        }
        writer.close().unwrap();
        body
    }

    fn paths(found: &Found) -> Vec<String> { found.files.iter().map(|f| f.path.clone()).collect() }

    #[tokio::test]
    async fn the_latest_version_is_read_from_its_commits_without_a_listing() {
        let web = web();
        let root = format!("{ROOT}/t");
        put_commits(&web, &root, &[]).await;
        assert_eq!(replay(&web, &root, None).await.unwrap().version, 2);
        assert_eq!(paths(&resolve(&web, &root, None).await.unwrap()), vec![format!("{root}/b.parquet"), format!("{root}/c.parquet")]);
    }

    /// A replayed log is charged what it parsed to its lake's line, which can take it back: the next statement replays it
    /// again, from its commits (11-07: the logs, kept by count alone, were outside `PONDRA_MEMORY_GB`). Another lake's
    /// reads keep their own.
    #[tokio::test]
    async fn a_replayed_log_is_charged_to_the_line_and_given_back_when_asked() {
        let web = web();
        let root = format!("{ROOT}/charged");
        put_commits(&web, &root, &[]).await;
        use crate::ledger::Charged as _;
        let log = replay(&web, &root, None).await.unwrap();
        let kept = web.state::<Logs>().expect("the delta extension registers its logs");
        let bytes = kept.known(&root).expect("kept").bytes();
        assert!(bytes > PROTOCOL.len() + METADATA.len(), "its actions as parsed: {bytes}");
        assert_eq!(bytes, log.bytes());
        assert_eq!(kept.held(), bytes);
        assert!(kept.inside());
        let other = Web { ctx: web.ctx.clone(), store: web.store.clone(), states: Default::default(), lists: false, retags: false, then: Default::default() };
        assert!(other.state::<Logs>().unwrap().known(&root).is_none(), "another lake's reads keep their own");
        kept.give_back(usize::MAX);
        assert!(kept.known(&root).is_none(), "given back");
        assert_eq!(replay(&web, &root, None).await.unwrap().version, 2, "replayed again");
    }

    /// A table deleted and written again at the same place is read as it is now, whichever has more commits (12-22: the log
    /// kept of the first answered for the second, or took the second's later commits on top), listed or not.
    #[tokio::test]
    async fn a_table_written_again_at_the_same_place_is_read_anew() {
        for (lists, root) in [(true, "memory://lake.test/again".to_string()), (false, format!("{ROOT}/again"))] {
            let web = Web { lists, ..web() };
            for life in [vec!["a", "b", "c"], vec!["d", "e"], vec!["f", "g"], vec!["h", "i", "j", "k"], vec!["l"]] {
                write_again(&web, &root, &life).await;
                let log = replay(&web, &root, None).await.unwrap();
                let mut files: Vec<&str> = log.live().map(|a| a["path"].as_str().unwrap()).collect();
                files.sort();
                assert_eq!((log.version, &files), (life.len() as i64 - 1, &life), "listed: {lists}");
                let named = replay(&web, &root, Some(0)).await.unwrap();
                assert_eq!(named.live().map(|a| a["path"].as_str().unwrap()).collect::<Vec<_>>(), life[..1], "listed: {lists}");
            }
        }
    }

    /// A web server that names another e-tag for a file each time it answers is read all the same, and what is known of a table's
    /// log stands (its commits' bytes are looked at): each read took the table for one written again, and then failed.
    #[tokio::test]
    async fn a_server_that_names_another_tag_each_time_is_read() {
        let (web, root) = (Web { retags: true, ..web() }, format!("{ROOT}/tags"));
        put_commits(&web, &root, &[]).await;
        let first = replay(&web, &root, None).await.unwrap();
        assert_eq!(first.version, 2);
        assert!(Arc::ptr_eq(&first, &replay(&web, &root, Some(2)).await.unwrap()), "known, and still there");
        put(&web, &format!("{root}/_delta_log/{:020}.json", 3), commit(&[add("d.parquet")])).await;
        assert_eq!(replay(&web, &root, None).await.unwrap().version, 3);
        // (from a checkpoint, whose own commit's file is what is looked at)
        let through: Vec<String> = commits().concat();
        put(&web, &format!("{root}/_delta_log/00000000000000000002.checkpoint.parquet"), checkpoint_parquet(&through)).await;
        put(&web, &format!("{root}/_delta_log/_last_checkpoint"), br#"{"version":2}"#.to_vec()).await;
        web.state::<Logs>().unwrap().forget(&root);
        assert_eq!(replay(&web, &root, None).await.unwrap().version, 3);
        write_again(&web, &root, &["x", "y"]).await;
        assert_eq!(replay(&web, &root, Some(1)).await.unwrap().live().count(), 2, "and one written again is read as it is now");
    }

    /// One written again while a web server's log of it is read, a commit at a time, is read once more: never the first
    /// commits of one table and the next ones of the other, from the log's start or from what is known.
    #[tokio::test]
    async fn a_table_written_again_as_its_log_is_read_is_read_whole() {
        let (web, root) = (web(), format!("{ROOT}/during"));
        for (before, at) in [(vec!["a", "b", "c"], "/_delta_log/00000000000000000001.json"), (vec!["a", "b", "c", "d"], "/_delta_log/00000000000000000004.json")] {
            write_again(&web, &root, &before).await;
            if before.len() == 4 {
                replay(&web, &root, None).await.unwrap(); // (known to 3: the next read asks for 4, once it saw 3 still there)
            }
            *web.then.lock().unwrap() = Some((at, vec!["v", "w", "x", "y", "z"]));
            let log = replay(&web, &root, None).await.unwrap();
            let mut files: Vec<&str> = log.live().map(|a| a["path"].as_str().unwrap()).collect();
            files.sort();
            assert_eq!((log.version, files.join("")), (4, "vwxyz".to_string()), "rewritten as {at} was asked for");
        }
    }

    #[tokio::test]
    async fn a_named_version_is_read_to_it_and_no_further() {
        let web = web();
        let root = format!("{ROOT}/t0");
        put_commits(&web, &root, &[]).await;
        assert_eq!(paths(&resolve(&web, &root, Some(0)).await.unwrap()), vec![format!("{root}/a.parquet")]);
        let err = replay(&web, &root, Some(5)).await.err().expect("a version the table doesn't have");
        assert!(err.to_string().contains("the table has no version 5 yet"), "{err}");
    }

    #[tokio::test]
    async fn a_checkpoint_the_log_names_stands_for_the_commits_it_holds() {
        let web = web();
        let root = format!("{ROOT}/c");
        // Commits 0 and 1 are only in the checkpoint: the latest is read from it, then commit 2.
        put_commits(&web, &root, &[0, 1]).await;
        let all = commits();
        let through_one: Vec<String> = all[0].iter().chain(&all[1]).cloned().collect();
        put(&web, &format!("{root}/_delta_log/00000000000000000001.checkpoint.parquet"), checkpoint_parquet(&through_one)).await;
        put(&web, &format!("{root}/_delta_log/_last_checkpoint"), br#"{"version":1}"#.to_vec()).await;
        assert_eq!(replay(&web, &root, None).await.unwrap().version, 2);
        assert_eq!(paths(&resolve(&web, &root, None).await.unwrap()), vec![format!("{root}/b.parquet"), format!("{root}/c.parquet")]);
    }

    /// A v2 checkpoint `_last_checkpoint` names is a file of the log: one named past it (`..`) is refused, never read.
    #[tokio::test]
    async fn a_v2_checkpoint_named_outside_the_log_is_refused() {
        let web = web();
        let root = format!("{ROOT}/v2");
        put_commits(&web, &root, &[0, 1]).await;
        put(&web, &format!("{root}/_delta_log/_last_checkpoint"), br#"{"version":1,"v2Checkpoint":{"path":"../../secret.json"}}"#.to_vec()).await;
        let err = replay(&web, &root, None).await.err().expect("refused");
        assert!(err.to_string().contains("outside its log"), "{err}");
    }

    #[tokio::test]
    async fn a_txn_is_kept_at_the_version_whose_commit_holds_it() {
        let web = web();
        let root = format!("{ROOT}/txn");
        let mut all = commits();
        all[1].push(r#"{"txn":{"appId":"pondra:job-1","version":0,"lastUpdated":0}}"#.to_string());
        for (v, actions) in all.iter().enumerate() {
            put(&web, &format!("{root}/_delta_log/{v:020}.json"), commit(actions)).await;
        }
        assert_eq!(replay(&web, &root, None).await.unwrap().txns.get("pondra:job-1"), Some(&1));
        let actions = commit_at(&web, &root, 1).await.unwrap().expect("commit 1");
        assert!(actions.iter().any(|a| a["txn"]["appId"].as_str() == Some("pondra:job-1")));
        assert!(commit_at(&web, &root, 7).await.unwrap().is_none(), "a commit the log doesn't hold");
    }

    #[tokio::test]
    async fn a_root_with_no_log_says_there_is_no_table() {
        let web = web();
        let err = replay(&web, &format!("{ROOT}/none"), None).await.err().expect("no table there");
        assert!(err.to_string().contains("no Delta table there"), "{err}");
    }
}
