//! INSERT and COPY … TO into an Iceberg table (ADR-026, ADR-028), and an own table's write (I9d): the Iceberg part's writer
//! (`table_formats::Write`, `WRITE`), on the engine's rows and files (`write_outside`): data files, a manifest of them, a
//! manifest list, and the next metadata, a file put if absent, its REST catalog's commit, or an own table's pointer moved.
use crate::store::Lake;
use crate::write_outside::{hive_escape, put_new, write_files, Fit, Part, Rows};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::common::ScalarValue;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

/// Iceberg's writer (`read_iceberg::FORMAT`'s `write`): an INSERT's or COPY … TO's rows, a guest INSERT's columns, COPY … TO's new
/// table, an own table's write.
pub(crate) const WRITE: crate::table_formats::Write = crate::table_formats::Write {
    rows: |lake, spec, rows, job, replace, scope| Box::pin(iceberg(lake, spec, rows, job, replace, scope)),
    columns: |lake, spec, scope| Box::pin(columns(lake, spec, scope)),
    marker: "/metadata/",
    make: |lake, root, _, columns, scope| Box::pin(make(lake, root, columns, scope)),
    own: Some(|app, name, entry, names, query, job, scope, base| Box::pin(own(app, name, entry, names, query, job, scope, base))),
};

/// The columns of an Iceberg table, as SQL names them, in its order (`write_outside::columns`).
async fn columns(lake: &Lake, spec: &crate::ext_names::Spec, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    let url = spec.urls[0].trim_end_matches('/');
    Ok(crate::read_iceberg::schema_of(&crate::read_iceberg::current(lake, url, &spec.options, scope).await?.1)?.1.into_iter().map(|(n, ..)| n).collect())
}

/// COPY … TO's new Iceberg table at `root` (its folder holds none): its first metadata, of these columns, and its version hint.
/// False: another writer made one first.
async fn make(lake: &Lake, root: &str, columns: &[(String, String)], scope: &crate::rights::Scope) -> Result<bool> {
    let body = crate::iceberg::empty(root, columns, crate::log::now_ms()).context("a column's type has no Iceberg equivalent")?.to_string();
    if !put_new(lake, &format!("{root}/metadata/v1.metadata.json"), body.into_bytes(), scope).await? {
        return Ok(false);
    }
    let (store, hint) = crate::ext::store(lake, &format!("{root}/metadata/version-hint.text"), scope).await?;
    object_store_df::ObjectStoreExt::put(&store, &hint, "1".into()).await?;
    Ok(true)
}

/// INSERT into an Iceberg table (format v2): data files, a manifest of them, a manifest list of
/// the snapshot's manifests and it, and the next metadata — a new file beside the last (put if
/// absent), or the REST catalog's commit (the current snapshot asserted).
/// …`replace`: the snapshot holds only the new files (an overwrite).
async fn iceberg(lake: &Lake, spec: &crate::ext_names::Spec, rows: Rows, job: &str, replace: bool, scope: &crate::rights::Scope) -> Result<Value> {
    let url = spec.urls[0].trim_end_matches('/');
    let (at, meta, d) = crate::read_iceberg::current(lake, url, &spec.options, scope).await?;
    crate::catalogs::within(d, written(lake, &Way::Outside(spec), rows, job, replace, at, meta, scope)).await
}

/// Where `written` commits a table's next metadata: another engine's table (`spec`: its REST catalog's commit when it names a
/// `namespace`, else the next file in its folder, put if absent), or an own table (I9d): the next file in its folder, which
/// the leader's catalog then points at (`Own::point`).
enum Way<'a> {
    Outside(&'a crate::ext_names::Spec),
    Own(&'a Own<'a>),
}

impl Way<'_> {
    /// The table as a message names it: its URL, or an own table's name.
    fn url(&self) -> &str {
        match self {
            Way::Outside(spec) => spec.urls[0].trim_end_matches('/'),
            Way::Own(o) => o.table,
        }
    }

    /// `f` run where an own table's folder is trusted (`ext::in_kept_folder`): only around the folder's own puts and reads,
    /// never around the INSERT's query, whose sources are checked as any reader's (R2). Another engine's table: `f` as it is.
    fn kept<F: std::future::Future>(&self, f: F) -> impl std::future::Future<Output = F::Output> {
        match self {
            Way::Own(o) => futures::future::Either::Left(crate::ext::in_kept_folder(o.folder.clone(), f)),
            Way::Outside(_) => futures::future::Either::Right(f),
        }
    }
}

/// An own table being written (I9d): the node's app (the leader is asked through it), its name, its folder in the lake
/// (`data/{folder}/`, trusted while its files are put: `Way::kept`) and that folder's URL (its metadata's `location`), and
/// whether it is written in a transaction (`staged`, I9t).
struct Own<'a> {
    app: &'a crate::app::App,
    table: &'a str,
    folder: String,
    location: String,
    /// (I9t) in a transaction: its next metadata is put and named in the answer (`staged`); its COMMIT moves the pointer, not `point`.
    staged: bool,
    rules: Arc<crate::rules::Table>, // (the table's held types and enum labels, as its entry makes them: `TableMeta::to_rules`)
}

impl Own<'_> {
    /// The metadata at `pointer` (lake-relative), and its URL as the next metadata's `metadata-log` names it.
    async fn read(&self, pointer: &str) -> Result<(String, Value)> { crate::table_formats::own_metadata(&self.app.lake, self.table, pointer).await }

    /// The pointer moved from the metadata at `at` to `to`, the file `commit_file` put after it (both full URLs), its snapshot having
    /// added `rows`: the leader's answer (`App::record_pointer`).
    async fn point(&self, at: &str, to: &str, job: &str, rows: u64) -> Result<Value> {
        let lake = &self.app.lake;
        let inside = |u: &str| lake.inside(u).with_context(|| format!("{}: its metadata {u} isn't in the lake", self.table));
        let (from, to) = (inside(at)?, inside(to)?);
        crate::store::maybe_crash("after_own_metadata_put", &lake.node); // (the sim's: a member gone between its metadata and its pointer)
        self.app.record_pointer(crate::adopt::Pointer { table: self.table.to_string(), job: job.to_string(), from, to, columns: vec![], rows: Some(rows) }).await
    }
}

/// An own table's write (I9d, `table_formats::Write::own`, its entry read by `write_outside::own`): an INSERT's rows into `name`
/// (the columns `names` lists), or none in place of its rows (`query` None: TRUNCATE), as its next snapshot on top of the metadata
/// its entry points at. Its files and metadata go into its folder (`put_new` under `Way::kept`); the leader moves the pointer, or
/// says where another write moved it, on top of which `written` commits again. With `base` (I9t), on top of that metadata instead,
/// its pointer left where it is (`Own::staged`).
#[allow(clippy::too_many_arguments)]
async fn own(app: &crate::app::App, name: &str, entry: &crate::store::TableMeta, names: Option<Vec<String>>, query: Option<&str>, job: &str, scope: &crate::rights::Scope, base: Option<&str>) -> Result<Value> {
    let lake = &app.lake;
    let (current, folder) = crate::table_formats::own_pointer(name, entry)?;
    let pointer = match base {
        Some(b) => {
            crate::table_formats::own_folder(name, entry, b)?; // (a staged write's base: a metadata file in its folder too)
            b
        }
        None => current,
    };
    let o = Own { app, table: name, location: lake.full(folder.trim_end_matches('/')), folder, staged: base.is_some(), rules: Arc::new(entry.to_rules()?) };
    let way = Way::Own(&o);
    let (at, current) = way.kept(o.read(pointer)).await?;
    let rows = match query {
        Some(q) => Rows::Insert { name: name.to_string(), names, query: q.to_string() },
        None => Rows::Nothing,
    };
    written(lake, &way, rows, job, query.is_none(), at, current, scope).await
}

/// Write a table's files and commit their snapshot, on top of its current metadata (`at`, `meta`),
/// as often as another writer's commit makes it wait. Run where the catalog's credentials for the
/// table's location are in scope (`iceberg`). Committed where `way` says.
#[allow(clippy::too_many_arguments)]
async fn written(lake: &Lake, way: &Way<'_>, rows: Rows, job: &str, replace: bool, mut at: String, mut meta: Value, scope: &crate::rights::Scope) -> Result<Value> {
    let url = way.url();
    if let Some(s) = done(&meta, job) {
        return Ok(iceberg_duplicate(s));
    }
    let format = meta["format-version"].as_i64().unwrap_or(1);
    ensure!(format == 2, "{url}: Iceberg format v{format} tables aren't written yet (v2 are)");
    let location = meta["location"].as_str().context("a table without its location")?.trim_end_matches('/').to_string();
    match way {
        // (named by the table's metadata, wherever it likes: written only where the caller may write, as its files are read)
        Way::Outside(_) => crate::ext::check_urls(lake, &[format!("{location}/data/").as_str(), format!("{location}/metadata/").as_str()], scope).await?,
        // (an own table's: its own folder, whatever its metadata says)
        // (as the lake reads a URI: an engine's `file:///…` or `s3a://…` names the folder `o.location` names as `/…` or `s3://…`, C2)
        Way::Own(o) => ensure!(lake.inside(&location).as_deref() == Some(o.folder.trim_end_matches('/')), "{url}: its metadata's location {location} isn't its folder {}", o.location),
    }
    let (schema_json, columns) = crate::read_iceberg::schema_of(&meta)?;
    let df = match rows {
        Rows::Nothing => None, // (TRUNCATE's: no rows, so no files, I9d)
        rows => Some(rows.frame(lake, &columns.iter().map(|(n, ..)| n.clone()).collect::<Vec<_>>(), scope).await?),
    };
    let required: Vec<Option<String>> = columns.iter().map(|(n, ..)| schema_json["fields"].as_array().into_iter().flatten().any(|f| f["name"] == n.as_str() && f["required"] == true).then(|| n.clone())).collect();
    // (a required column is written as Parquet's required, as Iceberg's writers write it: `Fit` has refused any NULL in it)
    let target: Vec<Field> = columns.iter().zip(&required).map(|((n, id, t), r)| Field::new(n, t.clone(), r.is_none()).with_metadata([("PARQUET:field_id".to_string(), id.to_string())].into())).collect();
    let spec_id = meta["default-spec-id"].as_i64().unwrap_or(0);
    let pspec = meta["partition-specs"].as_array().into_iter().flatten().find(|s| s["spec-id"].as_i64() == Some(spec_id)).cloned().unwrap_or(json!({"fields": []}));
    let fields: Vec<(String, usize, String, DataType)> = pspec["fields"].as_array().into_iter().flatten().map(|f| {
        let src = f["source-id"].as_i64().context("a partition field without its source")?;
        let at = columns.iter().position(|(_, id, _)| *id == src).with_context(|| format!("{url}: a partition on field {src}, not in the schema"))?;
        Ok((f["name"].as_str().unwrap_or_default().to_string(), at, f["transform"].as_str().unwrap_or("identity").to_string(), columns[at].2.clone()))
    }).collect::<Result<_>>()?;
    let partition_avro: Vec<Value> = pspec["fields"].as_array().into_iter().flatten().zip(&fields)
        .map(|(f, (name, _, t, dt))| Ok(crate::iceberg::opt(name, f["field-id"].as_u64().unwrap_or(1000) as u32, avro_type(t, dt)?))).collect::<Result<_>>()?;
    let parts = |b: &RecordBatch| -> Result<Vec<Part>> {
        let values: Vec<Vec<Value>> = fields.iter().map(|(_, i, t, _)| transform(b.column(*i), t)).collect::<Result<_>>()?;
        let mut groups: BTreeMap<String, (Vec<u32>, Value)> = BTreeMap::new();
        for r in 0..b.num_rows() {
            let tuple: Vec<&Value> = values.iter().map(|v| &v[r]).collect();
            let folder = fields.iter().zip(&tuple).map(|((n, ..), v)| format!("{n}={}/", match v { Value::Null => "null".into(), Value::String(s) => hive_escape(s), v => hive_escape(&v.to_string()) })).collect::<String>();
            let record = json!(fields.iter().zip(&tuple).map(|((n, ..), v)| (n.clone(), (*v).clone())).collect::<serde_json::Map<_, _>>());
            groups.entry(folder).or_insert_with(|| (vec![], record)).0.push(r as u32);
        }
        Ok(groups.into_iter().map(|(folder, (rows, values))| Part { folder, rows: UInt32Array::from(rows), values }).collect())
    };
    let keep: Vec<usize> = (0..target.len()).collect();
    let written = match df {
        Some(df) => {
            let rules = match way {
                Way::Own(o) => Some(o.rules.clone()),
                Way::Outside(_) => None,
            };
            let fit = Fit::new(&df, &target, target.iter().map(|f| f.data_type().clone()).collect(), required, url, rules)?;
            way.kept(write_files(lake, &location, "data/", df, &fit, Arc::new(Schema::new(target.clone())), &keep, &parts, scope)).await?
        }
        None => vec![],
    };
    let rows: u64 = written.iter().map(|w| w.rows).sum();
    let ids: HashMap<&str, i64> = columns.iter().map(|(n, id, _)| (n.as_str(), *id)).collect();
    let wrote_for = (meta["table-uuid"].clone(), meta["current-schema-id"].clone(), spec_id); // (the table, schema and spec the files are written by, R5)
    loop {
        let snapshot_id = (uuid::Uuid::new_v4().as_u64_pair().0 >> 1) as i64;
        let seq = meta["last-sequence-number"].as_i64().unwrap_or(0) + 1;
        let now = crate::log::now_ms() as i64;
        // The manifest of the new files.
        let entries: Vec<Value> = written.iter().map(|w| {
            let bounds = |max: bool| -> Value {
                let pairs: Vec<Value> = w.ranges.iter().filter_map(|(c, (lo, hi))| Some(json!({"key": ids.get(c.as_str())?, "value": bound_bytes(if max { hi } else { lo })?}))).collect();
                if pairs.is_empty() { Value::Null } else { json!(pairs) }
            };
            json!({"status": 1, "snapshot_id": snapshot_id, "sequence_number": null, "file_sequence_number": null, "data_file": {
                "content": 0, "file_path": format!("{location}/{}", w.path), "file_format": "PARQUET", "partition": w.values,
                "record_count": w.rows, "file_size_in_bytes": w.bytes,
                "null_value_counts": w.nulls.iter().filter_map(|(c, n)| Some(json!({"key": ids.get(c.as_str())?, "value": n}))).collect::<Vec<_>>(),
                "lower_bounds": bounds(false), "upper_bounds": bounds(true),
            }})
        }).collect();
        let avro_meta = [("schema", schema_json.to_string()), ("schema-id", meta["current-schema-id"].to_string()), ("partition-spec", pspec["fields"].to_string()),
                         ("partition-spec-id", spec_id.to_string()), ("format-version", "2".into()), ("content", "data".into())];
        let manifest = crate::avro::write(&crate::iceberg::entry_schema_with(partition_avro.clone()), &avro_meta, &entries)?;
        let manifest_path = format!("{location}/metadata/{}-m0.avro", uuid::Uuid::new_v4());
        let manifest_len = manifest.len();
        ensure!(way.kept(put_new(lake, &manifest_path, manifest, scope)).await?, "{manifest_path} is there already");
        // The manifest list: the current snapshot's manifests, and the new one.
        let current = meta["current-snapshot-id"].as_i64().filter(|id| *id >= 0);
        let snapshot = |id: i64| meta["snapshots"].as_array().into_iter().flatten().find(|s| s["snapshot-id"].as_i64() == Some(id)).cloned();
        let mut list = match current.and_then(snapshot).filter(|_| !replace) {
            Some(s) => {
                let list = s["manifest-list"].as_str().context("a snapshot without its manifest list")?;
                way.kept(crate::ext::check_url(lake, list, scope)).await?; // (named by the table's metadata, wherever it likes: the caller's to read, as `read_iceberg` asks)
                crate::avro::records(&way.kept(crate::reach::get(&crate::ext::Asking { lake, scope }, list)).await?)?
            }
            None => vec![],
        };
        list.push(json!({"manifest_path": manifest_path, "manifest_length": manifest_len, "partition_spec_id": spec_id, "content": 0, "sequence_number": seq, "min_sequence_number": seq,
                         "added_snapshot_id": snapshot_id, "added_files_count": written.len(), "existing_files_count": 0, "deleted_files_count": 0,
                         "added_rows_count": rows, "existing_rows_count": 0, "deleted_rows_count": 0, "partitions": null, "key_metadata": null}));
        let list_schema: Value = serde_json::from_str(&crate::iceberg::list_schema())?;
        let list_meta = [("snapshot-id", snapshot_id.to_string()), ("parent-snapshot-id", current.map_or("null".into(), |c| c.to_string())), ("sequence-number", seq.to_string()), ("format-version", "2".into())];
        let list_body = crate::avro::write(&list_schema, &list_meta, &list)?;
        let list_path = format!("{location}/metadata/snap-{snapshot_id}-1-{}.avro", uuid::Uuid::new_v4());
        ensure!(way.kept(put_new(lake, &list_path, list_body, scope)).await?, "{list_path} is there already");
        let total = |k: &str, add: u64| -> String { (current.and_then(snapshot).filter(|_| !replace).and_then(|s| s["summary"][k].as_str().and_then(|v| v.parse::<u64>().ok())).unwrap_or(0) + add).to_string() };
        let operation = if !replace { "append" } else if written.is_empty() { "delete" } else { "overwrite" }; // (a replace of no files is a delete, deviation 8)
        let snap = json!({"snapshot-id": snapshot_id, "parent-snapshot-id": current, "sequence-number": seq, "timestamp-ms": now, "manifest-list": list_path,
                          "schema-id": meta["current-schema-id"], "summary": {"operation": operation, "added-data-files": written.len().to_string(), "added-records": rows.to_string(),
                          "added-files-size": written.iter().map(|w| w.bytes).sum::<u64>().to_string(), "total-records": total("total-records", rows),
                          "total-data-files": total("total-data-files", written.len() as u64), "pondra.job": job}});
        // (None: committed. Some: another writer's came first; an own table's pointer is named where it is now)
        let lost: Option<String> = match way {
            Way::Outside(spec) if spec.options.contains_key("namespace") => (!crate::read_iceberg::rest_commit(lake, url, &spec.options, current, &snap, scope).await?).then(String::new),
            _ => match (way, way.kept(crate::read_iceberg::commit_snapshot(lake, url, &at, &meta, &snap, scope)).await?) {
                (_, None) => Some(String::new()), // (another writer's next file is there: read where the table is now)
                (Way::Outside(_), Some(_)) => None,
                // (in a transaction, I9t: the file is its statement's; its COMMIT moves the pointer to its last one)
                (Way::Own(o), Some(to)) if o.staged => {
                    let staged = lake.inside(&to).with_context(|| format!("{}: its metadata {to} isn't in the lake", o.table))?;
                    return Ok(json!({"rows": rows, "snapshot": snapshot_id, "staged": staged}));
                }
                (Way::Own(o), Some(to)) => {
                    let out = o.point(&at, &to, job, rows).await?;
                    if let Some(head) = out["at"].as_str().filter(|_| out["duplicate"] == true) {
                        // (this job's move landed meanwhile, from another run of it: its snapshot, as `done` answers a retry)
                        let (_, m) = way.kept(o.read(head)).await?;
                        return Ok(done(&m, job).map_or_else(|| json!({"duplicate": true}), iceberg_duplicate));
                    }
                    out["moved"].as_str().map(str::to_string)
                }
            },
        };
        let Some(moved) = lost else {
            // (an own table's TRUNCATE, its one replace (`own`), answers the rows it removed: those of the snapshot this commit
            // replaced, the one it was made on, read again after another writer's commit, R7; 12-13 audit L13)
            let rows = match way {
                Way::Own(_) if replace => current.and_then(snapshot).and_then(|s| s["summary"]["total-records"].as_str()?.parse::<u64>().ok()).unwrap_or(0),
                _ => rows,
            };
            return Ok(json!({"rows": rows, "snapshot": snapshot_id}));
        };
        // Another writer committed first: on top of theirs (our files stay; the lists are new), unless it changed what we
        // wrote for (the files' columns and partitions are the schema's and spec's we read), as a Delta table's INSERT is.
        (at, meta) = match way {
            Way::Outside(spec) => {
                let (a, m, _) = crate::read_iceberg::current(lake, url, &spec.options, scope).await?;
                (a, m)
            }
            Way::Own(o) if o.staged => return Err(crate::codes::coded("40001", format!("could not serialize the write into {}: the next metadata file it wrote was there already. Run it again", o.table))), // (a transaction's base isn't the entry's: never redone on another, I9t)
            Way::Own(o) if !moved.is_empty() => way.kept(o.read(&moved)).await?,
            Way::Own(o) => {
                let m = o.app.lake.cat.meta(&crate::store::table_key(o.table)).await?.with_context(|| format!("no table {}", o.table))?;
                let (head, _) = crate::table_formats::own_pointer(o.table, &m)?;
                way.kept(o.read(head)).await? // (another file was put after `at`, unnamed yet: read where the entry points now)
            }
        };
        if let Some(s) = done(&meta, job) {
            return Ok(iceberg_duplicate(s));
        }
        if (meta["table-uuid"].clone(), meta["current-schema-id"].clone(), meta["default-spec-id"].as_i64().unwrap_or(0)) != wrote_for {
            // (40001 as adopt's moved pointer says it: a client runs it again on its own)
            return Err(crate::codes::coded("40001", format!("could not serialize the write into {url}: the table was made again, or its schema or partitioning changed, while this INSERT wrote. Run it again")));
        }
    }
}

/// What an own table's upkeep merged (`merged`): the replace snapshot, which holds the same rows in fewer manifests, and the objects
/// it names that no snapshot before it does (lake-relative: its new list and manifests).
pub(crate) struct Merged {
    pub snapshot: Value,
    pub objects: Vec<String>,
}

/// An own table's last merge (`merged`), kept in `Merges` for its next try: the manifests it replaced (as the list spells them), the
/// output list records and manifests it wrote, and its counts. A try an INSERT beat reuses it (12-14 audit M7).
#[derive(Clone, Default)]
struct Kept {
    replaced: Vec<String>,
    outputs: Vec<Value>,
    objects: Vec<String>,
    at_ms: i64,
    created: usize,
    processed: usize,
}

/// Each own table's last merge, by its folder and `table-uuid` (`Kept`): a try an INSERT beat reads no member again (12-14 audit M7).
pub struct Merges(Mutex<HashMap<String, Kept>>);

impl crate::lake_state::LakeState for Merges {
    const NAME: &'static str = "iceberg_merges";
    const ABOUT: &'static str = "the manifests an own table's upkeep merged last, for its next try";
    fn make() -> Self { Merges(Mutex::new(HashMap::new())) }
}

/// A kept merge is reused for this long (the orphan pass takes an unnamed file a day old, and a merge's outputs are unnamed until its move).
const KEPT_MS: i64 = 12 * 3_600_000;
/// How many members a merge reads at once, in list order (`merge_bins`).
const MERGE_AT_ONCE: usize = 16;
/// How many members one pass reads at most, over all groups: the rest the next upkeep's (`merge_bins`).
const MERGE_MOST: usize = 10_000;

/// A candidate of a merge: its record's index in the list, its path as the list spells it, and its path in the lake.
struct Cand {
    index: usize,
    spelt: String,
    path: String,
}

/// One manifest of a merge, read once: its list spelling, its length (its list record's), its header, its entries as the merged
/// manifest keeps them, and how many entries it had (DELETED ones too: `entries-processed`).
struct Member {
    spelt: String,
    len: u64,
    header: HashMap<String, Vec<u8>>,
    entries: Vec<Value>,
    count: usize,
    partitions: Value,
}

/// An own table's small manifests merged (12-14 audit M7: each INSERT adds one, and a commit or a scan reads every one), in the
/// table's upkeep only, never an INSERT's path. The current snapshot's list names them: those under `commit.manifest.target-size-bytes`
/// (8 MB) that are unpartitioned or carry partition summaries that join (`joined`), grouped by content, spec and whether they carry
/// summaries (`candidate`), a group merged only at `commit.manifest.min-count-to-merge` (100) members or more, and split by the
/// manifest's Avro schema and schema-id, so an output never mixes two. The output's summaries are its members' joined, so an engine
/// still prunes it. A table with `commit.manifest-merge.enabled` set to anything but `true` is left as it is (as Iceberg's Java reads
/// it). Each output holds its members in list order up to the target; one member alone is left as it is. An
/// entry keeps its snapshot and sequence numbers, written explicitly as EXISTING (an ADDED one's left out are its manifest's); a DELETED
/// one is dropped, its snapshot's list being left as it is. The new snapshot is a "replace" with the same rows: the list's other records
/// as they were, then one per output. A merge an INSERT beat is reused (`Merges`) while it is young and its replaced manifests are still
/// listed: their entries are the same, and its outputs hold no snapshot numbers, so only the list and the snapshot are written again.
/// None: nothing to merge. Written in the table's `folder` only, as new files; nothing points at them until the caller's pointer
/// moves (`read_iceberg::upkeep`).
pub(crate) async fn merged(lake: &Lake, folder: &str, current: &Value, now: i64) -> Result<Option<Merged>> {
    // (12-15 audit L6: a table that turns its manifest merge off, `commit.manifest-merge.enabled` (Java's `Boolean.parseBoolean`: only "true" is on))
    if current["properties"]["commit.manifest-merge.enabled"].as_str().is_some_and(|v| !v.eq_ignore_ascii_case("true")) {
        return Ok(None);
    }
    let Some(id) = current["current-snapshot-id"].as_i64().filter(|i| *i >= 0) else { return Ok(None) };
    let Some(s) = current["snapshots"].as_array().into_iter().flatten().find(|s| s["snapshot-id"].as_i64() == Some(id)) else { return Ok(None) };
    let ours = |p: &str| lake.inside(p).filter(|r| r.starts_with(folder));
    let Some(list_path) = s["manifest-list"].as_str().and_then(ours) else { return Ok(None) }; // (a list outside the folder is none of ours to merge)
    let records = crate::avro::records(&lake.object(&list_path).await?)?;
    let seq = current["last-sequence-number"].as_i64().unwrap_or(0) + 1;
    let new_id = (uuid::Uuid::new_v4().as_u64_pair().0 >> 1) as i64; // (a positive id, as `written` makes one)
    // (the last merge of this table, if it still stands: young, and every manifest it replaced still listed; else it goes)
    let key = format!("{folder} {}", current["table-uuid"].as_str().unwrap_or_default());
    let states = lake.state::<Merges>()?;
    let listed: std::collections::HashSet<&str> = records.iter().filter_map(|r| r["manifest_path"].as_str()).collect();
    let reuse = {
        let mut map = states.0.lock().unwrap();
        let fits = map.get(&key).is_some_and(|k| now - k.at_ms < KEPT_MS && k.replaced.iter().all(|p| listed.contains(p.as_str())));
        if fits {
            map.get(&key).cloned()
        } else {
            map.remove(&key);
            None
        }
    };
    let kept = match reuse {
        Some(k) => k,
        None => {
            let prop = |k: &str, default: u64| current["properties"][k].as_str().and_then(|v| v.parse::<u64>().ok()).unwrap_or(default);
            let (min_count, target) = (prop("commit.manifest.min-count-to-merge", 100), prop("commit.manifest.target-size-bytes", 8_388_608));
            // (the candidates by (content, spec, summarized), in list order: small manifests of the folder's metadata)
            let orders = orders(current);
            let mut groups: BTreeMap<(i64, i64, bool), Vec<Cand>> = BTreeMap::new();
            for (index, m) in records.iter().enumerate() {
                let (Some(spelt), Some(path)) = (m["manifest_path"].as_str(), m["manifest_path"].as_str().and_then(ours)) else { continue };
                if let Some(summarized) = candidate(m, target, &orders) {
                    let group = (m["content"].as_i64().unwrap_or(0), m["partition_spec_id"].as_i64().unwrap_or(0), summarized);
                    groups.entry(group).or_default().push(Cand { index, spelt: spelt.to_string(), path });
                }
            }
            let mut kept = merge_bins(lake, folder, &records, groups, (min_count, target), (seq, new_id), &orders).await?;
            if kept.replaced.is_empty() {
                return Ok(None);
            }
            kept.at_ms = now;
            states.0.lock().unwrap().insert(key, kept.clone());
            kept
        }
    };
    // (the list's records not replaced, as they were and in their order, then the outputs, numbered for this snapshot)
    let replaced: std::collections::HashSet<&str> = kept.replaced.iter().map(String::as_str).collect();
    let mut list: Vec<Value> = records.iter().filter(|r| !r["manifest_path"].as_str().is_some_and(|p| replaced.contains(p))).cloned().collect();
    let kept_records = list.len();
    list.extend(kept.outputs.iter().map(|o| {
        let mut o = o.clone();
        o["sequence_number"] = json!(seq);
        o["added_snapshot_id"] = json!(new_id);
        o
    }));
    let list_schema: Value = serde_json::from_str(&crate::iceberg::list_schema())?;
    let list_meta = [("snapshot-id", new_id.to_string()), ("parent-snapshot-id", id.to_string()), ("sequence-number", seq.to_string()), ("format-version", "2".into())];
    let list_body = crate::avro::write(&list_schema, &list_meta, &list)?;
    let new_list = format!("{folder}metadata/snap-{new_id}-1-{}.avro", uuid::Uuid::new_v4());
    lake.put(&new_list, list_body).await?;
    let mut objects = kept.objects.clone();
    objects.push(new_list.clone());
    // (after the last snapshot's time, never before it: the log is read in order)
    let last_logged = current["snapshot-log"].as_array().and_then(|l| l.last()).and_then(|e| e["timestamp-ms"].as_i64()).unwrap_or(i64::MIN);
    let ts = now.max(last_logged.saturating_add(1));
    // (the totals carried, as `written` reads them: TRUNCATE's and the next INSERT's)
    let mut summary = json!({"operation": "replace", "manifests-created": kept.created.to_string(), "manifests-replaced": kept.replaced.len().to_string(),
                             "manifests-kept": kept_records.to_string(), "entries-processed": kept.processed.to_string(), "pondra.upkeep": "merged manifests"});
    for (k, v) in s["summary"].as_object().into_iter().flatten().filter(|(k, _)| k.starts_with("total-")) {
        summary[k.as_str()] = v.clone();
    }
    let snapshot = json!({"snapshot-id": new_id, "parent-snapshot-id": id, "sequence-number": seq, "timestamp-ms": ts, "manifest-list": lake.full(&new_list),
                          "schema-id": s["schema-id"], "summary": summary});
    Ok(Some(Merged { snapshot, objects }))
}

/// The groups' merge (`merged`): members read `MERGE_AT_ONCE` at a time, in list order, and binned as they come: one open bin per
/// (Avro schema, schema-id), flushed when the next member would take it past `target`. At most `MERGE_MOST` members are read in all,
/// over the groups in order; the rest stay for the next upkeep. A group below `min_count` candidates is left as it is.
async fn merge_bins(lake: &Lake, folder: &str, records: &[Value], groups: BTreeMap<(i64, i64, bool), Vec<Cand>>, (min_count, target): (u64, u64), numbers: (i64, i64), orders: &HashMap<i64, Vec<Option<Order>>>) -> Result<Kept> {
    use futures::StreamExt;
    let mut out = Kept::default();
    let mut read = 0usize;
    for ((content, spec, summarized), cands) in groups.into_iter().filter(|(_, c)| c.len() as u64 >= min_count) {
        let take = cands.len().min(MERGE_MOST - read);
        let recs = records;
        let field_orders: &[Option<Order>] = orders.get(&spec).map(Vec::as_slice).unwrap_or(&[]);
        let mut reads = futures::stream::iter(cands.into_iter().take(take))
            .map(move |c: Cand| async move {
                let (header, entries) = crate::avro::with_header(&lake.object(&c.path).await?)?;
                let count = entries.len();
                // (an entry with a null its manifest can't say: the manifest is left as it is)
                let Some(kept) = carried(&entries, &recs[c.index]) else { return Ok::<Option<Member>, anyhow::Error>(None) };
                let len = recs[c.index]["manifest_length"].as_u64().unwrap_or(0);
                let partitions = recs[c.index]["partitions"].clone();
                Ok(Some(Member { spelt: c.spelt, len, header, entries: kept, count, partitions }))
            })
            .buffered(MERGE_AT_ONCE);
        // (split by the header's schema and schema-id: one output never mixes two)
        let mut open: BTreeMap<(Option<Vec<u8>>, Option<Vec<u8>>), (u64, Vec<Member>)> = BTreeMap::new();
        while let Some(m) = reads.next().await {
            let Some(m) = m? else { continue };
            let key = (m.header.get("avro.schema").cloned(), m.header.get("schema-id").cloned());
            let len = m.len;
            let slot = open.entry(key).or_insert((0, vec![]));
            let full = if slot.1.is_empty() || slot.0 + len <= target {
                None
            } else {
                slot.0 = 0;
                Some(std::mem::take(&mut slot.1))
            };
            slot.0 += len;
            slot.1.push(m);
            if let Some(bin) = full {
                flush(lake, folder, (content, spec, summarized), numbers, bin, field_orders, &mut out).await?;
            }
        }
        for (_, (_, bin)) in open {
            flush(lake, folder, (content, spec, summarized), numbers, bin, field_orders, &mut out).await?;
        }
        read += take;
        if read >= MERGE_MOST {
            break;
        }
    }
    Ok(out)
}

/// A bin of a merge, flushed (`merge_bins`): an output manifest of its members' entries, and its members replaced. A bin of one is
/// dropped (it stays in the list as it is); a bin whose entries are all DELETED is replaced with no output.
async fn flush(lake: &Lake, folder: &str, (content, spec, summarized): (i64, i64, bool), (seq, new_id): (i64, i64), bin: Vec<Member>, field_orders: &[Option<Order>], out: &mut Kept) -> Result<()> {
    if bin.len() < 2 {
        return Ok(());
    }
    out.replaced.extend(bin.iter().map(|m| m.spelt.clone()));
    out.processed += bin.iter().map(|m| m.count).sum::<usize>();
    let entries: Vec<Value> = bin.iter().flat_map(|m| m.entries.iter().cloned()).collect();
    if entries.is_empty() {
        return Ok(()); // (every entry DELETED: nothing to carry, so no manifest)
    }
    let header = &bin[0].header;
    let schema: Value = serde_json::from_slice(header.get("avro.schema").context("a manifest without its schema")?)?;
    let meta: Vec<(&str, String)> = ["schema", "schema-id", "partition-spec", "partition-spec-id", "format-version", "content"].into_iter()
        .filter_map(|k| Some((k, String::from_utf8_lossy(header.get(k)?).into_owned()))).collect();
    let bytes = crate::avro::write(&schema, &meta, &entries)?;
    let path = format!("{folder}metadata/{}-m0.avro", uuid::Uuid::new_v4());
    let len = bytes.len() as u64;
    lake.put(&path, bytes).await?;
    let lowest = entries.iter().filter_map(|e| e["sequence_number"].as_i64()).min().unwrap_or(seq);
    let rows: i64 = entries.iter().filter_map(|e| e["data_file"]["record_count"].as_i64()).sum();
    // (a summarized bin's summaries are its members' joined: an engine still prunes it; a null, which is safe, if they don't join)
    let partitions = if summarized { joined(&bin.iter().map(|m| &m.partitions).collect::<Vec<_>>(), field_orders).unwrap_or(Value::Null) } else { Value::Null };
    out.outputs.push(json!({"manifest_path": lake.full(&path), "manifest_length": len, "partition_spec_id": spec, "content": content, "sequence_number": seq,
                            "min_sequence_number": lowest, "added_snapshot_id": new_id, "added_files_count": 0, "existing_files_count": entries.len(), "deleted_files_count": 0,
                            "added_rows_count": 0, "existing_rows_count": rows, "deleted_rows_count": 0, "partitions": partitions, "key_metadata": null}));
    out.objects.push(path);
    out.created += 1;
    Ok(())
}

/// A member's entries as the merged manifest keeps them: DELETED ones dropped, an ADDED one's snapshot and sequence numbers taken
/// from its list record (`iceberg_own::entry_of`'s rule), an EXISTING one's as they are. None when an entry is left with a null the
/// merged manifest would read as its own manifest's, or is of another status: the manifest is left as it is.
fn carried(entries: &[Value], rec: &Value) -> Option<Vec<Value>> {
    let mut out = vec![];
    for e in entries {
        let (snap, seq, file_seq) = match e["status"].as_i64()? {
            2 => continue,
            1 => {
                let or_rec = |k: &str, from: &str| if e[k].is_null() { rec[from].clone() } else { e[k].clone() };
                (or_rec("snapshot_id", "added_snapshot_id"), or_rec("sequence_number", "sequence_number"), or_rec("file_sequence_number", "sequence_number"))
            }
            0 => (e["snapshot_id"].clone(), e["sequence_number"].clone(), e["file_sequence_number"].clone()),
            _ => return None,
        };
        if [&snap, &seq, &file_seq].iter().any(|v| v.is_null()) {
            return None;
        }
        out.push(json!({"status": 0, "snapshot_id": snap, "sequence_number": seq, "file_sequence_number": file_seq, "data_file": e["data_file"]}));
    }
    Some(out)
}

/// How a partition field's summary bounds order (`orders`): ints (int, date, and the bucket/year/month/day/hour transforms),
/// longs (long, time, timestamps; a 4-byte bound from before a promotion reads as an int), decimals (two's complement
/// big-endian), bytes unsigned (string, as UTF-8 by code point as Iceberg orders them; binary, fixed), booleans.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Order {
    Int,
    Long,
    Decimal,
    Bytes,
    Bool,
}

/// A bound's bytes as a key of its field's order (`key`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Num(i128),
    Bytes(Vec<u8>),
}

/// A bound's bytes as a key of its field's order: None when they don't read in it (wrong length).
fn key(order: Order, b: &[u8]) -> Option<Key> {
    Some(match order {
        Order::Int => Key::Num(i32::from_le_bytes(b.try_into().ok()?).into()),
        Order::Long => match b.len() {
            4 => Key::Num(i32::from_le_bytes(b.try_into().ok()?).into()),
            8 => Key::Num(i64::from_le_bytes(b.try_into().ok()?).into()),
            _ => return None,
        },
        Order::Decimal => {
            if b.is_empty() || b.len() > 16 {
                return None;
            }
            // (sign-extended: a negative bound starts all ones, so the bits above its bytes are ones too)
            let mut v: i128 = if b[0] & 0x80 != 0 { -1 } else { 0 };
            for x in b {
                v = (v << 8) | i128::from(*x);
            }
            Key::Num(v)
        }
        Order::Bool => {
            if b.len() != 1 {
                return None;
            }
            Key::Num(i128::from(b[0] != 0))
        }
        Order::Bytes => Key::Bytes(b.to_vec()),
    })
}

/// The type of the field with `id` in a struct's fields, its nested structs' too.
fn find_type(fields: &Value, id: i64) -> Option<&Value> {
    fields.as_array()?.iter().find_map(|f| if f["id"].as_i64() == Some(id) { Some(&f["type"]) } else { find_type(&f["type"]["fields"], id) })
}

/// The order of a source column's Iceberg type (`find_type`), or None for one not ordered here (a float or double, a uuid, a nested type).
fn source_order(t: &Value) -> Option<Order> {
    let t = t.as_str()?;
    Some(match t {
        "int" | "date" => Order::Int,
        "long" | "time" | "timestamp" | "timestamptz" | "timestamp_ns" | "timestamptz_ns" => Order::Long,
        "string" | "binary" => Order::Bytes,
        "boolean" => Order::Bool,
        _ if t.starts_with("fixed[") => Order::Bytes,
        _ if t.starts_with("decimal(") => Order::Decimal,
        _ => return None,
    })
}

/// A partition field's order from its transform and its source's order (`source_order`): identity, void and truncate keep the
/// source's, the bucket and the date and time parts are ints, and any other transform is not ordered here.
fn field_order(transform: &str, source: Option<Order>) -> Option<Order> {
    match transform {
        "identity" | "void" => source,
        t if t.starts_with("truncate[") => source,
        t if t.starts_with("bucket[") || matches!(t, "year" | "month" | "day" | "hour") => Some(Order::Int),
        _ => None,
    }
}

/// Each partition spec's fields' orders, by spec id, from the table's metadata `current`: a field's transform over its
/// source column's type (in the current schema, a struct's fields too). None for one not ordered here: a float or double, a
/// uuid, a nested type, an unknown transform or source.
fn orders(current: &Value) -> HashMap<i64, Vec<Option<Order>>> {
    let schema_id = current["current-schema-id"].as_i64();
    let schema = current["schemas"].as_array().into_iter().flatten().find(|s| s["schema-id"].as_i64() == schema_id);
    let none = Value::Null;
    let fields = schema.map_or(&none, |s| &s["fields"]);
    let mut out = HashMap::new();
    for spec in current["partition-specs"].as_array().into_iter().flatten() {
        let Some(id) = spec["spec-id"].as_i64() else { continue };
        let field_orders = spec["fields"].as_array().into_iter().flatten().map(|f| {
            let source = f["source-id"].as_i64().and_then(|s| find_type(fields, s)).and_then(source_order);
            f["transform"].as_str().and_then(|t| field_order(t, source))
        });
        out.insert(id, field_orders.collect());
    }
    out
}

/// Members' partition summaries (their list records' `partitions`) joined as one manifest's (`flush`): a field contains a
/// null (a NaN) if any member's does (contains_nan null unless every member says it), its lower bound the least of the
/// members' and its upper the greatest, in its field's order (`orders`); a member's null bound bounds nothing (it has no
/// non-null, non-NaN value there), and all null stays null. None: they can't be joined: a summary not an array of
/// `orders.len()` objects each with a boolean contains_null, or a non-null bound that isn't hex or doesn't read in its
/// field's order (a field with no order may only have null bounds). The chosen bounds keep their hex as the members wrote it.
fn joined(summaries: &[&Value], orders: &[Option<Order>]) -> Option<Value> {
    if summaries.iter().any(|s| s.as_array().is_none_or(|a| a.len() != orders.len())) {
        return None; // (checked first: a spec of no fields would join anything)
    }
    let mut out = vec![];
    for (i, order) in orders.iter().enumerate() {
        let mut has_null = false;
        let mut nan = Some(false);
        let mut low: Option<(Key, String)> = None;
        let mut high: Option<(Key, String)> = None;
        for s in summaries {
            let field = &s[i];
            has_null |= field["contains_null"].as_bool()?;
            match field["contains_nan"].as_bool() {
                Some(b) => nan = nan.map(|n| n || b),
                None => nan = None,
            }
            for (bound, is_low) in [(&field["lower_bound"], true), (&field["upper_bound"], false)] {
                if bound.is_null() {
                    continue;
                }
                let hex = bound.as_str()?;
                let k = key((*order)?, &crate::avro::unhex(hex).ok()?)?;
                let slot = if is_low { &mut low } else { &mut high };
                let beats = match slot {
                    None => true,
                    Some((best, _)) => if is_low { k < *best } else { k > *best },
                };
                if beats {
                    *slot = Some((k, hex.to_string()));
                }
            }
        }
        out.push(json!({"contains_null": has_null, "contains_nan": nan, "lower_bound": low.map(|(_, h)| h), "upper_bound": high.map(|(_, h)| h)}));
    }
    Some(Value::Array(out))
}

/// A list record's candidacy for a merge (`merged`): None when it isn't one (too big, or its summaries don't join in its spec's
/// fields' orders), else whether it carries summaries (Some(false): none, as Pondra's own writes).
fn candidate(m: &Value, target: u64, orders: &HashMap<i64, Vec<Option<Order>>>) -> Option<bool> {
    if !m["manifest_length"].as_u64().is_some_and(|l| l < target) {
        return None;
    }
    if m["partitions"].is_null() || m["partitions"].as_array().is_some_and(|a| a.is_empty()) {
        return Some(false);
    }
    let field_orders = orders.get(&m["partition_spec_id"].as_i64().unwrap_or(0))?;
    joined(&[&m["partitions"]], field_orders).map(|_| true)
}

/// The snapshot this job's commit made, if it is committed.
fn done<'a>(meta: &'a Value, job: &str) -> Option<&'a Value> { meta["snapshots"].as_array().into_iter().flatten().find(|s| s["summary"]["pondra.job"].as_str() == Some(job)) }

/// The answer to a job whose snapshot is committed: the snapshot, and the rows it added (its summary's `added-records`).
fn iceberg_duplicate(s: &Value) -> Value {
    let mut out = json!({"snapshot": s["snapshot-id"], "duplicate": true});
    if let Some(rows) = s["summary"]["added-records"].as_str().and_then(|r| r.parse::<u64>().ok()) {
        out["rows"] = json!(rows);
    }
    out
}

/// A partition field's Avro type: what its transform gives.
fn avro_type(transform: &str, source: &DataType) -> Result<Value> {
    Ok(match transform {
        "year" | "month" | "day" | "hour" => json!("int"),
        t if t.starts_with("bucket") => json!("int"),
        "identity" | "void" => primitive(source)?,
        t if t.starts_with("truncate") => primitive(source)?,
        t => bail!("partitions by {t} aren't written yet"),
    })
}

fn primitive(t: &DataType) -> Result<Value> {
    Ok(match t {
        DataType::Int32 | DataType::Date32 => json!("int"),
        DataType::Int64 => json!("long"),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => json!({"type": "long", "logicalType": if tz.is_some() { "timestamp-micros" } else { "local-timestamp-micros" }}),
        DataType::Utf8 => json!("string"),
        DataType::Boolean => json!("boolean"),
        t => bail!("partitions of {t} columns aren't written yet"),
    })
}

/// A partition transform of a column, row by row, as JSON (Iceberg's partition values).
fn transform(a: &ArrayRef, t: &str) -> Result<Vec<Value>> {
    use datafusion::arrow::datatypes::{Date32Type, Int32Type, Int64Type, TimestampMicrosecondType};
    let n = a.len();
    let micros = |i: usize| -> Option<i64> {
        match a.data_type() {
            DataType::Date32 => Some(a.as_primitive::<Date32Type>().value(i) as i64 * 86_400_000_000),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Some(a.as_primitive::<TimestampMicrosecondType>().value(i)),
            _ => None,
        }
    };
    let each = |f: &dyn Fn(usize) -> Result<Value>| (0..n).map(|i| if a.is_null(i) { Ok(Value::Null) } else { f(i) }).collect::<Result<Vec<_>>>();
    let date = |us: i64| chrono::DateTime::from_timestamp_micros(us).map(|d| d.naive_utc());
    match t {
        "identity" => each(&|i| Ok(match a.data_type() {
            DataType::Int32 => json!(a.as_primitive::<Int32Type>().value(i)),
            DataType::Int64 => json!(a.as_primitive::<Int64Type>().value(i)),
            DataType::Date32 => json!(a.as_primitive::<Date32Type>().value(i)),
            DataType::Timestamp(TimeUnit::Microsecond, _) => json!(a.as_primitive::<TimestampMicrosecondType>().value(i)),
            DataType::Utf8 => json!(a.as_string::<i32>().value(i)),
            DataType::Boolean => json!(a.as_boolean().value(i)),
            other => bail!("identity partitions of {other} columns aren't written yet"),
        })),
        "void" => Ok(vec![Value::Null; n]),
        "year" | "month" | "day" | "hour" => each(&|i| {
            let us = micros(i).with_context(|| format!("a {t} partition of a {} column", a.data_type()))?;
            let d = date(us).context("a time out of range")?;
            use chrono::Datelike;
            Ok(json!(match t {
                "year" => d.year() as i64 - 1970,
                "month" => (d.year() as i64 - 1970) * 12 + d.month0() as i64,
                "day" => us.div_euclid(86_400_000_000),
                _ => us.div_euclid(3_600_000_000),
            }))
        }),
        t if t.starts_with("bucket[") => {
            let buckets: i64 = t[7..t.len() - 1].parse()?;
            each(&|i| {
                let bytes = match a.data_type() {
                    DataType::Int32 => (a.as_primitive::<Int32Type>().value(i) as i64).to_le_bytes().to_vec(),
                    DataType::Int64 => a.as_primitive::<Int64Type>().value(i).to_le_bytes().to_vec(),
                    DataType::Date32 => (a.as_primitive::<Date32Type>().value(i) as i64).to_le_bytes().to_vec(),
                    DataType::Timestamp(TimeUnit::Microsecond, _) => a.as_primitive::<TimestampMicrosecondType>().value(i).to_le_bytes().to_vec(),
                    DataType::Utf8 => a.as_string::<i32>().value(i).as_bytes().to_vec(),
                    other => bail!("bucket partitions of {other} columns aren't written yet"),
                };
                Ok(json!(((murmur3(&bytes) & i32::MAX as u32) as i64) % buckets))
            })
        }
        t if t.starts_with("truncate[") => {
            let w: i64 = t[9..t.len() - 1].parse()?;
            each(&|i| Ok(match a.data_type() {
                DataType::Int32 => { let v = a.as_primitive::<Int32Type>().value(i) as i64; json!(v - v.rem_euclid(w)) }
                DataType::Int64 => { let v = a.as_primitive::<Int64Type>().value(i); json!(v - v.rem_euclid(w)) }
                DataType::Utf8 => json!(a.as_string::<i32>().value(i).chars().take(w as usize).collect::<String>()),
                other => bail!("truncate partitions of {other} columns aren't written yet"),
            }))
        }
        t => bail!("partitions by {t} aren't written yet"),
    }
}

/// MurmurHash3 (x86, 32-bit, seed 0): Iceberg's bucket hash.
fn murmur3(data: &[u8]) -> u32 {
    let (c1, c2) = (0xcc9e2d51u32, 0x1b873593u32);
    let mut h = 0u32;
    let chunks = data.chunks_exact(4);
    let tail = chunks.remainder();
    for c in chunks {
        let k = u32::from_le_bytes(c.try_into().expect("four bytes")).wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
        h = (h ^ k).rotate_left(13).wrapping_mul(5).wrapping_add(0xe6546b64);
    }
    if !tail.is_empty() {
        let mut k = 0u32;
        for (i, b) in tail.iter().enumerate() {
            k |= (*b as u32) << (8 * i);
        }
        h ^= k.wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
    }
    h ^= data.len() as u32;
    h ^= h >> 16;
    h = h.wrapping_mul(0x85ebca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2ae35);
    h ^ (h >> 16)
}

/// A bound in Iceberg's single-value form (`bounds::encode`; hex, as `avro.rs` writes bytes), or None: the types whose
/// bounds are published.
pub(crate) fn bound_bytes(v: &ScalarValue) -> Option<String> {
    use ScalarValue as S;
    let published = matches!(v, S::Int32(_) | S::Date32(_) | S::Int64(_) | S::TimestampMicrosecond(..) | S::Utf8(_) | S::Utf8View(_) | S::LargeUtf8(_) | S::Boolean(_));
    Some(crate::text::hex(&crate::bounds::encode(v).filter(|_| published)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hx(b: &[u8]) -> String { crate::text::hex(b) }

    #[test]
    fn partition_summaries_join_in_their_fields_order() {
        let orders = [Some(Order::Int), Some(Order::Long), Some(Order::Bytes), Some(Order::Decimal), Some(Order::Bool)];
        let a = json!([
            {"contains_null": false, "contains_nan": true, "lower_bound": hx(&3i32.to_le_bytes()), "upper_bound": hx(&3i32.to_le_bytes())},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(&7i32.to_le_bytes()), "upper_bound": hx(&100i64.to_le_bytes())},
            {"contains_null": false, "lower_bound": hx(b"b"), "upper_bound": hx(b"c")},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(&[0xff]), "upper_bound": hx(&[0xff])},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(&[1]), "upper_bound": hx(&[1])},
        ]);
        let b = json!([
            {"contains_null": true, "contains_nan": false, "lower_bound": hx(&(-5i32).to_le_bytes()), "upper_bound": hx(&(-1i32).to_le_bytes())},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(&(-2i64).to_le_bytes()), "upper_bound": hx(&5i32.to_le_bytes())},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(b"ab"), "upper_bound": hx(b"b")},
            {"contains_null": false, "contains_nan": false, "lower_bound": null, "upper_bound": hx(&[0x01, 0x00])},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(&[0]), "upper_bound": hx(&[0])},
        ]);
        let expected = json!([
            {"contains_null": true, "contains_nan": true, "lower_bound": hx(&(-5i32).to_le_bytes()), "upper_bound": hx(&3i32.to_le_bytes())},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(&(-2i64).to_le_bytes()), "upper_bound": hx(&100i64.to_le_bytes())},
            {"contains_null": false, "contains_nan": null, "lower_bound": hx(b"ab"), "upper_bound": hx(b"c")},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(&[0xff]), "upper_bound": hx(&[0x01, 0x00])},
            {"contains_null": false, "contains_nan": false, "lower_bound": hx(&[0]), "upper_bound": hx(&[1])},
        ]);
        assert_eq!(joined(&[&a, &b], &orders), Some(expected));
        // (a bound of a field with no null-free value on either side stays null)
        let none = json!([{"contains_null": false, "contains_nan": null, "lower_bound": null, "upper_bound": null}]);
        assert_eq!(joined(&[&none, &none], &[None]).unwrap()[0]["lower_bound"], Value::Null);
    }

    #[test]
    fn partition_summaries_that_cant_join() {
        let int = [Some(Order::Int)];
        let one = |s: Value| json!([s]);
        let good = json!({"contains_null": false, "contains_nan": false, "lower_bound": hx(&1i32.to_le_bytes()), "upper_bound": hx(&1i32.to_le_bytes())});
        assert!(joined(&[&one(good.clone())], &int).is_some(), "a plain summary joins");
        assert!(joined(&[&json!([good.clone(), good.clone()])], &int).is_none(), "a length mismatch");
        assert!(joined(&[&one(json!({"contains_nan": false, "lower_bound": null, "upper_bound": null}))], &int).is_none(), "a missing contains_null");
        assert!(joined(&[&one(json!({"contains_null": false, "lower_bound": hx(&[1]), "upper_bound": null}))], &[None]).is_none(), "a non-null bound on a field with no order");
        assert!(joined(&[&one(json!({"contains_null": false, "lower_bound": "zz", "upper_bound": null}))], &int).is_none(), "bad hex");
        assert!(joined(&[&one(json!({"contains_null": false, "lower_bound": hx(&[1, 2, 3]), "upper_bound": null}))], &int).is_none(), "a 3-byte int bound");
        assert!(joined(&[&one(json!({"contains_null": false, "lower_bound": null, "upper_bound": null}))], &[None]).is_some(), "a field with no order, all null");
    }

    #[test]
    fn partition_fields_order_by_transform_and_type() {
        let meta = json!({"current-schema-id": 1, "schemas": [{"schema-id": 1, "fields": [
            {"id": 1, "name": "i", "type": "int"},
            {"id": 2, "name": "l", "type": "long"},
            {"id": 3, "name": "s", "type": "string"},
            {"id": 4, "name": "d", "type": "double"},
            {"id": 5, "name": "dec", "type": "decimal(10,2)"},
            {"id": 6, "name": "u", "type": "uuid"},
            {"id": 7, "name": "dt", "type": "date"},
            {"id": 8, "name": "st", "type": {"type": "struct", "fields": [{"id": 9, "name": "n", "type": "long"}]}}
        ]}], "partition-specs": [{"spec-id": 0, "fields": [
            {"source-id": 1, "transform": "identity"},
            {"source-id": 2, "transform": "bucket[16]"},
            {"source-id": 3, "transform": "truncate[3]"},
            {"source-id": 7, "transform": "day"},
            {"source-id": 4, "transform": "identity"},
            {"source-id": 5, "transform": "void"},
            {"source-id": 9, "transform": "identity"},
            {"source-id": 2, "transform": "unknown[1]"},
            {"source-id": 6, "transform": "identity"}
        ]}]});
        assert_eq!(orders(&meta)[&0], vec![
            Some(Order::Int), Some(Order::Int), Some(Order::Bytes), Some(Order::Int), None,
            Some(Order::Decimal), Some(Order::Long), None, None,
        ]);
    }

    /// A joined summary, as `flush` writes it in an output's list record, reads back the same from the list's Avro.
    #[test]
    fn a_joined_summary_is_written_and_read_back_in_a_manifest_list() {
        let a = json!([{"contains_null": false, "contains_nan": null, "lower_bound": hx(&1i32.to_le_bytes()), "upper_bound": hx(&2i32.to_le_bytes())}]);
        let b = json!([{"contains_null": true, "contains_nan": false, "lower_bound": null, "upper_bound": hx(&9i32.to_le_bytes())}]);
        let partitions = joined(&[&a, &b], &[Some(Order::Int)]).unwrap();
        let record = json!({"manifest_path": "s3://b/t/metadata/m.avro", "manifest_length": 10, "partition_spec_id": 1, "content": 0, "sequence_number": 2,
                            "min_sequence_number": 1, "added_snapshot_id": 3, "added_files_count": 0, "existing_files_count": 2, "deleted_files_count": 0,
                            "added_rows_count": 0, "existing_rows_count": 5, "deleted_rows_count": 0, "partitions": partitions, "key_metadata": null});
        let schema: Value = serde_json::from_str(&crate::iceberg::list_schema()).unwrap();
        let body = crate::avro::write(&schema, &[("format-version", "2".into())], std::slice::from_ref(&record)).unwrap();
        assert_eq!(crate::avro::records(&body).unwrap(), vec![record]);
    }

    #[test]
    fn candidate_is_by_size_and_summaries() {
        let orders = HashMap::from([(0, vec![Some(Order::Int)]), (1, vec![None])]);
        let nulls = json!(null);
        assert_eq!(candidate(&json!({"manifest_length": 100, "partitions": nulls, "partition_spec_id": 0}), 8_388_608, &orders), Some(false), "Pondra's own, unpartitioned");
        let joinable = json!([{"contains_null": false, "contains_nan": false, "lower_bound": hx(&1i32.to_le_bytes()), "upper_bound": hx(&2i32.to_le_bytes())}]);
        assert_eq!(candidate(&json!({"manifest_length": 100, "partitions": joinable, "partition_spec_id": 0}), 8_388_608, &orders), Some(true), "an engine's joinable summaries");
        let float = json!([{"contains_null": false, "contains_nan": false, "lower_bound": hx(&[0; 8]), "upper_bound": null}]);
        assert_eq!(candidate(&json!({"manifest_length": 100, "partitions": float, "partition_spec_id": 1}), 8_388_608, &orders), None, "a float field with a bound");
        assert_eq!(candidate(&json!({"manifest_length": 8, "partitions": nulls, "partition_spec_id": 0}), 8, &orders), None, "too big");
    }

    /// A transform case's source values (Iceberg's language-neutral JSON: a long as text, bytes as hex, a time as ISO text)
    /// as an array of the type Pondra reads `source` as (`read_iceberg::arrow_type`; `unknown` as Arrow's Null).
    fn case_values(source: &str, values: &[Value]) -> Option<(DataType, ArrayRef)> {
        use datafusion::arrow::array::{BinaryArray, FixedSizeBinaryArray, StringArray};
        let dt = match source {
            "unknown" => DataType::Null,
            t => crate::read_iceberg::arrow_type(&json!(t)).ok()?,
        };
        let hex = |v: &Value| v.as_str().map(|s| (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect::<Vec<u8>>());
        let a: ArrayRef = match &dt {
            DataType::Null => datafusion::arrow::array::new_null_array(&dt, values.len()),
            DataType::Binary => Arc::new(BinaryArray::from_iter(values.iter().map(hex))),
            DataType::FixedSizeBinary(16) => Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.iter().map(|v| v.as_str().map(|u| *uuid::Uuid::parse_str(u).unwrap().as_bytes())), 16).unwrap()),
            DataType::FixedSizeBinary(n) => Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.iter().map(hex), *n).unwrap()),
            _ => {
                let texts = StringArray::from_iter(values.iter().map(|v| match v { Value::Null => None, Value::String(s) => Some(s.clone()), v => Some(v.to_string()) }));
                datafusion::arrow::compute::cast(&texts, &dt).unwrap()
            }
        };
        Some((dt, a))
    }

    /// A case's expected value as `transform` gives one (JSON numbers): a date as its day from 1970, a timestamp as its
    /// microseconds, a long from its text.
    fn case_value(v: &Value, result: &str) -> Value {
        use datafusion::arrow::array::{AsArray, StringArray};
        use datafusion::arrow::datatypes::{Date32Type, TimestampMicrosecondType};
        let Some(s) = v.as_str() else { return v.clone() };
        let one = |t: DataType| datafusion::arrow::compute::cast(&StringArray::from(vec![s]), &t).unwrap();
        match result {
            "date" => json!(one(DataType::Date32).as_primitive::<Date32Type>().value(0)),
            "timestamp" => json!(one(DataType::Timestamp(TimeUnit::Microsecond, None)).as_primitive::<TimestampMicrosecondType>().value(0)),
            "timestamptz" => json!(one(DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))).as_primitive::<TimestampMicrosecondType>().value(0)),
            "long" => json!(s.parse::<i64>().unwrap()),
            _ => v.clone(),
        }
    }

    /// The result types a partition field's Avro type (`avro_type`) holds: an int is Iceberg's int and its date.
    fn held(avro: &Value) -> &'static [&'static str] {
        match (avro.as_str(), avro["logicalType"].as_str()) {
            (Some("int"), _) => &["int", "date"],
            (Some("long"), _) => &["long"],
            (Some("string"), _) => &["string"],
            (Some("boolean"), _) => &["boolean"],
            (_, Some("timestamp-micros")) => &["timestamptz"],
            (_, Some("local-timestamp-micros")) => &["timestamp"],
            _ => &[],
        }
    }

    /// apache/iceberg-verification's 75 partition transform cases (`tests/fixtures/iceberg-verification/`, pinned at its
    /// commit 1ef6b84), each case's values through the transform a write into an Iceberg table gives its files' partition
    /// values by (`transform`, its Avro type `avro_type`), and the bucket and truncate cases through a table's own PARTITION
    /// BY (`partition::split`: a published table's metadata carries its parts), so the two agree. Each value equals the case's,
    /// in a type the case allows, or the case's source type is refused by name ("aren't written yet", PARTITION BY's words);
    /// none is wrong. The counts pin which are read: one more read is a count to raise here.
    #[tokio::test]
    async fn the_iceberg_partition_transform_cases_give_their_values() {
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/iceberg-verification/table-spec/partition-transforms");
        let (mut written, mut own, mut wrong) = ([0, 0], [0, 0], vec![]); // ([right, refused by name], …)
        for dir in ["bucket", "day", "hour", "identity", "month", "truncate", "void", "year"] {
            let cases: Value = serde_json::from_slice(&std::fs::read(format!("{root}/{dir}/cases.json")).unwrap()).unwrap();
            for c in cases["cases"].as_array().unwrap() {
                let (id, t, source) = (c["id"].as_str().unwrap(), c["input"]["transform"].as_str().unwrap(), c["input"]["source_type"].as_str().unwrap());
                let allowed: Vec<&str> = c["decoded"]["result_types"].as_array().unwrap().iter().map(|r| r.as_str().unwrap()).collect();
                let want = c["decoded"]["values"].as_array().unwrap();
                let Some((dt, a)) = case_values(source, c["input"]["values"].as_array().unwrap()) else {
                    written[1] += 1; // (geometry, geography: no type Pondra reads them as, `arrow_type` refuses them by name)
                    continue;
                };
                // (a write into an Iceberg table: its field's Avro type, then each value's)
                match avro_type(t, &dt).and_then(|avro| Ok((avro, transform(&a, t)?))) {
                    Err(e) if ["aren't written yet", " partition of a "].iter().any(|w| e.to_string().contains(w)) => written[1] += 1, // (its type named)
                    Err(e) => wrong.push(format!("{dir}/{id}: {e}")),
                    Ok((avro, got)) => {
                        let result = allowed.iter().find(|r| held(&avro).contains(r));
                        match result {
                            None => wrong.push(format!("{dir}/{id} result_type: {avro} for {allowed:?}")),
                            Some(r) => match want.iter().map(|v| case_value(v, r)).collect::<Vec<_>>() {
                                w if w == got => written[0] += 1,
                                w => wrong.push(format!("{dir}/{id} values: {got:?}, the case's {w:?}")),
                            },
                        }
                    }
                }
                // (a table's own PARTITION BY: its part's text, a value at a time)
                let own_text = match t.split_once('[') {
                    Some(("bucket", n)) => format!("bucket({}, c)", n.trim_end_matches(']')),
                    Some(("truncate", w)) => format!("truncate({}, c)", w.trim_end_matches(']')),
                    _ => continue,
                };
                let columns = [("c".to_string(), crate::answer::type_name(&dt))];
                if let Err(e) = crate::partition::Spec::parse(&own_text).and_then(|s| s.check(&columns)) {
                    assert!(e.to_string().contains("PARTITION BY:"), "{dir}/{id}: {e}");
                    own[1] += 1;
                    continue;
                }
                let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![Field::new("c", dt.clone(), true)]));
                let mut parts = vec![];
                for i in 0..a.len() {
                    let one = RecordBatch::try_new(schema.clone(), vec![a.slice(i, 1)]).unwrap();
                    let split = crate::partition::split(&own_text, vec![one]).await.unwrap();
                    parts.push(split[0].0.clone());
                }
                let texts: Vec<String> = want.iter().map(|v| match v { Value::Null => "null".into(), Value::String(s) => s.clone(), v => v.to_string() }).collect();
                match parts == texts {
                    true => own[0] += 1,
                    false => wrong.push(format!("{dir}/{id} PARTITION BY {own_text}: {parts:?}, the case's {texts:?}")),
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // (a write into an Iceberg table refuses a nanosecond time, a decimal, a float, bytes and a time of day; PARTITION BY's
        // bucket refuses a uuid and a fixed, its truncate bytes)
        assert_eq!((written, own), ([34, 41], [17, 3]), "75 cases, right and refused by name: as a write into an Iceberg table, and the bucket and truncate cases as PARTITION BY");
    }
}
