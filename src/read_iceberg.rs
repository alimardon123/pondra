//! Iceberg tables, read natively (ADR-026): `iceberg_scan('s3://…/table')` (or its metadata
//! file), and tables of a catalog attached `(TYPE iceberg)`. Metadata (v1 to v3), the snapshot's
//! manifest list and manifests (Avro: `avro.rs`) give the files, each with its data sequence
//! number, row count, column bounds and NULL counts by field id; deletes follow Iceberg's rules:
//! position deletes and deletion vectors by position (`scan.rs`), equality deletes against files
//! older than them. Columns are matched by field id (renamed columns read right), or by the
//! table's name mapping. A feature not handled here is refused by name.
use pondra_base::sorts::Sorts;
use crate::scan::{Delete, Outside};
use crate::store::{DataFile, Lake, TableMeta};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::ScalarValue;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

/// The Iceberg manifests a lake read, by path (its state, `lake_state.rs`): a manifest, once written, never changes. The
/// newest 256, each charged its parsed entries to the lake's line (`cache_bytes{cache="iceberg_manifests"}`), which takes
/// them back when it needs the memory.
pub struct Manifests(Mutex<crate::ledger::ByteLru<String, Arc<Vec<Value>>>>);

impl crate::lake_state::LakeState for Manifests {
    const NAME: &'static str = "iceberg_manifests";
    const ABOUT: &'static str = "the manifests of the Iceberg tables it read, by path";

    fn make() -> Self { Manifests(Mutex::new(crate::ledger::ByteLru::new(usize::MAX).with_count(256))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Manifests {
    fn held(&self) -> usize { crate::ledger::Charged::held(&self.0) }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::Charged::give_back(&self.0, bytes) }

    fn gives_back(&self) -> bool { true }
}

/// The table at `url` (a table's folder or a metadata file), at its current snapshot or the one
/// asked for: `version` (of its metadata), `snapshot_from_id`, `snapshot_from_timestamp`.
/// The credentials are the table's catalog's, when it vouches for them (`catalogs::Delegated`).
/// Iceberg's table format (`table_formats`): a table of a catalog attached `(TYPE iceberg)`, or `iceberg_scan('…')`.
pub const FORMAT: crate::table_formats::TableFormat = crate::table_formats::TableFormat {
    name: "iceberg",
    abilities: &[crate::table_formats::Ability::Read, crate::table_formats::Ability::AsOf, crate::table_formats::Ability::Insert, crate::table_formats::Ability::CopyTo],
    options: &["version", "snapshot_from_id", "snapshot_from_timestamp", "allow_moved_paths"],
    past: &["version", "snapshot_from_id", "snapshot_from_timestamp"],
    resolve: |lake, spec, scope| {
        Box::pin(async move {
            let (meta, d) = resolve(lake, &spec.urls[0], &spec.options, scope).await?;
            Ok(crate::table_formats::Resolved {
                vouched: d.as_ref().map(|d| d.prefix.clone()),
                then: d.map(|d| Box::new(move |m: &mut TableMeta| crate::catalogs::rehome(&d, m)) as Box<dyn FnOnce(&mut TableMeta) + Send>), // (its files read through the table's own delegated store)
                meta,
            })
        })
    },
    prime: Some(|lake, spec, meta, scope| Box::pin(async move { if spec.options.contains_key("namespace") { crate::catalogs::prime(lake, spec, meta, scope).await } else { Ok(()) } })),
    splits: Some(crate::table_formats::by_offsets),
    first: Some(crate::iceberg::first),
    given: Some(|lake, name, meta, made| Box::pin(crate::iceberg::given(lake, name, meta, made))),
    upkeep: Some(|lake, name, meta, keep| Box::pin(upkeep(lake, name, meta, keep))),
    hint: Some(crate::iceberg::version_hint),
    registered: Some(|lake, name, given| Box::pin(registered(lake, name, given))),
    write: Some(&crate::write_iceberg::WRITE),
};

pub async fn resolve(lake: &Lake, url: &str, options: &BTreeMap<String, String>, scope: &crate::rights::Scope) -> Result<(TableMeta, Option<crate::catalogs::Delegated>)> {
    let url = url.trim_end_matches('/');
    if options.contains_key("namespace") {
        return rest(lake, url, options, scope).await;
    }
    let url = crate::ddl::full(url)?; // (a folder or file named relatively: from where the node runs)
    let url = url.as_str();
    let (at, meta) = metadata(lake, url, options.get("version").map(String::as_str), scope).await?;
    Ok((resolve_metadata(lake, url, &at, &meta, options, scope).await?, None))
}

/// A table's current metadata (and where it is): its newest metadata file, or its REST
/// catalog's (for writing it: `write_outside`), and the credentials its catalog vouches for.
pub async fn current(lake: &Lake, url: &str, options: &BTreeMap<String, String>, scope: &crate::rights::Scope) -> Result<(String, Value, Option<crate::catalogs::Delegated>)> {
    match options.contains_key("namespace") {
        true => {
            let r = crate::catalogs::open(lake, url, options, scope).await?;
            let (body, d) = r.load(lake, url, options).await?;
            Ok((body["metadata-location"].as_str().unwrap_or_default().to_string(), body["metadata"].clone(), d))
        }
        false => {
            let (at, meta) = metadata(lake, url, None, scope).await?;
            Ok((at, meta, None))
        }
    }
}

/// The current schema, and its columns (name, field id, type).
pub fn schema_of(meta: &Value) -> Result<(Value, Vec<(String, i64, DataType)>)> {
    let schema = current_schema(meta).context("no current schema")?;
    let columns = fields(&schema)?;
    Ok((schema, columns))
}

/// Commit a folder's table's next metadata: the file after `at` (put if absent), then its
/// version hint. None: another writer's is there. Some: the full URL of the file it put (I9d: an own table's pointer moves to it).
pub async fn commit_file(lake: &Lake, url: &str, at: &str, next: &Value, scope: &crate::rights::Scope) -> Result<Option<String>> {
    let name = at.rsplit('/').next().unwrap_or_default();
    let (hinted, number) = match name.strip_prefix('v') {
        Some(rest) => (true, rest.split('.').next().and_then(|n| n.parse::<i64>().ok())),
        None => (false, name.split('-').next().and_then(|n| n.parse::<i64>().ok())),
    };
    let n = number.with_context(|| format!("{at}: which version is this metadata?"))? + 1;
    let file = if hinted { format!("v{n}.metadata.json") } else { format!("{n:05}-{}.metadata.json", uuid::Uuid::new_v4()) };
    let dir = &at[..at.len() - name.len()];
    if !crate::landing::commit(crate::write_outside::put_new(lake, &format!("{dir}{file}"), serde_json::to_vec_pretty(next)?, scope)).await? {
        return Ok(None);
    }
    if hinted {
        let (store, path) = crate::ext::store(lake, &format!("{dir}version-hint.text"), scope).await?;
        object_store_df::ObjectStoreExt::put(&store, &path, n.to_string().into_bytes().into()).await.with_context(|| format!("writing {url}'s version hint"))?;
    }
    Ok(Some(format!("{dir}{file}")))
}

/// `commit_file` of the metadata after `meta` (read at `at`) with `snap` made its current snapshot (`next_metadata`): a folder's
/// next file, and an own table's (I9d).
pub async fn commit_snapshot(lake: &Lake, url: &str, at: &str, meta: &Value, snap: &Value, scope: &crate::rights::Scope) -> Result<Option<String>> {
    let updates = [serde_json::json!({"action": "add-snapshot", "snapshot": snap}), serde_json::json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snap["snapshot-id"]})];
    let next = next_metadata(meta, at, &updates, snap["timestamp-ms"].as_i64().unwrap_or(0)).map_err(anyhow::Error::msg)?;
    commit_file(lake, url, at, &next, scope).await
}

/// The metadata after `meta` (read at `at`) with Iceberg's commit `updates` applied in order, at `now` (ms): one function for
/// every writer of a metadata file (`commit_snapshot`, and an own table's commit through the REST door, `iceberg_own`).
/// add-snapshot, set-snapshot-ref (main, a branch), add-schema, set-current-schema (-1: the schema added last),
/// set-properties and remove-properties, set-statistics and remove-statistics; the file read at `at` joins the metadata log. Any other update is the caller's to
/// refuse first: it is refused here too, by its name.
pub fn next_metadata(meta: &Value, at: &str, updates: &[Value], now: i64) -> Result<Value, String> {
    use serde_json::json;
    let mut next = meta.clone();
    let mut added_schema = None;
    for u in updates {
        match u["action"].as_str().unwrap_or_default() {
            "add-snapshot" => {
                let snap = &u["snapshot"];
                next["last-sequence-number"] = snap["sequence-number"].clone();
                push(&mut next, "snapshots", snap.clone());
            }
            "set-snapshot-ref" if u["ref-name"] == "main" && u["type"] == "branch" => {
                let id = u["snapshot-id"].clone();
                let at_ms = next["snapshots"].as_array().into_iter().flatten().find(|s| s["snapshot-id"] == id).map_or(json!(now), |s| s["timestamp-ms"].clone());
                next["current-snapshot-id"] = id.clone();
                // (the ref as the update sends it, its retention too: Java's SetSnapshotRef replaces the whole ref, L1 N7)
                let mut main = json!({"snapshot-id": id, "type": "branch"});
                for k in ["max-ref-age-ms", "max-snapshot-age-ms", "min-snapshots-to-keep"] {
                    if !u[k].is_null() {
                        main[k] = u[k].clone();
                    }
                }
                next["refs"]["main"] = main;
                push(&mut next, "snapshot-log", json!({"snapshot-id": id, "timestamp-ms": at_ms}));
            }
            "add-schema" => {
                let mut schema = u["schema"].clone();
                let had = |id: i64| next["schemas"].as_array().into_iter().flatten().any(|s| s["schema-id"].as_i64() == Some(id));
                let id = match schema["schema-id"].as_i64().filter(|id| *id >= 0) {
                    Some(id) if had(id) => return Err(format!("add-schema {id}: the table has a schema {id} already")), // (one id, one schema: readers index them by it)
                    Some(id) => id,
                    None => next["schemas"].as_array().into_iter().flatten().filter_map(|s| s["schema-id"].as_i64()).max().map_or(0, |m| m + 1),
                };
                schema["schema-id"] = json!(id);
                next["last-column-id"] = json!(highest_id(&schema["fields"]).max(next["last-column-id"].as_i64().unwrap_or(0)));
                push(&mut next, "schemas", schema);
                added_schema = Some(id);
            }
            "set-current-schema" => {
                let id = match u["schema-id"].as_i64() {
                    Some(-1) => added_schema.ok_or("set-current-schema -1 with no schema added before it")?,
                    Some(id) => id,
                    None => return Err("set-current-schema without its schema-id".into()),
                };
                if !next["schemas"].as_array().into_iter().flatten().any(|s| s["schema-id"].as_i64() == Some(id)) {
                    return Err(format!("set-current-schema {id}: no such schema"));
                }
                next["current-schema-id"] = json!(id);
            }
            "set-properties" => {
                for (k, v) in u["updates"].as_object().into_iter().flatten() {
                    next["properties"][k] = v.clone();
                }
            }
            "remove-properties" => {
                for k in u["removals"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                    if let Some(p) = next["properties"].as_object_mut() {
                        p.remove(k);
                    }
                }
            }
            // (a snapshot's statistics file, one a snapshot: set replaces its, remove takes it out)
            "set-statistics" | "remove-statistics" => {
                let id = match u["action"] == "set-statistics" { true => u["statistics"]["snapshot-id"].clone(), false => u["snapshot-id"].clone() };
                let mut list: Vec<Value> = next["statistics"].as_array().cloned().unwrap_or_default();
                list.retain(|s| s["snapshot-id"] != id);
                if u["action"] == "set-statistics" {
                    list.push(u["statistics"].clone());
                }
                next["statistics"] = Value::Array(list);
            }
            a => return Err(format!("{a}: not an update this writer applies")),
        }
    }
    push(&mut next, "metadata-log", json!({"metadata-file": at, "timestamp-ms": meta["last-updated-ms"]}));
    // (never before a snapshot it adds, as Iceberg's builder keeps it: a reader refuses a table updated before its snapshot)
    let latest = updates.iter().filter(|u| u["action"] == "add-snapshot").filter_map(|u| u["snapshot"]["timestamp-ms"].as_i64()).max().unwrap_or(i64::MIN);
    next["last-updated-ms"] = json!(now.max(latest));
    Ok(next)
}

/// The highest field id in `fields`, nested ones too (`field_ids`).
pub fn highest_id(fields: &Value) -> i64 { field_ids(fields).into_iter().max().unwrap_or(0) }

/// Every field id in `fields`, in order, nested ones too: a struct's fields', a list's element's, a map's key's and value's.
pub fn field_ids(fields: &Value) -> Vec<i64> {
    fn of_type(t: &Value, out: &mut Vec<i64>) {
        if !t.is_object() {
            return; // (a primitive's name, or no type: nothing nested)
        }
        out.extend([&t["element-id"], &t["key-id"], &t["value-id"]].into_iter().filter_map(Value::as_i64));
        for inner in [&t["element"], &t["key"], &t["value"]] {
            of_type(inner, out);
        }
        of_fields(&t["fields"], out);
    }
    fn of_fields(fields: &Value, out: &mut Vec<i64>) {
        for f in fields.as_array().into_iter().flatten() {
            out.extend(f["id"].as_i64());
            of_type(&f["type"], out);
        }
    }
    let mut out = vec![];
    of_fields(fields, &mut out);
    out
}

fn push(v: &mut Value, key: &str, item: Value) {
    match v[key].as_array_mut() {
        Some(a) => a.push(item),
        None => v[key] = serde_json::json!([item]),
    }
}

/// Commit a snapshot through a REST catalog, asserting the one it follows. False: another
/// writer's came first.
pub async fn rest_commit(lake: &Lake, url: &str, options: &BTreeMap<String, String>, after: Option<i64>, snapshot: &Value, scope: &crate::rights::Scope) -> Result<bool> {
    let r = crate::catalogs::open(lake, url, options, scope).await?;
    let body = serde_json::json!({
        "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": after}],
        "updates": [{"action": "add-snapshot", "snapshot": snapshot}, {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot["snapshot-id"]}],
    });
    crate::landing::commit(async {
        let (status, answer) = r.send(reqwest::Method::POST, &r.table(options), Some(&body)).await?;
        if status.as_u16() == 409 {
            return Ok(false);
        }
        ensure!(status.is_success(), "{url}: the commit was refused ({status}: {})", answer["error"]["message"].as_str().unwrap_or(""));
        Ok(true)
    })
    .await
}

/// A table of an Iceberg REST catalog at `url`: its metadata as the catalog gives it, and the
/// credentials its files are reached with when the catalog vouches for them (`catalogs.rs`).
async fn rest(lake: &Lake, url: &str, options: &BTreeMap<String, String>, scope: &crate::rights::Scope) -> Result<(TableMeta, Option<crate::catalogs::Delegated>)> {
    let r = crate::catalogs::open(lake, url, options, scope).await?;
    let (body, d) = r.load(lake, url, options).await?;
    let location = body["metadata-location"].as_str().unwrap_or(url).to_string();
    if d.is_none() {
        crate::ext::check_url(lake, &location, scope).await?; // (its files are the caller's to read, as a path's are)
    }
    let m = crate::catalogs::within(d.clone(), resolve_metadata(lake, body["metadata"]["location"].as_str().unwrap_or(url), &location, &body["metadata"], options, scope)).await?;
    Ok((m, d))
}


/// A table from its metadata (read from a file, or given by a REST catalog).
pub async fn resolve_metadata(lake: &Lake, url: &str, at: &str, meta: &Value, options: &BTreeMap<String, String>, scope: &crate::rights::Scope) -> Result<TableMeta> {
    let format = meta["format-version"].as_i64().unwrap_or(1);
    ensure!(format <= 3, "{at}: Iceberg format version {format}, which Pondra doesn't read yet (1 to 3)");
    let schema = current_schema(meta).with_context(|| format!("{at}: no current schema"))?;
    let columns = fields(&schema).with_context(|| at.to_string())?;
    let ids: HashMap<i64, (String, DataType)> = columns.iter().map(|(n, id, t)| (*id, (n.clone(), t.clone()))).collect();
    // A table moved since it was written names its files where they were (DuckDB's option), however its writer spells a
    // local file's URL: Iceberg Java's location is `file:///…`, its files `file:/…` (`scan::one_spelling`).
    let location = crate::scan::one_spelling(meta["location"].as_str().unwrap_or_default()).trim_end_matches('/').to_string();
    let moved = options.get("allow_moved_paths").is_some_and(|v| v == "true");
    let place = |p: &str| {
        let at = crate::scan::one_spelling(p);
        match under(&location, &at).filter(|_| moved && !location.is_empty()) {
            Some(rest) => format!("{url}{rest}"),
            None => p.to_string(),
        }
    };
    let mut out = TableMeta::with_columns(columns.iter().map(|(n, _, t)| (n.clone(), crate::answer::type_name(t))).collect());
    let lineage = format >= 3; // (its rows' `_row_id` and last update's sequence number, Iceberg v3's row lineage: `scan::with_lineage`)
    // (a nested column's fields' ids too, which its type's text can't hold: its files' nested fields are matched by them)
    let nested_ids = columns.iter().filter_map(|(n, _, t)| {
        let mut nested = vec![];
        crate::scan::nested_fields(t, &mut nested);
        let ids: Option<Vec<i64>> = nested.iter().map(|f| crate::scan::field_id(f)).collect();
        ids.filter(|ids| !ids.is_empty()).map(|ids| (n.clone(), ids))
    }).collect();
    out.outside = Some(crate::scan::Table { field_ids: columns.iter().map(|(n, id, _)| (n.clone(), *id)).collect(), name_mapping: meta["properties"]["schema.name-mapping.default"].as_str().map(str::to_string), lineage, nested_ids });
    let Some(snapshot) = snapshot(meta, options)? else { return Ok(out) }; // (no snapshot yet: no rows)
    // (the manifest list and the manifests are named by the table's metadata, wherever it likes: each is the caller's to
    // read, as the table's files are, before the node reads it with its own credentials)
    let manifests: Vec<Value> = match snapshot["manifest-list"].as_str().map(place) {
        Some(list) => {
            crate::ext::check_url(lake, &list, scope).await?;
            crate::avro::records(&crate::reach::get(&crate::ext::Asking { lake, scope }, &list).await?)?
        }
        None => snapshot["manifests"].as_array().into_iter().flatten().map(|m| serde_json::json!({"manifest_path": m, "content": 0, "sequence_number": 0})).collect(), // (v1)
    };
    let paths = manifests.iter().map(|m| m["manifest_path"].as_str().map(place).context("a manifest without its path")).collect::<Result<Vec<_>>>()?;
    crate::ext::check_urls(lake, &paths.iter().map(String::as_str).collect::<Vec<_>>(), scope).await?;
    let reads: Vec<_> = paths.into_iter().map(|p| manifest(lake, p, scope)).collect();
    let entries: Vec<Arc<Vec<Value>>> = futures::StreamExt::collect::<Vec<_>>(futures::StreamExt::buffered(futures::stream::iter(reads), 16)).await.into_iter().collect::<Result<_>>()?;
    let read: Vec<(&Value, Arc<Vec<Value>>)> = manifests.iter().zip(entries).collect();
    let (mut data, mut positions, mut equality) = (vec![], vec![], vec![]);
    let specs = specs(meta);
    for (m, entries) in &read {
        // (v3: a data file without its own first row id has the manifest's, after the rows of the files before it without theirs)
        let mut next = m["first_row_id"].as_i64();
        let spec = m["partition_spec_id"].as_i64().or(meta["default-spec-id"].as_i64()).unwrap_or(0);
        for e in entries.iter().filter(|e| e["status"].as_i64() != Some(2)) { // (2: deleted, its rows' ids taken by none here)
            let f = &e["data_file"];
            let first = match f["first_row_id"].as_i64() {
                None if f["content"].as_i64().unwrap_or(0) == 0 => {
                    let inherited = next;
                    next = next.map(|n| n + f["record_count"].as_i64().unwrap_or(0));
                    inherited
                }
                id => id,
            };
            // Its data sequence number: its own, or (added in this manifest) the manifest's.
            let seq = e["sequence_number"].as_i64().or(m["sequence_number"].as_i64()).unwrap_or(0);
            match f["content"].as_i64().unwrap_or(0) {
                0 => data.push((seq, first, spec, f.clone())),
                1 => positions.push((seq, f.clone())),
                2 => equality.push((seq, spec, f.clone())),
                c => bail!("{at}: manifest content {c}"),
            }
        }
    }
    for (_, _, _, f) in &data {
        let format = f["file_format"].as_str().unwrap_or("PARQUET");
        ensure!(format.eq_ignore_ascii_case("parquet"), "{at}: {} is {format} (Pondra reads Iceberg's Parquet files)", f["file_path"]);
    }
    // Each equality delete with the partition it is for (None: every one).
    let equality = equality.into_iter().map(|(seq, spec, f): (i64, i64, Value)| -> Result<(i64, Option<String>, Value)> {
        let fields = specs.get(&spec).with_context(|| format!("{at}: an equality delete of partition spec {spec}, which the table's metadata doesn't have"))?;
        Ok((seq, partition(&f, spec, fields), f))
    }).collect::<Result<Vec<_>>>()?;
    let parted = equality.iter().any(|(_, part, _)| part.is_some());
    let mut files = vec![];
    for (seq, first, spec, f) in &data {
        let written = f["file_path"].as_str().context("a data file without its path")?; // (as its deletes name it)
        let path = place(written);
        let mut d = DataFile { path: path.clone(), bytes: f["file_size_in_bytes"].as_u64().unwrap_or(0), rows: f["record_count"].as_u64().with_context(|| format!("{written}: its manifest gives no record_count"))?, ..Default::default() };
        // (a list of longs decodes as its array, or null when unset: kept only where it is strictly increasing and inside the file)
        let offsets: Vec<u64> = f["split_offsets"].as_array().and_then(|a| a.iter().map(Value::as_u64).collect::<Option<Vec<u64>>>()).unwrap_or_default();
        d.split_offsets = if offsets.windows(2).all(|w| w[0] < w[1]) && offsets.iter().all(|&o| o < d.bytes) { offsets } else { vec![] };
        let (lower, upper) = (by_id(&f["lower_bounds"]), by_id(&f["upper_bounds"]));
        for (id, (name, t)) in &ids {
            if let (Some(lo), Some(hi)) = (lower.get(id).and_then(|b| bound(b, t)), upper.get(id).and_then(|b| bound(b, t))) {
                d.stats.insert(name.clone(), (lo, hi));
            }
        }
        let nulls = by_count(&f["null_value_counts"]);
        d.nulls = ids.keys().all(|id| nulls.contains_key(id)).then(|| ids.iter().filter(|(id, _)| nulls[*id] > 0).map(|(_, (n, _))| n.clone()).collect());
        // The value of a column the table is partitioned by as it is, unless the manifest says the file holds it (NULL: as a lacking one reads).
        let fields = specs.get(spec).map_or(&[][..], |f| f.as_slice());
        let mut constants = vec![];
        for (i, p) in fields.iter().enumerate().filter(|(_, p)| p["transform"] == "identity") {
            let Some((id, (name, t))) = p["source-id"].as_i64().and_then(|id| ids.get_key_value(&id)) else { continue }; // (dropped since)
            let Some(v) = partition_value(f, p, i).filter(|_| !nulls.contains_key(id)) else { continue };
            let b = single(v, t).ok_or_else(|| crate::codes::coded("0A000", format!("{written} is partitioned by {name}, whose value {v} doesn't read as its type")))?;
            if let Some(b) = bound(&b, t) {
                d.stats.insert(name.clone(), (b.clone(), b)); // (so a filter leaves the file out before it is dealt to a member)
            }
            constants.push((*id, crate::bounds::Bound(b)));
        }
        let mut deletes = vec![];
        for (dseq, p) in &positions {
            let applies = match p["referenced_data_file"].as_str() {
                Some(t) => t == written,
                None => *dseq >= *seq && in_bounds(p, written), // (a position delete: files no newer than it)
            };
            if !applies {
                continue;
            }
            let at_file = place(p["file_path"].as_str().context("a delete file without its path")?);
            deletes.push(match p["file_format"].as_str().unwrap_or("PARQUET").to_uppercase().as_str() {
                "PUFFIN" => Delete::Blob { path: at_file, offset: p["content_offset"].as_u64().context("a deletion vector without its offset")?, size: p["content_size_in_bytes"].as_u64().context("a deletion vector without its size")? },
                "PARQUET" => Delete::Positions { path: at_file, file: written.to_string(), rows: 0, bytes: 0 },
                other => bail!("{at}: position deletes in {other}, which aren't read"),
            });
        }
        // (an equality delete of a partition applies in that partition only, and one of a spec that partitions by nothing in all)
        let own = if parted { partition(f, *spec, fields) } else { None };
        for (dseq, part, e) in &equality {
            if *dseq > *seq && (part.is_none() || *part == own) {
                let names = e["equality_ids"].as_array().into_iter().flatten().filter_map(Value::as_i64).map(|id| ids.get(&id).map(|(n, _)| n.clone()).with_context(|| format!("{at}: an equality delete on field {id}, not in the schema"))).collect::<Result<Vec<_>>>()?;
                deletes.push(Delete::Equality { path: place(e["file_path"].as_str().context("a delete file without its path")?), columns: names, seq: *dseq, part: part.clone() });
            }
        }
        // Rows deleted by position: its count is no longer exact, just an upper bound.
        // (with equality deletes about, every file's sequence number: a newer row isn't deleted; a v3 table's, and its first
        // row id, for its rows' lineage)
        d.outside = (lineage || !deletes.is_empty() || !equality.is_empty() || !constants.is_empty()).then(|| Box::new(Outside { values: vec![], deletes, rows: Some(d.rows), seq: Some(*seq), first_row: *first, guessed: false, columns: vec![], constants }));
        files.push(d);
    }
    files.order_by(|a, b| a.path.cmp(&b.path));
    out.files = files;
    Ok(out)
}

/// A manifest's entries (read once: a manifest never changes).
async fn manifest(lake: &Lake, path: String, scope: &crate::rights::Scope) -> Result<Arc<Vec<Value>>> {
    let kept = crate::ext::learned::<Manifests>(lake)?;
    if let Some(e) = kept.0.lock().unwrap_or_else(|e| e.into_inner()).get(&path).cloned() {
        return Ok(e);
    }
    let e = Arc::new(crate::avro::records(&crate::reach::get(&crate::ext::Asking { lake, scope }, &path).await?)?);
    let bytes = e.iter().map(crate::ledger::json_bytes).sum();
    let left = kept.0.lock().unwrap_or_else(|e| e.into_inner()).put(path, e.clone(), bytes);
    drop(left); // (let go of outside the lock)
    Ok(e)
}

/// Empties the manifest cache (the tests read a table cold: its GETs are then the table's, `node.rs`).
#[cfg(test)]
pub(crate) fn forget_manifests(lake: &Lake) { lake.state::<Manifests>().unwrap().0.lock().unwrap().retain(|_, _| false); }

/// The most past metadata files an own table's log keeps (I9g, `upkeep`): Iceberg's own default (`write.metadata.previous-versions-max`).
const METADATA_KEPT: usize = 100;

fn snapshot_id(s: &Value) -> i64 { s["snapshot-id"].as_i64().unwrap_or(-1) }

/// `uri` as a path in the lake under `folder` (a table's folder, or its `metadata/`, which ends in `/`), else None: whether a file a table's
/// metadata names is its own. `Lake::inside` refuses a `.` or `..` segment, so a name that leaves its folder never passes.
pub(crate) fn in_folder(lake: &Lake, uri: &str, folder: &str) -> Option<String> { lake.inside(uri).filter(|p| p.starts_with(folder)) }

/// An own table's upkeep (I9g, `TableFormat::upkeep`: CREATE TABLE … USING iceberg), on the metadata its entry points at. Its snapshots
/// no longer current by `keep.snapshots_from` go: on its main line (the current snapshot, then each one's parent), the first whose next
/// one came by then, and every one before it; never the current one or one a ref names, and one off the main line stays (none is, today).
/// Its next metadata file (`to`) leaves them out, and its log keeps the past metadata files current by `keep.metadata_from`, the newest
/// `METADATA_KEPT`: written only when a snapshot goes or the log is longer than that, so an idle table is left as it is. `gone`: what only
/// the snapshots let go name, and the past metadata files that left the log no longer current by then (one only the cap took out stays,
/// for the orphan pass); a snapshot's statistics file goes with it. Read and written with the lake's own client, in the table's folder only: a path its metadata names elsewhere is
/// neither deleted nor counted. The caller points the entry at `to` (`tier::own_point`, under the lake's lock; this runs outside it).
async fn upkeep(lake: &Lake, name: &str, meta: &TableMeta, keep: crate::table_formats::Keep) -> Result<crate::table_formats::Upkept> {
    use std::collections::HashSet;
    let (pointer, folder) = crate::table_formats::own_pointer(name, meta)?;
    let (_, current) = crate::table_formats::own_metadata(lake, name, pointer).await?;
    let ours = |p: &str| in_folder(lake, p, &folder);
    let snaps: Vec<Value> = current["snapshots"].as_array().cloned().unwrap_or_default();
    // (its main line, newest first)
    let mut line: Vec<&Value> = vec![];
    let mut at = current["current-snapshot-id"].as_i64().filter(|i| *i >= 0);
    while let Some(s) = at.and_then(|i| snaps.iter().find(|s| snapshot_id(s) == i)) {
        if line.iter().any(|l| snapshot_id(l) == snapshot_id(s)) {
            break; // (a loop: none in a table its own writer wrote)
        }
        line.push(s);
        at = s["parent-snapshot-id"].as_i64();
    }
    let refs: HashSet<i64> = current["refs"].as_object().into_iter().flatten().filter_map(|(_, r)| r["snapshot-id"].as_i64()).collect();
    let mut let_go: HashSet<i64> = HashSet::new();
    let mut next_came: Option<i64> = None; // (when the one after it came: None for the current one)
    for s in line.iter().copied() {
        if !let_go.is_empty() || next_came.is_some_and(|t| t <= keep.snapshots_from as i64) {
            let_go.insert(snapshot_id(s));
        }
        next_came = s["timestamp-ms"].as_i64();
    }
    let_go.retain(|i| !refs.contains(i));
    // (its past is whole from its oldest snapshot kept on the main line, once one before it went)
    let past_from_ms = match line.iter().any(|s| let_go.contains(&snapshot_id(s))) {
        true => line.iter().copied().take_while(|s| !let_go.contains(&snapshot_id(s))).last().and_then(|s| s["timestamp-ms"].as_u64()),
        false => None,
    };
    // (its metadata log, with the file the entry points at now: each current from its time until the next one's)
    let mut log: Vec<Value> = current["metadata-log"].as_array().cloned().unwrap_or_default();
    let logged = log.len();
    log.push(serde_json::json!({"metadata-file": lake.full(pointer), "timestamp-ms": current["last-updated-ms"]}));
    let now = crate::clock::wall_ms() as i64;
    let ends: Vec<i64> = (0..log.len()).map(|i| log.get(i + 1).map_or(now, |e| e["timestamp-ms"].as_i64().unwrap_or(0))).collect();
    let from = (0..log.len()).rev().take_while(|i| ends[*i] > keep.metadata_from as i64).last().unwrap_or(log.len()).max(log.len().saturating_sub(METADATA_KEPT));
    // (its small manifests of the current snapshot, merged into one replace: 12-14 audit M7. One that fails leaves them as they
    // are, named and counted, and the snapshots' expiry and the log go on: 12-15 audit L6)
    let merged = match crate::write_iceberg::merged(lake, &folder, &current, now).await {
        Ok(merged) => merged,
        Err(e) => {
            eprintln!("upkeep of {name}: its manifests' merge: {e:#}");
            lake.node.metrics.job_failed("tiering");
            None
        }
    };
    let write = !let_go.is_empty() || logged > METADATA_KEPT || merged.is_some();
    let mut up = crate::table_formats::Upkept { past_from_ms, ..Default::default() };
    if !write && !keep.named {
        return Ok(up); // (nothing to let go, nothing asked: its metadata alone read)
    }
    let kept: Vec<&Value> = snaps.iter().filter(|s| !let_go.contains(&snapshot_id(s))).collect();
    // (what the kept snapshots name: asked, or to keep out of what the let-go ones name. A merge alone reads none of it, so its
    // read stays short and an INSERT seldom lands before its move: 12-14 audit M7)
    if keep.named || !let_go.is_empty() {
        for s in kept.iter().copied() {
            up.named.extend(snapshot_objects(lake, &folder, s).await?);
        }
    }
    // (the merged list and manifests: no kept snapshot names them yet, and the orphan pass must not take them)
    if let Some(m) = &merged {
        up.named.extend(m.objects.iter().cloned());
    }
    // (a snapshot's statistics file, an engine's `set-statistics`: named while its snapshot is kept, gone with it)
    let stats = current["statistics"].as_array().cloned().unwrap_or_default();
    let of = |st: &Value| st["snapshot-id"].as_i64().unwrap_or(-1);
    up.named.extend(stats.iter().filter(|st| !let_go.contains(&of(st))).filter_map(|st| ours(st["statistics-path"].as_str()?)));
    if !write {
        up.named.extend(log.iter().filter_map(|e| ours(e["metadata-file"].as_str()?))); // (the pointer's file is the log's last here)
        return Ok(up);
    }
    let mut gone: HashSet<String> = HashSet::new();
    for s in snaps.iter().filter(|s| let_go.contains(&snapshot_id(s))) {
        gone.extend(snapshot_objects(lake, &folder, s).await?);
    }
    gone.extend(stats.iter().filter(|st| let_go.contains(&of(st))).filter_map(|st| ours(st["statistics-path"].as_str()?)));
    gone.retain(|p| !up.named.contains(p)); // (never what a kept snapshot names)
    gone.extend(log[..from].iter().zip(&ends).filter(|(_, end)| **end <= keep.metadata_from as i64).filter_map(|(e, _)| ours(e["metadata-file"].as_str()?)));
    let mut next = current.clone();
    next["snapshots"] = Value::Array(kept.iter().map(|s| (*s).clone()).collect());
    next["snapshot-log"] = Value::Array(current["snapshot-log"].as_array().into_iter().flatten().filter(|e| e["snapshot-id"].as_i64().is_some_and(|i| !let_go.contains(&i))).cloned().collect());
    if !stats.is_empty() {
        next["statistics"] = Value::Array(stats.iter().filter(|st| !let_go.contains(&of(st))).cloned().collect());
    }
    next["metadata-log"] = Value::Array(log[from..].to_vec());
    next["last-updated-ms"] = serde_json::json!(now);
    if let Some(m) = &merged {
        // (the replace snapshot joins through `next_metadata`, which logs the file at `pointer` too: the log keeps the one it was given)
        let mut main = serde_json::json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": m.snapshot["snapshot-id"]});
        for k in ["max-ref-age-ms", "max-snapshot-age-ms", "min-snapshots-to-keep"] {
            if !next["refs"]["main"][k].is_null() {
                main[k] = next["refs"]["main"][k].clone(); // (main's retention as it was: the set replaces the whole ref, and an upkeep changes none of it)
            }
        }
        let updates = [serde_json::json!({"action": "add-snapshot", "snapshot": m.snapshot}), main];
        next = next_metadata(&next, &lake.full(pointer), &updates, now).map_err(anyhow::Error::msg)?;
        next["metadata-log"] = Value::Array(log[from..].to_vec());
    }
    let number: u64 = pointer.rsplit('/').next().and_then(|f| f.split('-').next()).and_then(|n| n.parse().ok()).with_context(|| format!("{pointer}: which version is this metadata?"))?;
    let to = format!("{folder}metadata/{:05}-{}.metadata.json", number + 1, uuid::Uuid::new_v4());
    lake.put(&to, serde_json::to_vec_pretty(&next)?).await?;
    up.named.insert(to.clone());
    up.named.extend(log[from..].iter().filter_map(|e| ours(e["metadata-file"].as_str()?)));
    gone.retain(|p| !up.named.contains(p));
    up.gone = gone.into_iter().collect();
    up.to = Some(to);
    Ok(up)
}

/// The objects an own table's snapshot names, lake-relative, in `folder` only (I9g, `upkeep`): its manifest list, the manifests in it,
/// and every file those name (data and deletes, whatever their entries' status).
async fn snapshot_objects(lake: &Lake, folder: &str, s: &Value) -> Result<Vec<String>> {
    let ours = |p: &str| in_folder(lake, p, folder);
    let Some(list) = s["manifest-list"].as_str().and_then(ours) else { return Ok(vec![]) };
    let mut out = vec![];
    for m in capped_records(lake, &list).await? {
        let Some(path) = m["manifest_path"].as_str().and_then(ours) else { continue };
        out.extend(own_manifest(lake, &path).await?.iter().filter_map(|e| e["data_file"]["file_path"].as_str().and_then(ours)));
        out.push(path);
    }
    out.push(list);
    Ok(out)
}

/// A table registered on a metadata file another engine wrote in the lake (C2, `TableFormat::registered`: `CREATE TABLE t USING iceberg FROM
/// '…'`, the REST door's register), `given` as its URL or lake-relative: a metadata file of a folder under `data/`, the folder one part as
/// every table's is (the orphan pass lists `data/` a part deep), the file's `location` that folder, Iceberg's format v2 (an own table's, in
/// 1.0), its columns of types a read takes, and every snapshot it has (each one a read `AT` may ask) naming its manifest list and manifests
/// in the folder's `metadata/` and files in the folder that an own table takes (`file_taken`) and that are there (one listing: the orphan pass
/// sweeps a folder of no table's files once they are a day old, so the refusal says to register within a day), each manifest read once. A file not named as
/// Pondra's writers name the next (`00003-….metadata.json`, as `commit_file` and the upkeep count them: a Hadoop catalog's `v3.metadata.json`)
/// gets a copy so named, of its number, which the entry points at. Refused by name (0A000; a file that isn't there, 58P01). Nothing is
/// written: it runs where the statement is planned, outside the lake's lock, and the leader writes the copy once nothing refused it, and
/// refuses another table of the folder (`write::kept_registered`).
async fn registered(lake: &Lake, name: &str, given: &str) -> Result<crate::table_formats::Registered> {
    use std::collections::HashSet;
    let said = |why: String| crate::codes::coded("0A000", format!("CREATE TABLE {name} USING iceberg FROM '{given}': {why}"));
    let path = match given.contains("://") || given.starts_with('/') || given.starts_with("file:") {
        true => lake.inside(given),
        false => Some(given.to_string()).filter(|p| !p.split('/').any(|part| part.is_empty() || part == "." || part == "..") && !crate::lake_files::leaves(p)),
    };
    let path = path.ok_or_else(|| said("the file isn't in the lake: a table elsewhere is ATTACH 'url' AS name (TYPE iceberg), or its rows copied in with CREATE TABLE … AS SELECT * FROM iceberg_scan('…')".into()))?;
    let file = path.rsplit('/').next().unwrap_or_default().to_string();
    let folder = path.strip_prefix("data/").and_then(|p| p.strip_suffix(&format!("/metadata/{file}"))).filter(|f| !f.contains('/') && file.ends_with(".metadata.json"));
    let folder = folder.ok_or_else(|| said(format!("{path} isn't the metadata file of a table's folder in the lake: data/<folder>/metadata/<file>.metadata.json, its folder one name")))?.to_string();
    let bytes = match lake.object(&path).await {
        Err(e) if matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::NotFound { .. })) => {
            return Err(crate::codes::coded("58P01", format!("CREATE TABLE {name} USING iceberg FROM '{given}': there is no file {path} in the lake")));
        }
        r => r?,
    };
    let meta: Value = serde_json::from_slice(&bytes).map_err(|e| said(format!("{path} isn't Iceberg metadata: {e}")))?;
    let version = meta["format-version"].as_i64().unwrap_or(1);
    if version != 2 {
        return Err(said(format!("its table is Iceberg format v{version}: an own table is v2 in 1.0 (its engine upgrades a v1 table: format-version = 2)")));
    }
    let root = format!("data/{folder}/");
    let location = meta["location"].as_str().unwrap_or_default();
    if lake.inside(location.trim_end_matches('/')).as_deref() != Some(&root[..root.len() - 1]) {
        return Err(said(format!("its metadata's location {location} isn't its folder {}", lake.full(&root[..root.len() - 1]))));
    }
    let (_, columns) = schema_of(&meta).map_err(|e| said(format!("{e:#}")))?;
    let columns = columns.into_iter().map(|(c, _, t)| (c, crate::answer::type_name(&t))).collect();
    let ours = |uri: &Value, under: &str, what: &str| -> Result<String> {
        let uri = uri.as_str().unwrap_or_default();
        in_folder(lake, uri, under).ok_or_else(|| said(format!("it names {uri}, {what}")))
    };
    let metadata = format!("{root}metadata/");
    let snaps = meta["snapshots"].as_array().cloned().unwrap_or_default();
    let ids: HashSet<i64> = snaps.iter().map(snapshot_id).collect();
    if meta["current-snapshot-id"].as_i64().is_some_and(|i| i >= 0 && !ids.contains(&i)) {
        return Err(said("its current snapshot isn't one it has".into()));
    }
    if let Some((r, _)) = meta["refs"].as_object().into_iter().flatten().find(|(_, v)| v["snapshot-id"].as_i64().is_none_or(|i| !ids.contains(&i))) {
        return Err(said(format!("its ref {r} names a snapshot it doesn't have")));
    }
    let (mut read, mut files): (HashSet<String>, std::collections::BTreeSet<String>) = Default::default();
    // (a folder a registered table's DROP handed back, `ddl::RELEASED`: Pondra wrote some of it while it was registered)
    let handed_back = lake.cat.get::<crate::ddl::Released>(&crate::ddl::released_key(&folder)).await?.is_some();
    for s in &snaps {
        // (a dropped Pondra table's folder keeps its last metadata until the orphan sweep: its files are the table's, which a
        // user who was never granted it may not read; Pondra's writer names its snapshots' `pondra.job` in their summaries)
        if let Some(k) = s["summary"].as_object().into_iter().flat_map(|m| m.keys()).find(|k| k.starts_with("pondra.")).filter(|_| !handed_back) {
            return Err(said(format!("its snapshot {} was written by Pondra (its summary names {k}): a dropped table is UNDROP's, not registered, and a table's files are its own", snapshot_id(s))));
        }
        let list = ours(&s["manifest-list"], &metadata, "a manifest list outside its folder's metadata/")?;
        for m in capped_records(lake, &list).await.map_err(|e| said(format!("{e:#}")))? {
            let at = ours(&m["manifest_path"], &metadata, "a manifest outside its folder's metadata/")?;
            if !read.insert(at.clone()) {
                continue;
            }
            for e in capped_records(lake, &at).await.map_err(|e| said(format!("{e:#}")))? {
                let d = &e["data_file"];
                files.insert(ours(&d["file_path"], &root, "a file outside its folder: an own table's files are in it")?);
                file_taken(name, d).map_err(said)?;
            }
        }
    }
    // (one listing of its folder: the orphan pass sweeps the files of a folder under data/ that is no table's once they are a day old)
    let listed: Vec<object_store::ObjectMeta> = futures::TryStreamExt::try_collect(lake.store.list(Some(&object_store::path::Path::from(&root[..root.len() - 1])))).await?;
    let there: HashSet<String> = listed.into_iter().map(|o| o.location.to_string()).collect();
    if let Some(gone) = files.iter().find(|f| !there.contains(&object_store::path::Path::from(f.as_str()).to_string())) {
        return Err(crate::codes::coded("58P01", format!("CREATE TABLE {name} USING iceberg FROM '{given}': its file {gone} isn't there: the files of a folder under data/ that no table has are swept once they are a day old (its metadata/ stays), so register a table within a day of its engine writing it, or write it outside data/ and ATTACH it")));
    }
    let numbered = file.split_once('-').is_some_and(|(n, _)| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
    let pointer = match numbered {
        true => path.clone(),
        false => {
            // (a stem with no number, `abc.metadata.json`, is 00000: the next is 00001 whatever its history, which only names the files)
            let n: u64 = file.strip_prefix('v').and_then(|f| f.strip_suffix(".metadata.json")).and_then(|n| n.parse().ok()).unwrap_or(0);
            format!("{metadata}{n:05}-{}.metadata.json", uuid::Uuid::new_v4())
        }
    };
    let hash = crate::text::hex(&crate::text::sha256(&bytes));
    Ok(crate::table_formats::Registered { file: path, hash, pointer, folder, columns })
}

/// Whether an own table takes a file a manifest names (its `data_file`), as an engine wrote it: Parquet data files and deletes by position.
/// Equality deletes and deletion vectors are refused by name (an own table is v2 in 1.0), and every other format. One rule for a commit's
/// snapshots (`iceberg_own::verified`) and a registered table's (`registered`).
pub(crate) fn file_taken(name: &str, d: &Value) -> std::result::Result<(), String> {
    let format = d["file_format"].as_str().unwrap_or_default().to_ascii_uppercase();
    match (d["content"].as_i64().unwrap_or(0), format.as_str()) {
        (0 | 1, "PARQUET") => Ok(()),
        (1, "PUFFIN") => Err(format!("{name}: {}: a deletion vector, which Iceberg's format v3 has: an own table is v2 in 1.0, and takes deletes by position in Parquet", d["file_path"])),
        (2, _) => Err(format!("{name}: {}: an equality-delete file: an own table takes deletes by position (Spark writes those: write.delete.mode = merge-on-read), or its files rewritten (copy-on-write)", d["file_path"])),
        (_, f) => Err(format!("{name}: {}: a {f} file: an own table's are Parquet", d["file_path"])),
    }
}

/// The most bytes of a manifest list or a manifest read (64 MB): one bigger is refused, so a commit can't fill the node.
const MANIFEST_MAX: u64 = 64 << 20;

/// The records of the Avro file at `path` (lake-relative: a manifest list, a manifest), MANIFEST_MAX bytes at most. One GET, its size
/// checked before its body is read: one over the cap is refused before a byte of it is, and no other object put between a HEAD and the
/// read is read in its place (L1 S3). A plain error, named by its path.
pub(crate) async fn capped_records(lake: &Lake, path: &str) -> Result<Vec<Value>> {
    use object_store::ObjectStoreExt as _;
    let (store, at) = lake.reader(path)?;
    let got = store.get(&at).await.map_err(|e| anyhow::anyhow!("{path}: {e}"))?;
    if got.meta.size > MANIFEST_MAX {
        bail!("{path}: {} bytes, over the {} MB a manifest list or manifest read may be", got.meta.size, MANIFEST_MAX >> 20);
    }
    let bytes = got.bytes().await.map_err(|e| anyhow::anyhow!("{path}: {e}"))?;
    crate::avro::records(&bytes).map_err(|e| anyhow::anyhow!("{path}: {}", crate::codes::said(&e)))
}

/// An own table's manifest (lake-relative), read with the lake's own client and kept as `manifest` keeps one, by its full URL (I9g).
pub(crate) async fn own_manifest(lake: &Lake, path: &str) -> Result<Arc<Vec<Value>>> {
    let kept = lake.state::<Manifests>()?;
    let key = lake.full(path);
    if let Some(e) = kept.0.lock().unwrap_or_else(|e| e.into_inner()).get(&key).cloned() {
        return Ok(e);
    }
    let e = Arc::new(crate::avro::records(&lake.object(path).await?)?);
    let bytes = e.iter().map(crate::ledger::json_bytes).sum();
    let left = kept.0.lock().unwrap_or_else(|e| e.into_inner()).put(key, e.clone(), bytes);
    drop(left); // (let go of outside the lock)
    Ok(e)
}

/// The metadata file a version hint names: a file name as it is (`.metadata.json`, `.gz`), else a stem (`00001-{uuid}`, as own
/// tables' hints name theirs), with `.metadata.json` added.
fn hinted_file(hint: &str) -> String {
    match hint.ends_with(".metadata.json") || hint.ends_with(".metadata.json.gz") {
        true => hint.to_string(),
        false => format!("{hint}.metadata.json"),
    }
}

/// The metadata file: the one named, the one `version` names, the one `version-hint.text` names,
/// or the newest in `metadata/`.
pub async fn metadata(lake: &Lake, url: &str, version: Option<&str>, scope: &crate::rights::Scope) -> Result<(String, Value)> {
    let read = |at: String| async move {
        let b = crate::reach::get(&crate::ext::Asking { lake, scope }, &at).await?;
        let b = if at.ends_with(".gz") { let mut v = vec![]; std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(&b[..]), &mut v)?; v.into() } else { b };
        anyhow::Ok((at, serde_json::from_slice::<Value>(&b)?))
    };
    if url.ends_with(".metadata.json") || url.ends_with(".metadata.json.gz") {
        return read(url.to_string()).await;
    }
    let (store, dir) = crate::ext::store(lake, &format!("{url}/metadata/"), scope).await?;
    let listed: Vec<String> = futures::TryStreamExt::try_collect::<Vec<_>>(futures::TryStreamExt::map_ok(store.list(Some(&dir)), |o| o.location.filename().unwrap_or_default().to_string())).await?;
    let number = |n: &str| -> Option<i64> { n.strip_prefix('v').unwrap_or(n).split(['.', '-']).next()?.parse().ok() };
    let files: Vec<&String> = listed.iter().filter(|n| n.ends_with(".metadata.json") || n.ends_with(".metadata.json.gz")).collect();
    let wanted = match version {
        Some(v) => Some(v.parse::<i64>().with_context(|| format!("version is a number, not {v}"))?),
        None if listed.iter().any(|n| n == "version-hint.text") => {
            let hint = String::from_utf8(crate::reach::get(&crate::ext::Asking { lake, scope }, &format!("{url}/metadata/version-hint.text")).await?.to_vec())?;
            match hint.trim().parse::<i64>() {
                Ok(v) => Some(v),
                Err(_) => {
                    let at = format!("{url}/metadata/{}", hinted_file(hint.trim()));
                    crate::ext::check_url(lake, &at, scope).await?; // (the hint names a file, which may be anywhere: `..`, or a whole URL in it)
                    return read(at).await;
                }
            }
        }
        None => None,
    };
    let chosen = match wanted {
        Some(v) => files.iter().find(|n| number(n) == Some(v)).ok_or_else(|| crate::codes::coded("22023", format!("{url}: no metadata version {v}")))?,
        None => files.iter().max_by_key(|n| number(n).unwrap_or(-1)).ok_or_else(|| crate::codes::coded("42P01", format!("{url}: no Iceberg table there (no metadata/*.metadata.json)")))?,
    };
    read(format!("{url}/metadata/{chosen}")).await
}

fn current_schema(meta: &Value) -> Option<Value> {
    match meta["current-schema-id"].as_i64() {
        Some(id) => meta["schemas"].as_array()?.iter().find(|s| s["schema-id"].as_i64() == Some(id)).cloned(),
        None => meta.get("schema").cloned(), // (v1)
    }
}

/// The snapshot to read: current, or the one asked for by id or time.
pub(crate) fn snapshot(meta: &Value, options: &BTreeMap<String, String>) -> Result<Option<Value>> {
    let snaps = meta["snapshots"].as_array().cloned().unwrap_or_default();
    if let Some(id) = options.get("snapshot_from_id") {
        let id: i64 = id.parse().with_context(|| format!("snapshot_from_id is a number, not {id}"))?;
        return Ok(Some(snaps.into_iter().find(|s| s["snapshot-id"].as_i64() == Some(id)).ok_or_else(|| crate::codes::coded("22023", format!("no snapshot {id}")))?));
    }
    if let Some(t) = options.get("snapshot_from_timestamp") {
        let ms = match ScalarValue::Utf8(Some(t.clone())).cast_to(&DataType::Timestamp(TimeUnit::Millisecond, None)) {
            Ok(ScalarValue::TimestampMillisecond(Some(ms), _)) => ms,
            _ => bail!("snapshot_from_timestamp: a time, as '2026-09-28 12:00:00', not {t}"),
        };
        return Ok(Some(snaps.into_iter().filter(|s| s["timestamp-ms"].as_i64().is_some_and(|at| at <= ms)).max_by_key(|s| s["timestamp-ms"].as_i64()).ok_or_else(|| crate::codes::coded("22023", format!("no snapshot as early as {t}")))?));
    }
    let Some(id) = meta["current-snapshot-id"].as_i64().filter(|id| *id >= 0) else { return Ok(None) };
    Ok(snaps.into_iter().find(|s| s["snapshot-id"].as_i64() == Some(id)))
}

/// A plan error for a column of Iceberg's row lineage (`text::LINEAGE`) that isn't there, in a statement that reads an Iceberg
/// table, said with why (42703): only a v3 table has its rows' lineage, and `_row_id` alone, beside a Pondra table, its past,
/// its change feed or a temporary table, is theirs (`query::session_reading`); naming `_last_updated_sequence_number` too
/// reads the Iceberg table's (said only where `_row_id` is the one missing). Any other error is left alone (None):
/// `engine::Rewords`.
pub fn lineage_said(err: &datafusion::error::DataFusionError, sql: &str) -> Option<anyhow::Error> {
    use datafusion::common::SchemaError;
    let datafusion::error::DataFusionError::SchemaError(e, _) = err.find_root() else { return None };
    let SchemaError::FieldNotFound { field, .. } = e.as_ref() else { return None };
    let name = crate::text::LINEAGE.iter().find(|n| **n == field.name)?;
    let iceberg = crate::ext_names::names(sql).iter().any(|n| crate::ext_names::spec(n).is_some_and(|s| s.format == "iceberg"));
    let beside = if *name == crate::text::ROW_ID { "; beside a Pondra table, its past, its change feed or a temporary table, _row_id alone is theirs, so name _last_updated_sequence_number too to read the Iceberg table's" } else { "" };
    iceberg.then(|| crate::codes::coded("42703", format!("column {name} does not exist here: an Iceberg table's row lineage (_row_id, _last_updated_sequence_number) is a format v3 table's, and a v2 table has none{beside}")))
}

/// A schema's top-level columns: (name, field id, type).
fn fields(schema: &Value) -> Result<Vec<(String, i64, DataType)>> {
    schema["fields"].as_array().into_iter().flatten().map(|f| {
        let name = f["name"].as_str().context("a field without a name")?.to_string();
        ensure!(f.get("initial-default").is_none_or(Value::is_null), "column {name} has a default for older rows (a v3 feature not read yet)");
        Ok((name.clone(), f["id"].as_i64().context("a field without its id")?, arrow_type(&f["type"]).with_context(|| format!("column {name}"))?))
    }).collect()
}

/// `at`'s path past `location` (a folder's URL, no `/` at its end), where it is under it: `file:///t/x`'s files, never
/// `file:///t/x2`'s.
fn under<'a>(location: &str, at: &'a str) -> Option<&'a str> { at.strip_prefix(location).filter(|rest| rest.is_empty() || rest.starts_with('/')) }

/// An Iceberg type as Arrow's (nested fields carry their ids as Parquet does).
pub(crate) fn arrow_type(t: &Value) -> Result<DataType> {
    let field = |name: &str, id: &Value, t: &Value, required: bool| -> Result<Arc<Field>> {
        let f = Field::new(name, arrow_type(t)?, !required);
        Ok(Arc::new(match id.as_i64() {
            Some(id) => f.with_metadata([("PARQUET:field_id".to_string(), id.to_string())].into()),
            None => f,
        }))
    };
    Ok(match t {
        Value::String(s) => match s.as_str() {
            "boolean" => DataType::Boolean,
            "int" => DataType::Int32,
            "long" => DataType::Int64,
            "float" => DataType::Float32,
            "double" => DataType::Float64,
            "date" => DataType::Date32,
            "time" => DataType::Time64(TimeUnit::Microsecond),
            "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
            "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            "timestamp_ns" => DataType::Timestamp(TimeUnit::Nanosecond, None),
            "timestamptz_ns" => DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            "string" => DataType::Utf8,
            "uuid" => DataType::FixedSizeBinary(16),
            "binary" => DataType::Binary,
            d if d.starts_with("decimal(") => {
                let (p, s) = d[8..d.len() - 1].split_once(',').context("decimal(p, s)")?;
                DataType::Decimal128(p.trim().parse()?, s.trim().parse()?)
            }
            d if d.starts_with("fixed[") => match d[6..d.len() - 1].parse()? {
                crate::type_names::INET_BYTES => DataType::Binary, // (no address here: `column_types::own`)
                n => DataType::FixedSizeBinary(n),
            },
            other => bail!("the type {other} isn't read yet"),
        },
        Value::Object(o) => match o.get("type").and_then(Value::as_str) {
            Some("list") => DataType::List(field("element", &o["element-id"], &o["element"], o["element-required"].as_bool().unwrap_or(false))?),
            Some("struct") => DataType::Struct(o["fields"].as_array().into_iter().flatten().map(|f| {
                ensure!(f.get("initial-default").is_none_or(Value::is_null), "the field {} has a default for older rows (a v3 feature not read yet)", f["name"]);
                field(f["name"].as_str().unwrap_or_default(), &f["id"], &f["type"], f["required"].as_bool().unwrap_or(false))
            }).collect::<Result<Vec<_>>>()?.into()),
            Some("map") => {
                let entries = Field::new("key_value", DataType::Struct(vec![field("key", &o["key-id"], &o["key"], true)?, field("value", &o["value-id"], &o["value"], o["value-required"].as_bool().unwrap_or(false))?].into()), false);
                DataType::Map(Arc::new(entries), false)
            }
            Some(other) => bail!("the type {other} isn't read yet"),
            None => bail!("a type without a name"),
        },
        other => bail!("the type {other} isn't read"),
    })
}

/// A manifest's map from field id (Avro: a list of key/value records, or a map) to its value.
fn by_id(v: &Value) -> HashMap<i64, Vec<u8>> {
    let pairs: Vec<(i64, &Value)> = match v {
        Value::Array(a) => a.iter().filter_map(|kv| Some((kv["key"].as_i64()?, &kv["value"]))).collect(),
        Value::Object(o) => o.iter().filter_map(|(k, v)| Some((k.parse().ok()?, v))).collect(),
        _ => vec![],
    };
    pairs.into_iter().filter_map(|(k, v)| Some((k, crate::avro::unhex(v.as_str()?).ok()?))).collect()
}

/// The table's partition specs, each one's fields by its id (a v1 table's may be `partition-spec` alone).
fn specs(meta: &Value) -> HashMap<i64, Vec<Value>> {
    let fields = |f: &Value| f.as_array().cloned().unwrap_or_default();
    let Some(all) = meta["partition-specs"].as_array() else { return HashMap::from([(0, fields(&meta["partition-spec"]))]) };
    all.iter().map(|s| (s["spec-id"].as_i64().unwrap_or(0), fields(&s["fields"]))).collect()
}

/// A manifest entry's value of its spec's field `p`, the `i`th: by its name, or by its place (Avro can't spell every name).
fn partition_value<'a>(f: &'a Value, p: &Value, i: usize) -> Option<&'a Value> {
    let values = f["partition"].as_object()?;
    values.get(p["name"].as_str()?).or_else(|| values.values().nth(i)).filter(|v| !v.is_null())
}

/// The partition of a manifest entry `f` of spec `spec` (its `fields`), as text to compare; None: the spec partitions by nothing.
fn partition(f: &Value, spec: i64, fields: &[Value]) -> Option<String> {
    let values: Vec<Option<&Value>> = fields.iter().enumerate().map(|(i, p)| partition_value(f, p, i)).collect();
    fields.iter().any(|p| p["transform"] != "void").then(|| format!("{spec}:{}", serde_json::json!(values)))
}

/// A partition's value, as `avro::records` gives it, in Iceberg's single-value form for a column of type `t` (`bounds::decode`).
fn single(v: &Value, t: &DataType) -> Option<Vec<u8>> {
    Some(match t {
        DataType::Boolean => vec![v.as_bool()? as u8],
        DataType::Int32 | DataType::Date32 => i32::try_from(v.as_i64()?).ok()?.to_le_bytes().to_vec(),
        DataType::Int64 | DataType::Time64(_) | DataType::Timestamp(..) => v.as_i64()?.to_le_bytes().to_vec(),
        DataType::Float32 => (v.as_f64()? as f32).to_le_bytes().to_vec(),
        DataType::Float64 => v.as_f64()?.to_le_bytes().to_vec(),
        DataType::Utf8 => v.as_str()?.as_bytes().to_vec(),
        DataType::Decimal128(..) | DataType::Binary | DataType::FixedSizeBinary(_) => crate::avro::unhex(v.as_str()?).ok()?, // (hex text)
        _ => return None,
    })
}

fn by_count(v: &Value) -> HashMap<i64, i64> {
    match v {
        Value::Array(a) => a.iter().filter_map(|kv| Some((kv["key"].as_i64()?, kv["value"].as_i64()?))).collect(),
        _ => HashMap::new(),
    }
}

/// A bound in Iceberg's single-value form as a file's range bound (text), or None where it can't
/// bound: floats (NaN), and types not ordered here.
fn bound(b: &[u8], t: &DataType) -> Option<String> {
    // (not a float's: Iceberg's bounds leave NaN out, and a NaN row must not be pruned away)
    crate::manifest::text(&crate::bounds::decode(b, t).filter(|_| !t.is_floating())?)
}

/// Might a position-delete file hold rows of `path`? (Its bounds on `file_path`, if it has them.)
fn in_bounds(delete: &Value, path: &str) -> bool {
    const FILE_PATH: i64 = 2147483546; // (the field id of a position delete's file_path)
    let text = |v: &Value| by_id(v).get(&FILE_PATH).and_then(|b| String::from_utf8(b.clone()).ok());
    match (text(&delete["lower_bounds"]), text(&delete["upper_bounds"])) {
        (Some(lo), Some(hi)) => lo.as_str() <= path && path <= hi.as_str(),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::{hinted_file, partition, partition_value, single, under};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    use serde_json::json;

    /// A moved table's files are those under its location, as a folder holds them: not another's whose name it begins.
    #[test]
    fn a_moved_tables_files_are_the_ones_under_its_location() {
        assert_eq!(under("file:///t/x", "file:///t/x/data/a.parquet"), Some("/data/a.parquet"));
        assert_eq!(under("file:///t/x", "file:///t/x"), Some(""));
        assert_eq!(under("file:///t/x", "file:///t/x2/data/a.parquet"), None, "another table's folder");
        assert_eq!(under("s3://b/t", "s3://b/u/t/a.parquet"), None);
    }

    /// A partition's value in a manifest reads back in its column's type (`single`, then `bounds::decode`).
    #[test]
    fn a_partition_value_reads_back_in_its_columns_type() {
        let back = |t: &DataType, v: serde_json::Value| crate::bounds::decode(&single(&v, t).unwrap(), t);
        assert_eq!(back(&DataType::Int32, json!(7)), Some(ScalarValue::Int32(Some(7))));
        assert_eq!(back(&DataType::Int64, json!(-2)), Some(ScalarValue::Int64(Some(-2))));
        assert_eq!(back(&DataType::Date32, json!(19000)), Some(ScalarValue::Date32(Some(19000))));
        assert_eq!(back(&DataType::Utf8, json!("p")), Some(ScalarValue::Utf8(Some("p".into()))));
        assert_eq!(back(&DataType::Decimal128(10, 2), json!("3039")), Some(ScalarValue::Decimal128(Some(12345), 10, 2)), "a decimal's hex");
        assert_eq!(single(&json!("x"), &DataType::Int32), None, "a value of another type");
    }

    /// A manifest entry's partition value is found by the field's name, or by its place where the name is spelled another way,
    /// and a NULL one is none.
    #[test]
    fn a_partition_value_is_found_by_its_name_or_its_place() {
        let f = json!({"partition": {"p": 2, "q": null}});
        assert_eq!(partition_value(&f, &json!({"name": "p"}), 1), Some(&json!(2)), "by its name");
        assert_eq!(partition_value(&f, &json!({"name": "zz"}), 0), Some(&json!(2)), "by its place");
        assert_eq!(partition_value(&f, &json!({"name": "q"}), 1), None, "NULL");
    }

    /// An equality delete is for the partition its manifest entry names: the spec's id and the values, and none where the spec
    /// partitions by nothing (void fields only, or none).
    #[test]
    fn an_equality_delete_is_for_the_partition_it_names() {
        let fields = [json!({"name": "b", "transform": "identity"})];
        assert_eq!(partition(&json!({"partition": {"b": "p"}}), 1, &fields), Some("1:[\"p\"]".to_string()));
        assert_ne!(partition(&json!({"partition": {"b": "p"}}), 1, &fields), partition(&json!({"partition": {"b": "p"}}), 2, &fields), "its spec's id is part of it");
        assert_eq!(partition(&json!({"partition": {"b": "p"}}), 1, &[json!({"name": "b", "transform": "void"})]), None, "void only");
        assert_eq!(partition(&json!({"partition": {}}), 0, &[]), None, "no fields");
    }

    #[test]
    fn a_hint_holding_a_stem_reads_that_metadata_file() {
        assert_eq!(hinted_file("00001-6f1c"), "00001-6f1c.metadata.json");
        assert_eq!(hinted_file("00002-6f1c.metadata.json"), "00002-6f1c.metadata.json");
        assert_eq!(hinted_file("00002-6f1c.metadata.json.gz"), "00002-6f1c.metadata.json.gz");
    }
}
