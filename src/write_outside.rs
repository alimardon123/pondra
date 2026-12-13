//! INSERT into other engines' tables (ADR-026): into a table attached `(TYPE delta | iceberg)`,
//! the rows are written from the node that ran the statement as Parquet files in the table's
//! folder — its columns as the table names, types and numbers them, a file per partition — then
//! the table's next version is committed the way its format says: a Delta log entry, an Iceberg
//! snapshot (a new metadata file, or its REST catalog's commit). Both are put-if-absent: a writer
//! that loses the race reads what won and tries the next version. A statement retried with its
//! job id is applied once (Delta's `txn`, an Iceberg snapshot's `pondra.job`). What a table needs
//! of its writers that isn't done here is refused by name.
use crate::read_delta;
use crate::store::Lake;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::parquet::arrow::ArrowWriter;
use futures::StreamExt;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Writes other engines' tables (`table_formats::Writer`), for the engine's INSERT and COPY … TO.
pub static OUTSIDE_WRITES: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "outside_writes",
    requires: &[],
    register: |r| r.section_mut::<crate::table_formats::Writers>().set(&WRITER),
};

const WRITER: crate::table_formats::Writer = crate::table_formats::Writer {
    insert: |lake, table, name, names, query, job, scope| Box::pin(insert(lake, table, name, names, query, job, scope)),
    columns: |lake, target, scope| Box::pin(columns(lake, target, scope)),
    copy_table: |lake, ctx, df, to, format, append, overwrite, job, scope| Box::pin(copy_table(lake, ctx, df, to, format, append, overwrite, job, scope)),
    own: |app, name, names, query, job, scope, base| Box::pin(own(app, name, names, query, job, scope, base)),
};

const FILE_BYTES: usize = 128 << 20; // (a file this big is closed, and another started)

/// INSERT INTO `table` (a table of files: `ext_names::attached_table`; SQL names it `name`) the rows of `query`, into the
/// columns `names` lists (`INSERT INTO t (b, a) …`), or into each column in turn. `scope`: whom the query plans for (its
/// statement's asker).
pub async fn insert(lake: &Lake, table: &str, name: &str, names: Option<Vec<String>>, query: &str, job: &str, scope: &crate::rights::Scope) -> Result<Value> {
    let spec = crate::ext_names::spec(table).context("not another engine's table")?;
    crate::ext::check(lake, &spec, scope).await?; // (written by whoever may read it: a secret covering it, or the node's owner)
    crate::table_formats::may(name, &spec.format, crate::table_formats::Ability::Insert)?; // (refused in its format's words)
    let rows = Rows::Insert { name: name.to_string(), names, query: query.to_string() };
    match spec.format.as_str() {
        "delta" => delta(lake, spec.urls[0].trim_end_matches('/'), rows, job, false, scope).await,
        _ => iceberg(lake, &spec, rows, job, false, scope).await,
    }
}

/// The rows a write here takes: a query planned already (COPY … TO's), or an INSERT's, planned once its writer has read the
/// table's schema. A column list is placed in that schema (`rows_for`: the columns it leaves out are NULL, as the format
/// keeps no DEFAULT, and a NOT NULL one is refused by `Fit`), the one the rows are written by: read apart from it, a column
/// another engine moved or dropped in between would take another's values. A guest's INSERT, through the inbox, is placed
/// where it is sent (`write::run`, `columns`), planned for the INSERT's asker.
pub enum Rows {
    Planned(datafusion::prelude::DataFrame),
    Insert { name: String, names: Option<Vec<String>>, query: String },
    /// None: TRUNCATE's (an own table's snapshot of no files, I9d).
    Nothing,
}

impl Rows {
    /// The rows, as a query of the table's columns in its order (`columns`, as SQL names them).
    async fn frame(self, lake: &Lake, columns: &[String], scope: &crate::rights::Scope) -> Result<datafusion::prelude::DataFrame> {
        let (name, names, query) = match self {
            Rows::Planned(df) => return Ok(df),
            Rows::Nothing => bail!("no rows to plan: a TRUNCATE writes none"),
            Rows::Insert { name, names, query } => (name, names, query),
        };
        let query = match names {
            Some(names) => crate::rules::rows::rows_for(&name, columns, &names, &query, &|_| None, scope)?,
            None => query,
        };
        let query = crate::routines::expand(lake, &query, scope).await?;
        crate::engine::sql(&crate::query::session_for(lake, &query, "", None, scope).await?, &query).await
    }
}

/// The columns of another engine's table (`ext_names` spec `target`), as SQL names them, in the table's order: what a guest's
/// INSERT that names some of them fills the rest of with NULL (`write::run`'s column list), as its format keeps no DEFAULT.
pub async fn columns(lake: &Lake, target: &str, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    let spec = crate::ext_names::spec(target).context("not another engine's table")?;
    crate::ext::check(lake, &spec, scope).await?; // (its columns are read by whoever may write it, as its rows are: `insert`)
    crate::table_formats::may(target, &spec.format, crate::table_formats::Ability::Insert)?;
    let url = spec.urls[0].trim_end_matches('/');
    Ok(match spec.format.as_str() {
        "delta" => read_delta::schema(url, &read_delta::replay(&crate::ext::Asking { lake, scope }, url, None).await?.metadata)?.0.into_iter().map(|(_, logical, _)| logical).collect(),
        _ => crate::read_iceberg::schema_of(&crate::read_iceberg::current(lake, url, &spec.options, scope).await?.1)?.1.into_iter().map(|(n, ..)| n).collect(),
    })
}

// ---------------------------------------------------------------- Delta

/// Writer features handled here (Delta's protocol, writer version 7).
const DELTA_WRITES: &[&str] = &["appendOnly", "invariants", "checkConstraints", "changeDataFeed", "columnMapping", "deletionVectors", "timestampNtz", "typeWidening",
    "typeWidening-preview", "v2Checkpoint", "vacuumProtocolCheck", "domainMetadata", "inCommitTimestamp", "clustering", "generatedColumns", "identityColumns"];

/// `COPY … TO '<folder>' (FORMAT delta | iceberg)` (ADR-028): a table of that format there, made
/// if the folder holds none; one that is there takes APPEND (rows added) or OVERWRITE (its rows
/// replaced), as a folder of files does. Polars' `write_delta` and Spark's `format("delta")`. `job` names the commit, so a
/// try of the same statement again finds it and answers a duplicate (`query::frugally`'s retry).
#[allow(clippy::too_many_arguments)]
pub async fn copy_table(lake: &Lake, ctx: &datafusion::prelude::SessionContext, df: datafusion::prelude::DataFrame, to: &str, format: &str, append: bool, overwrite: bool, job: &str, scope: &crate::rights::Scope) -> Result<Value> {
    let root = crate::ddl::full(to)?; // (a folder named relatively: from where the node runs; Iceberg's location is absolute)
    let root = root.as_str();
    let (store, dir) = crate::ext::store(lake, &format!("{root}/"), scope).await?;
    let there: Vec<object_store_df::ObjectMeta> = match futures::TryStreamExt::try_collect(store.list(Some(&dir))).await {
        Err(object_store_df::Error::NotFound { .. }) => vec![],
        r => r?,
    };
    let marker = if format == "delta" { "/_delta_log/" } else { "/metadata/" };
    let table = there.iter().any(|o| o.location.as_ref().contains(marker));
    match table {
        true => ensure!(append || overwrite, "COPY … TO {to}: a {format} table is there already: APPEND adds to it, OVERWRITE replaces its rows"),
        false => {
            ensure!(there.is_empty(), "COPY … TO {to}: the folder holds files that aren't a {format} table");
            let columns: Vec<(String, String)> = crate::query::run_schema(ctx, df.logical_plan())?.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(&crate::answer::stored(f.data_type())))).collect(); // (the types as the query runs, not as the planner first typed them)
            let name = root.rsplit('/').next().unwrap_or("table");
            let now = crate::log::now_ms();
            let (file, body) = match format {
                "delta" => {
                    let schema = crate::delta::schema_string(&columns).with_context(|| format!("COPY … TO {to}: a column's type has no Delta equivalent"))?;
                    let actions = [crate::delta::protocol(&schema, false), crate::delta::metadata(&uuid::Uuid::new_v4().to_string(), name, &schema, now, false)];
                    ("_delta_log/00000000000000000000.json", actions.iter().map(|a| a.to_string() + "\n").collect::<String>())
                }
                _ => ("metadata/v1.metadata.json", crate::iceberg::empty(root, &columns, now).with_context(|| format!("COPY … TO {to}: a column's type has no Iceberg equivalent"))?.to_string()),
            };
            ensure!(put_new(lake, &format!("{root}/{file}"), body.into_bytes(), scope).await?, "COPY … TO {to}: another writer made a table there at the same time");
            if format == "iceberg" {
                let (store, hint) = crate::ext::store(lake, &format!("{root}/metadata/version-hint.text"), scope).await?;
                object_store_df::ObjectStoreExt::put(&store, &hint, "1".into()).await?;
            }
        }
    }
    let replace = table && overwrite;
    match format {
        "delta" => delta(lake, root, Rows::Planned(df), job, replace, scope).await,
        _ => iceberg(lake, &crate::ext_names::Spec { urls: vec![root.to_string()], format: format.into(), options: Default::default() }, Rows::Planned(df), job, replace, scope).await,
    }
}

/// Rows into a Delta table: added, or (`replace`) instead of its rows.
async fn delta(lake: &Lake, root: &str, rows: Rows, job: &str, replace: bool, scope: &crate::rights::Scope) -> Result<Value> {
    let app = format!("pondra:{job}");
    let log = read_delta::replay(&crate::ext::Asking { lake, scope }, root, None).await?;
    if let Some(&v) = log.txns.get(&app) {
        return delta_duplicate(lake, root, &app, v, scope).await;
    }
    delta_writable(root, &log)?;
    let (columns, partitions, mapped) = read_delta::schema(root, &log.metadata)?;
    let df = rows.frame(lake, &columns.iter().map(|(_, l, _)| l.clone()).collect::<Vec<_>>(), scope).await?; // (by logical name)
    let fields = read_delta_fields(&log.metadata)?;
    let not_null = delta_not_null(&log.metadata)?;
    let types: HashMap<String, Value> = serde_json::from_str::<Value>(log.metadata["schemaString"].as_str().context("no schema")?)?["fields"].as_array().into_iter().flatten()
        .filter_map(|f| Some((f["name"].as_str()?.to_string(), f["type"].clone()))).collect();
    // (a NOT NULL column is written as Parquet's required, as the table's own writers write it: `Fit` has refused any NULL in it;
    // a mapped table's struct holds its fields by their physical names and ids, as its own writers write them: `mapped_type`)
    let target: Vec<Field> = columns.iter().map(|(p, l, t)| {
        let f = Field::new(p, match types.get(l).filter(|_| mapped) { Some(d) => mapped_type(d, t), None => t.clone() }, !not_null.contains(l));
        match fields.get(l).and_then(|m| m["delta.columnMapping.id"].as_i64()).filter(|_| mapped) {
            Some(id) => f.with_metadata([("PARQUET:field_id".to_string(), id.to_string())].into()),
            None => f,
        }
    }).collect();
    let fit = Fit::new(&df, &target, columns.iter().map(|(_, _, t)| t.clone()).collect(), columns.iter().map(|(_, l, _)| not_null.contains(l).then(|| l.clone())).collect(), root, None)?; // (said by its logical name)
    let partition_at: Vec<usize> = partitions.iter().map(|p| target.iter().position(|f| f.name() == p).expect("a partition column")).collect();
    let file_fields: Vec<Field> = target.iter().enumerate().filter(|(i, _)| !partition_at.contains(i)).map(|(_, f)| f.clone()).collect();
    let parts = |b: &RecordBatch| -> Result<Vec<Part>> {
        let text: Vec<ArrayRef> = partition_at.iter().map(|&i| partition_text(b.column(i))).collect::<Result<_>>()?;
        let mut groups: BTreeMap<Vec<Option<String>>, Vec<u32>> = BTreeMap::new();
        for r in 0..b.num_rows() {
            let key = text.iter().map(|a| (!a.is_null(r)).then(|| a.as_string::<i32>().value(r).to_string())).collect();
            groups.entry(key).or_default().push(r as u32);
        }
        Ok(groups.into_iter().map(|(values, rows)| {
            let folder = partitions.iter().zip(&values).map(|(p, v)| format!("{p}={}/", v.as_deref().map_or(crate::ext_names::NULL_FOLDER.to_string(), hive_escape))).collect::<String>();
            Part { folder, rows: UInt32Array::from(rows), values: json!(partitions.iter().cloned().zip(values).collect::<BTreeMap<_, _>>()) }
        }).collect())
    };
    let keep: Vec<usize> = (0..target.len()).filter(|i| !partition_at.contains(i)).collect();
    let written = write_files(lake, root, "", df, &fit, Arc::new(Schema::new(file_fields)), &keep, &parts, scope).await?;
    let rows: u64 = written.iter().map(|w| w.rows).sum();
    let bytes: u64 = written.iter().map(|w| w.bytes).sum();
    let now = crate::log::now_ms();
    let adds: Vec<Value> = written.iter().map(|w| json!({"add": {
        "path": uri_escape(&w.path), "partitionValues": w.values, "size": w.bytes, "modificationTime": now, "dataChange": true, "stats": delta_stats(w).to_string(),
    }})).collect();
    let mut version = log.version + 1;
    let mut last = log;
    loop {
        let mode = if replace { "Overwrite" } else { "Append" };
        let mut info = json!({"timestamp": now, "operation": "WRITE", "operationParameters": {"mode": mode, "partitionBy": serde_json::to_string(&partitions)?},
                              "isBlindAppend": !replace, "engineInfo": format!("Pondra/{}", env!("CARGO_PKG_VERSION")), "txnId": uuid::Uuid::new_v4().to_string(),
                              "operationMetrics": {"numFiles": written.len().to_string(), "numOutputRows": rows.to_string(), "numOutputBytes": bytes.to_string()}});
        if last.metadata["configuration"]["delta.enableInCommitTimestamps"].as_str() == Some("true") {
            info["inCommitTimestamp"] = json!(now.max(previous_ict(lake, root, version - 1, scope).await? + 1)); // (its commits' times only grow)
        }
        // (replacing the rows: every file the table has now is removed, deletion vector and all)
        let removes = last.live().filter(|_| replace).map(|a| {
            let mut r = json!({"path": a["path"], "deletionTimestamp": now, "dataChange": true, "extendedFileMetadata": true, "partitionValues": a["partitionValues"], "size": a["size"]});
            if !a["deletionVector"].is_null() {
                r["deletionVector"] = a["deletionVector"].clone();
            }
            json!({"remove": r})
        });
        let actions = std::iter::once(json!({"commitInfo": info})).chain([json!({"txn": {"appId": app, "version": 0, "lastUpdated": now}})]).chain(removes).chain(adds.iter().cloned());
        let body = actions.map(|a| a.to_string()).collect::<Vec<_>>().join("\n") + "\n";
        match put_new(lake, &format!("{root}/_delta_log/{version:020}.json"), body.into_bytes(), scope).await? {
            true => return Ok(json!({"rows": rows, "version": version})),
            false => {
                // Another writer took this version: after it, unless it changed what we wrote for.
                let newer = read_delta::replay(&crate::ext::Asking { lake, scope }, root, None).await?;
                if let Some(&v) = newer.txns.get(&app) {
                    return delta_duplicate(lake, root, &app, v, scope).await;
                }
                ensure!(newer.metadata["schemaString"] == last.metadata["schemaString"] && newer.metadata["partitionColumns"] == last.metadata["partitionColumns"] && newer.protocol == last.protocol,
                        "{root}: the table's schema or protocol changed while this INSERT wrote: run it again");
                version = newer.version + 1;
                last = newer;
            }
        }
    }
}

/// The answer to a job whose commit is in the log at `version`: its rows as that commit wrote them, so a retry's `COPY n` is
/// the rows its committed try wrote. A checkpoint names a txn's version only as the checkpoint's own, so the commit there is
/// read only if it holds this job's txn; `rows` is left out (not 0) when it can't be read.
async fn delta_duplicate(lake: &Lake, root: &str, app: &str, version: u64, scope: &crate::rights::Scope) -> Result<Value> {
    let actions = read_delta::commit_at(&crate::ext::Asking { lake, scope }, root, version).await?.unwrap_or_default();
    let rows = actions.iter().any(|a| a["txn"]["appId"].as_str() == Some(app)).then(|| commit_rows(&actions)).flatten();
    Ok(match rows {
        Some(rows) => json!({"rows": rows, "version": version, "duplicate": true}),
        None => json!({"version": version, "duplicate": true}),
    })
}

/// A commit's rows: its commitInfo's `operationMetrics.numOutputRows` (Delta writes it as text), else the sum of its adds'
/// `stats.numRecords` (stats is JSON text). None if neither is there.
fn commit_rows(actions: &[Value]) -> Option<u64> {
    let info = actions.iter().find_map(|a| a.get("commitInfo"));
    let written = info.and_then(|i| i["operationMetrics"]["numOutputRows"].as_str()?.parse::<u64>().ok());
    written.or_else(|| {
        actions.iter().filter_map(|a| a.get("add")).map(|add| {
            let stats: Value = serde_json::from_str(add["stats"].as_str()?).ok()?;
            stats["numRecords"].as_u64()
        }).sum::<Option<u64>>()
    })
}

/// Refuse a table whose writers must do what isn't done here.
fn delta_writable(root: &str, log: &read_delta::Log) -> Result<()> {
    let p = &log.protocol;
    let version = p["minWriterVersion"].as_i64().unwrap_or(2);
    ensure!(version <= 7, "{root}: a Delta table of writer version {version}, which Pondra doesn't write yet (up to 7)");
    for f in p["writerFeatures"].as_array().into_iter().flatten().filter_map(Value::as_str) {
        ensure!(DELTA_WRITES.contains(&f), "{root}: a Delta table with the writer feature {f}, which Pondra doesn't write yet (it writes {})", DELTA_WRITES.join(", "));
    }
    let fields = read_delta_fields(&log.metadata)?;
    for (name, meta) in &fields {
        for (k, what) in [("delta.invariants", "invariants"), ("delta.generationExpression", "generated columns"), ("delta.identity.start", "identity columns")] {
            ensure!(meta.get(k).is_none(), "{root}: column {name} has {what}, which Pondra doesn't compute or check yet: INSERT with Spark or delta-rs");
        }
    }
    // (Pondra checks no NOT NULL inside a column: a struct's NOT NULL field, an array's NOT NULL elements)
    let schema: Value = serde_json::from_str(log.metadata["schemaString"].as_str().context("no schema")?)?;
    for f in schema["fields"].as_array().into_iter().flatten() {
        let name = f["name"].as_str().unwrap_or_default();
        ensure!(!not_null_inside(&f["type"]), "{root}: column {name} has a NOT NULL value inside it, which Pondra doesn't check yet: INSERT with Spark or delta-rs");
    }
    let config = log.metadata["configuration"].as_object().cloned().unwrap_or_default();
    if let Some(k) = config.keys().find(|k| k.starts_with("delta.constraints.")) {
        bail!("{root}: the table has a CHECK constraint ({}), which Pondra doesn't check yet", &k["delta.constraints.".len()..]);
    }
    ensure!(config.get("delta.appendOnly").is_none_or(|v| v == "true" || v == "false"), "{root}: delta.appendOnly");
    Ok(())
}

/// A column's type as a table that maps its columns' names (`delta.columnMapping.mode`) holds it in its files: a struct's
/// fields, at any depth, by their physical names and with their ids (Parquet's field ids), as Spark and delta-rs write and
/// find them. `t` is the column's Delta type, `logical` its type as SQL reads it (`read_delta::schema`).
fn mapped_type(t: &Value, logical: &DataType) -> DataType {
    match (t["type"].as_str(), logical) {
        (Some("struct"), DataType::Struct(fields)) => DataType::Struct(t["fields"].as_array().into_iter().flatten().zip(fields.iter()).map(|(f, l)| {
            let meta = &f["metadata"];
            let field = Field::new(meta["delta.columnMapping.physicalName"].as_str().unwrap_or(l.name()), mapped_type(&f["type"], l.data_type()), l.is_nullable());
            Arc::new(match meta["delta.columnMapping.id"].as_i64() {
                Some(id) => field.with_metadata([("PARQUET:field_id".to_string(), id.to_string())].into()),
                None => field,
            })
        }).collect()),
        (Some("array"), DataType::List(item)) => DataType::List(Arc::new(Field::new(item.name(), mapped_type(&t["elementType"], item.data_type()), item.is_nullable()))),
        _ => logical.clone(),
    }
}

/// Does a Delta type say NOT NULL of something inside it: a struct's field, an array's elements, a map's values?
fn not_null_inside(t: &Value) -> bool {
    let no = |k: &str| t[k].as_bool() == Some(false);
    match t["type"].as_str() {
        Some("struct") => t["fields"].as_array().into_iter().flatten().any(|f| f["nullable"].as_bool() == Some(false) || not_null_inside(&f["type"])),
        Some("array") => no("containsNull") || not_null_inside(&t["elementType"]),
        Some("map") => no("valueContainsNull") || not_null_inside(&t["keyType"]) || not_null_inside(&t["valueType"]),
        _ => false,
    }
}

/// A Delta schema's top-level fields' metadata, by logical name.
fn read_delta_fields(metadata: &Value) -> Result<HashMap<String, Value>> {
    let s: Value = serde_json::from_str(metadata["schemaString"].as_str().context("no schema")?)?;
    Ok(s["fields"].as_array().into_iter().flatten().filter_map(|f| Some((f["name"].as_str()?.to_string(), f["metadata"].clone()))).collect())
}

/// The last commit's in-commit timestamp (Delta's `inCommitTimestamp`), or 0.
async fn previous_ict(lake: &Lake, root: &str, version: i64, scope: &crate::rights::Scope) -> Result<u64> {
    if version < 0 {
        return Ok(0);
    }
    let body = crate::reach::get(&crate::ext::Asking { lake, scope }, &format!("{root}/_delta_log/{version:020}.json")).await?;
    let first: Value = serde_json::from_slice(body.split(|b| *b == b'\n').next().unwrap_or_default()).unwrap_or_default();
    Ok(first["commitInfo"]["inCommitTimestamp"].as_u64().unwrap_or(0))
}

/// A file's statistics as Delta's readers skip files by them.
fn delta_stats(w: &Written) -> Value {
    let (mut lo, mut hi, mut nulls) = (serde_json::Map::new(), serde_json::Map::new(), serde_json::Map::new());
    for (c, (min, max)) in &w.ranges {
        if let (Some(a), Some(b)) = (stat_json(min, false), stat_json(max, true)) {
            lo.insert(c.clone(), a);
            hi.insert(c.clone(), b);
        }
    }
    for (c, n) in &w.nulls {
        nulls.insert(c.clone(), json!(n));
    }
    json!({"numRecords": w.rows, "minValues": lo, "maxValues": hi, "nullCount": nulls})
}

/// A bound as Delta's statistics hold it: numbers as numbers, dates as text, timestamps to the
/// millisecond (a max rounded up), text as is. None: not kept (floats: NaN). Shared with the
/// tables Pondra publishes (`delta.rs`), so both write the same bounds.
pub(crate) fn stat_json(v: &ScalarValue, max: bool) -> Option<Value> {
    Some(match v {
        ScalarValue::Int8(Some(x)) => json!(x),
        ScalarValue::Int16(Some(x)) => json!(x),
        ScalarValue::Int32(Some(x)) => json!(x),
        ScalarValue::Int64(Some(x)) => json!(x),
        ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => json!(s),
        ScalarValue::Date32(Some(_)) => serde_json::from_str::<Value>(&crate::manifest::text(v)?).unwrap_or_else(|_| json!(crate::manifest::text(v))),
        ScalarValue::Decimal128(Some(_), ..) => decimal_json(&crate::manifest::text(v)?)?,
        ScalarValue::TimestampMicrosecond(Some(us), tz) => {
            let ms = if max { us.div_euclid(1000) + (us.rem_euclid(1000) > 0) as i64 } else { us.div_euclid(1000) };
            let t = chrono::DateTime::from_timestamp_millis(ms)?;
            json!(if tz.is_some() { t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string() } else { t.format("%Y-%m-%dT%H:%M:%S%.3f").to_string() })
        }
        _ => return None,
    })
}

/// A decimal's text as a JSON number, or None past 15 significant digits (a reader's f64 would round it, and a rounded-up min skips rows).
fn decimal_json(text: &str) -> Option<Value> {
    let significant = text.chars().filter(char::is_ascii_digit).skip_while(|c| *c == '0').count();
    if significant > 15 {
        return None;
    }
    serde_json::from_str(text).ok()
}

/// A partition column's values as text, as Delta's log and Hive's folders spell them.
fn partition_text(a: &ArrayRef) -> Result<ArrayRef> {
    let text = datafusion::arrow::compute::cast(a, &DataType::Utf8)?;
    Ok(match a.data_type() {
        DataType::Timestamp(..) => Arc::new(text.as_string::<i32>().iter().map(|v| v.map(|s| s.replacen('T', " ", 1))).collect::<datafusion::arrow::array::StringArray>()),
        _ => text,
    })
}

/// A value as a Hive folder names it (Spark's escaping, spaces too).
fn hive_escape(v: &str) -> String {
    v.chars().map(|c| match c {
        '"' | '#' | '%' | '\'' | '*' | '/' | ':' | '=' | '?' | '\\' | '\x7f' | '{' | '[' | ']' | '^' | ' ' => format!("%{:02X}", c as u32),
        c if (c as u32) < 0x20 => format!("%{:02X}", c as u32),
        c => c.to_string(),
    }).collect()
}

/// A relative path as Delta's log holds it (a URI's path: `%` and the rest escaped).
fn uri_escape(p: &str) -> String {
    p.bytes().map(|b| match b {
        b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' | b'=' => (b as char).to_string(),
        b => format!("%{b:02X}"),
    }).collect()
}

// ---------------------------------------------------------------- the files

/// A partition's rows of a batch: its folder, the rows, its values (as the format records them).
pub struct Part {
    pub folder: String,
    pub rows: UInt32Array,
    pub values: Value,
}

/// A file written.
pub struct Written {
    pub path: String, // relative to the table's folder
    pub bytes: u64,
    pub rows: u64,
    pub values: Value,
    pub ranges: Vec<(String, (ScalarValue, ScalarValue))>, // columns' min and max (by the names in the file)
    pub nulls: Vec<(String, u64)>,
}

/// The rows as Parquet files under `root` (in `dir`, then each partition's folder): the columns
/// `keep` of each batch, as `schema`; files closed at `FILE_BYTES`.
pub async fn write_files(lake: &Lake, root: &str, dir: &str, df: datafusion::prelude::DataFrame, fit: &Fit, schema: SchemaRef, keep: &[usize], parts: &(dyn Fn(&RecordBatch) -> Result<Vec<Part>> + Send + Sync), scope: &crate::rights::Scope) -> Result<Vec<Written>> {
    use datafusion::parquet::basic::Compression;
    use datafusion::parquet::file::properties::WriterProperties;
    let props = || WriterProperties::builder().set_compression(Compression::SNAPPY).build(); // (read by every engine)
    let mut open: HashMap<String, (ArrowWriter<Vec<u8>>, u64, Value)> = HashMap::new();
    let mut out = vec![];
    let mut stream = df.execute_stream().await?;
    while let Some(b) = stream.next().await.transpose()? {
        let b = fit.fit(b)?; // (cast and checked before any of it is written)
        for p in parts(&b)? {
            let cols = keep.iter().map(|&i| Ok(datafusion::arrow::compute::take(b.column(i), &p.rows, None)?)).collect::<Result<Vec<_>>>()?;
            let piece = RecordBatch::try_new(schema.clone(), cols)?;
            let w = match open.entry(p.folder.clone()) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => e.insert((ArrowWriter::try_new_with_options(vec![], schema.clone(), crate::file_formats::parquet::plain(props()))?, 0, p.values)),
            };
            w.0.write(&piece)?;
            w.1 += piece.num_rows() as u64;
            if w.0.bytes_written() + w.0.in_progress_size() > FILE_BYTES {
                let (writer, rows, values) = open.remove(&p.folder).expect("open");
                out.push(finish(lake, root, &format!("{dir}{}", p.folder), writer, rows, values, &schema, scope).await?);
            }
        }
    }
    for (folder, (writer, rows, values)) in open {
        out.push(finish(lake, root, &format!("{dir}{folder}"), writer, rows, values, &schema, scope).await?);
    }
    Ok(out)
}

async fn finish(lake: &Lake, root: &str, folder: &str, w: ArrowWriter<Vec<u8>>, rows: u64, values: Value, schema: &SchemaRef, scope: &crate::rights::Scope) -> Result<Written> {
    use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
    let mut w = w;
    let footer = w.finish()?;
    let buf = std::mem::take(w.inner_mut()); // (finished: its buffer is the whole file)
    let md = datafusion::parquet::file::metadata::ParquetMetaData::new(footer.file_metadata().clone(), footer.row_groups().to_vec());
    let mut ranges = vec![];
    let mut nulls = vec![];
    for f in schema.fields() {
        if let Some(r) = crate::manifest::from_footer(&md, schema, f.name()).filter(|_| !f.data_type().is_floating()) {
            ranges.push((f.name().clone(), r));
        }
        if let Ok(c) = StatisticsConverter::try_new(f.name(), schema, md.file_metadata().schema_descr()) {
            if let Ok(n) = c.row_group_null_counts(md.row_groups().iter()) {
                nulls.push((f.name().clone(), n.iter().flatten().sum::<u64>()));
            }
        }
    }
    let path = format!("{folder}pondra-{}.parquet", uuid::Uuid::new_v4());
    let bytes = buf.len() as u64;
    ensure!(put_new(lake, &format!("{root}/{path}"), buf, scope).await?, "{root}/{path} is there already");
    Ok(Written { path, bytes, rows, values, ranges, nulls })
}

/// The table's columns, as a query's rows go into them by position. Each value is cast as a value written into a lake
/// table is (`fit::strict`, the one rule: Postgres's rounding and words, a bytea's text as Postgres reads it), and a NULL
/// in a column the table's format says is NOT NULL (Delta's `nullable: false`, Iceberg's `required`) is refused with 23502,
/// as a lake table refuses it. These are `rules::shape`'s steps for a table whose rules are its format's: it has no DEFAULT
/// (Delta's column defaults are a writer feature not written here, and Iceberg v2 has none) and no CHECK (a Delta table
/// with one is refused by name, `delta_writable`). An own table's rows also meet its held types and enum labels, as a lake
/// table's do (`rules` is its rules; `None` for another engine's table, which has none here).
pub struct Fit {
    target: SchemaRef,
    cast: Vec<DataType>, // (each column's type as SQL reads it: the target's, but for a mapped Delta table's struct names)
    not_null: Vec<Option<String>>, // (a NOT NULL column's name, as SQL names it)
    table: String,
    rules: Option<Arc<crate::rules::Table>>, // (an own table's: its held types and enum labels; another engine's table has none here)
}

impl Fit {
    fn new(df: &datafusion::prelude::DataFrame, target: &[Field], cast: Vec<DataType>, not_null: Vec<Option<String>>, table: &str, rules: Option<Arc<crate::rules::Table>>) -> Result<Fit> {
        let have = df.schema().fields().len();
        ensure!(have == target.len(), "INSERT into {table}: the query gives {have} columns, the table has {} ({})", target.len(), target.iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(", "));
        Ok(Fit { target: Arc::new(Schema::new(target.to_vec())), cast, not_null, table: table.to_string(), rules })
    }

    fn fit(&self, b: RecordBatch) -> Result<RecordBatch> {
        let cols = b.columns().iter().zip(&self.cast).zip(self.target.fields()).map(|((c, t), f)| Ok(crate::answer::relabeled(&crate::rules::fit::strict(c, t)?, f.data_type())?)).collect::<Result<Vec<_>>>()?;
        if let Some(name) = cols.iter().zip(&self.not_null).find_map(|(c, n)| n.as_ref().filter(|_| c.null_count() > 0)) {
            return Err(crate::codes::coded("23502", format!("{}: column {name} is NOT NULL, and a row gives it no value", self.table)));
        }
        let b = RecordBatch::try_new(self.target.clone(), cols)?;
        match &self.rules {
            // (an own table's rows meet its held types and enum labels as a lake table's do: `rules::logged`, 12-13 audit M1)
            Some(t) => crate::rules::logged(t, &self.table, b),
            None => Ok(b),
        }
    }
}

/// A Delta schema's top-level columns that are NOT NULL (`"nullable": false`), by logical name.
fn delta_not_null(metadata: &Value) -> Result<std::collections::HashSet<String>> {
    let s: Value = serde_json::from_str(metadata["schemaString"].as_str().context("no schema")?)?;
    Ok(s["fields"].as_array().into_iter().flatten().filter(|f| f["nullable"] == false).filter_map(|f| Some(f["name"].as_str()?.to_string())).collect())
}

/// Write an object only if nothing is there: false if something is (another writer won).
pub async fn put_new(lake: &Lake, url: &str, body: Vec<u8>, scope: &crate::rights::Scope) -> Result<bool> {
    if let Some(path) = crate::ext::kept_path(lake, url) {
        // (an own table's file, I9d: the lake's own client writes the lake, create-only as `Lake::put` is: a name another writer
        // took first answers false, as the bucket's below does, and the writer redoes on top of it; L3's #1683 review)
        return match lake.put(&path, body).await {
            Ok(()) => Ok(true),
            Err(e) if matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. })) => Ok(false),
            Err(e) => Err(e.context(format!("writing {url}"))),
        };
    }
    let (store, path) = crate::ext::store(lake, url, scope).await?;
    let opts = object_store_df::PutOptions { mode: object_store_df::PutMode::Create, ..Default::default() };
    match store.put_opts(&path, body.into(), opts).await {
        Ok(_) => Ok(true),
        Err(object_store_df::Error::AlreadyExists { .. } | object_store_df::Error::Precondition { .. }) => Ok(false),
        Err(e) => Err(e).with_context(|| format!("writing {url}")),
    }
}

// ---------------------------------------------------------------- Iceberg

/// INSERT into an Iceberg table (format v2): data files, a manifest of them, a manifest list of
/// the snapshot's manifests and it, and the next metadata — a new file beside the last (put if
/// absent), or the REST catalog's commit (the current snapshot asserted).
/// …`replace`: the snapshot holds only the new files (an overwrite).
pub async fn iceberg(lake: &Lake, spec: &crate::ext_names::Spec, rows: Rows, job: &str, replace: bool, scope: &crate::rights::Scope) -> Result<Value> {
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
    async fn read(&self, pointer: &str) -> Result<(String, Value)> {
        let bytes = self.app.lake.object(pointer).await.with_context(|| format!("{}: reading its metadata {pointer}", self.table))?;
        Ok((self.app.lake.full(pointer), serde_json::from_slice(&bytes)?))
    }

    /// The pointer moved from the metadata at `at` to `to`, the file `commit_file` put after it (both full URLs): the leader's
    /// answer (`App::record_pointer`).
    async fn point(&self, at: &str, to: &str, job: &str) -> Result<Value> {
        let lake = &self.app.lake;
        let inside = |u: &str| lake.inside(u).with_context(|| format!("{}: its metadata {u} isn't in the lake", self.table));
        let (from, to) = (inside(at)?, inside(to)?);
        crate::store::maybe_crash("after_own_metadata_put", &lake.node); // (the sim's: a member gone between its metadata and its pointer)
        self.app.record_pointer(crate::adopt::Pointer { table: self.table.to_string(), job: job.to_string(), from, to }).await
    }
}

/// An own table's write (I9d, `table_formats::Writer::own`): an INSERT's rows into `name` (the columns `names` lists), or none
/// in place of its rows (`query` None: TRUNCATE), as its next snapshot on top of the metadata its entry points at. Its files and
/// metadata go into its folder (`put_new` under `Way::kept`); the leader moves the pointer, or says where another write moved
/// it, on top of which `written` commits again. With `base` (I9t), on top of that metadata instead, its pointer left where it is
/// (`Own::staged`).
pub async fn own(app: &crate::app::App, name: &str, names: Option<Vec<String>>, query: Option<&str>, job: &str, scope: &crate::rights::Scope, base: Option<&str>) -> Result<Value> {
    let lake = &app.lake;
    let entry = lake.cat.meta(&crate::store::table_key(name)).await?.with_context(|| format!("no table {name}"))?;
    let (Some(format), Some(pointer)) = (entry.kept_by(), entry.ext.as_ref().and_then(|s| s.urls.first())) else {
        return Err(crate::codes::coded("0A000", format!("{name}: not a table this lake keeps in another format")));
    };
    crate::table_formats::may(name, format, crate::table_formats::Ability::Insert)?; // (TRUNCATE too: its snapshot is this writer's replace, as COPY … TO's OVERWRITE)
    let folder = format!("data/{}", entry.folder(name));
    let pointer = base.unwrap_or(pointer.as_str());
    ensure!(pointer.starts_with(&format!("{folder}/metadata/")) && pointer.ends_with(".metadata.json"), "{name}: {pointer} isn't a metadata file in its folder");
    let o = Own { app, table: name, folder: format!("{folder}/"), location: lake.full(&folder), staged: base.is_some(), rules: Arc::new(entry.to_rules()?) };
    let way = Way::Own(&o);
    let (at, current) = way.kept(o.read(pointer)).await?;
    let rows = match query {
        Some(q) => Rows::Insert { name: name.to_string(), names, query: q.to_string() },
        None => Rows::Nothing,
    };
    written(lake, &way, rows, job, query.is_none(), at, current, scope).await
}

/// The metadata after `meta` (read at `at`) with `snap` its current snapshot: a folder's next file's, and an own table's.
fn next_metadata(meta: &Value, at: &str, snap: &Value) -> Value {
    let (id, now) = (snap["snapshot-id"].clone(), snap["timestamp-ms"].clone());
    let mut next = meta.clone();
    next["last-sequence-number"] = snap["sequence-number"].clone();
    next["last-updated-ms"] = now.clone();
    next["current-snapshot-id"] = id.clone();
    push(&mut next, "snapshots", snap.clone());
    push(&mut next, "snapshot-log", json!({"snapshot-id": id, "timestamp-ms": now}));
    push(&mut next, "metadata-log", json!({"metadata-file": at, "timestamp-ms": meta["last-updated-ms"]}));
    next["refs"]["main"] = json!({"snapshot-id": id, "type": "branch"});
    next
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
        Way::Own(o) => ensure!(location == o.location, "{url}: its metadata's location {location} isn't its folder {}", o.location),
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
            _ => match (way, way.kept(crate::read_iceberg::commit_file(lake, url, &at, &next_metadata(&meta, &at, &snap), scope)).await?) {
                (_, None) => Some(String::new()), // (another writer's next file is there: read where the table is now)
                (Way::Outside(_), Some(_)) => None,
                // (in a transaction, I9t: the file is its statement's; its COMMIT moves the pointer to its last one)
                (Way::Own(o), Some(to)) if o.staged => {
                    let staged = lake.inside(&to).with_context(|| format!("{}: its metadata {to} isn't in the lake", o.table))?;
                    return Ok(json!({"rows": rows, "snapshot": snapshot_id, "staged": staged}));
                }
                (Way::Own(o), Some(to)) => {
                    let out = o.point(&at, &to, job).await?;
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
            Way::Own(o) if o.staged => bail!("{}: the next metadata file it wrote was there already: run the INSERT again", o.table), // (a transaction's base isn't the entry's: never redone on another, I9t)
            Way::Own(o) if !moved.is_empty() => way.kept(o.read(&moved)).await?,
            Way::Own(o) => {
                let m = o.app.lake.cat.meta(&crate::store::table_key(o.table)).await?.with_context(|| format!("no table {}", o.table))?;
                let head = m.ext.as_ref().and_then(|s| s.urls.first()).cloned().with_context(|| format!("{}: no metadata pointer", o.table))?;
                way.kept(o.read(&head)).await? // (another file was put after `at`, unnamed yet: read where the entry points now)
            }
        };
        if let Some(s) = done(&meta, job) {
            return Ok(iceberg_duplicate(s));
        }
        ensure!((meta["table-uuid"].clone(), meta["current-schema-id"].clone(), meta["default-spec-id"].as_i64().unwrap_or(0)) == wrote_for,
                "{url}: the table was made again, or its schema or partitioning changed, while this INSERT wrote: run it again");
    }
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

fn push(v: &mut Value, key: &str, item: Value) {
    match v[key].as_array_mut() {
        Some(a) => a.push(item),
        None => v[key] = json!([item]),
    }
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
