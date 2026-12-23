//! INSERT and COPY … TO into a Delta table (ADR-026, ADR-028): the Delta part's writer (`table_formats::Write`, `WRITE`), on the
//! engine's rows and files (`write_outside`): its log's next commit, put if absent, with a `txn` naming the job.
use crate::read_delta;
use crate::store::Lake;
use crate::write_outside::{hive_escape, put_new, write_files, Fit, Part, Rows, Written};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Delta's writer (`read_delta::FORMAT`'s `write`): an INSERT's or COPY … TO's rows, a guest INSERT's columns, COPY … TO's new table.
pub(crate) const WRITE: crate::table_formats::Write = crate::table_formats::Write {
    rows: |lake, spec, rows, job, replace, scope| Box::pin(delta(lake, spec.urls[0].trim_end_matches('/'), rows, job, replace, scope)),
    columns: |lake, spec, scope| Box::pin(columns(lake, spec, scope)),
    marker: "/_delta_log/",
    make: |lake, root, name, columns, scope| Box::pin(make(lake, root, name, columns, scope)),
    own: None,
};

/// The columns of a Delta table, as SQL names them, in its order (`write_outside::columns`).
async fn columns(lake: &Lake, spec: &crate::ext_names::Spec, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    let url = spec.urls[0].trim_end_matches('/');
    Ok(read_delta::schema(url, &read_delta::replay(&crate::ext::Asking { lake, scope }, url, None).await?.metadata)?.0.into_iter().map(|(_, logical, _)| logical).collect())
}

/// COPY … TO's new Delta table at `root` (its folder holds none): its first commit, the protocol and metadata of these columns.
/// False: another writer made one first.
async fn make(lake: &Lake, root: &str, name: &str, columns: &[(String, String)], scope: &crate::rights::Scope) -> Result<bool> {
    let schema = crate::delta::schema_string(columns).context("a column's type has no Delta equivalent")?;
    let actions = [crate::delta::protocol(&schema, false), crate::delta::metadata(&uuid::Uuid::new_v4().to_string(), name, &schema, crate::log::now_ms(), false)];
    crate::landing::commit(put_new(lake, &format!("{root}/_delta_log/00000000000000000000.json"), actions.iter().map(|a| a.to_string() + "\n").collect::<String>().into_bytes(), scope)).await
}

/// Writer features handled here (Delta's protocol, writer version 7).
const DELTA_WRITES: &[&str] = &["appendOnly", "invariants", "checkConstraints", "changeDataFeed", "columnMapping", "deletionVectors", "timestampNtz", "typeWidening",
    "typeWidening-preview", "v2Checkpoint", "vacuumProtocolCheck", "domainMetadata", "inCommitTimestamp", "clustering", "generatedColumns", "identityColumns"];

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
        match crate::landing::commit(put_new(lake, &format!("{root}/_delta_log/{version:020}.json"), body.into_bytes(), scope)).await? {
            true => return Ok(json!({"rows": rows, "version": version})),
            false => {
                // Another writer took this version: after it, unless it changed what we wrote for.
                let newer = read_delta::replay(&crate::ext::Asking { lake, scope }, root, None).await?;
                if let Some(&v) = newer.txns.get(&app) {
                    return delta_duplicate(lake, root, &app, v, scope).await;
                }
                if !(newer.metadata["schemaString"] == last.metadata["schemaString"] && newer.metadata["partitionColumns"] == last.metadata["partitionColumns"] && newer.protocol == last.protocol) {
                    return Err(crate::codes::coded("40001", format!("could not serialize the write into {root}: the table's schema or protocol changed while this INSERT wrote. Run it again")));
                }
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

/// A relative path as Delta's log holds it (a URI's path: `%` and the rest escaped).
fn uri_escape(p: &str) -> String {
    p.bytes().map(|b| match b {
        b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' | b'=' => (b as char).to_string(),
        b => format!("%{b:02X}"),
    }).collect()
}

/// A Delta schema's top-level columns that are NOT NULL (`"nullable": false`), by logical name.
fn delta_not_null(metadata: &Value) -> Result<std::collections::HashSet<String>> {
    let s: Value = serde_json::from_str(metadata["schemaString"].as_str().context("no schema")?)?;
    Ok(s["fields"].as_array().into_iter().flatten().filter(|f| f["nullable"] == false).filter_map(|f| Some(f["name"].as_str()?.to_string())).collect())
}
