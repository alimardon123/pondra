//! An own Iceberg table (I9: `CREATE TABLE … USING iceberg`, whose entry's `ext` names its current metadata) through the
//! Iceberg REST door (I9 piece 10). A load answers the metadata the entry points at, as it is (`loaded`). A commit is checked
//! against that metadata (`requirements`), each update taken or refused by name (`taken`), each snapshot it adds read and
//! verified, not trusted (`verified`: its manifest list, its manifests and its files in the table's folder, Parquet, no
//! equality deletes, and what it does to the rows, for the rights it asks), a schema it adds held to columns added at the end
//! (`schema_added`); its next metadata is then written in the folder (`read_iceberg::next_metadata`, `commit_file`) and the
//! leader moves the pointer, the columns the schema adds going into the record in the same commit (`moved`). `add_columns` is
//! that commit of columns added, which SQL's `ALTER TABLE … ADD COLUMN` on an own table calls later (step 9, piece 4).

use crate::iceberg::{bad, conflict, main_of, refused, Refusal, CONFLICT};
use crate::store::{Lake, TableMeta};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// Is `meta` the record of a table this lake keeps in Iceberg (an own table)?
pub(crate) fn is_own(meta: &TableMeta) -> bool { meta.kept_by() == Some("iceberg") }

/// Table `name`'s record, if it is an own table's.
pub(crate) async fn own(lake: &Lake, name: &str) -> Option<std::sync::Arc<TableMeta>> { lake.table_meta_if(name).await.ok().flatten().filter(|m| is_own(m)) }

/// The metadata an own table's entry points at, and that file's full URL (`table_formats::own_pointer`, `own_metadata`).
pub(crate) async fn current(lake: &Lake, name: &str, meta: &TableMeta) -> anyhow::Result<(String, Value)> {
    let (pointer, _) = crate::table_formats::own_pointer(name, meta)?;
    crate::table_formats::own_metadata(lake, name, pointer).await
}

/// `loadTable`'s answer for an own table: the metadata its entry points at, as that file holds it.
pub(crate) async fn loaded(lake: &Lake, name: &str, meta: &TableMeta) -> anyhow::Result<Value> {
    let (at, metadata) = current(lake, name, meta).await?;
    Ok(answer(&at, metadata))
}

fn answer(at: &str, metadata: Value) -> Value { json!({"metadata-location": at, "metadata": metadata, "config": {}}) }

/// An own table's commit through the door, its next metadata written and its pointer's move ready for the leader (`moved`).
pub(crate) struct Ready {
    pointer: crate::adopt::Pointer,
    at: String,
    next: Value,
}

/// An own table's commit, prepared (`prepare`): ready for the leader; in already (`Done`: a retry after an answer that was
/// lost); or one that changes nothing (`Unchanged`). Both of those answer the table as it is now.
pub(crate) enum Prepared {
    Ready(Ready),
    Done(Value),
    Unchanged(Value),
}

/// The updates a commit to an own table may hold; any other is refused by name (`taken`).
const TAKEN: &[&str] = &["add-snapshot", "set-snapshot-ref", "add-schema", "set-current-schema", "set-properties", "remove-properties", "set-statistics", "remove-statistics"];

/// The updates that change the table's definition, not its rows: DEFINE, as `ALTER TABLE` asks.
const DEFINES: &[&str] = &["add-schema", "set-current-schema", "set-properties", "remove-properties"];

/// One own table's commit (`asked`, a REST `CommitTableRequest`) on top of the metadata its entry `meta` points at: checked,
/// verified, its rights asked, and its next metadata written in its folder. Nothing is moved yet: the pointer is the
/// leader's (`moved`), with every other table of the same transaction's.
/// `job`: the commit's own, once (`add_columns`'); None, the request's (`job_of`). `who` asks it: its rights are asked.
pub(crate) async fn prepare(lake: &Lake, name: &str, meta: &TableMeta, asked: &Value, job: Option<&str>, who: &crate::auth::Principal) -> Result<Prepared, Refusal> {
    let (pointer, folder) = crate::table_formats::own_pointer(name, meta).map_err(|e| bad(crate::codes::said(&e)))?;
    let (at, current) = crate::table_formats::own_metadata(lake, name, pointer).await.map_err(failed)?;
    let updates = asked["updates"].as_array().cloned().unwrap_or_default();
    // (an engine's commit sent again once it is in: its snapshots are the table's, on the same manifest lists. Answered from the
    // metadata, as `write_outside::done` answers an INSERT's, so its mark needs only the retry window, `store::kept_ms`; L1 N12)
    let added = || updates.iter().filter(|u| u["action"] == "add-snapshot").map(|u| &u["snapshot"]);
    let has = |s: &Value| current["snapshots"].as_array().into_iter().flatten().any(|c| c["snapshot-id"] == s["snapshot-id"] && c["manifest-list"] == s["manifest-list"]);
    if job.is_none() && added().next().is_some() && added().all(has) {
        return Ok(Prepared::Done(answer(&at, current)));
    }
    let job = job_of(&current, &at, asked, &updates, job);
    if crate::write::recorded(lake, &job).await.map_err(failed)? {
        let now = lake.cat.meta(&crate::store::table_key(name)).await.map_err(failed)?.ok_or_else(|| bad(format!("no table {name}")))?;
        return Ok(Prepared::Done(loaded(lake, name, &now).await.map_err(failed)?)); // (its commit is in: answered as the table is)
    }
    crate::iceberg::requirements(name, &current, asked)?;
    // (a commit that changes nothing, as an expiry sends when no snapshot is old enough: Spark's has no update, PyIceberg's
    // removes none. Checked, and answered as the table is, nothing written: as the published path does, `iceberg_rest::update`)
    if updates.iter().all(crate::iceberg::changes_nothing) {
        return Ok(Prepared::Unchanged(answer(&at, current)));
    }
    taken(name, &updates)?;
    statistics(lake, name, &folder, &current, &updates)?;
    let snapshots: Vec<&Value> = updates.iter().filter(|u| u["action"] == "add-snapshot").map(|u| &u["snapshot"]).collect();
    let mut schemas: HashSet<i64> = current["schemas"].as_array().into_iter().flatten().filter_map(|s| s["schema-id"].as_i64()).collect();
    let columns = match updates.iter().find(|u| u["action"] == "add-schema") {
        Some(u) => {
            let added = schema_added(name, &current, &u["schema"], meta)?;
            let next = schemas.iter().max().map_or(0, |m| m + 1); // (an id the commit leaves to the catalog: as `next_metadata` gives it)
            let id = match u["schema"]["schema-id"].as_i64().filter(|id| *id >= 0) {
                // (a reader indexes the schemas by id: a second schema of one id would make the table unreadable)
                Some(id) if schemas.contains(&id) => return Err(bad(format!("{name}: add-schema {id}: the table has a schema {id} already (-1 leaves its id to the catalog)"))),
                Some(id) => id,
                None => next,
            };
            schemas.insert(id);
            added
        }
        None => vec![],
    };
    let unchecked = crate::adopt::values_unchecked(meta);
    let changes = verified(lake, name, &folder, &current, &snapshots, &schemas, unchecked.as_deref()).await?;
    // (INSERT the door asked of every commit first: `writer::may_commit`; rows taken out, or deleted, DELETE; the definition, DEFINE)
    let defines = updates.iter().any(|u| DEFINES.iter().any(|a| u["action"] == *a));
    crate::writer::may_commit_changes(Some(who), name, crate::writer::Changes { deletes: changes, defines, ..Default::default() }).map_err(|e| refused(403, "ForbiddenException", crate::codes::said(&e)))?;
    let next = crate::read_iceberg::next_metadata(&current, &at, &updates, crate::log::now_ms() as i64).map_err(|e| bad(format!("{name}: {e}")))?;
    let written = crate::ext::in_kept_folder(folder, crate::read_iceberg::commit_file(lake, name, &at, &next, &who.scope)).await.map_err(failed)?;
    let to = written.ok_or_else(|| conflict(format!("{name}: another writer's metadata came first: {CONFLICT}")))?;
    let to_path = lake.inside(&to).ok_or_else(|| failed(anyhow::anyhow!("{name}: its metadata {to} isn't in the lake")))?;
    let pointer = crate::adopt::Pointer { table: name.to_string(), job, from: pointer.to_string(), to: to_path, columns, rows: None };
    Ok(Prepared::Ready(Ready { pointer, at: to, next }))
}

/// Own tables' commits (`prepare`d) moved by the leader, all of them or none (`App::record_pointers`): each table's answer.
/// A pointer that moved since its commit read it is 409, which an engine retries on top of the new metadata.
pub(crate) async fn moved(app: &crate::app::App, ready: Vec<Ready>) -> Result<Vec<Value>, Refusal> {
    let out = app.record_pointers(ready.iter().map(|r| r.pointer.clone()).collect()).await.map_err(|e| match crate::codes::of(&e) {
        "40001" | "42701" => conflict(format!("{}: {CONFLICT}", crate::codes::said(&e))),
        "42P01" => refused(404, "NoSuchTableException", crate::codes::said(&e)), // (dropped meanwhile)
        "0A000" => bad(crate::codes::said(&e)),
        _ => refused(500, "CommitStateUnknownException", crate::codes::said(&e)),
    })?;
    if out["moved"].is_string() {
        return Err(conflict(format!("its metadata moved meanwhile: {CONFLICT}")));
    }
    if out["duplicate"] == true {
        // (another run of the same commits landed first: the tables as they are)
        let mut now = vec![];
        for r in &ready {
            let meta = app.lake.cat.meta(&crate::store::table_key(&r.pointer.table)).await.map_err(failed)?.ok_or_else(|| bad(format!("no table {}", r.pointer.table)))?;
            now.push(loaded(&app.lake, &r.pointer.table, &meta).await.map_err(failed)?);
        }
        return Ok(now);
    }
    // (answered once this node reads each pointer moved on from where the commit read it, as the published path waits,
    // `published`: an engine's next load through this node finds its commit, or a later one on top of it; ten seconds at most)
    for r in &ready {
        for _ in 0..200 {
            let here = app.lake.cat.meta(&crate::store::table_key(&r.pointer.table)).await.ok().flatten();
            if here.as_ref().and_then(|m| m.ext.as_ref()).and_then(|e| e.urls.first()).is_some_and(|now| *now != r.pointer.from) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    Ok(ready.into_iter().map(|r| answer(&r.at, r.next)).collect())
}

/// One own table's commit through the door, moved by the leader: its answer, the table as the commit left it.
#[cfg(feature = "doors")]
pub(crate) async fn commit(app: &crate::app::App, name: &str, meta: &TableMeta, asked: &Value, who: &crate::auth::Principal) -> Result<Value, Refusal> {
    match prepare(&app.lake, name, meta, asked, None, who).await? {
        Prepared::Done(now) | Prepared::Unchanged(now) => Ok(now),
        Prepared::Ready(r) => Ok(moved(app, vec![r]).await?.remove(0)),
    }
}

/// Columns added to own table `name` (`columns`: each a name and its Arrow type's text, as `iceberg::primitive` takes it:
/// `Utf8`, `Int64`), at the end of its schema: its next metadata with the schema that adds them, its name mapping naming them
/// when it has one (as PyIceberg's and Java's own add-column do: an engine's file with no field ids is read by name), and the
/// record's columns, in one commit with the pointer's move under the leader's lock, all or none. The one way an own table
/// gains a column: the door's `add-schema` takes the same path (`prepare`, `moved`), and SQL's `ALTER TABLE … ADD COLUMN`
/// calls this later (step 9, piece 4). `job` once: run again, it answers as it is.
#[cfg_attr(not(test), allow(dead_code))] // (its tests call it now; SQL's ALTER TABLE … ADD COLUMN next, step 9 piece 4)
pub(crate) async fn add_columns(app: &crate::app::App, name: &str, columns: &[(String, String)], job: &str, who: &crate::auth::Principal) -> anyhow::Result<Value> {
    let lake = &app.lake;
    let meta = lake.cat.meta(&crate::store::table_key(name)).await?.ok_or_else(|| anyhow::anyhow!("no table {name}"))?;
    let (_, current) = self::current(lake, name, &meta).await?;
    let (schema, _) = crate::read_iceberg::schema_of(&current)?;
    let mut fields = schema["fields"].as_array().cloned().unwrap_or_default();
    let mut id = current["last-column-id"].as_i64().unwrap_or(0);
    let mut mapping: Option<Vec<Value>> = current["properties"][NAME_MAPPING].as_str().map(|m| serde_json::from_str(m)).transpose()?;
    for (column, arrow_type) in columns {
        let t = crate::iceberg::primitive(arrow_type).ok_or_else(|| crate::codes::coded("0A000", format!("{name}: column {column} of type {arrow_type}: an own table gains a column of one of Iceberg's primitive types in 1.0")))?;
        id += 1;
        fields.push(json!({"id": id, "name": column, "required": false, "type": t}));
        if let Some(m) = &mut mapping {
            m.push(json!({"field-id": id, "names": [column]}));
        }
    }
    let mut added = schema.clone();
    added["fields"] = json!(fields);
    added["schema-id"] = json!(-1);
    let mut updates = vec![json!({"action": "add-schema", "schema": added}), json!({"action": "set-current-schema", "schema-id": -1})];
    if let Some(m) = mapping {
        updates.push(json!({"action": "set-properties", "updates": {NAME_MAPPING: Value::Array(m).to_string()}}));
    }
    let asked = json!({
        "requirements": [{"type": "assert-current-schema-id", "current-schema-id": current["current-schema-id"]}, {"type": "assert-last-assigned-field-id", "last-assigned-field-id": current["last-column-id"]}],
        "updates": updates,
    });
    // (the door's refusal as SQL's: a 409 is a statement to run again, a 403 a right missing)
    let said = |(status, body): Refusal| crate::codes::coded(match status.as_u16() { 409 => "40001", 403 => "42501", 400 => "0A000", _ => "XX000" }, body["error"]["message"].as_str().unwrap_or_default().to_string());
    match prepare(lake, name, &meta, &asked, Some(job), who).await.map_err(said)? {
        Prepared::Done(now) | Prepared::Unchanged(now) => Ok(now),
        Prepared::Ready(r) => Ok(moved(app, vec![r]).await.map_err(said)?.remove(0)),
    }
}

/// A commit's job, once (`write::recorded`): `job` when its caller has one (`rest:{uuid}:job:{job}`, kept as that job is), else
/// its last snapshot's id (an engine's retry sends the same one), else what it asks on the metadata it read, `at` (a schema's
/// or the properties' change: the same request again on the same table is the same change; sent again once the table moved
/// on, it is another), under the table's uuid. An engine's two are kept for the retry window (`store::kept_ms`).
fn job_of(meta: &Value, at: &str, asked: &Value, updates: &[Value], job: Option<&str>) -> String {
    let uuid = meta["table-uuid"].as_str().unwrap_or_default();
    if let Some(job) = job {
        return format!("rest:{uuid}:job:{job}");
    }
    match updates.iter().rev().find(|u| u["action"] == "add-snapshot").and_then(|u| u["snapshot"]["snapshot-id"].as_i64()) {
        Some(id) => format!("rest:{uuid}:{id}"),
        None => format!("rest:{uuid}:{}", &crate::text::hex(&crate::text::sha256(format!("{at}\n{asked}").as_bytes()))[..32]),
    }
}

/// A snapshot's statistics as an engine commits them (`set-statistics`: Trino's, in a second commit after its INSERT; L1 N11): a file in
/// the table's `metadata/`, which its upkeep keeps while the snapshot is kept and lets go with it (`read_iceberg::upkeep`), of a snapshot
/// the table has or the commit adds. Refused by name (400) otherwise. `remove-statistics` takes a snapshot's out, if it has one.
fn statistics(lake: &Lake, name: &str, folder: &str, current: &Value, updates: &[Value]) -> Result<(), Refusal> {
    let metadata = format!("{folder}metadata/");
    let had = |id: i64| current["snapshots"].as_array().into_iter().flatten().any(|s| s["snapshot-id"].as_i64() == Some(id));
    let adds = |id: i64| updates.iter().any(|u| u["action"] == "add-snapshot" && u["snapshot"]["snapshot-id"].as_i64() == Some(id));
    for u in updates.iter().filter(|u| u["action"] == "set-statistics") {
        let st = &u["statistics"];
        let path = st["statistics-path"].as_str().unwrap_or_default();
        let inside = lake.inside(path).is_some_and(|p| p.starts_with(&metadata) && !p.split('/').any(|part| part == ".." || part == "."));
        if !inside {
            return Err(bad(format!("{name}: set-statistics: its file {path} isn't in the table's metadata/: an own table's files are in its folder")));
        }
        let id = st["snapshot-id"].as_i64();
        if !id.is_some_and(|i| had(i) || adds(i)) || u["snapshot-id"].as_i64().is_some_and(|i| Some(i) != id) {
            return Err(bad(format!("{name}: set-statistics of snapshot {}: not a snapshot the table has", st["snapshot-id"])));
        }
    }
    Ok(())
}

/// Is every update one an own table takes, in an order it takes? Each other is refused naming why (400): what does it in
/// Pondra, or that 1.0 doesn't. Main is set only to the last snapshot the commit adds (no staged snapshot, no rollback); a
/// schema added is made current; properties Pondra writes stay its own.
fn taken(name: &str, updates: &[Value]) -> Result<(), Refusal> {
    let no = |why: String| Err(bad(format!("{name}: {why}")));
    for u in updates {
        let why = match u["action"].as_str().unwrap_or_default() {
            "set-snapshot-ref" if u["ref-name"] == "main" && u["type"] == "branch" => continue,
            "set-snapshot-ref" | "remove-snapshot-ref" => return Err(bad(crate::iceberg::main_alone(name, &u["ref-name"]))),
            "remove-snapshots" => "an expiry of its snapshots: Pondra lets an own table's past go itself, as the lake's retention passes".into(),
            "add-spec" | "set-default-spec" | "remove-partition-specs" => "a change of its partitioning: an own table keeps the PARTITION BY it was made with, in 1.0".into(),
            "add-sort-order" | "set-default-sort-order" => "a change of its sort order: not in 1.0".into(),
            "set-location" => "a move of its location: an own table's folder is its lake's".into(),
            "upgrade-format-version" => "a change of its format version: own tables are Iceberg v2 in 1.0".into(),
            "assign-uuid" => "a new uuid: an own table keeps the one it was made with".into(),
            "remove-schemas" => "schemas taken out: not in 1.0".into(),
            "set-properties" | "remove-properties" => {
                let keys: Vec<&str> = properties(u).collect();
                if let Some(k) = keys.iter().find(|k| crate::iceberg::pondras_property(k)) {
                    format!("property {k} is Pondra's own")
                } else if let Some(k) = keys.iter().find(|k| WRITE_PATHS.contains(*k)) {
                    format!("property {k}: an own table's files are in its folder, its lake's")
                } else if keys.contains(&"format-version") {
                    "property format-version: an own table's format version is its metadata's (upgrade-format-version), v2 in 1.0".into()
                } else if u["action"] == "remove-properties" && keys.contains(&NAME_MAPPING) {
                    format!("property {NAME_MAPPING} taken out: the table's files that carry no field ids are read by it")
                } else {
                    continue;
                }
            }
            a if TAKEN.contains(&a) => continue,
            a => format!("{a}: not an update an own table takes in 1.0"),
        };
        return no(why);
    }
    // (main moves along the snapshots the commit adds, in their order, to its last: PyIceberg's overwrite adds a delete's
    // snapshot and an append's, each made main)
    let added: Vec<i64> = updates.iter().filter(|u| u["action"] == "add-snapshot").filter_map(|u| u["snapshot"]["snapshot-id"].as_i64()).collect();
    let main: Vec<Option<usize>> = updates.iter().filter(|u| u["action"] == "set-snapshot-ref").map(|m| added.iter().position(|a| m["snapshot-id"].as_i64() == Some(*a))).collect();
    let along = main.windows(2).all(|w| w[0] < w[1]) && main.iter().all(Option::is_some);
    match (added.len(), main.last()) {
        (0, None) => {}
        (n, Some(Some(last))) if along && *last == n - 1 => {}
        (_, None) => return no("a snapshot not made main (staged): not taken".into()),
        (0, Some(_)) => return no(format!("main set back to snapshot {}: a rollback of an own table isn't in 1.0", updates.iter().rev().find(|u| u["action"] == "set-snapshot-ref").map_or(Value::Null, |m| m["snapshot-id"].clone()))),
        _ => return no("main set to a snapshot other than the commit's, in their order to its last: not taken".into()),
    }
    let schemas = updates.iter().filter(|u| u["action"] == "add-schema").count();
    let current: Vec<&Value> = updates.iter().filter(|u| u["action"] == "set-current-schema").collect();
    match (schemas, current.as_slice()) {
        (0, []) => Ok(()),
        (1, [c]) if c["schema-id"].as_i64() == Some(-1) || updates.iter().any(|u| u["action"] == "add-schema" && u["schema"]["schema-id"] == c["schema-id"]) => Ok(()),
        (0, [_]) => no("a schema made current again: not in 1.0, where an own table's schema only gains columns".into()),
        (1, []) => no("a schema added but not made current: not taken".into()),
        _ => no("more than one schema in a commit: commit each alone".into()),
    }
}

/// The properties that would have an engine write a table's files elsewhere: an own table's are in its folder.
const WRITE_PATHS: &[&str] = &["write.data.path", "write.metadata.path", "write.object-storage.path", "write.folder-storage.path"];

/// The name mapping an engine reads files without field ids by (an engine's `add_files`): set as engines update it, never
/// taken out.
const NAME_MAPPING: &str = "schema.name-mapping.default";

/// The keys a set-properties or remove-properties update names.
fn properties(u: &Value) -> impl Iterator<Item = &str> {
    let set = u["updates"].as_object().into_iter().flat_map(|m| m.keys().map(String::as_str));
    set.chain(u["removals"].as_array().into_iter().flatten().filter_map(Value::as_str))
}

/// The columns a commit's `add-schema` adds (each a name and the type its record gives it): its schema keeps every field of
/// the current one as it is (id, name, type, required), in order, and adds optional fields after them, ids above the table's
/// last, names the record doesn't have. Anything else (a field dropped, renamed, retyped, moved or made required, the
/// identifier fields changed) is refused naming what is taken.
fn schema_added(name: &str, meta: &Value, schema: &Value, record: &TableMeta) -> Result<Vec<(String, String)>, Refusal> {
    let only = || bad(format!("{name}: a schema change of an own table adds columns at the end, optional, in 1.0: a column dropped, renamed, retyped, moved or made required isn't taken"));
    let (now, _) = crate::read_iceberg::schema_of(meta).map_err(failed)?;
    let (old, new) = (now["fields"].as_array().cloned().unwrap_or_default(), schema["fields"].as_array().cloned().unwrap_or_default());
    let same = |a: &Value, b: &Value| ["id", "name", "type", "required"].iter().all(|k| a[*k] == b[*k]);
    let ids = |s: &Value| s["identifier-field-ids"].as_array().cloned().unwrap_or_default();
    if new.len() < old.len() || old.iter().zip(&new).any(|(a, b)| !same(a, b)) || ids(&now) != ids(schema) {
        return Err(only());
    }
    // (each field id once in the schema, nested ones too: a reader indexes its fields by them)
    let mut seen = HashSet::new();
    if let Some(id) = crate::read_iceberg::field_ids(&schema["fields"]).into_iter().find(|id| !seen.insert(*id)) {
        return Err(bad(format!("{name}: field id {id} is given twice in the schema")));
    }
    let last = meta["last-column-id"].as_i64().unwrap_or(0);
    let names: HashSet<String> = record.live().map(|(_, n, _)| n.to_string()).collect();
    let (mut added, mut out) = (HashSet::new(), vec![]);
    for f in &new[old.len()..] {
        let column = f["name"].as_str().ok_or_else(only)?;
        if f["required"] == true {
            return Err(bad(format!("{name}: column {column} is added required: a column added to rows already written is optional")));
        }
        if f["id"].as_i64().is_none() || lowest_id(f) <= last {
            return Err(bad(format!("{name}: column {column}'s field ids must be above the table's last ({last})")));
        }
        if crate::text::NAMES.contains(&column) || column == "_old_version" {
            return Err(bad(format!("{name}: column {column}: {} and _old_version are system columns, every table has them", crate::text::NAMES.join(", "))));
        }
        if !added.insert(column) {
            return Err(bad(format!("{name}: column {column} is added twice")));
        }
        if names.contains(column) {
            return Err(conflict(format!("{name} has a column {column}: {CONFLICT}"))); // (SQL's ADD COLUMN came first)
        }
        let one = json!({"current-schema-id": 0, "schemas": [{"type": "struct", "schema-id": 0, "fields": [f]}]});
        let (_, typed) = crate::read_iceberg::schema_of(&one).map_err(|e| bad(format!("{name}: column {column}: {}", crate::codes::said(&e))))?;
        out.push((column.to_string(), crate::answer::type_name(&typed[0].2)));
    }
    Ok(out)
}

/// The lowest field id a field holds, its nested ones too (`read_iceberg::field_ids`).
fn lowest_id(f: &Value) -> i64 { crate::read_iceberg::field_ids(&json!([f])).into_iter().min().unwrap_or(0) }

/// Each snapshot a commit adds, read and verified, not trusted: it follows the one before (main's, then the commit's own),
/// with the next sequence number, a time within a minute of the catalog's clock and after the table's last snapshot's, and a
/// schema the table has; its manifest list and the manifests it adds are in the table's `metadata/`, the files they name in
/// its folder (an engine can't make another table's files this one's rows), Parquet data files and position deletes
/// (equality deletes and deletion vectors refused by name). An EXISTING entry of a manifest it adds (a manifest merged) is
/// one the snapshot before has live, field for field (`entry_of`), else refused: the readers apply every entry not deleted.
/// Whether any of them changes the rows already there (a file taken out, a delete file added or taken out, a manifest of
/// the one before let go of without its files carried): DELETE then, beside the INSERT every commit asks. Its summary's
/// `operation` isn't read for that.
async fn verified(lake: &Lake, name: &str, folder: &str, meta: &Value, snapshots: &[&Value], schemas: &HashSet<i64>, unchecked: Option<&str>) -> Result<bool, Refusal> {
    let known: HashSet<i64> = meta["snapshots"].as_array().into_iter().flatten().filter_map(|s| s["snapshot-id"].as_i64()).collect();
    let (mut parent, mut seq) = (main_of(meta), meta["last-sequence-number"].as_i64().unwrap_or(0));
    let mut parent_list = match parent {
        Some(id) => meta["snapshots"].as_array().into_iter().flatten().find(|s| s["snapshot-id"].as_i64() == Some(id)).map(|s| s["manifest-list"].clone()),
        None => None,
    };
    let mut last_ms = meta["snapshot-log"].as_array().and_then(|l| l.last()).and_then(|e| e["timestamp-ms"].as_i64()).unwrap_or(i64::MIN);
    let metadata = format!("{folder}metadata/");
    let mut changes = false;
    for s in snapshots {
        let id = s["snapshot-id"].as_i64().ok_or_else(|| bad(format!("{name}: a snapshot without its snapshot-id")))?;
        if known.contains(&id) {
            return Err(bad(format!("{name}: snapshot {id} is the table's already")));
        }
        seq += 1;
        if s["parent-snapshot-id"].as_i64() != parent {
            return Err(conflict(format!("snapshot {id} doesn't follow the table's main ({}): {CONFLICT}", parent.map_or("none".into(), |p| p.to_string()))));
        }
        if s["sequence-number"].as_i64() != Some(seq) {
            return Err(bad(format!("{name}: snapshot {id}'s sequence number {} isn't the one after its parent's, {seq}", s["sequence-number"]))); // (malformed: sent again, the same)
        }
        // (Iceberg's readers refuse a snapshot log out of order by more than a minute, and so a table whose snapshot is ahead of
        // the next one Pondra writes: a writer's clock a minute off is refused here)
        let ms = s["timestamp-ms"].as_i64().ok_or_else(|| bad(format!("{name}: snapshot {id} without its timestamp-ms")))?;
        if ms > crate::log::now_ms() as i64 + MINUTE_MS || ms < last_ms.saturating_sub(MINUTE_MS) {
            return Err(bad(format!("{name}: snapshot {id}'s timestamp-ms {ms} is more than a minute off: ahead of the catalog's clock, or before the table's last snapshot")));
        }
        last_ms = last_ms.max(ms);
        if s["schema-id"].as_i64().is_some_and(|k| !schemas.contains(&k)) {
            return Err(conflict(format!("snapshot {id}'s schema {}: {CONFLICT}", s["schema-id"])));
        }
        if let Some(k) = s["summary"].as_object().into_iter().flat_map(|m| m.keys()).find(|k| k.starts_with("pondra.")) {
            return Err(bad(format!("{name}: snapshot {id}'s summary names {k}, which is Pondra's own")));
        }
        let list = inside(lake, name, &s["manifest-list"], &metadata)?;
        // (the snapshot before's list, its records by manifest: a manifest kept from it is listed as it lists it. Manifests
        // and files are keyed by their path in the lake, as `Lake::inside` reads a URI: `file:/…` and `file:///…`, `s3a://`
        // and `s3://` name one object, L1 S1)
        let mut before: HashMap<String, Value> = HashMap::new();
        if let Some(l) = &parent_list {
            for m in records_at(lake, inside(lake, name, l, &metadata)?).await? {
                before.insert(inside(lake, name, &m["manifest_path"], &metadata)?, m);
            }
        }
        // (the live entries of the snapshot before, by file, and the manifest each is in: read once a snapshot, when a file
        // it adds, carries or lets go of asks, its manifests from the lake's cache, `read_iceberg::own_manifest`. A file a
        // copy-on-write delete took out earlier isn't in it, so adding that one again is taken: an INSERT of rows that were in
        // the table, which a user who may INSERT may do anyway, where catching it would read every snapshot's manifests on each
        // commit. Past 1.0, if ever)
        let mut live: Option<HashMap<String, (Value, String)>> = None;
        let manifests = records_at(lake, list).await?;
        let (mut kept, mut carried, mut listed) = (HashSet::new(), HashSet::new(), HashSet::new());
        let keeps: HashSet<String> = manifests.iter().filter(|m| m["added_snapshot_id"].as_i64() != Some(id)).filter_map(|m| lake.inside(m["manifest_path"].as_str()?)).collect();
        for m in &manifests {
            let uri = m["manifest_path"].as_str().unwrap_or_default();
            let path = inside(lake, name, &m["manifest_path"], &metadata)?;
            if !kept.insert(path.clone()) {
                return Err(bad(format!("{name}: snapshot {id} lists {uri} twice")));
            }
            if m["added_snapshot_id"].as_i64() != Some(id) {
                // (a reader takes a manifest's spec, and an entry's sequence numbers left out, from its list's record: a kept
                // manifest listed otherwise than main lists it would change what its files are, a delete's reach above all)
                match before.get(&path) {
                    None => return Err(bad(format!("{name}: snapshot {id} lists {uri}, a manifest neither it nor the snapshot before it adds"))),
                    Some(was) if LISTED.iter().any(|k| m[*k] != was[*k]) => {
                        return Err(bad(format!("{name}: snapshot {id} lists {uri} otherwise than the snapshot before it does (its sequence numbers, spec, counts or partitions)")));
                    }
                    Some(_) => continue,
                }
            }
            // (a manifest the snapshot adds: a new one, at its sequence number, in the table's spec, its content and counts
            // its entries')
            if before.contains_key(&path) {
                return Err(bad(format!("{name}: snapshot {id} lists {uri} as its own, a manifest the snapshot before it has")));
            }
            if m["sequence_number"].as_i64() != Some(seq) {
                return Err(bad(format!("{name}: snapshot {id} lists {uri} at sequence number {}, not its own {seq}", m["sequence_number"])));
            }
            if m["partition_spec_id"].as_i64() != Some(meta["default-spec-id"].as_i64().unwrap_or(0)) {
                return Err(bad(format!("{name}: snapshot {id} lists {uri} in spec {}, not the table's {}", m["partition_spec_id"], meta["default-spec-id"])));
            }
            let entries = records_at(lake, path).await?;
            let (mut counts, mut lowest) = ([0i64; 6], i64::MAX); // (added, existing, deleted entries; their rows. The live ones' lowest sequence number)
            for e in &entries {
                let k = match e["status"].as_i64() { Some(1) => 0, Some(0) => 1, _ => 2 };
                counts[k] += 1;
                counts[k + 3] += e["data_file"]["record_count"].as_i64().unwrap_or(0);
                if k < 2 {
                    lowest = lowest.min(e["sequence_number"].as_i64().unwrap_or(seq));
                }
                // (a file the snapshot adds is at its sequence number: left out, as engines write it, or given so)
                if k == 0 && ["sequence_number", "file_sequence_number"].iter().any(|n| e[*n].as_i64().is_some_and(|n| n != seq)) {
                    return Err(bad(format!("{name}: snapshot {id} adds {} at another sequence number than its own, {seq}", e["data_file"]["file_path"])));
                }
                if e["data_file"]["content"].as_i64().unwrap_or(0).min(1) != m["content"].as_i64().unwrap_or(0) {
                    return Err(bad(format!("{name}: {uri} lists {} in a manifest of the other content (data, or deletes)", e["data_file"]["file_path"])));
                }
            }
            for e in entries {
                let d = &e["data_file"];
                let (content, status) = (d["content"].as_i64().unwrap_or(0), e["status"].as_i64().unwrap_or(-1));
                let file_at = inside(lake, name, &d["file_path"], folder)?;
                crate::read_iceberg::file_taken(name, d).map_err(bad)?;
                let file = d["file_path"].as_str().unwrap_or_default();
                // (each file once among what the snapshot lists live: twice, its rows would be read twice)
                if status != 2 && !listed.insert(file_at.clone()) {
                    return Err(bad(format!("{name}: snapshot {id} lists {file} twice")));
                }
                if live.is_none() && status != 2 {
                    live = Some(live_entries(lake, &before).await?);
                }
                let was = live.as_ref().and_then(|l| l.get(&file_at));
                match status {
                    // (a file it adds is a new one: one the table has would be read twice)
                    1 if was.is_some() => return Err(bad(format!("{name}: snapshot {id} adds {file}, a file the table has already"))),
                    // (a file's rows are no check of the table's values: where the table has rules a file can't vouch for, SQL's INSERT
                    // writes them, and checks each row)
                    1 if content == 0 => {
                        if let Some(why) = unchecked {
                            return Err(bad(format!("{name}: snapshot {id} adds {file}, and {why}: no file says its rows keep that, so write them with SQL's INSERT (through Pondra's Postgres port, Flight or an engine's JDBC), which checks each row")));
                        }
                    }
                    0 => {
                        // (a file of the table's carried into a manifest merged: the one the snapshot before has, as it has it,
                        // out of a manifest the snapshot doesn't keep, else it is listed twice)
                        match was {
                            Some((entry, _)) if *entry != entry_of(&e, m) => None,
                            Some((_, from)) if keeps.contains(from) => return Err(bad(format!("{name}: snapshot {id} lists {file} as existing in a manifest of its own, and keeps main's manifest that lists it: twice"))),
                            other => other,
                        }
                        .ok_or_else(|| bad(format!("{name}: snapshot {id} lists {file} as existing, which isn't a file of the table's as its main has it")))?;
                        carried.insert(file_at);
                    }
                    1 | 2 => changes = true, // (a delete file added, or a file taken out)
                    s => return Err(bad(format!("{name}: a manifest entry of status {s}: Iceberg's are 0 (existing), 1 (added) and 2 (deleted)"))),
                }
            }
            let stated = |ks: &[&str]| ks.iter().find_map(|k| m[*k].as_i64());
            let said = [stated(&["added_files_count", "added_data_files_count"]), stated(&["existing_files_count", "existing_data_files_count"]), stated(&["deleted_files_count", "deleted_data_files_count"]),
                        stated(&["added_rows_count"]), stated(&["existing_rows_count"]), stated(&["deleted_rows_count"])];
            if said.iter().zip(counts).any(|(s, n)| s.is_some_and(|s| s != n)) || m["min_sequence_number"].as_i64().is_some_and(|min| min > lowest.min(seq)) {
                return Err(bad(format!("{name}: snapshot {id} lists {uri} with counts or a lowest sequence number its entries don't have")));
            }
        }
        // (a manifest of the snapshot before let go of: its live files must be carried in a manifest this one adds, else rows
        // go. A carried file is the snapshot before's own entry, field for field, so its path names it)
        if !changes && before.keys().any(|m| !kept.contains(m)) {
            if live.is_none() {
                live = Some(live_entries(lake, &before).await?);
            }
            changes = live.as_ref().is_some_and(|l| l.iter().any(|(file, (_, from))| !kept.contains(from) && !carried.contains(file)));
        }
        parent = Some(id);
        parent_list = Some(s["manifest-list"].clone());
    }
    Ok(changes)
}

/// What a manifest list says of a manifest that readers go by (its spec; its sequence numbers, which its entries left out
/// take; its counts, by which a reader skips it; its partitions' bounds, by which one prunes it): a manifest a snapshot keeps
/// from the one before is listed with all of them as that one lists it.
const LISTED: &[&str] = &["manifest_length", "partition_spec_id", "content", "sequence_number", "min_sequence_number", "added_snapshot_id", "added_files_count", "added_data_files_count",
                          "existing_files_count", "existing_data_files_count", "deleted_files_count", "deleted_data_files_count", "added_rows_count", "existing_rows_count", "deleted_rows_count", "partitions"];

/// A minute, in ms: how far a snapshot's time may be off (Iceberg's readers allow its log a minute out of order).
const MINUTE_MS: i64 = 60_000;

/// The most bytes of a manifest list or a manifest read (64 MB): one bigger is refused, so a commit can't fill the node.
const MANIFEST_MAX: u64 = 64 << 20;

/// `uri` as a path in the lake under `under` (the table's folder, or its `metadata/`), else refused naming which.
fn inside(lake: &Lake, name: &str, uri: &Value, under: &str) -> Result<String, Refusal> {
    let uri = uri.as_str().unwrap_or_default();
    lake.inside(uri).filter(|p| p.starts_with(under) && !crate::lake_files::leaves(p)).ok_or_else(|| bad(format!("{name}: {uri} isn't in its folder's {}", if under.ends_with("metadata/") { "metadata/" } else { "files" })))
}

/// The records of the Avro file at `path` (a manifest list, a manifest), MANIFEST_MAX bytes at most.
async fn records_at(lake: &Lake, path: String) -> Result<Vec<Value>, Refusal> {
    // (one GET, its size checked before its body is read: one over the cap is refused before a byte of it is, and no other
    // object put between a HEAD and the read is read in its place, L1 S3)
    use object_store::ObjectStoreExt as _;
    let (store, at) = lake.reader(&path).map_err(failed)?;
    let got = store.get(&at).await.map_err(|e| bad(format!("{path}: {e}")))?;
    if got.meta.size > MANIFEST_MAX {
        return Err(bad(format!("{path}: {} bytes, over the {} MB a manifest of an own table's commit may be", got.meta.size, MANIFEST_MAX >> 20)));
    }
    let bytes = got.bytes().await.map_err(|e| bad(format!("{path}: {e}")))?;
    crate::avro::records(&bytes).map_err(|e| bad(format!("{path}: {}", crate::codes::said(&e))))
}

/// The live entries (not deleted) of the manifests the snapshot before lists (`before`, its list's records by manifest path,
/// checked in the table's `metadata/` as they were read), by file path in the lake, each as `entry_of` says it, with the
/// manifest it is in. Read with the lake's own client, from its cache (`read_iceberg::own_manifest`).
async fn live_entries(lake: &Lake, before: &HashMap<String, Value>) -> Result<HashMap<String, (Value, String)>, Refusal> {
    let mut out = HashMap::new();
    for (path, m) in before {
        for e in crate::read_iceberg::own_manifest(lake, path).await.map_err(failed)?.iter() {
            let file = e["data_file"]["file_path"].as_str().unwrap_or_default();
            if e["status"].as_i64() != Some(2) {
                out.insert(lake.inside(file).unwrap_or_else(|| file.to_string()), (entry_of(e, m), path.clone()));
            }
        }
    }
    Ok(out)
}

/// What manifest entry `e` (of the manifest `m` lists) says of its file: its path as written, its content, its sequence
/// numbers (an ADDED entry's left out are its manifest's), its partition, its rows and its bytes. An EXISTING entry carrying
/// a file into a manifest merged says it again, field for field: its path too, spelled as main spells it, since a reader
/// matches position deletes by the path as written (spelled another way, main's deletes of its rows would no longer apply,
/// L1 M3).
fn entry_of(e: &Value, m: &Value) -> Value {
    let d = &e["data_file"];
    let inherited = |k: &str| match (&e[k], e["status"].as_i64()) {
        (Value::Null, Some(1)) => m["sequence_number"].clone(),
        (n, _) => n.clone(),
    };
    json!([d["file_path"], d["content"].as_i64().unwrap_or(0), inherited("sequence_number"), inherited("file_sequence_number"), d["partition"], d["record_count"], d["file_size_in_bytes"]])
}

fn failed(e: anyhow::Error) -> Refusal { refused(500, "ServiceFailureException", crate::codes::said(&e)) }

#[cfg(test)]
mod tests {
    use serde_json::json;

    /// Field ids are found nested (a list's element, a map's key and value, a struct's fields), and a primitive's name ends
    /// the walk: the highest a schema holds (`read_iceberg::highest_id`), the lowest a field added holds (`lowest_id`).
    #[test]
    fn field_ids_are_found_nested_and_a_primitive_ends_the_walk() {
        let fields = json!([
            {"id": 1, "name": "a", "required": false, "type": "long"},
            {"id": 2, "name": "l", "required": false, "type": {"type": "list", "element-id": 5, "element": "string", "element-required": false}},
            {"id": 3, "name": "m", "required": false, "type": {"type": "map", "key-id": 6, "key": "string", "value-id": 7, "value-required": false,
                "value": {"type": "struct", "fields": [{"id": 8, "name": "x", "required": false, "type": "int"}]}}},
        ]);
        assert_eq!(crate::read_iceberg::highest_id(&fields), 8);
        assert_eq!(crate::read_iceberg::field_ids(&fields), [1, 2, 5, 3, 6, 7, 8], "every id, in order");
        let f = fields.as_array().unwrap();
        assert_eq!([super::lowest_id(&f[0]), super::lowest_id(&f[1]), super::lowest_id(&f[2])], [1, 2, 3]);
        assert_eq!(super::lowest_id(&json!({"id": 9, "name": "n", "type": {"type": "list", "element-id": 4, "element": "long"}})), 4);
    }

    /// An own table takes Parquet data files and deletes by position, whoever wrote them (a commit's snapshots, a registered table's:
    /// `read_iceberg::file_taken`, one rule); equality deletes, deletion vectors and other formats are refused by name.
    #[test]
    fn an_own_table_takes_parquet_files_and_deletes_by_position() {
        let taken = |content: i64, format: &str| crate::read_iceberg::file_taken("t", &json!({"content": content, "file_format": format, "file_path": "s3://b/l/data/t/data/x"}));
        assert_eq!((taken(0, "PARQUET"), taken(1, "parquet")), (Ok(()), Ok(())));
        assert!(taken(2, "PARQUET").unwrap_err().contains("an equality-delete file"));
        assert!(taken(1, "PUFFIN").unwrap_err().contains("a deletion vector"));
        assert!(taken(0, "ORC").unwrap_err().contains("a ORC file: an own table's are Parquet"));
    }

    /// Main moves along the snapshots a commit adds, in their order, to its last (PyIceberg's overwrite: a delete's snapshot
    /// and an append's, main moved to each): taken. Main left behind its last, moved back, not moved (staged), or set to a
    /// snapshot the commit doesn't add (a rollback): refused, by name.
    #[test]
    fn main_moves_along_a_commits_snapshots_in_order() {
        let snap = |id: i64| json!({"action": "add-snapshot", "snapshot": {"snapshot-id": id}});
        let main = |id: i64| json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": id});
        let said = |u: &[serde_json::Value]| super::taken("t", u).err().map(|(_, body)| body["error"]["message"].as_str().unwrap_or_default().to_string());
        assert_eq!(said(&[snap(1), main(1), snap(2), main(2)]), None);
        assert_eq!(said(&[snap(1), snap(2), main(2)]), None);
        assert_eq!(said(&[]), None);
        for (u, why) in [(vec![snap(1), snap(2), main(1)], "other than the commit's"), (vec![snap(1), snap(2), main(2), main(1)], "other than the commit's"), (vec![snap(1), snap(2)], "staged"), (vec![main(7)], "main set back to snapshot 7")] {
            let got = said(&u).unwrap_or_default();
            assert!(got.starts_with("t: ") && got.contains(why), "{u:?}: {got}");
        }
    }
}
