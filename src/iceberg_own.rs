//! An own Iceberg table (I9: `CREATE TABLE … USING iceberg`, whose entry's `ext` names its current metadata) through the
//! Iceberg REST door (I9 piece 10). A load answers the metadata the entry points at, as it is (`loaded`). A commit is checked
//! against that metadata (`requirements`), each update taken or refused by name (`taken`), each snapshot it adds read and
//! verified, not trusted (`verified`: its manifest list, its manifests and its files in the table's folder, Parquet, no
//! equality deletes, and what it does to the rows, for the rights it asks), a schema it adds held to columns added at the end
//! (`schema_added`); its next metadata is then written in the folder (`read_iceberg::next_metadata`, `commit_file`) and the
//! leader moves the pointer, the columns the schema adds going into the record in the same commit (`moved`). `add_columns` is
//! that commit of columns added, which SQL's `ALTER TABLE … ADD COLUMN` on an own table calls later (step 9, piece 4).

use crate::iceberg::{bad, conflict, refused, Refusal, CONFLICT};
use crate::store::{Lake, TableMeta};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// Is `meta` the record of a table this lake keeps in Iceberg (an own table)?
pub(crate) fn is_own(meta: &TableMeta) -> bool { meta.kept_by() == Some("iceberg") }

/// Table `name`'s record, if it is an own table's.
pub(crate) async fn own(lake: &Lake, name: &str) -> Option<std::sync::Arc<TableMeta>> { lake.table_meta_if(name).await.ok().flatten().filter(|m| is_own(m)) }

/// An own table's metadata pointer (lake-relative) and its folder (`data/{folder}/`), checked as a read checks them
/// (`table_formats::read_pointer`).
fn pointer_of<'a>(name: &str, meta: &'a TableMeta) -> anyhow::Result<(&'a str, String)> {
    let folder = format!("data/{}/", meta.folder(name));
    let pointer = meta.ext.as_ref().and_then(|s| s.urls.first()).ok_or_else(|| TableMeta::kept_elsewhere(name, "iceberg", "it names no metadata"))?;
    if !(pointer.starts_with(&format!("{folder}metadata/")) && pointer.ends_with(".metadata.json") && !crate::lake_files::leaves(pointer)) {
        return Err(TableMeta::kept_elsewhere(name, "iceberg", &format!("its metadata {pointer} isn't a metadata file in its folder")));
    }
    Ok((pointer, folder))
}

/// The metadata an own table's entry points at, and that file's full URL.
pub(crate) async fn current(lake: &Lake, name: &str, meta: &TableMeta) -> anyhow::Result<(String, Value)> {
    let (pointer, _) = pointer_of(name, meta)?;
    let bytes = lake.object(pointer).await?;
    Ok((lake.full(pointer), serde_json::from_slice(&bytes)?))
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

/// An own table's commit, prepared (`prepare`): ready for the leader, or in already (a retry after an answer that was lost:
/// the table as it is now).
pub(crate) enum Prepared {
    Ready(Ready),
    Done(Value),
}

/// The updates a commit to an own table may hold; any other is refused by name (`taken`).
const TAKEN: &[&str] = &["add-snapshot", "set-snapshot-ref", "add-schema", "set-current-schema", "set-properties", "remove-properties"];

/// The updates that change the table's definition, not its rows: DEFINE, as `ALTER TABLE` asks.
const DEFINES: &[&str] = &["add-schema", "set-current-schema", "set-properties", "remove-properties"];

/// One own table's commit (`asked`, a REST `CommitTableRequest`) on top of the metadata its entry `meta` points at: checked,
/// verified, its rights asked, and its next metadata written in its folder. Nothing is moved yet: the pointer is the
/// leader's (`moved`), with every other table of the same transaction's.
/// `job`: the commit's own, once (`add_columns`'); None, the request's (`job_of`). `who` asks it: its rights are asked.
pub(crate) async fn prepare(lake: &Lake, name: &str, meta: &TableMeta, asked: &Value, job: Option<&str>, who: &crate::auth::Principal) -> Result<Prepared, Refusal> {
    let (pointer, folder) = pointer_of(name, meta).map_err(|e| bad(crate::codes::said(&e)))?;
    let (at, current) = self::current(lake, name, meta).await.map_err(failed)?;
    let updates = asked["updates"].as_array().cloned().unwrap_or_default();
    let job = job_of(&current, &at, asked, &updates, job);
    if crate::write::recorded(lake, &job).await.map_err(failed)? {
        let now = lake.cat.meta(&crate::store::table_key(name)).await.map_err(failed)?.ok_or_else(|| bad(format!("no table {name}")))?;
        return Ok(Prepared::Done(loaded(lake, name, &now).await.map_err(failed)?)); // (its commit is in: answered as the table is)
    }
    requirements(name, &current, asked)?;
    // (a commit that changes nothing, as an expiry sends when no snapshot is old enough: Spark's has no update, PyIceberg's
    // removes none. Checked, and answered as the table is, nothing written: as the published path does, `iceberg_rest::update`)
    let nothing = |u: &Value| u["action"] == "remove-snapshots" && u["snapshot-ids"].as_array().is_none_or(|ids| ids.is_empty());
    if updates.iter().all(nothing) {
        return Ok(Prepared::Done(answer(&at, current)));
    }
    taken(name, &updates)?;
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
    let changes = verified(lake, name, &folder, &current, &snapshots, &schemas).await?;
    // (INSERT the door asked of every commit: `writer::may_commit`; rows taken out, or deleted, DELETE; the definition, DEFINE)
    let defines = updates.iter().any(|u| DEFINES.iter().any(|a| u["action"] == *a));
    for (asks, action) in [(changes, crate::rights::Action::Delete), (defines, crate::rights::Action::Define)] {
        if asks {
            crate::rights::may_via(Some(who), action, crate::rights::Object::Table(name), crate::rights::Via::Door).map_err(|e| refused(403, "ForbiddenException", crate::codes::said(&e)))?;
        }
    }
    let next = crate::read_iceberg::next_metadata(&current, &at, &updates, crate::log::now_ms() as i64).map_err(|e| bad(format!("{name}: {e}")))?;
    let written = crate::ext::in_kept_folder(folder, crate::read_iceberg::commit_file(lake, name, &at, &next, &who.scope)).await.map_err(failed)?;
    let to = written.ok_or_else(|| conflict(format!("{name}: another writer's metadata came first: {CONFLICT}")))?;
    let to_path = lake.inside(&to).ok_or_else(|| failed(anyhow::anyhow!("{name}: its metadata {to} isn't in the lake")))?;
    let pointer = crate::adopt::Pointer { table: name.to_string(), job, from: pointer.to_string(), to: to_path, columns };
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
    // (answered once this node reads each pointer where the leader moved it, as the published path waits, `published`: an
    // engine's next load through this node finds its commit; ten seconds at most)
    for r in &ready {
        for _ in 0..200 {
            let here = app.lake.cat.meta(&crate::store::table_key(&r.pointer.table)).await.ok().flatten();
            if here.as_ref().and_then(|m| m.ext.as_ref()).and_then(|e| e.urls.first()) == Some(&r.pointer.to) {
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
        Prepared::Done(now) => Ok(now),
        Prepared::Ready(r) => Ok(moved(app, vec![r]).await?.remove(0)),
    }
}

/// Columns added to own table `name` (`columns`: each a name and a SQL type), at the end of its schema: its next metadata
/// with the schema that adds them, and the record's columns, in one commit with the pointer's move under the leader's lock,
/// all or none. The one way an own table gains a column: the door's `add-schema` takes the same path (`prepare`, `moved`),
/// and SQL's `ALTER TABLE … ADD COLUMN` calls this later (step 9, piece 4). `job` once: run again, it answers as it is.
#[cfg_attr(not(test), allow(dead_code))] // (its tests call it now; SQL's ALTER TABLE … ADD COLUMN next, step 9 piece 4)
pub(crate) async fn add_columns(app: &crate::app::App, name: &str, columns: &[(String, String)], job: &str, who: &crate::auth::Principal) -> anyhow::Result<Value> {
    let lake = &app.lake;
    let meta = lake.cat.meta(&crate::store::table_key(name)).await?.ok_or_else(|| anyhow::anyhow!("no table {name}"))?;
    let (_, current) = self::current(lake, name, &meta).await?;
    let (schema, _) = crate::read_iceberg::schema_of(&current)?;
    let mut fields = schema["fields"].as_array().cloned().unwrap_or_default();
    let mut id = current["last-column-id"].as_i64().unwrap_or(0);
    for (column, sql_type) in columns {
        let t = crate::iceberg::primitive(sql_type).ok_or_else(|| crate::codes::coded("0A000", format!("{name}: column {column} of type {sql_type}: an own table gains a column of one of Iceberg's primitive types in 1.0")))?;
        id += 1;
        fields.push(json!({"id": id, "name": column, "required": false, "type": t}));
    }
    let mut added = schema.clone();
    added["fields"] = json!(fields);
    added["schema-id"] = json!(-1);
    let asked = json!({
        "requirements": [{"type": "assert-current-schema-id", "current-schema-id": current["current-schema-id"]}, {"type": "assert-last-assigned-field-id", "last-assigned-field-id": current["last-column-id"]}],
        "updates": [{"action": "add-schema", "schema": added}, {"action": "set-current-schema", "schema-id": -1}],
    });
    // (the door's refusal as SQL's: a 409 is a statement to run again, a 403 a right missing)
    let said = |(status, body): Refusal| crate::codes::coded(match status.as_u16() { 409 => "40001", 403 => "42501", 400 => "0A000", _ => "XX000" }, body["error"]["message"].as_str().unwrap_or_default().to_string());
    match prepare(lake, name, &meta, &asked, Some(job), who).await.map_err(said)? {
        Prepared::Done(now) => Ok(now),
        Prepared::Ready(r) => Ok(moved(app, vec![r]).await.map_err(said)?.remove(0)),
    }
}

/// A commit's job, once (`write::recorded`): `job` when its caller has one, else its last snapshot's id (an engine's retry
/// sends the same one), else what it asks on the metadata it read, `at` (a schema's or the properties' change: the same
/// request again on the same table is the same change; sent again once the table moved on, it is another), under the
/// table's uuid.
fn job_of(meta: &Value, at: &str, asked: &Value, updates: &[Value], job: Option<&str>) -> String {
    let uuid = meta["table-uuid"].as_str().unwrap_or_default();
    if let Some(job) = job {
        return format!("rest:{uuid}:{job}");
    }
    match updates.iter().rev().find(|u| u["action"] == "add-snapshot").and_then(|u| u["snapshot"]["snapshot-id"].as_i64()) {
        Some(id) => format!("rest:{uuid}:{id}"),
        None => format!("rest:{uuid}:{}", &crate::text::hex(&crate::text::sha256(format!("{at}\n{asked}").as_bytes()))[..32]),
    }
}

/// Main's snapshot in `meta`, if it has one.
fn main_of(meta: &Value) -> Option<i64> { meta["refs"]["main"]["snapshot-id"].as_i64().or(meta["current-snapshot-id"].as_i64()).filter(|id| *id >= 0) }

/// A commit's requirements, each checked against the metadata its entry points at: one that no longer holds is 409, which an
/// engine retries on top of the table as it is now. Every kind Iceberg has but `assert-create` (the table is there) and a
/// ref other than main (an own table has main alone).
fn requirements(name: &str, meta: &Value, asked: &Value) -> Result<(), Refusal> {
    for r in asked["requirements"].as_array().into_iter().flatten() {
        let kind = r["type"].as_str().unwrap_or_default();
        let holds = match kind {
            "assert-create" => return Err(conflict(format!("{name} exists"))),
            "assert-table-uuid" => r["uuid"] == meta["table-uuid"],
            "assert-ref-snapshot-id" if r["ref"] == "main" => r["snapshot-id"].as_i64() == main_of(meta),
            "assert-ref-snapshot-id" => return Err(bad(format!("{name}: branch or tag {}: an own table has main alone in 1.0", r["ref"]))),
            "assert-current-schema-id" => r["current-schema-id"] == meta["current-schema-id"],
            "assert-last-assigned-field-id" => r["last-assigned-field-id"] == meta["last-column-id"],
            "assert-last-assigned-partition-id" => r["last-assigned-partition-id"] == meta["last-partition-id"],
            "assert-default-spec-id" => r["default-spec-id"] == meta["default-spec-id"],
            "assert-default-sort-order-id" => r["default-sort-order-id"] == meta["default-sort-order-id"],
            k => return Err(bad(format!("{name}: requirement {k}: not one Pondra checks"))),
        };
        if !holds {
            return Err(conflict(format!("{kind}: {CONFLICT}")));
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
            "set-snapshot-ref" | "remove-snapshot-ref" => format!("branch or tag {}: an own table has main alone in 1.0", u["ref-name"]),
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
async fn verified(lake: &Lake, name: &str, folder: &str, meta: &Value, snapshots: &[&Value], schemas: &HashSet<i64>) -> Result<bool, Refusal> {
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
        // (the snapshot before's list, its records by manifest: a manifest kept from it is listed as it lists it)
        let before: HashMap<String, Value> = match &parent_list {
            Some(l) => records_at(lake, inside(lake, name, l, &metadata)?).await?.into_iter().filter_map(|m| Some((m["manifest_path"].as_str()?.to_string(), m))).collect(),
            None => HashMap::new(),
        };
        // (the live entries of the snapshot before, read once, and only when an EXISTING entry or a manifest let go of asks)
        let mut live: Option<HashMap<String, Value>> = None;
        let manifests = records_at(lake, list).await?;
        let (mut kept, mut carried) = (HashSet::new(), HashSet::new());
        for m in &manifests {
            let uri = m["manifest_path"].as_str().unwrap_or_default();
            let path = inside(lake, name, &m["manifest_path"], &metadata)?;
            if !kept.insert(uri.to_string()) {
                return Err(bad(format!("{name}: snapshot {id} lists {uri} twice")));
            }
            if m["added_snapshot_id"].as_i64() != Some(id) {
                // (a reader takes a manifest's spec, and an entry's sequence numbers left out, from its list's record: a kept
                // manifest listed otherwise than main lists it would change what its files are, a delete's reach above all)
                match before.get(uri) {
                    None => return Err(bad(format!("{name}: snapshot {id} lists {uri}, a manifest neither it nor the snapshot before it adds"))),
                    Some(was) if LISTED.iter().any(|k| m[*k] != was[*k]) => {
                        return Err(bad(format!("{name}: snapshot {id} lists {uri} otherwise than the snapshot before it does (its sequence numbers, spec, counts or partitions)")));
                    }
                    Some(_) => continue,
                }
            }
            // (a manifest the snapshot adds: a new one, at its sequence number, in the table's spec, its content and counts
            // its entries')
            if before.contains_key(uri) {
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
                inside(lake, name, &d["file_path"], folder)?;
                let format = d["file_format"].as_str().unwrap_or_default().to_ascii_uppercase();
                match (content, format.as_str()) {
                    (0 | 1, "PARQUET") => {}
                    (1, "PUFFIN") => return Err(bad(format!("{name}: {}: a deletion vector, which Iceberg's format v3 has: an own table is v2 in 1.0, and takes deletes by position in Parquet", d["file_path"]))),
                    (2, _) => return Err(bad(format!("{name}: {}: an equality-delete file: an own table takes deletes by position (Spark writes those: write.delete.mode = merge-on-read), or its files rewritten (copy-on-write)", d["file_path"]))),
                    (_, f) => return Err(bad(format!("{name}: {}: a {f} file: an own table's are Parquet", d["file_path"]))),
                }
                match status {
                    1 if content == 0 => {}
                    0 => {
                        // (a file of the table's carried into a manifest merged: the one the snapshot before has, as it has it)
                        let file = d["file_path"].as_str().unwrap_or_default();
                        if live.is_none() {
                            live = Some(live_entries(lake, name, &metadata, parent_list.as_ref()).await?);
                        }
                        if live.as_ref().and_then(|l| l.get(file)) != Some(&entry_of(&e, m)) {
                            return Err(bad(format!("{name}: snapshot {id} lists {file} as existing, which isn't a file of the table's as its main has it")));
                        }
                        carried.insert(file.to_string());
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
        for gone in before.keys().filter(|m| !kept.contains(*m)) {
            if changes {
                break;
            }
            let path = inside(lake, name, &json!(gone), &metadata)?;
            changes = records_at(lake, path).await?.iter().filter(|e| e["status"].as_i64() != Some(2)).any(|e| !carried.contains(e["data_file"]["file_path"].as_str().unwrap_or_default()));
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
const MANIFEST_MAX: usize = 64 << 20;

/// `uri` as a path in the lake under `under` (the table's folder, or its `metadata/`), else refused naming which.
fn inside(lake: &Lake, name: &str, uri: &Value, under: &str) -> Result<String, Refusal> {
    let uri = uri.as_str().unwrap_or_default();
    lake.inside(uri).filter(|p| p.starts_with(under) && !crate::lake_files::leaves(p)).ok_or_else(|| bad(format!("{name}: {uri} isn't in its folder's {}", if under.ends_with("metadata/") { "metadata/" } else { "files" })))
}

/// The records of the Avro file at `path` (a manifest list, a manifest), MANIFEST_MAX bytes at most.
async fn records_at(lake: &Lake, path: String) -> Result<Vec<Value>, Refusal> {
    let bytes = lake.object(&path).await.map_err(|e| bad(format!("{path}: {}", crate::codes::said(&e))))?;
    if bytes.len() > MANIFEST_MAX {
        return Err(bad(format!("{path}: {} bytes, over the {} MB a manifest of an own table's commit may be", bytes.len(), MANIFEST_MAX >> 20)));
    }
    crate::avro::records(&bytes).map_err(|e| bad(format!("{path}: {}", crate::codes::said(&e))))
}

/// The live entries (not deleted) of the manifests in the manifest list `list` (none: a table with no snapshot), by file
/// path, each as `entry_of` says it.
async fn live_entries(lake: &Lake, name: &str, metadata: &str, list: Option<&Value>) -> Result<HashMap<String, Value>, Refusal> {
    let mut out = HashMap::new();
    let Some(list) = list else { return Ok(out) };
    for m in records_at(lake, inside(lake, name, list, metadata)?).await? {
        for e in records_at(lake, inside(lake, name, &m["manifest_path"], metadata)?).await? {
            if e["status"].as_i64() != Some(2) {
                out.insert(e["data_file"]["file_path"].as_str().unwrap_or_default().to_string(), entry_of(&e, &m));
            }
        }
    }
    Ok(out)
}

/// What manifest entry `e` (of the manifest `m` lists) says of its file: its content, its sequence numbers (an ADDED entry's
/// left out are its manifest's), its partition, its rows and its bytes. An EXISTING entry carrying a file into a manifest
/// merged says it again, field for field.
fn entry_of(e: &Value, m: &Value) -> Value {
    let d = &e["data_file"];
    let inherited = |k: &str| match (&e[k], e["status"].as_i64()) {
        (Value::Null, Some(1)) => m["sequence_number"].clone(),
        (n, _) => n.clone(),
    };
    json!([d["content"].as_i64().unwrap_or(0), inherited("sequence_number"), inherited("file_sequence_number"), d["partition"], d["record_count"], d["file_size_in_bytes"]])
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
