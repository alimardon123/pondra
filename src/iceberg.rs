//! Iceberg publishing (format v2), for tables with "iceberg" in `publish`: the same Parquet files
//! as the table, described under `data/{table}/metadata/` — a `v{N}.metadata.json` per change,
//! the manifest list and manifest it names (Avro, written here by hand: a few dozen bytes per
//! file), and `version-hint.text` naming the newest. Readers that take a table folder (DuckDB, a
//! Hadoop catalog) or a metadata file (PyIceberg, Polars, Trino's `register_table`) find it.
//!
//! As with Delta, it is derived from committed catalog state only. Version N is snapshot N and
//! sequence number N; a version an earlier attempt wrote but never recorded is skipped, never
//! rewritten. Pondra's Parquet files carry each column's Iceberg field id (`tier.rs`, `field_ids`);
//! files written before round 26 carry none, so the metadata also maps columns by name
//! (`schema.name-mapping.default`).
use pondra_base::sorts::Sorts;
use crate::outside::{columns, file_ranges, Column, Range};
use crate::outside::{publishable, state_key, Parts};
use crate::store::*;
use crate::write_iceberg::bound_bytes;
use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use object_store::{path::Path, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use crate::ledger::ByteLru;
use futures::TryStreamExt;

const HISTORY: usize = 100; // snapshots (and metadata files) kept

/// A snapshot's summary key for the version of ours its publish read (`outside::publish_named`'s `at`): the table as Pondra held
/// it then, which the snapshot showed up to a tier round behind. A rollback to the snapshot restores that version
/// (`rollback`; redesign step 14a). Kept with the snapshot, so it goes when the snapshot does.
pub(crate) const OURS: &str = "pondra.version";

/// The Iceberg metadata's records in the catalog (`records`).
/// Iceberg's metadata a table publishes: open-format files Pondra writes but never reads (`store::Published`).
pub fn metadata_file(path: &str) -> bool { path.contains("/metadata/") }

const STATE: &str = "i/";

pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: STATE, owner: "iceberg", holds: "a table's published Iceberg metadata (outside::state_key)" }];

/// What the Iceberg metadata says right now (kept in the catalog under `i/{table}`).
///
/// One Iceberg manifest per Pondra manifest: ours are immutable, so a sealed manifest's files are
/// written to Avro once and every later snapshot names that same object. Only the inline files'
/// manifest is rewritten, and it holds at most `INLINE` of them. So a snapshot of a table with a
/// million files costs one manifest, not a million entries (ADR-012).
#[derive(Serialize, Deserialize, Default, Clone)]
pub(crate) struct Published {
    /// Served from the table's record, not published (`derived`): kept nowhere.
    #[serde(skip)]
    derived: bool,
    /// The objects a version served from its record names, its past versions' too (`derive`): those the sweep keeps.
    #[serde(skip)]
    objects: Vec<String>,
    uuid: String,
    pub(crate) version: u64,
    manifests: BTreeMap<String, Avro>, // our manifest's path -> the Iceberg manifest written for it
    inline: Option<Avro>,              // the inline files' manifest
    inlined: BTreeMap<String, u64>,    // those files (path -> rows), to see when they change
    snapshots: Vec<(Value, String)>,   // kept, oldest first: (snapshot entry, its manifest list)
    dropped: Vec<(u64, Dropped)>,      // manifests no longer named (the version that let go of each), deleted once no kept snapshot names them
    #[serde(default)]
    shape: u64, // its schema's and layout's (a hash): a version is published when they change too
    /// The delete manifests: one per manifest of ours whose files have rows deleted by position,
    /// and the inline files' (`DataFile::deletes`: ADR-029 §4).
    #[serde(default)]
    deleting: BTreeMap<String, Avro>,
    #[serde(default)]
    inline_deleting: Option<Avro>,
    #[serde(default)]
    deleted: BTreeMap<String, u64>, // the inline files' deleted rows (path -> how many), to see when they change
    /// A manifest of ours, or the inline files (""), whose files were written under more than one spec
    /// (`TableMeta::specs`): the Iceberg manifests of the specs after its first, data and deletes, since one holds
    /// one spec's files.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    more: BTreeMap<String, Vec<Avro>>,
    /// The inline manifests' files (data and delete files, as named): the sequence number and
    /// snapshot that first published each. A version that lists one again lists it as existing,
    /// as it was added, so a writer that validates what was added since it read the table (Spark's
    /// serializable changes) sees only files that are new.
    #[serde(default)]
    since: BTreeMap<String, (u64, i64)>,
    /// The table's rows as of the last version (`TableMeta::came`, its last purge): a version
    /// whose files changed but not these only rewrote them.
    #[serde(default)]
    rows: (u64, u64),
    /// Where the table's folder was when its versions were published (`lake.full`): another place means the
    /// lake moved (`ALTER DATABASE … SET LOCATION`) or was copied, and every path they name is somewhere else.
    /// (Empty: published before this was kept, taken as here.)
    #[serde(default)]
    location: String,
    /// The oldest version the metadata lists (a sequence number): the last one that let go of a data file the version
    /// before it named. That file goes after --retain-secs (`TableMeta::discard`, `tier::expire`), so a snapshot from
    /// before it would fail on read; it isn't listed. The snapshots before it stay kept (`snapshots`, `HISTORY`) for
    /// the readers already reading them. (0: published before this was kept, or never let a file go.)
    #[serde(default)]
    listed_from: u64,
    /// The current version's metadata besides its snapshots (`frame`): its schema, layout and properties as its
    /// `v{N}.metadata.json` says them, so a load builds that version's metadata whatever the table has become since
    /// (`current`). (None: published before it was kept.)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    frame: Option<Value>,
    /// Its manifests say which columns of a file hold a NULL (`null_counts`): those written before did not, and are written
    /// again by the next round (`uncounted`).
    #[serde(default)]
    counted: bool,
}

/// A manifest no longer named (`Published::dropped`): its record, so a kept snapshot's manifest list is written again from
/// the state alone (`named_at`); or, let go of before the record was kept, its path.
#[derive(Serialize, Deserialize, Clone)]
#[serde(untagged)]
enum Dropped {
    Avro(Avro),
    Path(String),
}

impl Dropped {
    fn path(&self) -> &str {
        match self {
            Dropped::Avro(a) => &a.path,
            Dropped::Path(p) => p,
        }
    }
}

/// Where a version's manifest list and metadata are written (`PONDRA_ICEBERG_FILES`): `round`, by the round that
/// publishes it, for readers that read a table's files by its path (Snowflake, Athena, `iceberg_scan` of a folder); or
/// `asked`, when a client of the REST catalog first loads it (`written`), so a commit writes no list or metadata for
/// clients that plan their scans on the server (step 14d).
fn asked() -> bool { crate::env::text("PONDRA_ICEBERG_FILES").trim().eq_ignore_ascii_case("asked") }

/// The name of version `v`'s manifest list written on request (`asked`): its own, so every node writes the same object.
fn asked_list(dir: &str, v: u64) -> String { format!("{dir}/snap-{v}.avro") }

/// Is a kept snapshot's manifest `list` written on request (`asked_list`), rather than by its round?
fn on_request(snapshot: &Value, list: &str) -> bool { list.ends_with(&format!("/snap-{}.avro", snapshot["sequence-number"].as_u64().unwrap_or(0))) }

impl Published {
    /// Do the inline files (their paths and rows, and the rows deleted from them) differ from those its last version listed?
    fn inline_changed(&self, inline: &[DataFile]) -> bool {
        let (inlined, deleted) = inline_of(inline);
        self.inline.is_none() != inline.is_empty() || self.inlined != inlined || self.deleted != deleted
    }

    /// Its manifests, written before they counted NULLs (`counted`), as those of other files than the table's: the version
    /// that is published now writes each anew, its entries as they were added.
    fn uncounted(&mut self) {
        let other = |p: String| if p.is_empty() { p } else { p + "\0" };
        self.manifests = std::mem::take(&mut self.manifests).into_iter().map(|(p, a)| (other(p), a)).collect();
        self.deleting = std::mem::take(&mut self.deleting).into_iter().map(|(p, a)| (other(p), a)).collect();
        self.more = std::mem::take(&mut self.more).into_iter().map(|(p, a)| (other(p), a)).collect();
    }

    /// Was it published somewhere else than `here` (`location`)?
    fn moved(&self, here: &str) -> bool { !self.location.is_empty() && self.location.trim_end_matches('/') != here.trim_end_matches('/') }
}

/// Inline files as a version records them (`Published::inlined`, `deleted`).
fn inline_of(inline: &[DataFile]) -> (BTreeMap<String, u64>, BTreeMap<String, u64>) {
    (inline.iter().map(|f| (f.path.clone(), f.rows)).collect(), inline.iter().filter(|f| f.deleted > 0).map(|f| (f.path.clone(), f.deleted)).collect())
}

/// An Iceberg manifest this lake wrote.
#[derive(Serialize, Deserialize, Default, Clone)]
struct Avro {
    path: String,
    bytes: u64,
    files: u64,
    rows: u64,
    seq: u64, // the snapshot that added it; its entries carry this sequence number
    #[serde(default)]
    spec: i32, // its partition spec: 0 (none), or our spec's + 1 (`Layout::id_of`)
    #[serde(default)]
    content: i32, // 0: data files; 1: position-delete files
    /// Of its entries, those it added (the others it lists as they were added before), and their
    /// rows; the lowest sequence number among them; the snapshot that added it.
    #[serde(default)]
    added: Option<(u64, u64)>,
    #[serde(default)]
    min_seq: u64,
    #[serde(default)]
    id: i64,
}

/// A table's layout as Iceberg says it, for writers to follow (ADR-029 §6): its partition specs
/// (`partition_by`, read by `partition::Spec`: identity, year, month, day or hour of a time, bucket and
/// truncate, as Iceberg names them), its sort order (`cluster_by` on one column; two or more follow a Hilbert
/// curve, which Iceberg can't say), and its key as the schema's identifier fields (required, as Iceberg asks; a
/// key is NOT NULL). Our spec k (`TableMeta::spec`, and `specs` before it) is Iceberg's k + 1, since spec 0, no
/// partitions, is what manifests written before said, and is every spec's that publishes none.
pub struct Layout {
    partition: Option<Vec<Part>>, // the current spec's; None: unpartitioned, or a field Iceberg's records here can't hold (spec 0's files)
    sort: Option<usize>,
    keys: Vec<usize>,
    spec: u32,                                // ours, the current one's
    before: BTreeMap<u32, Option<Vec<Part>>>, // the specs before it (`TableMeta::specs`), as `partition`
}

/// A partition field as published: its column's place, the transform, the column's type, the field's name and its id.
struct Part {
    at: usize,
    transform: crate::partition::Transform,
    dt: DataType,
    name: String,
    id: u32,
}

impl Layout {
    pub fn of(meta: &TableMeta) -> Layout {
        use crate::partition::Transform;
        // (a column's place: its id - 1, so `all()[i]` is the column)
        let list = meta.column_list();
        let at = |c: &str| list.of_stored(c).map(|c| c.id as usize - 1);
        // Every spec's fields, oldest first, take ids from 1000 on; a field again (its column's, by the same transform) keeps
        // its id, as Iceberg asks, so the files of each spec read as one table (a column by its stored name, which a rename
        // leaves). A field's name is its column's and transform's, the field's place after it if another took it.
        let texts = meta.specs.iter().map(|(k, t)| (*k, Some(t.as_str()).filter(|t| !t.is_empty()))).chain([(meta.spec, meta.partition.as_deref())]);
        let mut known: Vec<(String, Transform)> = vec![];
        let specs: Vec<(u32, Option<Vec<(usize, Transform)>>)> = texts.map(|(k, text)| {
            let fields = text.and_then(|t| crate::partition::Spec::parse(t).ok()).map(|spec| {
                let mut mine: Vec<usize> = vec![];
                for f in spec.fields {
                    let j = (0..known.len()).find(|j| known[*j] == (f.column.clone(), f.transform.clone()) && !mine.contains(j)).unwrap_or_else(|| {
                        known.push((f.column, f.transform));
                        known.len() - 1
                    });
                    mine.push(j);
                }
                mine.into_iter().map(|j| (j, known[j].1.clone())).collect()
            });
            (k, fields)
        }).collect();
        let mut names: Vec<String> = vec![];
        for (j, (c, t)) in known.iter().enumerate() {
            let column = list.of_stored(c).map_or(c.as_str(), |c| c.name.as_str());
            let name = match t {
                Transform::Identity => column.to_string(),
                Transform::Time(u) => format!("{column}_{u}"),
                Transform::Bucket(_) => format!("{column}_bucket"),
                Transform::Truncate(_) => format!("{column}_trunc"),
            };
            names.push(if names.contains(&name) { format!("{name}_{}", j + 1) } else { name }); // (bucket(4, c), bucket(16, c): two fields, two names)
        }
        let publish = |fields: &[(usize, Transform)]| -> Option<Vec<Part>> {
            fields.iter().map(|(j, transform)| {
                let i = at(&known[*j].0)?;
                let dt = crate::answer::dtype(&list.all()[i].dtype).ok()?;
                let time = matches!(dt, DataType::Date32 | DataType::Timestamp(TimeUnit::Microsecond, _));
                let fits = match transform {
                    Transform::Identity => time || matches!(dt, DataType::Int32 | DataType::Int64 | DataType::Utf8 | DataType::Boolean),
                    Transform::Time(_) => time,
                    Transform::Bucket(_) => true, // (an int, whatever its column)
                    Transform::Truncate(_) => matches!(dt, DataType::Int32 | DataType::Int64 | DataType::Utf8),
                };
                fits.then(|| Part { at: i, transform: transform.clone(), dt, name: names[*j].clone(), id: 1000 + *j as u32 })
            }).collect()
        };
        let mut before: BTreeMap<u32, Option<Vec<Part>>> = specs.iter().map(|(k, fields)| (*k, fields.as_deref().and_then(publish))).collect();
        let partition = before.remove(&meta.spec).flatten();
        let sort = (meta.cluster.len() == 1 && meta.key.is_empty()).then(|| at(&meta.cluster[0])).flatten();
        Layout { partition, sort, keys: meta.key.iter().filter_map(|k| at(k)).collect(), spec: meta.spec, before }
    }

    /// Does the table publish its partitions (or have none)? A writer lays out its files so only then.
    pub fn followable(meta: &TableMeta) -> bool { meta.partition.is_none() || Layout::of(meta).partition.is_some() }

    fn parts(&self) -> &[Part] { self.partition.as_deref().unwrap_or_default() }

    /// Iceberg's spec of a file written under our spec `k` (`DataFile::spec`): k + 1, or 0 if it publishes no partitions.
    fn id_of(&self, k: u32) -> i32 {
        match k == self.spec {
            true => self.partition.as_ref().map_or(0, |_| k as i32 + 1),
            false => self.before.get(&k).and_then(Option::as_ref).map_or(0, |_| k as i32 + 1),
        }
    }

    /// The fields of Iceberg's spec `id` (`id_of`).
    fn parts_of(&self, id: i32) -> &[Part] {
        let k = (id - 1) as u32;
        match id {
            0 => &[],
            _ if k == self.spec => self.parts(),
            _ => self.before.get(&k).and_then(Option::as_deref).unwrap_or_default(),
        }
    }

    /// Every spec that publishes partitions, by Iceberg's id, oldest first.
    fn published(&self) -> impl Iterator<Item = (i32, &[Part])> {
        self.before.keys().chain([&self.spec]).map(|k| self.id_of(*k)).filter(|id| *id > 0).map(|id| (id, self.parts_of(id)))
    }

    /// The highest field id a spec published takes (999: none).
    fn last_field(&self) -> u32 { self.published().flat_map(|(_, p)| p.iter().map(|p| p.id)).max().unwrap_or(999) }

    fn spec(&self) -> Value { spec_of(self.parts()) }

    #[cfg(test)]
    fn avro(&self) -> Vec<Value> { avro_of(self.parts()) }

    #[cfg(test)]
    fn record(&self, part: &str) -> Result<Vec<u8>> { record_of(self.parts(), part) }
}

/// A spec's fields as Iceberg's metadata lists them.
fn spec_of(parts: &[Part]) -> Value {
    use crate::partition::Transform;
    let transform = |t: &Transform| match t {
        Transform::Identity => "identity".to_string(),
        Transform::Time(u) => u.to_string(),
        Transform::Bucket(n) => format!("bucket[{n}]"),
        Transform::Truncate(w) => format!("truncate[{w}]"),
    };
    json!(parts.iter().map(|p| json!({"source-id": p.at + 1, "field-id": p.id, "name": p.name, "transform": transform(&p.transform)})).collect::<Vec<_>>())
}

/// A spec's partition record's Avro fields, as manifests carry them.
fn avro_of(parts: &[Part]) -> Vec<Value> {
    use crate::partition::Transform;
    parts.iter().map(|p| {
        let kind = match (&p.transform, &p.dt) {
            (Transform::Identity | Transform::Truncate(_), DataType::Int32) => json!("int"),
            (Transform::Identity | Transform::Truncate(_), DataType::Int64) => json!("long"),
            (Transform::Identity | Transform::Truncate(_), DataType::Utf8) => json!("string"),
            (Transform::Identity, DataType::Boolean) => json!("boolean"),
            (Transform::Identity, DataType::Date32) => json!({"type": "int", "logicalType": "date"}),
            (Transform::Identity, dt) => json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": matches!(dt, DataType::Timestamp(_, Some(_)))}),
            _ => json!("int"), // (year, month, day, hour and bucket)
        };
        opt(&p.name, p.id, kind)
    }).collect()
}

/// A partition value as a manifest holds it: none, a string, a boolean, or a whole number (an int or a long: a date as days,
/// a timestamp as microseconds, a transform's result).
#[derive(Clone, Debug, PartialEq)]
enum Pv {
    Null,
    Text(String),
    Bool(bool),
    Long(i64),
}

/// A file's partition values under its spec's fields, from its partition value (`DataFile::part`: the text
/// `partition::split` gives it, a value a field).
fn values_of(parts: &[Part], part: &str) -> Result<Vec<Pv>> {
    use crate::partition::Transform;
    use datafusion::arrow::array::{AsArray, StringArray};
    use datafusion::arrow::datatypes::{Date32Type, TimestampMicrosecondType};
    if parts.is_empty() {
        return Ok(vec![]);
    }
    let values = crate::partition::values(part, parts.len());
    anyhow::ensure!(values.len() == parts.len(), "a file's part {part} holds {} values, its spec {} fields", values.len(), parts.len());
    parts.iter().zip(&values).map(|(p, v)| {
        let Some(v) = v else { return Ok(Pv::Null) };
        let text: datafusion::arrow::array::ArrayRef = std::sync::Arc::new(StringArray::from(vec![v.as_str()]));
        let micros = |a: datafusion::arrow::array::ArrayRef| a.as_primitive::<TimestampMicrosecondType>().value(0);
        let whole = || -> Result<i64> { v.parse::<i64>().with_context(|| format!("a part's value {v} is not a whole number")) };
        Ok(match (&p.transform, &p.dt) {
            (Transform::Identity | Transform::Truncate(_), DataType::Utf8) => Pv::Text(v.clone()),
            (Transform::Identity, DataType::Boolean) => Pv::Bool(v == "true"),
            (Transform::Identity | Transform::Truncate(_), DataType::Int32 | DataType::Int64) | (Transform::Bucket(_), _) => Pv::Long(whole()?),
            (Transform::Identity, DataType::Date32) => Pv::Long(datafusion::arrow::compute::cast(&text, &p.dt)?.as_primitive::<Date32Type>().value(0) as i64),
            (Transform::Identity, _) => Pv::Long(micros(datafusion::arrow::compute::cast(&text, &p.dt)?)),
            (Transform::Time(unit), _) => {
                use chrono::Datelike;
                let us = micros(datafusion::arrow::compute::cast(&text, &DataType::Timestamp(TimeUnit::Microsecond, None))?);
                let d = chrono::DateTime::from_timestamp_micros(us).context("a time out of range")?.naive_utc();
                Pv::Long(match *unit {
                    "year" => d.year() as i64 - 1970,
                    "month" => (d.year() as i64 - 1970) * 12 + d.month0() as i64,
                    "day" => us.div_euclid(86_400_000_000),
                    _ => us.div_euclid(3_600_000_000),
                })
            }
            (Transform::Truncate(_), _) => anyhow::bail!("truncate of a {} isn't published", p.dt),
        })
    }).collect()
}

/// A file's partition record under its spec's fields, Avro-encoded (`values_of`).
fn record_of(parts: &[Part], part: &str) -> Result<Vec<u8>> {
    let mut b = vec![];
    for v in values_of(parts, part)? {
        match v {
            Pv::Null => b.push(0), // (the union's null)
            Pv::Text(s) => {
                long(&mut b, 1);
                bytes(&mut b, s.as_bytes());
            }
            Pv::Bool(x) => {
                long(&mut b, 1);
                b.push(x as u8);
            }
            Pv::Long(n) => {
                long(&mut b, 1);
                long(&mut b, n);
            }
        }
    }
    Ok(b)
}

/// Iceberg's metadata as an outside format (`outside::View`).
pub static VIEW: crate::outside::View = crate::outside::View {
    name: "iceberg",
    folder: "metadata",
    state: STATE,
    carries,
    waits: crate::tier::unchecked, // (its struct columns' files wait to be checked for their fields' ids)
    publish: publish_view,
    in_use: in_use_view,
    forget: |_, _| {},
    reset: Some(reset),
};

fn publish_view<'a>(lake: &'a Lake, table: &'a str, meta: &'a TableMeta, named: Option<&'a Named<'a>>, at: u64) -> futures::future::BoxFuture<'a, Result<Option<(String, Vec<u8>)>>> {
    Box::pin(publish(lake, table, meta, named, at))
}

fn in_use_view<'a>(lake: &'a Lake, table: &'a str, meta: &'a TableMeta) -> futures::future::BoxFuture<'a, Result<Vec<String>>> {
    Box::pin(derived_objects(lake, table, meta))
}

/// The table's next Iceberg version, if its files changed (or `named`: another engine's commit
/// is in them, and its version carries that engine's snapshot id); returns the new state to record.
pub async fn publish(lake: &Lake, table: &str, meta: &TableMeta, named: Option<&Named<'_>>, at: u64) -> Result<Option<(String, Vec<u8>)>> {
    publish_as(lake, table, meta, named, at, asked()).await
}

/// `publish`, its version's list and metadata written by it, or (`on_load`) when a client loads the version (`asked`).
/// A table whose versions its record tells (`told`) is published from it, as the REST catalog serves it
/// (`folder`): no state of its own is kept. A keyed one, whose versions are published merged, and one on a record not
/// yet stamped keep theirs (`Published`, `i/`).
async fn publish_as(lake: &Lake, table: &str, meta: &TableMeta, named: Option<&Named<'_>>, at: u64, on_load: bool) -> Result<Option<(String, Vec<u8>)>> {
    if told(meta) {
        if !on_load {
            folder(lake, table, meta).await?;
        }
        return Ok(None); // (asked: written when a client first loads it, `served`)
    }
    let Some(fields) = fields(meta) else { return Ok(None) }; // a type Iceberg can't carry
    let Some(parts) = publishable(lake, meta).await? else { return Ok(None) };
    let cols = columns(meta);
    let key = state_key(table, &VIEW);
    let mut st: Published = lake.cat.get(&key).await?.unwrap_or_default();
    let here = lake.full(&format!("data/{}", meta.folder(table)));
    let moved = st.moved(&here);
    let stale = if moved { forget(&mut st) } else { vec![] };
    let again = st.version > 0 && !st.counted;
    if again {
        st.uncounted();
    }
    let (inlined, deleted) = inline_of(&parts.inline);
    let fresh: Vec<&crate::manifest::Manifest> = parts.manifests.iter().filter(|m| !st.manifests.contains_key(&m.path)).collect();
    let went: Vec<String> = st.manifests.keys().filter(|p| !parts.manifests.iter().any(|m| m.path == **p)).cloned().collect();
    let inline_changed = again || st.inline_changed(&parts.inline);
    let layout = Layout::of(meta);
    let shape = shape_of(&fields, &layout, meta);
    if st.version > 0 && fresh.is_empty() && went.is_empty() && !inline_changed && named.is_none() && st.shape == shape && !moved {
        return Ok(None);
    }
    if st.uuid.is_empty() {
        // (a table another engine's staged create made keeps the uuid it was given: the job that made it, `iceberg_rest::made`)
        st.uuid = meta.made_by.as_deref().and_then(|j| j.strip_prefix(MADE)).map_or_else(|| crate::table_formats::outside_id(&lake.url, table, meta.made, "iceberg"), String::from);
    }
    let (dir, now, mut v) = (metadata_dir(meta.folder(table)), crate::log::now_ms(), st.version + 1);
    // (a version already there was written by an attempt that crashed before recording it: it's
    // never overwritten, so this one takes the next number)
    while lake.store.head(&Path::from(format!("{dir}/v{v}.metadata.json"))).await.is_ok() {
        v += 1;
    }
    // Version N is sequence number N; its snapshot id is N too, unless another engine's commit
    // named it (`record`), so the engine finds its snapshot.
    let id = named.map_or(v as i64, |n| n.id);
    let schema = schema_of(fields, &layout);
    // The manifests this snapshot adds: one per new manifest of ours, and one for the inline files;
    // each with a delete manifest beside it if rows of its files were deleted by position.
    // A file listed before keeps the sequence number and snapshot that added it (`Published::since`).
    let mut earlier: BTreeMap<String, (u64, i64)> = st.since.clone();
    // (the data files the last snapshot named that this one may not: those of the manifests that went, and the inline
    // files when they changed; as Iceberg names them, `lake.full`)
    let mut before: std::collections::BTreeSet<String> = match inline_changed {
        true => st.inlined.keys().map(|p| lake.full(p)).collect(),
        false => Default::default(),
    };
    for p in &went {
        if let Some(a) = st.manifests.get(p) {
            let files = listed(lake, &a.path).await?;
            before.extend(files.iter().map(|(f, _)| f.clone()));
            earlier.extend(files);
        }
        if let Some(a) = st.deleting.get(p) {
            earlier.extend(listed(lake, &a.path).await?);
        }
        for a in st.more.get(p).into_iter().flatten() {
            let files = listed(lake, &a.path).await?;
            if a.content == 0 {
                before.extend(files.iter().map(|(f, _)| f.clone()));
            }
            earlier.extend(files);
        }
    }
    let mut now_named: std::collections::BTreeSet<String> = parts.inline.iter().map(|f| lake.full(&f.path)).collect();
    let (mut written, mut more, mut since) = (vec![], BTreeMap::<String, Vec<Avro>>::new(), BTreeMap::new());
    let mut write = async |of: Option<String>, files: &[DataFile]| -> Result<()> {
        // (one Iceberg manifest a spec: those of the first in `written`, the others' in `more`)
        let mut by_spec: BTreeMap<i32, Vec<&DataFile>> = BTreeMap::new();
        for f in files {
            crate::file_formats::published(f)?; // (every file named PARQUET in its manifest: a file kept from another format holds the snapshot back)
            by_spec.entry(layout.id_of(f.spec)).or_default().push(f);
        }
        for (n, (spec, files)) in by_spec.into_iter().enumerate() {
            for content in [0, 1].into_iter().filter(|c| *c == 0 || files.iter().any(|f| !f.deletes.is_empty())) {
                let (a, entries) = write_manifest(lake, &dir, &schema, &layout, spec, &cols, (v, id), &files, content, &earlier).await?;
                if of.is_none() {
                    since.extend(entries);
                }
                match n {
                    0 => written.push((of.clone(), a)),
                    _ => more.entry(of.clone().unwrap_or_default()).or_default().push(a),
                }
            }
        }
        Ok(())
    };
    for m in &fresh {
        let files = crate::manifest::files(lake, m).await?;
        now_named.extend(files.iter().map(|f| lake.full(&f.path)));
        write(Some(m.path.clone()), &files).await?;
    }
    if inline_changed && !parts.inline.is_empty() {
        write(None, &parts.inline).await?;
    }
    // The snapshot's manifest list: the ones written now, plus the ones it keeps from before.
    let kept = parts.manifests.iter().filter(|m| st.manifests.contains_key(&m.path)).flat_map(|m| [st.manifests.get(&m.path), st.deleting.get(&m.path)].into_iter().flatten().chain(st.more.get(&m.path).into_iter().flatten())).cloned();
    let inline: Vec<Avro> = match inline_changed {
        true => vec![],
        false => st.inline.iter().chain(&st.inline_deleting).chain(st.more.get("").into_iter().flatten()).cloned().collect(),
    };
    let all: Vec<Avro> = written.iter().map(|(_, a)| a.clone()).chain(more.values().flatten().cloned()).chain(kept).chain(inline).collect();
    // (a list written by its round is named apart from an attempt's that crashed, whose manifests had other names; one
    // written on request is named for its version, the same bytes whoever writes it: `list_bytes`)
    let asked = on_load;
    let list = match asked {
        true => asked_list(&dir, v),
        false => format!("{dir}/snap-{v}-{}.avro", uuid::Uuid::new_v4()),
    };
    let parent = st.snapshots.last().map(|(s, _)| s["snapshot-id"].clone());
    let data = |a: &&Avro| a.content == 0;
    let (files, rows) = (all.iter().filter(data).map(|a| a.files).sum::<u64>(), all.iter().filter(data).map(|a| a.rows).sum::<u64>());
    let added: u64 = written.iter().map(|(_, a)| a).chain(more.values().flatten()).filter(data).map(|a| a.added.map_or(a.files, |x| x.0)).sum();
    // (merged, sealed or rewritten files, the same rows: a `replace`, which a writer's check of what
    // was added or deleted since it read the table passes over, as it does a compaction)
    let rows_now = (meta.came(), meta.purged());
    let op = match (went.is_empty() && !inline_changed && fresh.is_empty(), st.version > 0 && st.rows == rows_now && named.is_none()) {
        (false, true) => "replace",
        _ if went.is_empty() && !inline_changed => "append",
        _ => "overwrite",
    };
    let mut summary = named.map(|n| n.summary.clone()).unwrap_or_default(); // (the writer's own keys, `pondra.job` say)
    // (and the version of ours it stands for, `OURS`: what a rollback to it restores)
    for (k, val) in [("operation", op.to_string()), ("added-data-files", added.to_string()), ("total-data-files", files.to_string()), ("total-records", rows.to_string()), (OURS, at.to_string())] {
        summary.insert(k.into(), val.into());
    }
    let mut snapshot = json!({"snapshot-id": id, "sequence-number": v, "timestamp-ms": now, "manifest-list": lake.full(&list), "schema-id": 0, "summary": summary});
    if let Some(p) = parent {
        snapshot["parent-snapshot-id"] = p;
    }
    st.snapshots.push((snapshot.clone(), list.clone()));
    if lets_go(&before, &now_named) || moved {
        st.listed_from = v;
    }
    let gone: Vec<(Value, String)> = stale.into_iter().chain(st.snapshots.drain(..st.snapshots.len().saturating_sub(HISTORY))).collect();
    // The state as of this version: the manifests no longer named kept until no snapshot that named them is (`dropped`,
    // each with its record), the new ones named.
    for p in &went {
        st.dropped.extend([st.manifests.remove(p), st.deleting.remove(p)].into_iter().flatten().chain(st.more.remove(p).into_iter().flatten()).map(|a| (v, Dropped::Avro(a))));
    }
    if inline_changed {
        st.dropped.extend([st.inline.take(), st.inline_deleting.take()].into_iter().flatten().chain(st.more.remove("").into_iter().flatten()).map(|a| (v, Dropped::Avro(a))));
    }
    st.more.extend(more);
    for (of, a) in written {
        match (of, a.content) {
            (Some(m), 0) => drop(st.manifests.insert(m, a)),
            (Some(m), _) => drop(st.deleting.insert(m, a)),
            (None, 0) => st.inline = Some(a),
            (None, _) => st.inline_deleting = Some(a),
        }
    }
    if inline_changed {
        st.since = since;
    }
    st.rows = rows_now;
    (st.version, st.inlined, st.deleted, st.shape) = (v, inlined, deleted, shape);
    st.location = here;
    st.counted = true;
    let framed = frame(lake, meta.folder(table), &st.uuid, &schema, &layout, meta);
    if !asked {
        // Written once, never overwritten; if it's there, an attempt that crashed wrote it, and this one's objects are
        // garbage the next round's version replaces. (Asked: written when a client first loads the version, `written`.)
        let body = metadata_of(lake, meta.folder(table), &framed, v, now, listed_from(&st.snapshots, st.listed_from));
        lake.put(&list, list_bytes(lake, &st, &snapshot)).await?;
        lake.put(&format!("{dir}/v{v}.metadata.json"), body.to_string().into_bytes()).await?;
        lake.store.put(&Path::from(format!("{dir}/version-hint.text")), v.to_string().into_bytes().into()).await?; // (only a hint)
    }
    st.frame = Some(framed);
    // Dropped snapshots go, and the manifests no kept snapshot names.
    for object in snapshot_objects(&dir, &gone) {
        lake.delete(&object).await;
    }
    let oldest = st.snapshots.first().map_or(v, |(s, _)| s["sequence-number"].as_u64().unwrap_or(v));
    for (_, d) in st.dropped.iter().filter(|(at, _)| *at < oldest) {
        lake.delete(d.path()).await;
    }
    st.dropped.retain(|(at, _)| *at >= oldest);
    Ok(Some((key, json(&st))))
}

/// Is table `meta` published from its record (step 14e-3b)? One the REST catalog serves so (`unserved` names nothing) once
/// the record tells its versions (`stamps::newest`: lake format 17).
fn told(meta: &TableMeta) -> bool { unserved(meta).is_none() && crate::stamps::newest(meta).is_some() }

/// Table `meta`'s current version, from its record (`derive`, with its history), as its folder's `v{c}.metadata.json`
/// (`c` its commit) and the version hint naming it, for readers that read a table by its path. Its metadata log names the
/// files of the versions it still lists that the folder holds, the one before it (by the hint) last; those of versions it
/// no longer lists go. Written once: a hint at or past `c` says it is there.
async fn folder(lake: &Lake, table: &str, meta: &TableMeta) -> Result<()> {
    let Some((_, out)) = derive(lake, table, meta, true, true).await? else { return Ok(()) };
    let mut metadata = out["metadata"].clone();
    let from = let_go(meta); // (the versions whose files stay while the file does)
    if let Some(list) = metadata["snapshots"].as_array_mut() {
        list.retain(|s| s["sequence-number"].as_u64().is_some_and(|n| n >= from));
    }
    let ids: Vec<Value> = metadata["snapshots"].as_array().into_iter().flatten().map(|s| s["snapshot-id"].clone()).collect();
    if let Some(log) = metadata["snapshot-log"].as_array_mut() {
        log.retain(|e| ids.contains(&e["snapshot-id"]));
    }
    let c = metadata["last-sequence-number"].as_u64().context("a version's sequence number")?;
    let dir = metadata_dir(meta.folder(table));
    let (hint, file) = (format!("{dir}/version-hint.text"), |v: u64| format!("{dir}/v{v}.metadata.json"));
    // (no version yet is one thing, a bucket that couldn't say another: then this fails, and the next publish writes it)
    let read = async |f: &str| match lake.object(f).await {
        Err(e) if missing(&e) => Ok(None),
        read => read.map(Some),
    };
    let before = read(&hint).await?.and_then(|b| std::str::from_utf8(&b).ok().and_then(|t| t.trim().parse::<u64>().ok()));
    let then: Value = match before {
        Some(b) => read(&file(b)).await?.and_then(|x| serde_json::from_slice(&x).ok()).unwrap_or_default(),
        None => Value::Null,
    };
    // (a lake moved, its files with it (`ALTER DATABASE … SET LOCATION`): the metadata there names where it was, so the
    // version is written again where it is now, and the files before, which name the old place, aren't listed)
    let moved = then["location"].as_str().is_some_and(|l| Some(l) != metadata["location"].as_str());
    if before.is_some_and(|b| b >= c) && !moved {
        return Ok(());
    }
    // (the earlier files: the one before's log and itself, each by its version, `v{n}`)
    let mut earlier: Vec<Value> = vec![];
    if let Some(b) = before.filter(|_| !moved) {
        earlier.extend(then["metadata-log"].as_array().cloned().unwrap_or_default());
        earlier.push(json!({"metadata-file": lake.full(&file(b)), "timestamp-ms": then["last-updated-ms"]}));
    }
    let listed: std::collections::BTreeSet<u64> = metadata["snapshots"].as_array().into_iter().flatten().filter_map(|s| s["sequence-number"].as_u64()).collect();
    let version = |e: &Value| e["metadata-file"].as_str().and_then(|f| f.rsplit('/').next()).and_then(|n| n.strip_prefix('v')?.strip_suffix(".metadata.json")?.parse::<u64>().ok());
    let (kept, gone): (Vec<Value>, Vec<Value>) = earlier.into_iter().partition(|e| version(e).is_some_and(|v| listed.contains(&v)));
    metadata["metadata-log"] = json!(kept);
    match moved {
        true => drop(lake.store.put(&Path::from(file(c)), metadata.to_string().into_bytes().into()).await?), // (over the one naming the old place)
        false => put_once(lake, &file(c), metadata.to_string().into_bytes()).await?,
    }
    lake.store.put(&Path::from(hint), c.to_string().into_bytes().into()).await?; // (only a hint)
    for f in gone.iter().filter_map(|e| e["metadata-file"].as_str().and_then(|f| lake.inside(f))).filter(|f| f.starts_with(&format!("{dir}/v"))) {
        lake.delete(&f).await;
    }
    Ok(())
}

/// Own table `name`'s version hint as its entry names its metadata (`TableFormat::hint`): the hint file (`version-hint.text` in the
/// folder's metadata, which readers that take a folder read: DuckDB refuses one without it, ours takes the highest-numbered file, which
/// can be an orphan of a lost move) and the stem of the file it names (`00001-{uuid}`, which readers append `.metadata.json` to). None
/// when its metadata isn't in its folder.
pub(crate) fn version_hint(meta: &TableMeta, name: &str) -> Option<(String, String)> {
    let at = meta.ext.as_ref()?.urls.first()?;
    let dir = metadata_dir(meta.folder(name));
    let stem = at.strip_prefix(&format!("{dir}/"))?.strip_suffix(".metadata.json")?;
    (!stem.contains('/')).then(|| (format!("{dir}/version-hint.text"), stem.to_string()))
}

/// The Iceberg manifests version `k` (a sequence number) listed, from the state alone: those named now that were written
/// by then, and those let go of since (`dropped`), in their paths' order.
fn named_at(st: &Published, k: u64) -> Vec<&Avro> {
    let now = st.manifests.values().chain(st.deleting.values()).chain(st.more.values().flatten()).chain(&st.inline).chain(&st.inline_deleting);
    let gone = st.dropped.iter().filter(|(at, _)| *at > k).filter_map(|(_, d)| match d {
        Dropped::Avro(a) => Some(a),
        Dropped::Path(_) => None,
    });
    let mut all: Vec<&Avro> = now.chain(gone).filter(|a| a.seq <= k).collect();
    all.order_by(|a, b| a.path.cmp(&b.path));
    all
}

/// A snapshot's manifest list (an Avro file) from the state (`named_at`): the same bytes on every node and every time
/// (`ocf`), so one written on request (`written`) is written once, whoever writes it, and is what its round would write.
fn list_bytes(lake: &Lake, st: &Published, snapshot: &Value) -> Vec<u8> {
    let (k, id) = (snapshot["sequence-number"].as_u64().unwrap_or(0), snapshot["snapshot-id"].as_i64().unwrap_or(0));
    let entries: Vec<Vec<u8>> = named_at(st, k).into_iter().map(|a| {
        let (files, rows) = a.added.unwrap_or((a.files, a.rows)); // (added by it, or all of them: written before round 28)
        let (min_seq, by) = (if a.min_seq > 0 { a.min_seq } else { a.seq }, if a.id != 0 { a.id } else { id });
        manifest_file(&lake.full(&a.path), a.bytes as usize, a.spec, a.content, a.seq, min_seq, by, [files, a.files - files], [rows, a.rows - rows])
    }).collect();
    let parent = snapshot.get("parent-snapshot-id").map_or("null".into(), Value::to_string);
    let meta = [("snapshot-id", id.to_string()), ("parent-snapshot-id", parent), ("sequence-number", k.to_string()), ("format-version", "2".into())];
    ocf(&list_schema(), &meta, &entries)
}

/// A table whose folder moved (the lake moved, or was copied): its manifests name paths that aren't there any
/// more, and its snapshots name the old place too. Its files are where they were relative to the lake, so
/// the new version is written again from the table's files, and only it is kept: the manifests go to `dropped`
/// as version 0 (deleted by the cleanup at the end of `publish`), and the snapshots are returned to be deleted
/// with their metadata and lists. `uuid`, `version`, `rows` and `shape` stay.
fn forget(st: &mut Published) -> Vec<(Value, String)> {
    let avro = std::mem::take(&mut st.manifests).into_values().chain(std::mem::take(&mut st.deleting).into_values()).chain(std::mem::take(&mut st.more).into_values().flatten());
    st.dropped.extend(avro.chain(st.inline.take()).chain(st.inline_deleting.take()).map(|a| (0, Dropped::Avro(a))));
    st.inlined.clear();
    st.deleted.clear();
    st.since.clear();
    st.frame = None;
    std::mem::take(&mut st.snapshots)
}

/// Whether a version lets go of a data file the version before it named (`before`, as Iceberg names it), which none of
/// its own files is (`now`): a merge, a rewrite, a file taken out whole. Such a file is deleted once kept past
/// --retain-secs, so every snapshot from before this version, which names it, would fail on read.
fn lets_go(before: &std::collections::BTreeSet<String>, now: &std::collections::BTreeSet<String>) -> bool { before.iter().any(|f| !now.contains(f)) }

/// A hash of what a table's metadata says of it besides its snapshots: its schema, its layout, its columns' names and its
/// properties. A version is published when it changes (a rename, say), and the current version's metadata is built from
/// the record only while it is the same (`from_record`).
fn shape_of(fields: &[Value], layout: &Layout, meta: &TableMeta) -> u64 {
    std::hash::BuildHasher::hash_one(&std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(),
        json!([fields, layout.spec(), layout.sort, layout.keys, meta.columns().map(|(c, _)| meta.name_of(c)).collect::<Vec<_>>(), meta.properties]).to_string())
}

/// The metadata's one schema, of a table's `fields` (`fields`).
fn schema_of(fields: Vec<Value>, layout: &Layout) -> Value {
    json!({"type": "struct", "schema-id": 0, "fields": fields, "identifier-field-ids": layout.keys.iter().map(|i| i + 1).collect::<Vec<_>>()})
}

/// The snapshots the metadata lists: those kept from `from` on (a sequence number: `Published::listed_from`). The
/// newest is always listed.
fn listed_from(snapshots: &[(Value, String)], from: u64) -> &[(Value, String)] {
    let first = snapshots.iter().position(|(s, _)| s["sequence-number"].as_u64().unwrap_or(0) >= from).unwrap_or(snapshots.len().saturating_sub(1));
    &snapshots[first..]
}

/// The metadata folder of a table's folder under `data/` (where its versions, snapshot lists and version hint are).
fn metadata_dir(folder: &str) -> String { format!("data/{folder}/metadata") }

/// `CREATE OR REPLACE TABLE` continues a table's Iceberg state under the new table, whose files are in the same folder. A
/// table with a state (`state`: keyed, or published before its record told its versions) keeps the same uuid and version,
/// with its history let go as `forget` lets it go (the old schema's snapshots must not be read with the new one); one
/// published from its record (`old`) keeps its id alone (`kept_id`). Returns the state's bytes to record (None: nothing to
/// keep), and the objects of the snapshots let go (their metadata and manifest lists), which the caller deletes once the new
/// version is written.
pub fn reset(lake: &Lake, table: &str, state: Option<&[u8]>, old: Option<&TableMeta>, folder: &str) -> Result<Option<(Vec<u8>, Vec<String>)>> {
    let Some(state) = state else {
        return Ok(old.filter(|m| m.publish.iter().any(|f| f == "iceberg")).map(|m| (kept_id(lake, table, m), vec![])));
    };
    let mut st: Published = serde_json::from_slice(state)?;
    let objects = snapshot_objects(&metadata_dir(folder), &forget(&mut st));
    Ok(Some((json(&st), objects)))
}

/// The objects of snapshots let go: each one's metadata version and manifest list.
fn snapshot_objects(dir: &str, snapshots: &[(Value, String)]) -> Vec<String> {
    snapshots.iter().flat_map(|(s, list)| [format!("{dir}/v{}.metadata.json", s["sequence-number"]), list.clone()]).collect()
}

/// Whether a published table names a place other than this lake's (the lake was moved or copied: invariant
/// 310), from the catalog alone, so a leader starting on a lake that stayed where it was loads no manifests.
pub async fn elsewhere(lake: &Lake) -> bool {
    let here = lake.full("data/");
    match lake.cat.scan::<Published>("i/", "i0").await {
        Ok(published) => published.iter().any(|(_, st)| !st.location.is_empty() && !st.location.starts_with(&here)),
        Err(_) => true, // (unread: the pass finds out)
    }
}

/// One Iceberg manifest added by version `v` (snapshot `id`): `files` (`content` 0), or the
/// position-delete files that name them (1), each with its partition (under the layout's spec;
/// a delete file holds one partition's, as the files it names do). A file an earlier version
/// listed (`earlier`) is listed as existing, as that version added it; the others as added now.
/// The manifest, and its entries' names with the sequence number and snapshot of each.
#[allow(clippy::too_many_arguments)]
async fn write_manifest(lake: &Lake, dir: &str, schema: &Value, layout: &Layout, spec_id: i32, cols: &[Column], (v, id): (u64, i64), files: &[&DataFile], content: i32, earlier: &BTreeMap<String, (u64, i64)>) -> Result<(Avro, Vec<(String, (u64, i64))>)> {
    let path = format!("{dir}/{}-m{content}.avro", uuid::Uuid::new_v4());
    let (a, body, named) = manifest_of(lake, path, schema, layout, spec_id, cols, (v, id), files, content, earlier)?;
    lake.put(&a.path, body).await?;
    Ok((a, named))
}

/// `write_manifest`'s manifest, to be written under `path`: its record, its bytes, and each file's (sequence number, snapshot).
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn manifest_of(lake: &Lake, path: String, schema: &Value, layout: &Layout, spec_id: i32, cols: &[Column], (v, id): (u64, i64), files: &[&DataFile], content: i32, earlier: &BTreeMap<String, (u64, i64)>) -> Result<(Avro, Vec<u8>, Vec<(String, (u64, i64))>)> {
    let parts = layout.parts_of(spec_id);
    // path -> (partition, rows, bytes, and a data file's record: its statistics go in its entry)
    let mut listed: BTreeMap<String, (String, u64, u64, Option<&DataFile>)> = BTreeMap::new();
    for f in files.iter().copied() {
        match content {
            0 => drop(listed.insert(f.path.clone(), (f.part.clone(), f.rows, f.bytes, Some(f)))),
            _ => f.deletes.iter().filter_map(|d| match d {
                crate::scan::Delete::Positions { path, rows, bytes, .. } => Some((path.clone(), (f.part.clone(), *rows, *bytes, None))),
                _ => None,
            }).for_each(|(p, x)| {
                listed.entry(p).or_insert(x);
            }),
        }
    }
    let (mut entries, mut named, mut added, mut min_seq) = (vec![], vec![], (0, 0), v);
    for (p, (part, rows, bytes, file)) in &listed {
        let full = lake.full(p);
        let at = earlier.get(&full).copied();
        let (seq, by) = at.unwrap_or((v, id));
        if at.is_none() {
            added = (added.0 + 1, added.1 + rows);
        }
        min_seq = min_seq.min(seq);
        let ranges = file.map(|f| file_ranges(cols, f)).unwrap_or_default();
        entries.push(entry(at.is_none(), content, seq, by, &full, &record_of(parts, part)?, *rows, *bytes, &ranges));
        named.push((full, (seq, by)));
    }
    let kind = if content == 0 { "data" } else { "deletes" };
    let spec = [("schema", schema.to_string()), ("schema-id", "0".into()), ("partition-spec", spec_of(parts).to_string()), ("partition-spec-id", spec_id.to_string()), ("format-version", "2".into()), ("content", kind.into())];
    let body = ocf(&entry_schema_with(avro_of(parts)).to_string(), &spec, &entries);
    let a = Avro { bytes: body.len() as u64, files: listed.len() as u64, rows: listed.values().map(|x| x.1).sum(), seq: v, path, spec: spec_id, content, added: Some(added), min_seq, id };
    Ok((a, body, named))
}

/// The files an Iceberg manifest of this lake's lists, with the sequence number and snapshot
/// that added each.
async fn listed(lake: &Lake, path: &str) -> Result<Vec<(String, (u64, i64))>> {
    let entries = crate::avro::records(&lake.object(path).await?)?;
    Ok(entries.iter().filter_map(|e| Some((e["data_file"]["file_path"].as_str()?.to_string(), (e["sequence_number"].as_u64()?, e["snapshot_id"].as_i64()?)))).collect())
}

/// The table metadata file (format v2): its layout (`Layout`), the snapshots kept.
#[allow(clippy::too_many_arguments)]
fn metadata(lake: &Lake, folder: &str, uuid: &str, v: u64, now: u64, schema: &Value, layout: &Layout, meta: &TableMeta, snapshots: &[(Value, String)]) -> Value {
    metadata_of(lake, folder, &frame(lake, folder, uuid, schema, layout, meta), v, now, snapshots)
}

/// The metadata of version `v`, published at `now`, of its `frame` and the snapshots it lists.
fn metadata_of(lake: &Lake, folder: &str, frame: &Value, v: u64, now: u64, snapshots: &[(Value, String)]) -> Value {
    let older = &snapshots[..snapshots.len() - 1];
    let current = &snapshots[snapshots.len() - 1].0["snapshot-id"];
    let mut m = frame.clone();
    for (k, x) in [
        ("last-sequence-number", json!(v)),
        ("last-updated-ms", json!(now)),
        ("current-snapshot-id", current.clone()),
        ("refs", json!({"main": {"snapshot-id": current, "type": "branch"}})),
        ("snapshots", json!(snapshots.iter().map(|(s, _)| s).collect::<Vec<_>>())),
        ("snapshot-log", json!(snapshots.iter().map(|(s, _)| json!({"snapshot-id": s["snapshot-id"], "timestamp-ms": s["timestamp-ms"]})).collect::<Vec<_>>())),
        ("metadata-log", json!(older.iter().map(|(s, _)| json!({"metadata-file": lake.full(&format!("data/{folder}/metadata/v{}.metadata.json", s["sequence-number"])), "timestamp-ms": s["timestamp-ms"]})).collect::<Vec<_>>())),
    ] {
        m[k] = x;
    }
    m
}

/// What a table's metadata says of it besides its versions and snapshots (`metadata_of`): its schema, layout, columns'
/// names and properties.
fn frame(lake: &Lake, folder: &str, uuid: &str, schema: &Value, layout: &Layout, meta: &TableMeta) -> Value {
    let list = meta.column_list();
    // A list's elements need a mapping of their own: arrow-rs writes them as `item` (parquet-mr as `element`).
    // (a renamed column by both names: Pondra's files keep the stored one, other writers write SQL's)
    let known = |c: &crate::column::Column| if c.name == c.stored { json!([c.stored]) } else { json!([c.name, c.stored]) };
    // (a struct's fields by their names, each with its id: `column::field_id`)
    let mut names: Vec<Value> = list.all().iter().map(|c| match (crate::answer::list_item(&c.dtype).is_some(), crate::column::struct_fields_of(&c.dtype)) {
        (true, _) => json!({"field-id": c.id, "names": known(c), "fields": [{"field-id": crate::column::ELEMENTS + c.id, "names": ["item", "element"]}]}),
        (false, Some(fs)) => json!({"field-id": c.id, "names": known(c), "fields": fs.iter().enumerate().map(|(k, (n, _, _))| json!({"field-id": crate::column::field_id(c.id, k), "names": [n]})).collect::<Vec<_>>()}),
        (false, None) => json!({"field-id": c.id, "names": known(c)}),
    }).collect();
    // The files also hold the rows' system columns (`sys.rs`), which the schema leaves out: named
    // too (ids of their own, never the schema's), so a reader that maps a file's every column by
    // name — PyIceberg — takes them, and leaves them out as the schema does.
    names.extend(crate::text::NAMES.iter().enumerate().map(|(i, c)| json!({"field-id": 1_000_001 + i, "names": [c]})));
    json!({
        "format-version": 2, "table-uuid": uuid, "location": lake.full(&format!("data/{folder}")),
        "last-column-id": crate::column::last_id(list.all().iter().map(|c| (c.id, c.dtype.as_str()))),
        "current-schema-id": 0, "schemas": [schema],
        "default-spec-id": layout.id_of(layout.spec), "last-partition-id": layout.last_field(),
        "partition-specs": std::iter::once(json!({"spec-id": 0, "fields": []})).chain(layout.published().map(|(id, parts)| json!({"spec-id": id, "fields": spec_of(parts)}))).collect::<Vec<_>>(),
        "default-sort-order-id": layout.sort.is_some() as i32,
        "sort-orders": std::iter::once(json!({"order-id": 0, "fields": []})).chain(layout.sort.map(|i| json!({"order-id": 1, "fields": [{"transform": "identity", "source-id": i + 1, "direction": "asc", "null-order": "nulls-last"}]}))).collect::<Vec<_>>(),
        "properties": meta.properties.iter().map(|(k, v)| (k.clone(), json!(v))).chain([("schema.name-mapping.default".to_string(), json!(Value::Array(names).to_string())), ("written-by".to_string(), json!("pondra"))]).collect::<serde_json::Map<_, _>>(),
    })
}

/// A new table's first metadata, with no snapshot (`COPY … TO … (FORMAT iceberg)`: ADR-028).
pub fn empty(location: &str, columns: &[(String, String)], now: u64) -> Option<Value> {
    let fields = fields(&TableMeta::with_columns(columns.to_vec()))?;
    Some(json!({
        "format-version": 2, "table-uuid": uuid::Uuid::new_v4().to_string(), "location": location,
        "last-sequence-number": 0, "last-updated-ms": now, "last-column-id": crate::column::last_id(columns.iter().enumerate().map(|(i, (_, t))| (i as u32 + 1, t.as_str()))),
        "current-schema-id": 0, "schemas": [{"type": "struct", "schema-id": 0, "fields": fields}],
        "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
        "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"written-by": "pondra"}, "current-snapshot-id": -1, "refs": {}, "snapshots": [], "snapshot-log": [], "metadata-log": [],
    }))
}

/// What a table Iceberg keeps refuses of a record (`said`: the statement, `first`'s CREATE TABLE … USING iceberg, `given`'s ALTER TABLE … SET
/// USING iceberg): a type Iceberg lacks (`outside::refused`), a partition_by its metadata can't say (0A000). Its fields, when it takes them.
fn takes(meta: &TableMeta, said: &str) -> Result<Vec<Value>> {
    if let Some(why) = crate::outside::refused(meta, "iceberg") {
        return Err(crate::codes::coded("0A000", format!("{said}: {why}")));
    }
    if !Layout::followable(meta) {
        return Err(crate::codes::coded("0A000", format!("{said}: its partition_by {} isn't one Iceberg's metadata can say; leave partition_by out", meta.partition.as_deref().unwrap_or_default())));
    }
    fields(meta).context("a column Iceberg has no type for")
}

/// An own table's first metadata (I9c, CREATE TABLE … USING iceberg): `frame`'s with no snapshot, at
/// `data/{folder}/metadata/00000-{uuid}.metadata.json`, its table-uuid `table_formats::outside_id`'s of the entry's `made`: the
/// same entry gives the same path and bytes. Refused (0A000) as publishing it would be (`outside::refused`): a type Iceberg lacks.
pub fn first(lake: &Lake, table: &str, meta: &TableMeta) -> Result<(String, Vec<u8>)> {
    let fields = takes(meta, &format!("CREATE TABLE {table} … USING iceberg"))?;
    let (layout, folder) = (Layout::of(meta), meta.folder(table));
    let uuid = crate::table_formats::outside_id(&lake.url, table, meta.made, "iceberg");
    let mut m = frame(lake, folder, &uuid, &schema_of(fields, &layout), &layout, meta);
    let ms = meta.made.map_or(0, |(_, ms)| ms);
    for (k, v) in [("last-sequence-number", json!(0)), ("last-updated-ms", json!(ms)), ("current-snapshot-id", json!(-1)), ("refs", json!({})), ("snapshots", json!([])), ("snapshot-log", json!([])), ("metadata-log", json!([]))] {
        m[k] = v;
    }
    Ok((format!("{}/00000-{uuid}.metadata.json", metadata_dir(folder)), serde_json::to_vec(&m)?))
}

/// (I12a) A Pondra table's first metadata as a table Iceberg keeps (ALTER TABLE t SET USING iceberg, `ddl::give_out`: outside the lake's
/// lock, its appends held, its rows all in files and its changes purged into delete files first): `derive`'s of its record, its objects written, one snapshot naming
/// its files and their deletes, the table-uuid the REST catalog served it under (`uuid_of`). The snapshot is numbered and timed by the
/// give-out (`made`: the log's version then, and its time): `AT (VERSION => n)` before it is Pondra's version n (`past::table`), and its
/// upkeep lets it go no sooner than its retention after the give-out (`tier::own_read`). Written at `00000-{uuid}.metadata.json`, so its
/// writer's next is 00001 (`read_iceberg::commit_file`); a fresh uuid each time, so a give-out that didn't commit never wrote over one that
/// did. (`derive`'s own `d-{print}.metadata.json` is named by nothing after: its folder's orphan pass takes it.) Refused as `first` is: `takes`.
pub(crate) async fn given(lake: &Lake, table: &str, meta: &TableMeta, made: (u64, u64)) -> Result<(String, Vec<u8>)> {
    takes(meta, &format!("ALTER TABLE {table} SET USING iceberg"))?;
    let Some((_, out)) = derive(lake, table, meta, true, false).await? else { anyhow::bail!("ALTER TABLE {table} SET USING iceberg: its record has no Iceberg metadata") };
    let (v, ms) = made;
    let mut m = out["metadata"].clone();
    {
        let Some(snapshot) = m["snapshots"].get_mut(0) else { anyhow::bail!("ALTER TABLE {table} SET USING iceberg: its metadata has no snapshot") };
        snapshot["snapshot-id"] = json!(v);
        snapshot["timestamp-ms"] = json!(ms);
        if let Some(s) = snapshot.as_object_mut() {
            s.remove("parent-snapshot-id");
        }
    }
    for (k, x) in [
        ("current-snapshot-id", json!(v)),
        ("refs", json!({"main": {"snapshot-id": v, "type": "branch"}})),
        ("snapshot-log", json!([{"snapshot-id": v, "timestamp-ms": ms}])),
        ("metadata-log", json!([])),
        ("last-updated-ms", json!(ms)),
    ] {
        m[k] = x;
    }
    Ok((format!("{}/00000-{}.metadata.json", metadata_dir(meta.folder(table)), uuid::Uuid::new_v4()), serde_json::to_vec(&m)?))
}

/// Does Iceberg have a type for a column of type `t`?
pub fn carries(t: &str) -> bool {
    fields(&TableMeta::with_columns(vec![("x".into(), t.into())])).is_some()
}

/// The table's columns as Iceberg fields, if every type has an equivalent: optional but a key's, each
/// with its place among the stored columns as its id and the name SQL knows it by (a renamed
/// column keeps its id; a dropped one leaves the schema, its id unused again: ADR-022).
fn fields(meta: &TableMeta) -> Option<Vec<Value>> {
    let list = meta.column_list();
    let iceberg = |t: &str| -> Option<String> {
        Some(match &*crate::outside::held_as(t) {
            "Int64" => "long".into(),
            "Int32" => "int".into(),
            "Float64" => "double".into(),
            "Float32" => "float".into(),
            "Utf8" => "string".into(),
            "Boolean" => "boolean".into(),
            "Date32" => "date".into(),
            "Binary" => "binary".into(),
            t => match t.parse() {
                Ok(DataType::Timestamp(TimeUnit::Microsecond, tz)) => if tz.is_some() { "timestamptz" } else { "timestamp" }.into(),
                Ok(DataType::FixedSizeBinary(n)) => format!("fixed[{n}]"), // (an INET's bytes, as its Parquet holds them)
                _ => crate::outside::decimal(t).map(|(p, s)| format!("decimal({p}, {s})"))?,
            },
        })
    };
    // A list column (an embedding, say) needs an id for its elements too: `column::ELEMENTS` past the column's. A struct (a
    // FILE) one for each of its fields, by its place: `column::field_id`.
    let kind = |id: u32, t: &str| match (crate::answer::list_item(t), crate::column::struct_fields_of(t)) {
        (Some(item), _) => Some(json!({"type": "list", "element-id": crate::column::ELEMENTS + id, "element": iceberg(&item)?, "element-required": false})),
        (None, Some(fs)) => {
            let each = fs.iter().enumerate().map(|(k, (n, t, nullable))| Some(json!({"id": crate::column::field_id(id, k), "name": n, "required": !nullable, "type": iceberg(t)?})));
            Some(json!({"type": "struct", "fields": each.collect::<Option<Vec<_>>>()?}))
        }
        (None, None) => Some(Value::String(iceberg(t)?)),
    };
    // (listed in SQL's order: a field is known by its id, wherever it is listed; a key's are required, as identifier fields)
    list.sql().filter(|c| !meta.marker(&c.stored)).map(|c| Some(json!({"id": c.id, "name": c.name, "required": meta.key.contains(&c.stored), "type": kind(c.id, &c.dtype)?}))).collect()
}

/// A column type's Iceberg primitive type (`fields`' own), if it has one: none for a list or a struct (an own table's
/// column added through SQL, `iceberg_own::add_columns`).
#[cfg_attr(not(test), allow(dead_code))] // (`iceberg_own::add_columns`' own, till SQL calls it)
pub(crate) fn primitive(t: &str) -> Option<String> {
    let f = fields(&TableMeta::with_columns(vec![("x".into(), t.into())]))?;
    f.first()?["type"].as_str().map(String::from)
}

// ---------------------------------------------------------------- Avro, just what manifests need

/// Avro's zig-zag varint (both `int` and `long`).
fn long(b: &mut Vec<u8>, v: i64) {
    let mut z = ((v << 1) ^ (v >> 63)) as u64;
    while z >= 0x80 {
        b.push(z as u8 | 0x80);
        z >>= 7;
    }
    b.push(z as u8);
}

fn bytes(b: &mut Vec<u8>, v: &[u8]) {
    long(b, v.len() as i64);
    b.extend(v);
}

/// An Avro object container file: header (schema, codec, Iceberg's keys), one block of records.
/// Its sync marker is a hash of what it holds (its keys, its schema, the hash of its records), so the same records make the
/// same bytes (`list_bytes`).
fn ocf(schema: &str, meta: &[(&str, String)], records: &[Vec<u8>]) -> Vec<u8> {
    let body = records.concat();
    let mut held: Vec<u8> = meta.iter().flat_map(|(k, v)| [k.as_bytes(), b"\0", v.as_bytes(), b"\0"].concat()).collect();
    held.extend(schema.as_bytes());
    held.extend(crate::manifest::named_by(&body));
    let sync = crate::manifest::named_by(&held);
    let mut b = b"Obj\x01".to_vec();
    let header = [("avro.schema", schema.to_string()), ("avro.codec", "null".into())];
    long(&mut b, (header.len() + meta.len()) as i64);
    for (k, v) in header.iter().chain(meta) {
        bytes(&mut b, k.as_bytes());
        bytes(&mut b, v.as_bytes());
    }
    long(&mut b, 0);
    b.extend(sync);
    if !records.is_empty() {
        long(&mut b, records.len() as i64);
        bytes(&mut b, &body);
        b.extend(sync);
    }
    b
}

/// A manifest entry for a file (status 1 = added by this snapshot, 0 = existing): a data file
/// (`content` 0) or a position-delete file (1), its partition record as encoded (`Layout::record`),
/// and its ranges (`file_ranges`; a delete file has none). A manifest is written once, so after a
/// column is widened (INT to BIGINT) an older manifest keeps 4-byte bounds for it, as Iceberg's
/// spec allows: readers promote them.
#[allow(clippy::too_many_arguments)]
fn entry(added: bool, content: i32, seq: u64, id: i64, path: &str, partition: &[u8], rows: u64, size: u64, ranges: &[Range]) -> Vec<u8> {
    let mut b = vec![];
    long(&mut b, added as i64); // (status: 1 added, 0 existing)
    for v in [id, seq as i64, seq as i64] {
        long(&mut b, 1); // (the union's "long" branch) snapshot id, sequence number, file sequence number
        long(&mut b, v);
    }
    long(&mut b, content as i64);
    bytes(&mut b, path.as_bytes());
    bytes(&mut b, b"PARQUET");
    b.extend(partition);
    long(&mut b, rows as i64);
    long(&mut b, size as i64);
    // The ten optional fields in the schema's order: column sizes and value counts (null), null
    // value counts, NaN counts (null), lower and upper bounds, then key metadata, split offsets,
    // equality ids and sort order (null).
    b.extend([0, 0]);
    b.extend(null_counts(ranges, rows));
    b.push(0);
    b.extend(bounds(ranges, false));
    b.extend(bounds(ranges, true));
    b.extend([0; 4]);
    b
}

/// An optional Avro map field of (key, encoded value) pairs: null when it has none (the union's
/// first branch), else the second branch and an array of `{key, value}` records.
fn map_field(items: Vec<(i64, Vec<u8>)>) -> Vec<u8> {
    let mut b = vec![];
    if items.is_empty() {
        long(&mut b, 0);
        return b;
    }
    long(&mut b, 1);
    long(&mut b, items.len() as i64);
    for (key, value) in items {
        long(&mut b, key);
        b.extend(value);
    }
    long(&mut b, 0); // (the array's end)
    b
}

/// Null value counts: 0 for a column the file holds no NULL in, else 1, "some". An engine takes a column with bounds and no
/// count for one without a NULL (Iceberg's `StrictMetricsEvaluator`), and a DELETE takes a file whole whose every row it
/// matches by its bounds: `DELETE … WHERE c <= 22` took the rows whose c is NULL too. A range is of a value that isn't NULL,
/// so a file of one row has none. A column with no range, one added after the file was written say, has no count: unknown.
fn null_counts(ranges: &[Range], rows: u64) -> Vec<u8> {
    map_field(ranges.iter().map(|r| {
        let mut count = vec![];
        long(&mut count, (!r.no_nulls && rows > 1) as i64);
        ((r.i + 1) as i64, count)
    }).collect())
}

/// Lower or upper bounds, keyed by field id (`i + 1`), as bytes; a value `bound_bytes` refuses is left out.
fn bounds(ranges: &[Range], max: bool) -> Vec<u8> {
    map_field(ranges.iter().filter_map(|r| {
        let hex = bound_bytes(if max { r.hi.as_ref() } else { r.lo.as_ref() }?)?;
        let mut value = vec![];
        bytes(&mut value, &crate::avro::unhex(&hex).ok()?);
        Some(((r.i + 1) as i64, value))
    }).collect())
}

/// A manifest list entry for one of the snapshot's manifests (`content` 0: data, 1: deletes).
#[allow(clippy::too_many_arguments)]
fn manifest_file(path: &str, len: usize, spec: i32, content: i32, seq: u64, min_seq: u64, id: i64, files: [u64; 2], rows: [u64; 2]) -> Vec<u8> {
    let mut b = vec![];
    bytes(&mut b, path.as_bytes());
    for v in [len as i64, spec as i64, content as i64, seq as i64, min_seq as i64, id, files[0] as i64, files[1] as i64, 0, rows[0] as i64, rows[1] as i64, 0] {
        long(&mut b, v); // length, spec id, content, sequence numbers, snapshot, file and row counts
    }
    b.extend([0, 0]); // partitions, key metadata: null
    b
}

pub fn req(name: &str, id: u32, t: Value) -> Value { json!({"name": name, "field-id": id, "type": t}) }
pub fn opt(name: &str, id: u32, t: Value) -> Value { json!({"name": name, "field-id": id, "type": ["null", t], "default": null}) }

/// The Avro schema of a manifest entry (Iceberg v2), its partition's fields as given.
pub fn entry_schema_with(partition: Vec<Value>) -> Value {
    let map = |k: u32, v: u32, t: &str| json!({"type": "array", "logicalType": "map", "items": {"type": "record", "name": format!("k{k}_v{v}"), "fields": [{"name": "key", "type": "int", "field-id": k}, {"name": "value", "type": t, "field-id": v}]}});
    let list = |id: u32, t: &str| json!({"type": "array", "element-id": id, "items": t});
    let data_file = json!({"type": "record", "name": "r2", "fields": [
        req("content", 134, json!("int")), req("file_path", 100, json!("string")), req("file_format", 101, json!("string")),
        req("partition", 102, json!({"type": "record", "name": "r102", "fields": partition})),
        req("record_count", 103, json!("long")), req("file_size_in_bytes", 104, json!("long")),
        opt("column_sizes", 108, map(117, 118, "long")), opt("value_counts", 109, map(119, 120, "long")),
        opt("null_value_counts", 110, map(121, 122, "long")), opt("nan_value_counts", 137, map(138, 139, "long")),
        opt("lower_bounds", 125, map(126, 127, "bytes")), opt("upper_bounds", 128, map(129, 130, "bytes")),
        opt("key_metadata", 131, json!("bytes")), opt("split_offsets", 132, list(133, "long")),
        opt("equality_ids", 135, list(136, "int")), opt("sort_order_id", 140, json!("int")),
    ]});
    let fields = [req("status", 0, json!("int")), opt("snapshot_id", 1, json!("long")), opt("sequence_number", 3, json!("long")),
        opt("file_sequence_number", 4, json!("long")), req("data_file", 2, data_file)];
    json!({"type": "record", "name": "manifest_entry", "fields": fields})
}

/// The Avro schema of a manifest list entry (Iceberg v2).
pub fn list_schema() -> String {
    let summary = json!({"type": "record", "name": "r508", "fields": [req("contains_null", 509, json!("boolean")),
        opt("contains_nan", 518, json!("boolean")), opt("lower_bound", 510, json!("bytes")), opt("upper_bound", 511, json!("bytes"))]});
    let ints = [("manifest_length", 501, "long"), ("partition_spec_id", 502, "int"), ("content", 517, "int"), ("sequence_number", 515, "long"),
        ("min_sequence_number", 516, "long"), ("added_snapshot_id", 503, "long"), ("added_files_count", 504, "int"), ("existing_files_count", 505, "int"),
        ("deleted_files_count", 506, "int"), ("added_rows_count", 512, "long"), ("existing_rows_count", 513, "long"), ("deleted_rows_count", 514, "long")];
    let mut fields = vec![req("manifest_path", 500, json!("string"))];
    fields.extend(ints.iter().map(|(n, id, t)| req(n, *id, json!(t))));
    fields.extend([opt("partitions", 507, json!({"type": "array", "element-id": 508, "items": summary})), opt("key_metadata", 519, json!("bytes"))]);
    json!({"type": "record", "name": "manifest_file", "fields": fields}).to_string()
}

/// A staged create's metadata folder (`iceberg_rest::create`), made now on a lake on disk: DuckDB writes the table's
/// manifest there itself before it commits, and makes no folder for it. A bucket has none to make.
pub(crate) fn staged_folder(lake: &Lake, folder: &str) -> Result<()> {
    let metadata = lake.full(&format!("data/{folder}/metadata"));
    if crate::ext::on_disk(&metadata) {
        let dir = metadata.strip_prefix("file://").unwrap_or(&metadata);
        std::fs::create_dir_all(dir).with_context(|| format!("{dir}: the folder a staged table's metadata goes in"))?;
    }
    Ok(())
}

/// A table's current version, as the catalog answers it (`metadata-location`, `metadata`), from the table's entry as this
/// lake holds it now (`loaded_of`). The leader's own calls under its lock (`record`, `check`) read it so.
pub(crate) async fn loaded(lake: &Lake, table: &str) -> Result<Value> {
    let meta = lake.table_meta_if(table).await?;
    loaded_of(lake, table, meta).await
}

/// `loaded`, of the table's entry `meta` as its caller holds it (the REST door's, from `App::whole`): what the answer holds is
/// built from that entry, which is read no second time. None: no such table.
pub(crate) async fn loaded_of(lake: &Lake, table: &str, meta: Option<Arc<TableMeta>>) -> Result<Value> {
    if let Some(own) = meta.as_deref().filter(|m| crate::iceberg_own::is_own(m)) {
        let mut out = crate::iceberg_own::loaded(lake, table, own).await?; // (an own table: the metadata its entry points at, I9 piece 10)
        commented(lake, table, &mut out).await?;
        return Ok(out);
    }
    let mut out = match meta.as_deref().filter(|m| told(m)) {
        Some(meta) => {
            anyhow::ensure!(meta.publish.iter().any(|f| f == "iceberg"), "not published"); // (another engine commits to a published table)
            derive(lake, table, meta, true, true).await?.context("not published")?.1
        }
        None => current(lake, table, meta.as_deref()).await?.1,
    };
    commented(lake, table, &mut out).await?;
    Ok(out)
}

/// The table's comment (COMMENT ON TABLE) in a load's answer, as Iceberg's properties say one: `comment`, which the
/// catalog's engines read (Spark's DESCRIBE, PyIceberg's `properties`).
async fn commented(lake: &Lake, table: &str, out: &mut Value) -> Result<()> {
    if let Some(comment) = lake.cat.get::<String>(&crate::objects::comment_key("relation", table)).await? {
        out["metadata"]["properties"]["comment"] = comment.into();
    }
    Ok(())
}

/// A table's published state and its current version (`loaded`): its metadata built from the entry `meta` (`built`), reading no
/// object, or read from the version's file where it can't be.
async fn current(lake: &Lake, table: &str, meta: Option<&TableMeta>) -> Result<(Published, Value)> {
    let st: Published = lake.cat.get(&crate::outside::state_key(table, &VIEW)).await?.filter(|p: &Published| p.version > 0).context("not published")?;
    let folder = crate::store::folder_of(lake, table).await?;
    let path = format!("data/{folder}/metadata/v{}.metadata.json", st.version);
    let metadata: Value = match (&st.frame, st.snapshots.last()) {
        // (its version's metadata as it was published: `frame`, whatever the table has become since)
        (Some(frame), Some((last, _))) => metadata_of(lake, &folder, frame, st.version, last["timestamp-ms"].as_u64().unwrap_or(0), listed_from(&st.snapshots, st.listed_from)),
        _ => match meta.and_then(|meta| built(lake, table, meta, &st)) {
            Some(metadata) => metadata,
            None => serde_json::from_slice(&lake.object(&path).await?)?,
        },
    };
    Ok((st, json!({"metadata-location": lake.full(&path), "metadata": metadata, "config": {}})))
}

/// The current version's metadata as its `v{N}.metadata.json` holds it, built from the catalog's record `meta`: the table's
/// schema and layout, and the snapshots its publishing kept (step 14c: a REST load reads no object). None where the table
/// is no longer as that version described it (its shape changed, or its folder moved, and the next round publishes again),
/// so its file is read.
fn built(lake: &Lake, table: &str, meta: &TableMeta, st: &Published) -> Option<Value> {
    let (fields, (last, _)) = (fields(meta)?, st.snapshots.last()?);
    let layout = Layout::of(meta);
    let folder = meta.folder(table);
    if st.shape != shape_of(&fields, &layout, meta) || st.moved(&lake.full(&format!("data/{folder}"))) || st.uuid.is_empty() {
        return None;
    }
    let at = last["timestamp-ms"].as_u64()?; // (the version's time: its snapshot's)
    let schema = schema_of(fields, &layout);
    Some(metadata(lake, folder, &st.uuid, st.version, at, &schema, &layout, meta, listed_from(&st.snapshots, st.listed_from)))
}

/// A table's current version as the REST catalog's `loadTable` answers it: `loaded_of`, of the table's entry `meta` (as
/// `App::whole` gives it, whose changed rows are out of its files), its snapshots reaching back past the
/// metadata's to the ones a writer that lost a race may have started from (`reaching_back`). A writer refused for a newer
/// snapshot loads the table again and tries once more, and PyIceberg (its `CommitWindow`) and Iceberg's Java library
/// look up the snapshot they started from in it: one let go of would fail the try. A table served from its record lists the
/// versions before its current one only when the client loads them all (`history`: not `snapshots=refs`).
pub(crate) async fn served(lake: &Lake, table: &str, meta: &TableMeta, retain_ms: u64, history: bool) -> Result<Value> {
    if crate::iceberg_own::is_own(meta) {
        return crate::iceberg_own::loaded(lake, table, meta).await; // (an own table's snapshots are its metadata's, I9 piece 10)
    }
    if !is_published(lake, table).await? || told(meta) {
        let mut out = derive(lake, table, meta, true, history).await?.context("no such table")?.1;
        commented(lake, table, &mut out).await?;
        return Ok(out);
    }
    let (st, mut out) = current(lake, table, Some(meta)).await?;
    let listed = reaching_back(&st.snapshots, st.listed_from, crate::log::now_ms(), retain_ms);
    written(lake, &st, listed, &out).await?;
    if listed.len() > listed_from(&st.snapshots, st.listed_from).len() {
        out["metadata"]["snapshots"] = json!(listed.iter().map(|(s, _)| s).collect::<Vec<_>>());
        out["metadata"]["snapshot-log"] = json!(listed.iter().map(|(s, _)| json!({"snapshot-id": s["snapshot-id"], "timestamp-ms": s["timestamp-ms"]})).collect::<Vec<_>>());
    }
    commented(lake, table, &mut out).await?; // (the answer's alone: the objects written above are the version's)
    Ok(out)
}

/// The objects a load's answer names that are written on request (`asked`): the manifest list of each snapshot it lists,
/// and its version's metadata file, each once (put if absent: every node writes the same bytes, `list_bytes`), and on
/// this node once (`Written`). Those of a version its round published are there already.
async fn written(lake: &Lake, st: &Published, listed: &[(Value, String)], out: &Value) -> Result<()> {
    let kept = lake.state::<Written>()?;
    let seen = |path: &str| kept.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(path).is_some();
    let put = async |path: &str, bytes: Vec<u8>| -> Result<()> {
        match lake.put(path, bytes).await {
            Err(e) if !matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::AlreadyExists { .. })) => return Err(e),
            _ => drop(kept.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).put(path.to_string(), ())),
        }
        Ok(())
    };
    let mut current = false;
    for (snapshot, list) in listed.iter().filter(|(s, l)| on_request(s, l)) {
        current |= snapshot["sequence-number"].as_u64() == Some(st.version);
        if !seen(list) {
            put(list.as_str(), list_bytes(lake, st, snapshot)).await?;
        }
    }
    // (the version's metadata file, as `current` builds it: its round's would have been the same bytes)
    let file = out["metadata-location"].as_str().and_then(|m| lake.inside(m));
    if let Some(file) = file.filter(|f| current && !seen(f)) {
        put(file.as_str(), out["metadata"].to_string().into_bytes()).await?;
    }
    Ok(())
}

/// The objects this node wrote on request (`written`), by path, the newest 65,536: one forgotten is put again, and is
/// there already.
pub struct Written(Mutex<lru::LruCache<String, ()>>);

impl crate::lake_state::LakeState for Written {
    const NAME: &'static str = "iceberg_written";
    const ABOUT: &'static str = "the Iceberg manifest lists and metadata files it wrote when a client first loaded their version";
    fn make() -> Self { Written(Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(1 << 16).expect("not 0")))) }
}

/// The snapshots `served` lists: those the metadata lists (`listed_from`), and the kept ones before them whose files are
/// surely all still there, each one whose next version was published less than half the lake's retention (`retain_ms`,
/// --retain-secs) before `now`. The files a version lets go are deleted once the retention passes after it, and the half
/// leaves room for a version's publishing to lag behind its commit.
fn reaching_back(snapshots: &[(Value, String)], from: u64, now: u64, retain_ms: u64) -> &[(Value, String)] {
    let young = |(s, _): &(Value, String)| s["timestamp-ms"].as_u64().is_some_and(|t| t + retain_ms / 2 > now);
    let mut first = snapshots.len() - listed_from(snapshots, from).len();
    while first > 0 && young(&snapshots[first]) {
        first -= 1;
    }
    &snapshots[first..]
}

// ---------------------------------------------------------------- every table served (redesign step 14d-4)

/// Has the table an Iceberg version published with a state of its own (`i/`): a keyed table, whose versions are published
/// merged, one published before its record told its versions, or on a record not stamped yet? One published from its
/// record (`told`) is served as one not published is (`derived`), and takes another engine's commit when it publishes
/// Iceberg (`loaded`).
pub(crate) async fn is_published(lake: &Lake, table: &str) -> Result<bool> {
    Ok(lake.cat.get::<Published>(&state_key(table, &VIEW)).await?.is_some_and(|p| p.version > 0))
}

/// A table the REST catalog doesn't serve from its record, and why (`unserved`): a load of it is refused with these words.
#[derive(Debug)]
pub(crate) struct Unserved(pub(crate) String);

impl std::fmt::Display for Unserved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for Unserved {}

/// Whether the REST catalog lists table `name` (its `schema.table`) from its record: not one a statement still stages
/// (`sys::staged_for`), and one it serves (`unserved`). Its listing asks this, so the door uses no more than the catalog.
pub(crate) fn served_from_record(name: &str, meta: &TableMeta) -> bool { crate::sys::staged_for(name).is_none() && (unserved(meta).is_none() || crate::iceberg_own::is_own(meta)) }

/// The shown tables of `schema` that the catalog serves from their records (daily audit 12-06 M10). Each is read by its own
/// key from the catalog's parsed entries (`Catalog::meta`, 16 at a time), so a listing reads the tables it shows, not the
/// whole lake's. An entry that is missing, or doesn't read or parse, is left out: one bad entry doesn't fail the listing.
/// The REST catalog's listing of a namespace (`iceberg_rest::tables`).
#[cfg(feature = "doors")]
pub(crate) async fn served_in(lake: &Lake, schema: &str, shown: &std::collections::HashSet<&str>) -> std::collections::BTreeSet<String> {
    use futures::StreamExt;
    let names: Vec<String> = shown.iter().map(|t| t.to_string()).collect(); // (owned, so the handler's future is Send: no borrowed name across an await)
    futures::stream::iter(names)
        .map(|t| async move {
            let name = crate::text::join(schema, &t); // (the in-lake name: its record's key is `t/{name}`)
            let meta = lake.cat.meta(&crate::store::table_key(&name)).await.ok().flatten()?;
            served_from_record(&name, &meta).then_some(t)
        })
        .buffer_unordered(16)
        .filter_map(std::future::ready)
        .collect()
        .await
}

/// The formats table `name` publishes, as its entry says (`publish`, joined by commas); its entry not read, Iceberg alone.
/// A replace through the REST catalog keeps publishing them (`iceberg_rest::replaced`).
#[cfg(feature = "doors")]
pub(crate) async fn publishes(lake: &Lake, name: &str) -> String {
    lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(name)).await.ok().flatten().map_or_else(|| "iceberg".to_string(), |m| m.publish.join(","))
}

/// Why the REST catalog doesn't serve table `meta` from its record (`derived`), if it doesn't: what `publish = 'iceberg'`
/// refuses (`delta::refused`); a keyed table, whose files hold rows later ones replace until they're merged (published, its
/// versions are published merged); struct columns whose files wait to be checked for their fields' ids (`tier::unchecked`).
pub(crate) fn unserved(meta: &TableMeta) -> Option<String> {
    if !meta.key.is_empty() {
        return Some("it is a keyed table, whose files hold rows that later ones replace until they are merged: SET (publish = 'iceberg') publishes its versions merged".into());
    }
    if let Some(why) = crate::outside::refused(meta, "iceberg") {
        return Some(why);
    }
    if crate::tier::unchecked(meta) {
        return Some("its struct columns' files wait to be checked for their fields' ids".into());
    }
    fields(meta).is_none().then(|| "Iceberg has no type for one of its columns".into())
}

/// An object a served table's version names (`derived`), named for what it holds (`of`): `d-` and a hash, so every node
/// writes the same object under the same name, and a later version names one it holds still again.
fn derived_name(dir: &str, of: &[&[u8]], ending: &str) -> String {
    let held: Vec<u8> = of.iter().chain(&[&b"nulls counted"[..]]).flat_map(|b| [*b, b"\0"].concat()).collect(); // (`null_counts`: not a manifest from before)
    format!("{dir}/d-{}{ending}", crate::text::hex(&crate::manifest::named_by(&held)[..12]))
}

/// Put an object every node writes alike (`derived`), once: one there already is the same.
async fn put_once(lake: &Lake, path: &str, bytes: Vec<u8>) -> Result<()> {
    match lake.put(path, bytes).await {
        Err(e) if !matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::AlreadyExists { .. })) => Err(e),
        _ => Ok(()),
    }
}

/// An unpublished table as the REST catalog serves it (step 14d-4): from its record alone, one snapshot whose files are the
/// record's (None: no such table). A read never commits, so the catalog keeps nothing for it: the Iceberg manifests (one a
/// spec for each manifest of ours, and for the inline files), the manifest list and the metadata a client reads are
/// written when it loads the version, each named for what it holds (`derived_name`) and put if absent, so every node
/// writes the same objects and a later version names its unchanged manifests again. Every entry is sequence number 1 (a
/// delete file applies to a data file of the same number). The snapshot's id and sequence number are the commit that made
/// the version once the record is stamped (lake format 17, `stamps.rs`), and a load of the table's history (`history`)
/// lists the versions before it its stamps tell, each its own snapshot (`Making::history`); before that, one snapshot,
/// its id the version's print: what it holds. A table nobody loads costs nothing, and a plan writes nothing (`load`:
/// false), since it reads the record, a past version's too (`Scan::answer`). Refused (`Unserved`): a table `unserved` names.
async fn derived(lake: &Lake, table: &str, load: bool, history: bool) -> Result<Option<(Published, Value)>> {
    let Some(meta) = lake.table_meta_if(table).await? else { return Ok(None) };
    derive(lake, table, &meta, load, history).await
}

/// The objects the current version of a table served from its record names (`derived`), and those of the versions before
/// it its stamps tell: those the daily sweep keeps of its `d-` objects (`tier::sweep`, through `VIEW.in_use`). None for a
/// table not served so.
async fn derived_objects(lake: &Lake, table: &str, meta: &TableMeta) -> Result<Vec<String>> {
    if unserved(meta).is_some() || (!told(meta) && is_published(lake, table).await?) {
        return Ok(vec![]);
    }
    let Some((st, _)) = derive(lake, table, meta, false, true).await? else { return Ok(vec![]) };
    Ok(st.objects)
}

/// `derived`, of the table's record `meta`; `write`: its objects written (else only named, nothing kept); `history`: its
/// snapshots before the current one too (`history`), as a client loading them all asks.
async fn derive(lake: &Lake, table: &str, meta: &TableMeta, write: bool, history: bool) -> Result<Option<(Published, Value)>> {
    if let Some(why) = unserved(meta) {
        return Err(Unserved(format!("the Iceberg catalog serves {table} once it publishes Iceberg: {why}")).into());
    }
    let (Some(fields), Some(parts)) = (fields(meta), publishable(lake, meta).await?) else { return Ok(None) }; // (`unserved` refuses either)
    let (folder, layout) = (meta.folder(table), Layout::of(meta));
    let (dir, here, shape) = (metadata_dir(folder), lake.full(&format!("data/{folder}")), shape_of(&fields, &layout, meta));
    // (a table published before its record told its versions: the state it kept then, `before_record`; or the id alone a
    // CREATE OR REPLACE TABLE kept, `kept_id`)
    let before: Option<Published> = lake.cat.get(&state_key(table, &VIEW)).await?.filter(|p: &Published| !p.moved(&here));
    let uuid = uuid_of(lake, table, meta, before.as_ref());
    let schema = schema_of(fields, &layout);
    let framed = frame(lake, folder, &uuid, &schema, &layout, meta);
    // (what the version holds: where, its shape and frame, its files, and the commit that made it once the record is stamped)
    let inline = held_text(&parts.inline);
    let told = crate::stamps::newest(meta);
    let history = history && told.is_some(); // (before the record is stamped, no version before the current is told)
    let (shape_s, framed_s) = (shape.to_string(), framed.to_string());
    let print = {
        let c = told.map(|c| format!("{c}/{}", meta.stamped)).unwrap_or_default(); // (and from where: the history it tells)
        let b = before.as_ref().map(|b| b.version.to_string()).unwrap_or_default();
        let held: Vec<u8> = [here.as_bytes(), shape_s.as_bytes(), framed_s.as_bytes(), inline.as_bytes(), c.as_bytes(), b.as_bytes()].into_iter().chain(parts.manifests.iter().map(|m| m.path.as_bytes())).flat_map(|b| [b, b"\0"].concat()).collect();
        (i64::from_be_bytes(crate::manifest::named_by(&held)[..8].try_into().expect("8 bytes")) & i64::MAX).max(1)
    };
    let kept = lake.state::<Served>()?;
    // (a load takes only what was written, and writes what wasn't; a plan takes either; a load of its history, only that)
    let lock = |m: &Mutex<lru::LruCache<String, (i64, bool, bool, Arc<(Published, Value)>)>>| m.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(table).filter(|(p, w, h, _)| *p == print && (*w || !write) && (*h || !history)).map(|(_, _, h, x)| (*h, x.clone()));
    if let Some((listed, hit)) = lock(&kept.tables) {
        let (st, mut out) = (*hit).clone();
        if listed && !history {
            refs_only(&mut out["metadata"]); // (a load of refs alone gets the current snapshot, whatever the file lists)
        }
        return Ok(Some((st, out)));
    }
    let there: HashSet<String> = match write {
        true => futures::TryStreamExt::try_collect::<Vec<_>>(lake.store.list(Some(&object_store::path::Path::from(dir.as_str())))).await?.into_iter().map(|o| o.location.to_string()).collect(),
        false => HashSet::new(),
    };
    let mk = Making { lake, dir: dir.clone(), here: here.clone(), shape: shape_s, schema, layout, cols: columns(meta), write, named: meta.named.clone(), there };
    let mut st = Published { uuid, version: 1, shape, location: here.clone(), rows: (meta.came(), meta.purged()), derived: true, ..Default::default() };
    let mut sealed = vec![];
    // (each manifest of ours read and made Iceberg's side by side, as a plan reads them: one after another, a load of a table
    // of 100 manifests on S3-compatible storage took 12 s)
    let loads: Vec<_> = parts.manifests.iter().map(|m| made_of(&mk, &kept, m, format!("{}\0{here}\0{shape}", m.path), history)).collect();
    let made: Vec<_> = futures::TryStreamExt::try_collect(futures::StreamExt::buffered(futures::stream::iter(loads), 32)).await?;
    for (m, files, avros) in made {
        if let Some(files) = files.filter(|_| history) {
            sealed.push((m, files)); // (its files, which the versions before take theirs from)
        }
        let mut avros = avros.iter().cloned();
        if let Some(first) = avros.next() {
            st.manifests.insert(m.path.clone(), first);
        }
        st.more.insert(m.path.clone(), avros.collect());
    }
    if !parts.inline.is_empty() {
        let mut avros = mk.avros(inline.as_bytes(), &parts.inline).await?.into_iter();
        st.inline = avros.next();
        st.more.insert(String::new(), avros.collect());
    }
    st.more.retain(|_, v| !v.is_empty());
    (st.inlined, st.deleted) = inline_of(&parts.inline);
    // (its snapshot: numbered and timed by the commit that made it once the record is stamped, `stamps::newest`, so its
    // versions before have their own; else by its print and its newest row's time)
    let (id, seq, now) = match told {
        Some(c) => (c as i64, c, meta.moments.iter().find(|(m, _)| *m == c).map_or_else(|| made_at(meta, &parts.manifests), |(_, ms)| *ms)),
        None => (print, 1, made_at(meta, &parts.manifests)),
    };
    let list = format!("{dir}/d-snap-{print}.avro");
    let snapshot = mk.snapshot(meta, &st, id, seq, now, &list).await?;
    st.snapshots = match (history, told) {
        (true, Some(c)) => mk.history(meta, &mut st, &sealed, c, &kept).await?,
        _ => vec![],
    };
    let earlier = match (history, &before) {
        (true, Some(b)) if b.version > 0 => before_record(b, meta),
        _ => vec![],
    };
    if let (Some((last, _)), Some((first, _))) = (earlier.last(), st.snapshots.first_mut()) {
        first["parent-snapshot-id"] = last["snapshot-id"].clone();
    }
    st.snapshots.splice(0..0, earlier.iter().cloned());
    if let Some((parent, _)) = st.snapshots.last() {
        let mut s = snapshot.clone();
        s["parent-snapshot-id"] = parent["snapshot-id"].clone();
        st.snapshots.push((s, list));
    } else {
        st.snapshots.push((snapshot, list));
    }
    // (its metadata file: the first node's to load the version, its time the version's own; a client reads the answer's)
    let mut metadata = metadata_of(lake, folder, &framed, seq, now, &st.snapshots);
    metadata["metadata-log"] = json!([]); // (no earlier metadata file of it is kept)
    let path = match st.snapshots.len() {
        1 => format!("{dir}/d-{print}.metadata.json"),
        _ => derived_name(&dir, &[metadata.to_string().as_bytes()], ".metadata.json"),
    };
    mk.put(&path, metadata.to_string().into_bytes()).await?;
    let avros = st.manifests.values().chain(st.more.values().flatten()).chain(&st.inline).map(|a| a.path.clone());
    let lists = st.snapshots.iter().map(|(_, l)| l.clone());
    st.objects.extend(avros.chain(lists).chain([format!("{dir}/d-{print}.metadata.json"), path.clone()]));
    st.frame = Some(framed);
    let out = json!({"metadata-location": lake.full(&path), "metadata": metadata, "config": {}});
    if let (Some(b), true, false) = (&before, write, earlier.is_empty()) {
        written(lake, b, &earlier, &out).await?; // (their lists, where a client's load wrote them: `asked`)
    }
    let both = Arc::new((st, out));
    kept.tables.lock().unwrap_or_else(std::sync::PoisonError::into_inner).put(table.to_string(), (print, write, history, both.clone()));
    Ok(Some((*both).clone()))
}

/// Manifest `m` of ours as Iceberg's (`Making::avros`), kept on this node by `name` (its place and shape) once made, and
/// its files where the load lists its history (`history`) or the manifest is new here.
async fn made_of<'a>(mk: &Making<'_>, kept: &Served, m: &'a crate::manifest::Manifest, name: String, history: bool) -> Result<(&'a crate::manifest::Manifest, Option<Vec<DataFile>>, Arc<Vec<Avro>>)> {
    let write = mk.write;
    let known = kept.manifests.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&name).filter(|(w, _)| *w || !write).map(|(_, a)| a.clone());
    let files = match (&known, history) {
        (Some(_), false) => None,
        _ => Some(crate::manifest::files(mk.lake, m).await?),
    };
    let avros = match (known, &files) {
        (Some(a), _) => a,
        (None, files) => {
            let a = Arc::new(mk.avros(m.path.as_bytes(), files.as_deref().unwrap_or_default()).await?);
            kept.manifests.lock().unwrap_or_else(std::sync::PoisonError::into_inner).put(name, (write, a.clone()));
            a
        }
    };
    Ok((m, files, avros))
}

/// The id (`table-uuid`) table `meta`'s versions carry: the one its kept state names (`before`: published before its record
/// told its versions, or kept by a CREATE OR REPLACE TABLE, `kept_id`), that of the job of another engine's staged create
/// that made it (`MADE`), else the one worked out from where it is (`table_formats::outside_id`).
fn uuid_of(lake: &Lake, table: &str, meta: &TableMeta, before: Option<&Published>) -> String {
    match before {
        Some(b) if !b.uuid.is_empty() => b.uuid.clone(),
        _ => meta.made_by.as_deref().and_then(|j| j.strip_prefix(MADE)).map_or_else(|| crate::table_formats::outside_id(&lake.url, table, meta.made, "iceberg"), String::from),
    }
}

/// What CREATE OR REPLACE TABLE keeps of a table published from its record (`old`, `reset`), which has no state: its id
/// alone, so the new table's versions carry it as Iceberg's REPLACE keeps it (no version published: `is_published` says no).
fn kept_id(lake: &Lake, table: &str, old: &TableMeta) -> Vec<u8> { json(&Published { uuid: uuid_of(lake, table, old, None), ..Default::default() }) }

/// The snapshots a table published before its record told its versions listed (`before`, its `i/` state) that came before
/// the record's first (`TableMeta::stamped`), oldest first: listed before the record's, so a reader that started from one
/// still finds it, while every file they name is surely there. That is while the record tells its first version
/// (`stamps::files_at`) and that version let no file go: theirs are then files it holds. (Only those its metadata listed:
/// `listed_from`, after the last version that let a file go.)
fn before_record(before: &Published, meta: &TableMeta) -> Vec<(Value, String)> {
    let c0 = meta.stamped;
    let safe = crate::stamps::files_at(meta, c0).is_some() && !meta.took.contains(&c0) && !meta.moved.contains(&c0);
    let ours = |s: &Value| s["summary"][OURS].as_str().and_then(|v| v.parse::<u64>().ok()).or_else(|| s["summary"][OURS].as_u64());
    let first = |s: &Value| ours(s).is_some_and(|v| v < c0) && s["sequence-number"].as_u64().is_some_and(|n| n < c0); // (numbered below the record's)
    match safe {
        true => listed_from(&before.snapshots, before.listed_from).iter().filter(|(s, _)| first(s)).cloned().collect(),
        false => vec![],
    }
}

/// The first version a table's folder metadata lists (`folder`): the last that let a file go, whose files are kept only
/// until the lake's retention runs out (its record's `replaced`), while the file stays until the next version; those before
/// name them (I1, the 11-09 review: the history listed is one it can serve, as `listed_from`). 0: none let go. A load lists
/// every version its record tells, whose records go with their files (`stamps::told_from`).
fn let_go(meta: &TableMeta) -> u64 { meta.replaced.iter().map(|f| f.gone).max().unwrap_or(0) }

/// A load's metadata as a client that asks for refs alone (`snapshots=refs`) takes it: the snapshot `main` names, as
/// Iceberg's REST catalogs answer it; its metadata file still lists them all.
fn refs_only(metadata: &mut Value) {
    let current = metadata["current-snapshot-id"].clone();
    for key in ["snapshots", "snapshot-log"] {
        if let Some(list) = metadata[key].as_array_mut() {
            list.retain(|s| s["snapshot-id"] == current);
        }
    }
}

/// File `f`'s position-delete files, each with the commit that added it (`DataFile::deletes_added`; those it came with, its
/// own `since`).
fn deletes_since(f: &DataFile) -> Vec<(String, u64)> {
    let paths = f.deletes.iter().enumerate().filter_map(|(i, d)| match d {
        crate::scan::Delete::Positions { path, .. } => Some((i, path.clone())),
        _ => None,
    });
    paths.map(|(i, p)| (p, f.deletes_added.iter().rev().find(|(_, n, _)| *n as usize <= i).map_or(f.since.max(1), |(at, ..)| (*at).max(1)))).collect()
}

/// What a version's inline files hold, as its print and its inline manifest's name take it: each file's path, rows,
/// deleted rows and position-delete files.
fn held_text(files: &[DataFile]) -> String {
    let mut held = String::new();
    for f in files {
        held.push_str(&format!("{}\0{}\0{}", f.path, f.rows, f.deleted));
        for d in &f.deletes {
            if let crate::scan::Delete::Positions { path, .. } = d {
                held.push_str(&format!("\0{path}"));
            }
        }
        held.push('\n');
    }
    held
}

/// How a table served from its record makes its versions' objects (`derive`): their folder, the table's place, shape,
/// schema, layout and columns, and whether they are written (else only named).
struct Making<'a> {
    lake: &'a Lake,
    dir: String,
    here: String,
    shape: String,
    schema: Value,
    layout: Layout,
    cols: Vec<Column>,
    write: bool,
    /// The versions another engine's commit named (`TableMeta::named`): their snapshot ids.
    named: Vec<crate::stamps::Name>,
    /// The objects in `dir` when the version was made, listed once where its objects are written: one there is what this
    /// would write (`derived_name`), so it isn't written again (each a request: a load after a restart wrote ~230 objects
    /// that were there, seconds on S3-compatible storage).
    there: HashSet<String>,
}

impl Making<'_> {
    async fn put(&self, path: &str, bytes: Vec<u8>) -> Result<()> {
        match self.write && !self.there.contains(path) {
            true => put_once(self.lake, path, bytes).await,
            false => Ok(()),
        }
    }

    /// A manifest of ours, or inline files (`key`: what they are), as Iceberg manifests: one a spec, its data then its deletes.
    async fn avros(&self, key: &[u8], files: &[DataFile]) -> Result<Vec<Avro>> {
        let mut by_spec: BTreeMap<i32, Vec<&DataFile>> = BTreeMap::new();
        for f in files {
            crate::file_formats::published(f)?;
            by_spec.entry(self.layout.id_of(f.spec)).or_default().push(f);
        }
        let mut out = vec![];
        for (spec, files) in by_spec {
            for content in [0, 1].into_iter().filter(|c| *c == 0 || files.iter().any(|f| !f.deletes.is_empty())) {
                // (each entry the commit that put it in, `stamps`: those of the newest added by its snapshot, the others
                // listed as they were added before, so a writer's check of what was added since it read sees only new ones)
                let seqs: Vec<(String, u64)> = match content {
                    0 => files.iter().map(|f| (f.path.clone(), f.since.max(1))).collect(),
                    _ => files.iter().flat_map(|f| deletes_since(f)).collect(),
                };
                let v = seqs.iter().map(|(_, s)| *s).max().unwrap_or(1);
                let earlier = seqs.iter().filter(|(_, s)| *s != v).map(|(p, s)| (self.lake.full(p), (*s, self.id(*s)))).collect();
                // (an entry added by an engine's commit has its id until `TableMeta::named` lets the version go, then the commit's
                // number: another manifest, whose length the list says, so another name)
                let mut ids: Vec<(u64, i64)> = seqs.iter().map(|(_, s)| (*s, self.id(*s))).filter(|(s, id)| *id != *s as i64).collect();
                (ids.sort_unstable(), ids.dedup());
                let ids: String = ids.iter().map(|(s, id)| format!("\0{s}={id}")).collect();
                let of = format!("{spec}{ids}");
                let path = derived_name(&self.dir, &[key, self.here.as_bytes(), self.shape.as_bytes(), of.as_bytes()], &format!("-m{content}.avro"));
                let (a, body, _) = manifest_of(self.lake, path, &self.schema, &self.layout, spec, &self.cols, (v, self.id(v)), &files, content, &earlier)?;
                self.put(&a.path, body).await?;
                out.push(a);
            }
        }
        Ok(out)
    }

    /// Version `c`'s snapshot id: the one another engine's commit named it with (`stamps::Name`), else `c`.
    fn id(&self, c: u64) -> i64 { crate::stamps::id_of(&self.named, c) }

    /// Snapshot `seq` (its commit, or 1 unstamped) of the version whose manifests `st` names, its manifest list `list`
    /// written: its id `self.id`, or `id` unstamped; its summary how it changed the table (`stamps::operation`), the keys of
    /// the engine's commit that named it, and the version of ours it is (`OURS`).
    async fn snapshot(&self, meta: &TableMeta, st: &Published, id: i64, seq: u64, now: u64, list: &str) -> Result<Value> {
        let data = |a: &&Avro| a.content == 0;
        let all = named_at(st, seq);
        let (files, rows) = (all.iter().copied().filter(data).map(|a| a.files).sum::<u64>(), all.iter().copied().filter(data).map(|a| a.rows).sum::<u64>());
        let added: u64 = all.iter().copied().filter(data).filter(|a| a.seq == seq).map(|a| a.added.map_or(a.files, |x| x.0)).sum();
        let stamped = meta.stamped > 0 && seq >= meta.stamped;
        let mut summary = match stamped {
            true => meta.named.iter().find(|n| n.c == seq).map(|n| n.summary.clone()).unwrap_or_default(),
            false => Default::default(),
        };
        let op = match stamped {
            true => crate::stamps::operation(meta, seq, added > 0),
            false => "append",
        };
        for (k, v) in [("operation", op.to_string()), ("added-data-files", added.to_string()), ("total-data-files", files.to_string()), ("total-records", rows.to_string())] {
            summary.insert(k.into(), v.into());
        }
        if let Some(n) = crate::stamps::logged_at(meta, seq).filter(|_| stamped) {
            summary.insert(OURS.into(), n.to_string().into()); // (none: a rollback to it restores its time, `rollback`)
        }
        let id = if stamped { self.id(seq) } else { id };
        let snapshot = json!({"snapshot-id": id, "sequence-number": seq, "timestamp-ms": now, "manifest-list": self.lake.full(list), "schema-id": 0, "summary": summary});
        self.put(list, list_bytes(self.lake, st, &snapshot)).await?;
        Ok(snapshot)
    }

    /// The versions before the current one (`now`: its commit) that table `meta`'s stamps tell (`TableMeta::moments`), as
    /// snapshots, oldest first, each the parent of the next: each one's files the record's at its commit
    /// (`stamps::files_at`), a sealed manifest's Iceberg manifests the current version's when that version held them all
    /// as they are (`sealed`: each manifest's files), its id and sequence number its commit, its time the commit's. Each
    /// one's objects are named for what they hold, made once on this node (`Served::past`).
    async fn history(&self, meta: &TableMeta, st: &mut Published, sealed: &[(&crate::manifest::Manifest, Vec<DataFile>)], now: u64, kept: &Served) -> Result<Vec<(Value, String)>> {
        use futures::StreamExt;
        // Owned moments, so no closure over a borrow lives in the future (axum's handlers must be `Send` for every lifetime).
        let told: Vec<(u64, u64)> = meta.moments.iter().copied().filter(|&(c, _)| c < now && crate::stamps::files_at(meta, c).is_some()).collect();
        let made: Vec<Arc<((Value, String), Vec<String>)>> = futures::stream::iter(told.into_iter().map(|(c, ms)| self.past(meta, &*st, sealed, c, ms, kept))).buffered(16).try_collect().await?;
        let mut out: Vec<(Value, String)> = vec![];
        for x in made {
            let (mut snapshot, objects) = (*x).clone();
            if let Some((before, _)) = out.last() {
                snapshot.0["parent-snapshot-id"] = before["snapshot-id"].clone();
            }
            st.objects.extend(objects);
            out.push(snapshot);
        }
        Ok(out)
    }

    /// Past version `c` (made at `ms`) as `history` lists it: its snapshot, its manifest list and the objects it names, kept
    /// on this node once made.
    async fn past(&self, meta: &TableMeta, st: &Published, sealed: &[(&crate::manifest::Manifest, Vec<DataFile>)], c: u64, ms: u64, kept: &Served) -> Result<Arc<((Value, String), Vec<String>)>> {
        use crate::stamps::{as_of, files_at, held_at};
        let name = format!("{}\0{}\0{c}\0{:?}", self.here, self.shape, meta.made);
        if let Some(x) = kept.past.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&name).filter(|(w, _)| *w || !self.write).map(|(_, x)| x.clone()) {
            return Ok(x);
        }
        let mut then = Published { derived: true, ..Default::default() };
        for (m, files) in sealed {
            // (a manifest as it is now, every file held then with no delete since: the current version's; else its files as
            // they were then, copied only for such a manifest: a table of 100,000 files and 200 versions copied every file
            // for every version, 18 s a load)
            let whole = files.iter().all(|f| held_at(f, c) && f.deletes_added.iter().all(|(at, ..)| *at <= c));
            let avros = match whole {
                true => st.manifests.get(&m.path).into_iter().chain(st.more.get(&m.path).into_iter().flatten()).cloned().collect(),
                false if !files.iter().any(|f| held_at(f, c)) => vec![],
                false => {
                    let held: Vec<DataFile> = files.iter().filter(|f| held_at(f, c)).map(|f| as_of(f, c).into_owned()).collect();
                    self.avros(format!("{}\0{c}", m.path).as_bytes(), &held).await?
                }
            };
            then.more.insert(m.path.clone(), avros);
        }
        let inline: Vec<DataFile> = files_at(meta, c).into_iter().flatten().map(std::borrow::Cow::into_owned).collect();
        if !inline.is_empty() {
            then.more.insert(String::new(), self.avros(held_text(&inline).as_bytes(), &inline).await?);
        }
        let list = derived_name(&self.dir, &[b"snap", c.to_string().as_bytes(), self.here.as_bytes(), self.shape.as_bytes()], ".avro");
        let objects = then.more.values().flatten().map(|a| a.path.clone()).chain([list.clone()]).collect();
        let x = Arc::new(((self.snapshot(meta, &then, c as i64, c, ms, &list).await?, list), objects));
        kept.past.lock().unwrap_or_else(std::sync::PoisonError::into_inner).put(name, (self.write, x.clone()));
        Ok(x)
    }
}

/// When a version served from its record was made, in ms: its newest row's time (`_updated_at`), by the ranges its files and
/// its sealed manifests keep, else when the table was made. Every node names the same time, never its own clock's, and it is
/// never later than the version: a reader that holds a transaction open since before a load (DuckDB's iceberg reads a table
/// as of its transaction's start) finds the version was there then.
fn made_at(meta: &TableMeta, manifests: &[crate::manifest::Manifest]) -> u64 {
    use crate::bounds::Ranged;
    fn newest(r: &impl Ranged) -> Option<u64> {
        match r.end(crate::text::UPDATED, &crate::sys::time(), true) {
            Some(datafusion::common::ScalarValue::TimestampMicrosecond(Some(us), _)) => Some(us.max(0) as u64 / 1000),
            _ => None,
        }
    }
    let files = meta.files.iter().filter_map(newest);
    files.chain(manifests.iter().filter_map(newest)).max().or(meta.made.map(|(_, ms)| ms)).unwrap_or(0)
}

/// The tables this node served from their records lately (`derived`): each one's version (its print), state and answer, so
/// a load or plan of a version served already reads nothing; and the Iceberg manifests made for each manifest of ours (as
/// of a place and shape), so a later version makes only its new ones. Each says whether its objects were written: a plan
/// writes none, and a load takes only what was written (else it makes and writes it). Never needed for a right answer: one
/// forgotten is derived again, and its objects are put if absent.
pub struct Served {
    tables: Mutex<lru::LruCache<String, (i64, bool, bool, Arc<(Published, Value)>)>>,
    manifests: Mutex<lru::LruCache<String, (bool, Arc<Vec<Avro>>)>>,
    /// A past version's snapshot, its manifest list and the objects it names (`Making::history`), by the table's place,
    /// shape and the commit.
    past: Mutex<lru::LruCache<String, (bool, Arc<((Value, String), Vec<String>)>)>>,
}

impl crate::lake_state::LakeState for Served {
    const NAME: &'static str = "iceberg_served";
    const ABOUT: &'static str = "the tables it served through the Iceberg catalog from their records, and the Iceberg manifests it wrote for them";
    fn make() -> Self {
        fn n<V>(k: usize) -> Mutex<lru::LruCache<String, V>> {
            Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(k).expect("not 0")))
        }
        Served { tables: n(1 << 10), manifests: n(1 << 16), past: n(1 << 14) }
    }
}

// ---------------------------------------------------------------- scan planning from the catalog (redesign step 14)

/// A scan's plan as the REST catalog's `planTableScan` answers it: the files of the snapshot asked (the current one when
/// none is), each a file-scan task naming the position-delete files that delete its rows, the scan's filter its residual
/// (the client filters the rows it reads by it). The current snapshot, while the table's files are those it published, is
/// answered from the catalog's record of them (`in_step`), reading no Iceberg manifest, its files pruned by the filter; another
/// from the manifests it lists, every file. A client that plans on the server (PyIceberg 0.12, Iceberg's Java library from 1.11) so reads no
/// manifest of ours.
pub(crate) async fn plan(lake: &Lake, table: &str, asked: &Value, whole: Option<Arc<TableMeta>>) -> Result<Value, Refusal> {
    if !asked["start-snapshot-id"].is_null() {
        return Err(bad(format!("an incremental scan of {table} (start-snapshot-id): plan the scan of each snapshot instead")));
    }
    let scan = Scan { snapshot: asked["snapshot-id"].as_i64(), filter: asked["filter"].clone(), case: asked["case-sensitive"].as_bool().unwrap_or(true) };
    if let Some(answer) = scan.own(lake, table, &Span::default(), true).await? {
        return Ok(answer);
    }
    if let Some(answer) = scan.told(lake, table, &Span::default(), true, whole).await? {
        return Ok(answer);
    }
    let st = published(lake, table).await?;
    let current = st.snapshots.last().and_then(|(s, _)| s["snapshot-id"].as_i64());
    let scan = Scan { snapshot: scan.snapshot.or(current), ..scan };
    scan.answer(lake, table, &st, &Span::default(), true).await
}

/// A page of a plan (`fetchScanTasks`), by the token the plan's answer gave for it (`Next`): the scan planned again, as the
/// token says it, and the page's tasks.
pub(crate) async fn fetched(lake: &Lake, table: &str, token: &str) -> Result<Value, Refusal> {
    let next: Next = crate::avro::unhex(token).ok().and_then(|b| serde_json::from_slice(&b).ok()).ok_or_else(|| refused(404, "NoSuchPlanTaskException", format!("no plan task {token}")))?;
    if let Some(answer) = next.scan.own(lake, table, &next.span(), false).await? {
        return Ok(answer);
    }
    if let Some(answer) = next.scan.told(lake, table, &next.span(), false, None).await? {
        return Ok(answer);
    }
    let st = published(lake, table).await?;
    next.scan.answer(lake, table, &st, &next.span(), false).await
}

/// The most files one answer names: past it a plan answers its first files and a token for each page of the rest, which
/// the client fetches one at a time (`fetched`), so no answer holds a big table's files at once.
const PAGE: usize = 10_000;

/// A scan as a plan's tokens carry it: its snapshot (the current one's id when it was planned), its filter, and whether its
/// names are matched by case.
#[derive(Serialize, Deserialize, Clone)]
struct Scan {
    snapshot: Option<i64>,
    filter: Value,
    case: bool,
}

/// A page still to fetch: the scan, and the files it holds (`Span`), those after `after` (a later page always has one, so a
/// token of the pages by place they replace is no plan task) up to `until`.
#[derive(Serialize, Deserialize)]
struct Next {
    #[serde(flatten)]
    scan: Scan,
    after: String,
    until: Option<String>,
}

impl Next {
    fn span(&self) -> Span { Span { after: Some(self.after.clone()), until: self.until.clone() } }
}

/// The files a page holds, by their paths in order: those after `after` up to `until` (from the first, or to the last, when
/// none). Not by their places: the version's two forms (`Files`) hold its files in other orders, and the record's pruned by
/// the filter, so a place in one is another file in the other. A commit landing between a plan's pages, or another node
/// answering one, then made a page name files the plan had named, or skip some (12-05 audit H2). By path a page of either
/// form names the same files, less those the record's pruning drops, which no row of the scan is in.
#[derive(Default)]
struct Span {
    after: Option<String>,
    until: Option<String>,
}

impl Span {
    fn holds(&self, path: &str) -> bool { self.after.as_deref().is_none_or(|a| path > a) && self.until.as_deref().is_none_or(|u| path <= u) }
}

/// A data file as a plan names it, and its delete files.
struct Task {
    data: Value,
    deletes: Vec<Value>,
}

/// The table's published state, or the one it is served by from its record (`derived`), or no such table.
async fn published(lake: &Lake, table: &str) -> Result<Published, Refusal> {
    // (one published from its record keeps no state: a state it kept before is read for its versions before, not as now)
    let from_record = lake.table_meta_if(table).await.map_err(failed)?.is_some_and(|m| told(&m));
    let st: Option<Published> = match from_record {
        true => None,
        false => lake.cat.get(&state_key(table, &VIEW)).await.map_err(failed)?,
    };
    let no_table = || refused(404, "NoSuchTableException", format!("no table {table}"));
    match st.filter(|p| p.version > 0) {
        Some(st) => Ok(st),
        None => match derived(lake, table, false, false).await { // (a plan: the version as the record holds it, nothing written)
            Ok(st) => st.map(|(st, _)| st).ok_or_else(no_table),
            Err(e) => Err(match e.downcast_ref::<Unserved>() {
                Some(u) => bad(u.0.clone()),
                None => failed(e),
            }),
        },
    }
}

fn failed(e: anyhow::Error) -> Refusal { refused(500, "ServiceFailureException", crate::ext::said(&e)) }

impl Scan {
    fn filter(&self) -> Option<&Value> { Some(&self.filter).filter(|f| !f.is_null()) }

    /// The scan of an own table (I9 piece 10): the snapshot asked, or main's, of the metadata its entry points at, picked as
    /// a read at it picks one (`read_iceberg::snapshot`, `snapshot_from_id`: `table_formats::as_of`'s), and the tasks its
    /// manifests list (`from_manifests`, kept as a version's are: `Versions`). None: not an own table.
    async fn own(&self, lake: &Lake, table: &str, span: &Span, first: bool) -> Result<Option<Value>, Refusal> {
        let Some(meta) = lake.table_meta_if(table).await.map_err(failed)?.filter(|m| crate::iceberg_own::is_own(m)) else { return Ok(None) };
        let (_, m) = crate::iceberg_own::current(lake, table, &meta).await.map_err(failed)?;
        let options = self.snapshot.map(|id| BTreeMap::from([("snapshot_from_id".to_string(), id.to_string())])).unwrap_or_default();
        let snapshot = crate::read_iceberg::snapshot(&m, &options).map_err(|e| bad(format!("{table}: {}", crate::ext::said(&e))))?;
        let Some(snapshot) = snapshot else {
            return Ok(Some(paged(&[], &[], self, PAGE, first))); // (no snapshot yet: no rows)
        };
        let folder = format!("data/{}/metadata/", meta.folder(table));
        let uri = snapshot["manifest-list"].as_str().unwrap_or_default();
        let list = lake.inside(uri).filter(|p| p.starts_with(&folder) && !crate::lake_files::leaves(p)).ok_or_else(|| failed(anyhow::anyhow!("{table}: its snapshot's manifest list {uri} isn't in its folder")))?;
        let scan = Scan { snapshot: snapshot["snapshot-id"].as_i64(), ..self.clone() }; // (its pages' tokens name the snapshot planned)
        let versions = lake.state::<Versions>().map_err(failed)?;
        let lock = || versions.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let kept = lock().get(&list).cloned();
        let files = match kept {
            Some(files) => files,
            None => {
                let mut tasks = from_manifests(lake, &Layout::of(&meta), &lake.object(&list).await.map_err(failed)?).await.map_err(failed)?;
                tasks.sort_unstable_by(|a, b| path_of(a).cmp(path_of(b)));
                let files = Arc::new(Files::Listed(tasks));
                let weight = files.weight();
                let left = lock().put(list, files.clone(), weight);
                drop(left); // (after letting go of the lock)
                files
            }
        };
        page_of(lake, &meta, &files, &scan, span, PAGE, first).map(Some).map_err(failed)
    }

    /// The scan of a table served from its record whose stamps tell the version asked (the current one when none is):
    /// its files from the record alone (`past_of`), kept by the version, the Iceberg objects a load makes of it neither made
    /// nor read (a node just started reads its manifests of ours once, as a plan of a past version did). None: a scan the
    /// path through the table's state answers (`answer`), a snapshot listed from before its record told its versions.
    async fn told(&self, lake: &Lake, table: &str, span: &Span, first: bool, whole: Option<Arc<TableMeta>>) -> Result<Option<Value>, Refusal> {
        let meta = match whole {
            Some(meta) => meta,
            None => match lake.table_meta_if(table).await.map_err(failed)? {
                Some(meta) => meta,
                None => return Ok(None),
            },
        };
        let Some(newest) = crate::stamps::newest(&meta).filter(|_| served_from_record(table, &meta)) else { return Ok(None) };
        let c = match self.snapshot {
            None => newest,
            Some(id) => match crate::stamps::commit_of(&meta, id) {
                Some(c) if c == newest || meta.moments.iter().any(|(m, _)| *m == c) => c,
                _ => return Ok(None),
            },
        };
        if c > meta.at || crate::stamps::files_at(&meta, c).is_none() {
            return Ok(None);
        }
        let scan = Scan { snapshot: Some(crate::stamps::id_of(&meta.named, c)), filter: self.filter.clone(), case: self.case };
        let files = past_of(lake, table, &meta, c).await.map_err(failed)?;
        page_of(lake, &meta, &files, &scan, span, PAGE, first).map(Some).map_err(failed)
    }

    /// Its plan's page of the files `span` holds (`page_of`), of its snapshot's files (`files_of`).
    async fn answer(&self, lake: &Lake, table: &str, st: &Published, span: &Span, first: bool) -> Result<Value, Refusal> {
        let meta = lake.table_meta_if(table).await.map_err(failed)?.ok_or_else(|| refused(404, "NoSuchTableException", format!("no table {table}")))?;
        let current = self.snapshot == st.snapshots.last().and_then(|(s, _)| s["snapshot-id"].as_i64());
        // (a past version of a table served from its record, which its stamps tell: its files from the record, nothing read
        // of the objects a load made of it)
        let past = self.snapshot.filter(|_| st.derived && !current).and_then(|id| crate::stamps::commit_of(&meta, id)).filter(|c| *c <= meta.at && crate::stamps::files_at(&meta, *c).is_some());
        if let Some(c) = past {
            let files = past_of(lake, table, &meta, c).await.map_err(failed)?;
            return page_of(lake, &meta, &files, self, span, PAGE, first).map_err(failed);
        }
        let mut list = st.snapshots.iter().find(|(s, _)| s["snapshot-id"].as_i64() == self.snapshot).map(|(_, l)| l.clone());
        // (an earlier version of a table served from its record, which a client loaded: its list, by its name)
        if let Some(id) = self.snapshot.filter(|_| list.is_none() && st.derived) {
            let named = format!("{}/d-snap-{id}.avro", metadata_dir(meta.folder(table)));
            list = lake.store.head(&Path::from(named.as_str())).await.is_ok().then_some(named);
        }
        if list.is_none() && !current {
            return Err(bad(format!("{table} has no snapshot {}", self.snapshot.map_or("at all".into(), |i| i.to_string()))));
        }
        let files = files_of(lake, table, &meta, st, list.as_deref(), current).await.map_err(failed)?;
        page_of(lake, &meta, &files, self, span, PAGE, first).map_err(failed)
    }
}

/// The versions this node planned lately, a lake's (its state, `lake_state.rs`): each one's files as its plans read them
/// (`Files`), by the version's manifest list. A version's files never change, so a plan and the pages after it read them
/// once, and each plan prunes them by its own filter in memory. At most `KEPT` bytes and 64 versions, the least recently
/// used going first, charged to the lake's line (`cache_bytes{cache="iceberg_plans"}`), which takes them back when it
/// needs the memory; never needed for a right answer (a version not kept is read again).
pub struct Versions(Mutex<ByteLru<String, Arc<Files>>>);

/// The most the kept versions hold, a lake's: a version of some 100,000 files of a few columns each is charged about 100 MB.
const KEPT: usize = 512 << 20;

impl crate::lake_state::LakeState for Versions {
    const NAME: &'static str = "iceberg_plans";
    const ABOUT: &'static str = "the files of the table versions it planned Iceberg scans of lately, by version";
    fn make() -> Self { Versions(Mutex::new(ByteLru::new(KEPT).with_count(64))) }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Versions {
    fn held(&self) -> usize { crate::ledger::Charged::held(&self.0) }
    fn give_back(&self, bytes: usize) -> usize { crate::ledger::Charged::give_back(&self.0, bytes) }
    fn gives_back(&self) -> bool { true }
}

/// A version's files as its plans read them.
enum Files {
    /// The catalog's record of them, the table's current version's while it is in step (`in_step`): each of its manifests
    /// (each one's files ending at its `ends`), then its inline files; a plan prunes them as a query does
    /// (`manifest::lists_kept`, `may_match`). `paths`: each file's as a task names it; `order`: the files by those (`Span`).
    Record { manifests: Vec<crate::manifest::Manifest>, ends: Vec<usize>, files: Vec<DataFile>, paths: Vec<String>, order: Vec<u32> },
    /// The tasks its Iceberg manifests list (`from_manifests`), every file, by their paths (`Span`).
    Listed(Vec<Task>),
}

impl Files {
    /// About the bytes it holds, as its cache charges it: each file's own and its texts', a column's range about 96.
    fn weight(&self) -> usize {
        let value = |v: &Value| v.to_string().len() * 2;
        match self {
            Files::Record { files, paths, .. } => files.iter().zip(paths).map(|(f, p)| std::mem::size_of::<DataFile>() + f.path.len() + f.part.len() + 96 * (f.stats.len() + f.bounds.len() + f.sizes.len()) + f.deletes.len() * 160 + p.len() + 28).sum(),
            Files::Listed(tasks) => tasks.iter().map(|t| value(&t.data) + t.deletes.iter().map(value).sum::<usize>()).sum(),
        }
    }
}

/// A version's files (`Files`): those this node keeps for its manifest list `list` (`Versions`), else read and kept. The
/// table's current version, while it is in step, from the catalog's record of them; any other from its manifests.
async fn files_of(lake: &Lake, table: &str, meta: &TableMeta, st: &Published, list: Option<&str>, current: bool) -> Result<Arc<Files>> {
    let versions = lake.state::<Versions>()?;
    let lock = || versions.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(kept) = list.and_then(|l| lock().get(l).cloned()) {
        return Ok(kept);
    }
    let parts = match current {
        true => in_step(lake, table, meta, st).await?,
        false => None,
    };
    let files = Arc::new(match (parts, list) {
        (Some(parts), _) => recorded(lake, parts, None).await?,
        (None, Some(list)) => {
            let mut tasks = from_manifests(lake, &Layout::of(meta), &list_of(lake, st, list).await?).await?;
            tasks.sort_unstable_by(|a, b| path_of(a).cmp(path_of(b)));
            Files::Listed(tasks)
        }
        (None, None) => anyhow::bail!("{table} has no snapshot at all"),
    });
    if let Some(list) = list {
        let weight = files.weight();
        let left = lock().put(list.to_string(), files.clone(), weight);
        drop(left); // (after letting go of the lock)
    }
    Ok(files)
}

/// A past version `c` of a table served from its record, as its plans read it (`Files::Record`): its files as the record's
/// stamps tell them (`stamps::files_at`, a sealed one by `held_at`), kept as a version's are (`Versions`).
async fn past_of(lake: &Lake, table: &str, meta: &TableMeta, c: u64) -> Result<Arc<Files>> {
    let versions = lake.state::<Versions>()?;
    let key = format!("{table}@{c}\0{:?}", meta.made);
    if let Some(kept) = versions.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&key).cloned() {
        return Ok(kept);
    }
    let parts = publishable(lake, meta).await?.context("a table served from its record")?;
    let at = (crate::stamps::newest(meta) != Some(c)).then_some((meta, c)); // (the current version: the record's files as they are)
    let files = Arc::new(recorded(lake, parts, at).await?);
    let weight = files.weight();
    let left = versions.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).put(key, files.clone(), weight);
    drop(left); // (after letting go of the lock)
    Ok(files)
}

/// The table's files as the catalog's record holds them (`Files::Record`), read from its manifests of ours once; `at`: as
/// they were at a commit, by the record's stamps (`stamps::files_at`).
async fn recorded(lake: &Lake, parts: Parts, at: Option<(&TableMeta, u64)>) -> Result<Files> {
    use crate::stamps::{files_at, held_at, rewound};
    let loads: Vec<_> = parts.manifests.iter().map(|m| crate::manifest::files(lake, m)).collect();
    let read: Vec<Vec<DataFile>> = futures::StreamExt::buffered(futures::stream::iter(loads), 32).try_collect().await?;
    let (mut files, mut ends) = (vec![], vec![]);
    for f in read {
        match at {
            Some((_, c)) => files.extend(f.into_iter().filter(|f| held_at(f, c)).map(|f| rewound(f, c))),
            None => files.extend(f),
        }
        ends.push(files.len());
    }
    match at {
        Some((meta, c)) => files.extend(files_at(meta, c).into_iter().flatten().map(std::borrow::Cow::into_owned)),
        None => files.extend(parts.inline),
    }
    let paths: Vec<String> = files.iter().map(|f| lake.full(&f.path)).collect();
    let mut order: Vec<u32> = (0..files.len() as u32).collect();
    order.sort_unstable_by(|a, b| paths[*a as usize].cmp(&paths[*b as usize]));
    Ok(Files::Record { manifests: parts.manifests, ends, files, paths, order })
}

/// A task's data file's path.
fn path_of(t: &Task) -> &str { t.data["file-path"].as_str().unwrap_or_default() }

/// The answer of a plan's page of a version's `files`, those `span` holds by their paths: of the catalog's record, those the
/// scan's filter may match (`pruning`), each made a task as the page names it; or the tasks listed. A plan's own answer
/// (`first`) holds its first `page` of them, a fetched page all it spans.
fn page_of(lake: &Lake, meta: &TableMeta, files: &Files, scan: &Scan, span: &Span, page: usize, first: bool) -> Result<Value> {
    let page = page.max(1);
    let mine = |n: usize| if first { n.min(page) } else { n };
    match files {
        Files::Record { manifests, ends, files, paths, order } => {
            let schema = meta.schema()?;
            let filters: Vec<datafusion::prelude::Expr> = scan.filter().and_then(|f| pruning(meta, &schema, f, scan.case)).into_iter().collect();
            let mut matched = vec![filters.is_empty(); files.len()];
            if !filters.is_empty() {
                let (mut maybe, mut start) = (vec![], 0);
                for (end, k) in ends.iter().zip(crate::manifest::lists_kept(manifests, &filters, &schema)) {
                    if k {
                        maybe.extend(start..*end);
                    }
                    start = *end;
                }
                maybe.extend(start..files.len()); // (the inline files)
                let of: Vec<&DataFile> = maybe.iter().map(|&i| &files[i]).collect();
                for (i, m) in maybe.iter().zip(crate::manifest::may_match(meta, &of, &filters, &schema)) {
                    matched[*i] = m;
                }
            }
            let kept: Vec<usize> = order.iter().map(|&i| i as usize).filter(|&i| matched[i] && span.holds(&paths[i])).collect();
            let layout = Layout::of(meta);
            let tasks = kept[..mine(kept.len())].iter().map(|&i| task_of(lake, &layout, &files[i])).collect::<Result<Vec<_>>>()?;
            Ok(paged(&tasks.iter().collect::<Vec<_>>(), &kept.iter().map(|&i| paths[i].as_str()).collect::<Vec<_>>(), scan, page, first))
        }
        Files::Listed(tasks) => {
            let kept: Vec<&Task> = tasks.iter().filter(|t| span.holds(path_of(t))).collect();
            Ok(paged(&kept[..mine(kept.len())], &kept.iter().map(|t| path_of(t)).collect::<Vec<_>>(), scan, page, first))
        }
    }
}

/// The answer of a plan's page, its own `tasks`: each with the scan's filter as its residual, and the delete files they name.
/// A plan's own answer (`first`) says it is completed and gives a token for each later page of `page` of the plan's files,
/// whose `paths` are in order: the span after the last of the page before, up to its own last (`Span`).
fn paged(tasks: &[&Task], paths: &[&str], scan: &Scan, page: usize, first: bool) -> Value {
    let mut plan = Plan::default();
    for t in tasks {
        let named = t.deletes.iter().map(|d| plan.delete(d["file-path"].as_str().unwrap_or_default(), || d.clone())).collect();
        plan.task(t.data.clone(), named, scan.filter());
    }
    let mut out = json!({"delete-files": plan.deletes, "file-scan-tasks": plan.tasks});
    if first {
        out["status"] = json!("completed");
        let page = page.max(1);
        let later: Vec<String> = (page..paths.len()).step_by(page).map(|from| {
            let until = (from + page < paths.len()).then(|| paths[from + page - 1].to_string()); // (the last page: to the end)
            let next = Next { scan: scan.clone(), after: paths[from - 1].to_string(), until };
            crate::text::hex(&serde_json::to_vec(&next).unwrap_or_default())
        }).collect();
        if !later.is_empty() {
            out["plan-tasks"] = json!(later);
        }
    }
    out
}

/// The table's files as the catalog records them, if they are still those its last version published: its manifests of
/// ours, its inline files and their deleted rows, in the same place.
async fn in_step(lake: &Lake, table: &str, meta: &TableMeta, st: &Published) -> Result<Option<Parts>> {
    let Some(parts) = publishable(lake, meta).await? else { return Ok(None) };
    let same = parts.manifests.len() == st.manifests.len() && parts.manifests.iter().all(|m| st.manifests.contains_key(&m.path));
    Ok((same && !st.moved(&lake.full(&format!("data/{}", meta.folder(table)))) && !st.inline_changed(&parts.inline)).then_some(parts))
}

/// A file of the catalog's record as a plan's task names it, with the position-delete files it names.
fn task_of(lake: &Lake, layout: &Layout, f: &DataFile) -> Result<Task> {
    crate::file_formats::published(f)?; // (a file kept in another format: no client reads it as Parquet)
    let spec = layout.id_of(f.spec);
    let fields = layout.parts_of(spec);
    let partition: Vec<Value> = fields.iter().zip(values_of(fields, &f.part)?).map(|(p, v)| json_of(p, &v)).collect();
    let deletes = f.deletes.iter().filter_map(|d| match d {
        crate::scan::Delete::Positions { path, rows, bytes, .. } => Some(content_file("position-deletes", spec, &partition, &lake.full(path), *rows, *bytes)),
        _ => None,
    }).collect();
    Ok(Task { data: content_file("data", spec, &partition, &lake.full(&f.path), f.rows, f.bytes), deletes })
}

/// A scan's filter (Iceberg's JSON expression) as a filter on the table's stored columns, to prune its files by:
/// each side of an AND that can be said (so the files kept are a superset of those it matches), anything else said in
/// full (`said`) or not at all. None: every file.
fn pruning(meta: &TableMeta, schema: &datafusion::arrow::datatypes::SchemaRef, e: &Value, case: bool) -> Option<datafusion::prelude::Expr> {
    if e["type"] == "and" {
        return match (pruning(meta, schema, &e["left"], case), pruning(meta, schema, &e["right"], case)) {
            (Some(l), Some(r)) => Some(l.and(r)),
            (l, r) => l.or(r),
        };
    }
    said(meta, schema, e, case)
}

/// `e` in full as a filter on stored columns, if it can be said: a comparison a file's range decides the same way for
/// Iceberg as for SQL (=, <, <=, >, >=, IN: a NULL matches none), of a column by its name and a value of its type, and an
/// AND or an OR of such. Not NOT, !=, NOT IN (Iceberg's match a NULL), a NaN's or a prefix's test, a transform's term.
fn said(meta: &TableMeta, schema: &datafusion::arrow::datatypes::SchemaRef, e: &Value, case: bool) -> Option<datafusion::prelude::Expr> {
    use datafusion::prelude::{lit, Expr};
    if *e == Value::Bool(false) || e["type"] == "false" {
        return Some(lit(false));
    }
    let kind = e["type"].as_str()?;
    if let Some(op) = match kind {
        "and" => Some(Expr::and as fn(Expr, Expr) -> Expr),
        "or" => Some(Expr::or as fn(Expr, Expr) -> Expr),
        _ => None,
    } {
        return Some(op(said(meta, schema, &e["left"], case)?, said(meta, schema, &e["right"], case)?));
    }
    let name = e["term"].as_str()?;
    let list = meta.column_list();
    let mut named = list.stored_order().filter(|c| if case { c.name == name } else { c.name.eq_ignore_ascii_case(name) });
    let c = named.next()?;
    if named.next().is_some() {
        return None; // (`ID` and `id`, read case-insensitively: which one is meant isn't known, so neither rules a file out, 12-05 audit M13)
    }
    let t = schema.field_with_name(&c.stored).ok()?.data_type().clone();
    let value = |v: &Value| -> Option<Expr> {
        let text = match v {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            Value::Bool(b) => b.to_string(),
            _ => return None,
        };
        Some(lit(datafusion::common::ScalarValue::try_from_string(text, &t).ok()?))
    };
    let column = Expr::Column(datafusion::common::Column::new_unqualified(c.stored.clone()));
    Some(match kind {
        "eq" => column.eq(value(&e["value"])?),
        "lt" => column.lt(value(&e["value"])?),
        "lt-eq" => column.lt_eq(value(&e["value"])?),
        "gt" => column.gt(value(&e["value"])?),
        "gt-eq" => column.gt_eq(value(&e["value"])?),
        "in" => column.in_list(e["values"].as_array()?.iter().map(value).collect::<Option<Vec<_>>>()?, false),
        _ => return None,
    })
}

/// A snapshot's manifest list, by its path `list`: one written on request (`asked`) from the state, whether or not it is
/// written yet (`list_bytes`); one its round wrote, read.
async fn list_of(lake: &Lake, st: &Published, list: &str) -> Result<bytes::Bytes> {
    match st.snapshots.iter().find(|(s, l)| l == list && on_request(s, l)) {
        Some((snapshot, _)) => Ok(list_bytes(lake, st, snapshot).into()),
        None => lake.object(list).await,
    }
}

/// The plan from the Iceberg manifests a snapshot lists (its manifest list, `list`): a position-delete file applies to the
/// data files of its spec and partition added at or before its sequence number, as Iceberg has it.
async fn from_manifests(lake: &Lake, layout: &Layout, list: &[u8]) -> Result<Vec<Task>> {
    let manifests = crate::avro::records(list)?;
    let read = futures::future::try_join_all(manifests.iter().map(async |m| -> Result<Vec<Value>> {
        let path = lake.inside(m["manifest_path"].as_str().unwrap_or_default()).context("a manifest outside the lake")?;
        crate::avro::records(&lake.object(&path).await?)
    })).await?;
    let (mut data, mut deletes) = (vec![], vec![]); // (spec, sequence number, file)
    for (m, entries) in manifests.iter().zip(&read) {
        let spec = m["partition_spec_id"].as_i64().unwrap_or(0) as i32;
        let fields = layout.parts_of(spec);
        for e in entries.iter().filter(|e| e["status"].as_i64() != Some(2)) {
            let d = &e["data_file"];
            let seq = e["sequence_number"].as_u64().or_else(|| m["sequence_number"].as_u64()).unwrap_or(0); // (none: the manifest's)
            let partition: Vec<Value> = fields.iter().map(|p| json_of(p, &raw(&d["partition"][&p.name]))).collect();
            let (path, rows, bytes) = (d["file_path"].as_str().unwrap_or_default(), d["record_count"].as_u64().unwrap_or(0), d["file_size_in_bytes"].as_u64().unwrap_or(0));
            match d["content"].as_i64().unwrap_or(0) {
                0 => data.push((spec, seq, content_file("data", spec, &partition, path, rows, bytes))),
                1 => deletes.push((spec, seq, content_file("position-deletes", spec, &partition, path, rows, bytes))),
                _ => anyhow::bail!("{path}: an equality-delete file, which Pondra's snapshots don't list"),
            }
        }
    }
    Ok(data.into_iter().map(|(spec, seq, file)| {
        let named = deletes.iter().filter(|(s, q, d)| *s == spec && *q >= seq && d["partition"] == file["partition"]).map(|(_, _, d)| d.clone()).collect();
        Task { data: file, deletes: named }
    }).collect())
}

/// A plan as it is put together: its file-scan tasks, and the delete files they name, each listed once (by its place).
#[derive(Default)]
struct Plan {
    tasks: Vec<Value>,
    deletes: Vec<Value>,
    at: std::collections::HashMap<String, usize>,
}

impl Plan {
    /// The place in the plan's delete files of the one at `path` (`file` gives it, the first time).
    fn delete(&mut self, path: &str, file: impl FnOnce() -> Value) -> usize {
        *self.at.entry(path.to_string()).or_insert_with(|| {
            self.deletes.push(file());
            self.deletes.len() - 1
        })
    }

    fn task(&mut self, data: Value, deletes: Vec<usize>, filter: Option<&Value>) {
        let mut task = json!({"data-file": data});
        if !deletes.is_empty() {
            task["delete-file-references"] = json!(deletes);
        }
        if let Some(f) = filter {
            task["residual-filter"] = f.clone();
        }
        self.tasks.push(task);
    }

}

/// A data or delete file as the REST catalog's plans name it.
fn content_file(content: &str, spec: i32, partition: &[Value], path: &str, rows: u64, bytes: u64) -> Value {
    json!({"spec-id": spec, "partition": partition, "content": content, "file-path": path, "file-format": "parquet", "file-size-in-bytes": bytes, "record-count": rows})
}

/// A partition value as the REST catalog's JSON has it (Iceberg's single-value serialization): a date (a date's identity,
/// or a day) as `2024-01-31`, a timestamp's identity as `2024-01-31T10:00:00.000001` (`+00:00` with a zone), the rest as they are.
fn json_of(p: &Part, v: &Pv) -> Value {
    use crate::partition::Transform;
    let day = |n: i64| chrono::DateTime::from_timestamp(n * 86_400, 0).map_or(Value::Null, |t| json!(t.format("%Y-%m-%d").to_string()));
    match (v, &p.transform, &p.dt) {
        (Pv::Null, ..) => Value::Null,
        (Pv::Text(s), ..) => json!(s),
        (Pv::Bool(b), ..) => json!(b),
        (Pv::Long(n), Transform::Time("day"), _) | (Pv::Long(n), Transform::Identity, DataType::Date32) => day(*n),
        (Pv::Long(n), Transform::Identity, DataType::Timestamp(_, zone)) => chrono::DateTime::from_timestamp_micros(*n).map_or(Value::Null, |t| {
            json!(format!("{}{}", t.format("%Y-%m-%dT%H:%M:%S%.6f"), if zone.is_some() { "+00:00" } else { "" }))
        }),
        (Pv::Long(n), ..) => json!(n),
    }
}

/// A partition value as a manifest's record holds it, read back (`crate::avro::records`).
fn raw(v: &Value) -> Pv {
    match v {
        Value::String(s) => Pv::Text(s.clone()),
        Value::Bool(b) => Pv::Bool(*b),
        Value::Number(n) => n.as_i64().map_or(Pv::Null, Pv::Long),
        _ => Pv::Null,
    }
}

// ---------------------------------------------------------------- other engines' appends (ADR-028)

pub use crate::outside::Named; // (another engine's commit whose version is being published: the section's word for it)
pub use crate::adopt::{Commit, CONFLICT};

/// The job of a table another engine's staged create made, before the uuid it gave it (`publish`).
pub(crate) const MADE: &str = "iceberg-create:";

/// The leader's answer when a commit's deletes are files of values (equality deletes), which an append table takes
/// as position deletes.
const EQUALITY: &str = "equality-delete files: an append table takes deletes by position (Spark writes those: the table's write.delete.mode = merge-on-read), or its rows' files rewritten (copy-on-write)";
/// …and when it refused the commit before recording anything: 400.
pub const REFUSED: &str = "Pondra refused the commit";

/// A refusal: the status it is answered with, and the body (`{"error": …}`, as the REST catalog has it).
pub(crate) type Refusal = (http::StatusCode, Value);

pub(crate) fn refused(code: u16, kind: &str, message: String) -> Refusal {
    (http::StatusCode::from_u16(code).expect("a status"), json!({"error": {"message": message, "type": kind, "code": code}}))
}

pub(crate) fn bad(message: String) -> Refusal { refused(400, "BadRequestException", message) }

pub(crate) fn conflict(message: String) -> Refusal { refused(409, "CommitFailedException", message) }

/// A rollback, main set to an older snapshot alone (Spark's `rollback_to_snapshot`, `set_current_snapshot`,
/// `rollback_to_timestamp`; PyIceberg's `manage_snapshots`), as the snapshot and what the door restores for it, Pondra's
/// `RESTORE TABLE … TO` that (the Iceberg review's I6): the version of ours the snapshot was published at (`OURS`, redesign
/// step 14a), the table as Pondra held it then, which the snapshot showed up to a tier round behind; or, for a snapshot
/// published before that was kept, its time. None: the commit asks something else.
pub(crate) fn rollback(meta: &Value, asked: &Value) -> Option<Result<(i64, String), Refusal>> {
    let [u] = asked["updates"].as_array()?.as_slice() else { return None };
    if u["action"] != "set-snapshot-ref" || u["ref-name"] != "main" {
        return None;
    }
    let to = u["snapshot-id"].as_i64()?;
    let snapshot = meta["snapshots"].as_array().into_iter().flatten().find(|s| s["snapshot-id"].as_i64() == Some(to));
    let ours = snapshot.and_then(|s| s["summary"][OURS].as_str()?.parse::<u64>().ok()).map(|v| format!("VERSION AS OF {v}"));
    // (to the end of that millisecond: a snapshot's time is when it was published, at or after its commit, which Pondra keeps
    // to the microsecond)
    let then = || snapshot.and_then(|s| s["timestamp-ms"].as_i64()).map(|ms| format!("TIMESTAMP AS OF to_timestamp_micros({})", ms * 1000 + 999));
    Some(ours.or_else(then).map(|back| (to, back)).ok_or_else(|| bad(format!("a rollback to snapshot {to}: not one the table lists (it lists those whose files are still there)"))))
}

/// A commit that asks what Pondra's SQL does another way, refused naming that way (the Iceberg review's I6): a replace
/// of the table (Iceberg's replace drops main's ref first), an expiry of snapshots, a change of its partitioning. (A
/// rollback, main set to an older snapshot alone, is `parse`'s; a compaction, a snapshot that does replace, too.)
pub(crate) fn instead(table: &str, asked: &Value) -> Result<(), Refusal> {
    let updates = asked["updates"].as_array().map(Vec::as_slice).unwrap_or_default();
    let asks = |actions: &[&str]| updates.iter().find(|u| actions.iter().any(|a| u["action"] == *a));
    if updates.iter().any(|u| u["action"] == "remove-snapshot-ref" && u["ref-name"] == "main") {
        return Err(bad(format!("a replace of {table} in a transaction of several tables: commit it on its own, which Pondra takes as its CREATE OR REPLACE TABLE {table}"))); // (on its own: `iceberg_rest::replaced`)
    }
    if updates.iter().any(|u| u["action"] == "remove-snapshots" && u["snapshot-ids"].as_array().is_some_and(|ids| !ids.is_empty())) { // (none named: nothing asked, `iceberg_rest::update`)
        return Err(bad(format!("an expiry of {table}'s snapshots (Spark's expire_snapshots): Pondra lets a table's past go itself, once the lake's retention passes (pondra serve --retain-secs), and its Iceberg metadata lists only the snapshots still kept")));
    }
    if let Some(u) = asks(&["add-spec", "set-default-spec", "remove-partition-specs"]) {
        return Err(bad(format!("a change of {table}'s partitioning ({}): a Pondra table keeps the PARTITION BY it was made with", u["action"].as_str().unwrap_or_default())));
    }
    Ok(())
}

/// A table's commit as the node that takes it gets it ready for the leader: parsed (a schema change
/// with it refused), checked against the table as published, its files' footers read (or its
/// rows written as the table's own files) and the files its deletes name read. None: it is in
/// already. `who` commits it: the rights its changes ask are its.
pub(crate) async fn prepare(lake: &Lake, name: &str, current: &Value, asked: &Value, who: &crate::auth::Principal) -> Result<Option<Commit>, Refusal> { prepare_as(lake, name, current, asked, true, who).await }

/// …`as_written`: false, the files' rows copied into the table's own files even where they could be its as written (a
/// replace whose files' field ids aren't the new table's: the copy reads them by name).
pub(crate) async fn prepare_as(lake: &Lake, name: &str, current: &Value, asked: &Value, as_written: bool, who: &crate::auth::Principal) -> Result<Option<Commit>, Refusal> {
    let meta = lake.cat.get::<TableMeta>(&crate::store::table_key(name)).await.ok().flatten().ok_or_else(|| bad(format!("no table {name}")))?;
    let mut c = parse(lake, name, &current["metadata"], asked).await?;
    c.filled = meta.filled.clone();
    // (a user's: taking rows out asks DELETE, and a keyed table's rows replace their keys', UPDATE: S11. A replace's
    // staged table, which no user may write, is asked as the table it replaces: `iceberg_rest::replaced`)
    let (replaces, deletes) = (!meta.key.is_empty() && !c.incoming.is_empty(), !c.removed.is_empty() || !c.deletes.is_empty() || !c.equality.is_empty());
    let asked_of = crate::sys::staged_for(name).unwrap_or(name);
    crate::writer::may_commit_changes(who, asked_of, crate::writer::Changes { replaces, deletes, defines: false }).map_err(|e| refused(403, "ForbiddenException", crate::ext::said(&e)))?;
    if done(lake, &c.job()).await.map_err(|e| bad(crate::ext::said(&e)))? {
        return Ok(None);
    }
    check(lake, &c).await.map_err(|e| conflict(crate::ext::said(&e)))?;
    if !meta.key.is_empty() {
        c.deleted = deleted(lake, &c.deletes).await.map_err(|e| bad(format!("{REFUSED}: {}", crate::ext::said(&e))))?;
        keyed(lake, name, &meta, &mut c).await.map_err(|e| bad(format!("{REFUSED}: {}", crate::ext::said(&e))))?;
        return Ok(Some(c));
    }
    if !c.equality.is_empty() {
        return Err(bad(EQUALITY.into()));
    }
    let changes = !c.removed.is_empty() || !c.deletes.is_empty();
    if changes && !crate::adopt::fits_as_written(&meta) {
        return Err(bad(format!("{name} has a renamed or dropped column or a bucket in its partition_by, so other engines append to it; change its rows with Pondra's SQL (DELETE, UPDATE, MERGE)")));
    }
    c.deleted = deleted(lake, &c.deletes).await.map_err(|e| bad(format!("{REFUSED}: {}", crate::ext::said(&e))))?;
    if (!c.incoming.is_empty() || changes) && as_written && crate::adopt::fits_as_written(&meta) {
        crate::adopt::footers(lake, name, &meta, &mut c.incoming).await.map_err(|e| bad(format!("{REFUSED}: {}", crate::ext::said(&e))))?;
        c.adopt = true;
    } else if !c.incoming.is_empty() {
        // (the table's own files, written here without system columns: they take a lineage)
        let written = async {
            let (ctx, query) = incoming(lake, &meta, &c.incoming).await?;
            crate::write::write_files(lake, &ctx, name, &query, &c.job(), None).await
        };
        c.written = written.await.map_err(|e| bad(format!("{REFUSED}: {}", crate::ext::said(&e))))?;
    }
    Ok(Some(c))
}

/// Another engine's change to a keyed table, as rows for the log (ADR-029 §5): the rows it writes
/// are upserts, each its key's newest version (later in its files, newer); the keys of the rows it
/// deletes — by equality on the key, by position, or by taking a file out — are delete markers,
/// before them, so a key it deletes and writes again is written. A row it deletes that is no longer
/// its key's newest version (its position deleted: `tier::shadow`) deletes nothing. A table whose
/// rows Pondra combines (`order_by`, merge functions) is refused by name. *(Copied through the log,
/// decided by Claude: files as written are phase 3's.)*
async fn keyed(lake: &Lake, name: &str, meta: &TableMeta, c: &mut Commit) -> Result<()> {
    use datafusion::arrow::array::{new_null_array, ArrayRef, BooleanArray};
    use datafusion::prelude::ident;
    anyhow::ensure!(meta.order.is_none() && meta.merge.is_empty(), "{name} combines each key's rows (order_by, or a view's GROUP BY): other engines' changes to it go through Pondra's SQL");
    let schema = crate::answer::schema(&meta.logical_columns())?;
    let names: Vec<&str> = meta.key.iter().map(|k| meta.name_of(k)).collect();
    let list = meta.column_list();
    let ids: std::collections::BTreeSet<i64> = meta.key.iter().filter_map(|k| list.of_stored(k)).map(|c| c.id as i64).collect();
    let ctx = lake.session();
    let mut gone = vec![]; // (the keys it deletes, under their SQL names)
    for (f, by) in &c.equality {
        let named = |by: &[i64]| by.iter().map(|i| usize::try_from(i - 1).ok().and_then(|i| meta.columns().nth(i)).map_or_else(|| format!("field {i}"), |(c, _)| meta.name_of(c).to_string())).collect::<Vec<_>>().join(", ");
        anyhow::ensure!(by.iter().copied().collect::<std::collections::BTreeSet<_>>() == ids, "{}: an equality delete by {}; {name} takes equality deletes by its key ({}) only", f.path, named(by), names.join(", "));
        let df = ctx.read_parquet(crate::scan::as_url(&lake.full(&f.path)), Default::default()).await?;
        gone.extend(df.select(names.iter().map(|n| ident(*n)).collect::<Vec<_>>())?.collect().await?);
    }
    let stored = crate::answer::schema_of(meta.columns().filter(|(c, _)| meta.key.iter().any(|k| k == c)))?;
    let file = |p: &str| meta.files.iter().find(|f| f.path == p).cloned().with_context(|| format!("{CONFLICT}: {p} is no longer {name}'s"));
    for (p, d, _) in &c.deleted {
        for b in crate::adopt::rows_deleted(lake, meta, &file(p)?, std::slice::from_ref(d), &stored).await? {
            gone.push(meta.to_logical(&b)?);
        }
    }
    for p in &c.removed {
        for b in crate::lake_scan::placed(lake, &ctx, &file(p)?, &stored).await?.select_columns(&meta.key.iter().map(String::as_str).collect::<Vec<_>>())?.collect().await? {
            gone.push(meta.to_logical(&b)?);
        }
    }
    let marked: usize = gone.iter().map(|b| b.num_rows()).sum();
    anyhow::ensure!(marked == 0 || meta.shadows, "{name}'s older versions aren't positions yet (it takes deletes once it has been compacted: CHECKPOINT)");
    anyhow::ensure!(marked == 0 || schema.index_of("_deleted").is_ok(), "{name} has no _deleted column to mark a deleted key with");
    let mut out = vec![];
    for b in gone.iter().filter(|b| b.num_rows() > 0) {
        let n = b.num_rows();
        let cols = schema.fields().iter().map(|f| Ok(match (f.name().as_str(), b.column_by_name(f.name())) {
            ("_deleted", _) => std::sync::Arc::new(BooleanArray::from(vec![true; n])) as ArrayRef,
            (_, Some(c)) => datafusion::arrow::compute::cast(c, f.data_type())?,
            _ => new_null_array(f.data_type(), n),
        })).collect::<Result<Vec<_>>>()?;
        out.push(datafusion::arrow::record_batch::RecordBatch::try_new(schema.clone(), cols)?);
    }
    if !c.incoming.is_empty() {
        let (ctx, query) = incoming(lake, meta, &c.incoming).await?;
        out.extend(ctx.sql(&query).await?.collect().await?.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?);
    }
    let rows = datafusion::arrow::compute::concat_batches(&schema, &out)?;
    use base64::Engine;
    (c.rows, c.marked) = (Some(base64::engine::general_purpose::STANDARD.encode(crate::answer::ipc(&[rows])?)), marked as u64);
    Ok(())
}

/// What a commit asks, if Pondra takes it: its snapshots on main (an append, a delete, an overwrite:
/// one after the other, the last made main), the Parquet files they add in the table's `data/`
/// folder, and the table's files they take out.
async fn parse(lake: &Lake, table: &str, meta: &Value, asked: &Value) -> Result<Commit, Refusal> {
    let (mut uuid, mut parent, mut main) = (None, None, None);
    // (the uuid and main's snapshot are checked by the leader, as it commits: `check`; the rest as `requirements` checks them)
    for r in asked["requirements"].as_array().into_iter().flatten() {
        match r["type"].as_str().unwrap_or_default() {
            "assert-table-uuid" => uuid = r["uuid"].as_str().map(String::from),
            "assert-ref-snapshot-id" if r["ref"] == "main" => parent = Some(r["snapshot-id"].as_i64()),
            _ => requirement(table, meta, r)?,
        }
    }
    let mut snapshots = vec![];
    for u in asked["updates"].as_array().into_iter().flatten() {
        match u["action"].as_str().unwrap_or_default() {
            "add-snapshot" => snapshots.push(u["snapshot"].clone()), // (an overwrite: a delete's and an append's, one after the other)
            "set-snapshot-ref" if u["ref-name"] == "main" && u["type"] == "branch" => main = u["snapshot-id"].as_i64(),
            "set-snapshot-ref" => return Err(bad(main_alone(table, &u["ref-name"]))),
            a => return Err(bad(format!("{a}: a Pondra table changes through its SQL (ALTER TABLE), and other engines append to it and change its rows"))),
        }
    }
    if let (true, Some(to)) = (snapshots.is_empty(), main) {
        return Err(bad(format!("a rollback to snapshot {to} in a transaction: Pondra takes a rollback on its own, as RESTORE TABLE {table} TO the version that snapshot was published at (`rollback`), not with other changes")));
    }
    let s = snapshots.last().cloned().ok_or_else(|| bad("a commit with no snapshot: other engines append to Pondra's tables and change their rows".into()))?;
    let id = s["snapshot-id"].as_i64().ok_or_else(|| bad("a snapshot without its snapshot-id".into()))?;
    if main != Some(id) {
        return Err(bad("a snapshot not made main (staged): not taken".into()));
    }
    let home = crate::store::folder_of(lake, table).await.map_err(|e| bad(crate::ext::said(&e)))?; // (its files' folder: its name, unless it was renamed)
    let under = |uri: &Value, folder: &str| -> Result<String, Refusal> {
        let uri = uri.as_str().unwrap_or_default();
        let at = format!("data/{home}/{folder}{}", if folder.is_empty() { "" } else { "/" });
        lake.inside(uri).filter(|p| p.starts_with(&at)).ok_or_else(|| bad(format!("{uri}: not in {table}'s {} folder", if folder.is_empty() { "own" } else { folder })))
    };
    let get = |path: String| async move {
        let bytes = lake.store.get(&Path::from(path.as_str())).await.map_err(|e| bad(format!("{path}: {e}")))?.bytes().await.map_err(|e| bad(format!("{path}: {e}")))?;
        crate::avro::records(&bytes).map_err(|e| bad(format!("{path}: {}", crate::ext::said(&e))))
    };
    let (mut incoming, mut cleanup, mut removed, mut deletes, mut undeleted, mut equality) = (Vec::<DataFile>::new(), vec![], vec![], Vec::<DataFile>::new(), vec![], vec![]);
    for (i, s) in snapshots.iter().enumerate() {
        let id = s["snapshot-id"].as_i64().ok_or_else(|| bad("a snapshot without its snapshot-id".into()))?;
        if i > 0 && s["parent-snapshot-id"] != snapshots[i - 1]["snapshot-id"] {
            return Err(bad("snapshots that don't follow one another: not taken".into()));
        }
        match s["summary"]["operation"].as_str().unwrap_or("append") {
            "append" | "overwrite" | "delete" => {}
            "replace" => return Err(bad("another engine's compaction (a snapshot that does replace: Spark's rewrite_data_files, rewrite_manifests): Pondra merges its tables' files itself".into())),
            op => return Err(bad(format!("a snapshot that does {op}: not one Pondra takes (append, overwrite, delete)"))),
        }
        if !s["schema-id"].is_null() && s["schema-id"] != meta["current-schema-id"] {
            return Err(conflict(format!("the snapshot's schema: {CONFLICT}")));
        }
        let list = under(&s["manifest-list"], "metadata")?;
        cleanup.push(list.clone());
        for m in get(list).await? {
            if m["added_snapshot_id"].as_i64() != Some(id) {
                continue; // (the table's manifests, as they were)
            }
            let path = under(&m["manifest_path"], "metadata")?;
            cleanup.push(path.clone());
            for e in get(path).await? {
                let d = &e["data_file"];
                let content = d["content"].as_i64().unwrap_or(0); // (0: data; 1: position deletes; 2: equality deletes)
                match e["status"].as_i64() {
                    Some(1) => {}
                    Some(0) => continue, // (a file already in the table, in a manifest the writer merged)
                    Some(2) if content > 0 => {
                        let path = under(&d["file_path"], "")?; // (a delete file of files it takes out: `record` checks)
                        match deletes.iter().position(|f| f.path == path) {
                            Some(at) => drop(deletes.remove(at)),
                            None => undeleted.push(path),
                        }
                        continue;
                    }
                    Some(2) => {
                        let path = under(&d["file_path"], "")?; // (the table's file, Pondra's or another engine's, taken out)
                        match incoming.iter().position(|f| f.path == path) {
                            Some(at) => drop(incoming.remove(at)), // (added by an earlier snapshot of this commit)
                            None => removed.push(path),
                        }
                        continue;
                    }
                    s => return Err(bad(format!("a manifest entry of status {}: Iceberg's are 0 (existing), 1 (added) and 2 (deleted)", s.map_or("none".into(), |s| s.to_string())))),
                }
                if !d["file_format"].as_str().unwrap_or_default().eq_ignore_ascii_case("parquet") {
                    return Err(bad(format!("{}: Pondra takes Parquet data files", d["file_path"])));
                }
                let (rows, bytes) = (d["record_count"].as_u64().unwrap_or(0), d["file_size_in_bytes"].as_u64().unwrap_or(0));
                // (a position-delete file anywhere in the table's folder: DuckDB puts one beside the data file it deletes from,
                // and Pondra's own data files aren't in its `data/`)
                let file = DataFile { path: under(&d["file_path"], if content == 1 { "" } else { "data" })?, rows, bytes, ..Default::default() };
                match content {
                    0 => incoming.push(file),
                    1 => deletes.push(file),
                    _ => equality.push((file, d["equality_ids"].as_array().into_iter().flatten().filter_map(Value::as_i64).collect())),
                }
            }
        }
    }
    let summary = s["summary"].as_object().cloned().unwrap_or_default();
    Ok(Commit { table: table.into(), snapshot: id, summary, uuid, parent, incoming, cleanup, written: None, adopt: false, removed, deletes, deleted: vec![], undeleted, equality, rows: None, marked: 0, filled: None })
}

/// The table's files a commit's position-delete files name (each read once: its `file_path`
/// column), as the lake's paths: each one's path, the delete that names it (by the name the
/// delete gives it), and how many of its rows it deletes.
async fn deleted(lake: &Lake, deletes: &[DataFile]) -> Result<Vec<(String, crate::scan::Delete, u64)>> {
    let named = futures::future::try_join_all(deletes.iter().map(|d| crate::adopt::named(lake, &d.path))).await?;
    let mut out = vec![];
    for (d, names) in deletes.iter().zip(named) {
        for (file, n) in names {
            let path = lake.inside(&file).with_context(|| format!("{}: it deletes rows of {file}, not a file in the lake", d.path))?;
            out.push((path, crate::scan::Delete::Positions { path: d.path.clone(), file, rows: d.rows, bytes: d.bytes }, n));
        }
    }
    Ok(out)
}

/// A commit's requirements, each checked against `meta`, the table's metadata as the door has it (as published, or an own
/// table's at its pointer): one that no longer holds is 409, which an engine retries on top of the table as it is now. Every
/// kind Iceberg has: `assert-create` fails (the table is there), and a ref other than main is refused by name, a table of
/// Pondra's having main alone (`parse`'s too).
pub(crate) fn requirements(name: &str, meta: &Value, asked: &Value) -> Result<(), Refusal> {
    asked["requirements"].as_array().into_iter().flatten().try_for_each(|r| requirement(name, meta, r))
}

/// One of a commit's requirements (`r`) checked against the table's metadata `meta` (`requirements`; `parse` asks those the
/// leader doesn't check as it commits).
fn requirement(name: &str, meta: &Value, r: &Value) -> Result<(), Refusal> {
    let kind = r["type"].as_str().unwrap_or_default();
    let holds = match kind {
        "assert-create" => return Err(conflict(format!("{name} exists"))),
        "assert-table-uuid" => r["uuid"] == meta["table-uuid"],
        "assert-ref-snapshot-id" if r["ref"] == "main" => r["snapshot-id"].as_i64() == main_of(meta),
        "assert-ref-snapshot-id" => return Err(bad(main_alone(name, &r["ref"]))),
        k => field_holds(meta, r).ok_or_else(|| bad(format!("{name}: requirement {k}: not one Pondra checks")))?,
    };
    match holds {
        true => Ok(()),
        false => Err(conflict(format!("{kind}: {CONFLICT}"))),
    }
}

/// An update that changes nothing, as an expiry sends when no snapshot is old enough: Spark's commit has no update,
/// PyIceberg's removes none (`iceberg_rest::update`, `iceberg_own::prepare`: checked, and answered as the table is).
pub(crate) fn changes_nothing(u: &Value) -> bool { u["action"] == "remove-snapshots" && u["snapshot-ids"].as_array().is_none_or(|ids| ids.is_empty()) }

/// Does requirement `r` hold on the table's metadata `meta`, for the kinds that name one of its fields (its current schema,
/// partitioning and sort order, its last field and partition ids)? None: another kind.
fn field_holds(meta: &Value, r: &Value) -> Option<bool> {
    let (asked, its) = match r["type"].as_str()? {
        "assert-current-schema-id" => ("current-schema-id", "current-schema-id"),
        "assert-default-spec-id" => ("default-spec-id", "default-spec-id"),
        "assert-default-sort-order-id" => ("default-sort-order-id", "default-sort-order-id"),
        "assert-last-assigned-field-id" => ("last-assigned-field-id", "last-column-id"),
        "assert-last-assigned-partition-id" => ("last-assigned-partition-id", "last-partition-id"),
        _ => return None,
    };
    Some(r[asked] == meta[its])
}

/// Main's snapshot in `meta`, if it has one.
pub(crate) fn main_of(meta: &Value) -> Option<i64> { meta["refs"]["main"]["snapshot-id"].as_i64().or(meta["current-snapshot-id"].as_i64()).filter(|id| *id >= 0) }

/// Why a ref other than main is refused, a requirement's or an update's.
pub(crate) fn main_alone(name: &str, r: &Value) -> String { format!("{name}: branch or tag {r}: a table of Pondra's has main alone in 1.0") }

/// Does the table still stand as the writer read it (its uuid, and main's snapshot)? One published from its record
/// (`told`) as a load serves it (`loaded`: it keeps no state), else as its state holds it. And has no column come since its
/// files were read that each row has a value for (invariant 535)?
async fn check(lake: &Lake, c: &Commit) -> Result<()> {
    let ids = |snapshots: &mut dyn Iterator<Item = &Value>| -> Vec<i64> { snapshots.filter_map(|s| s["snapshot-id"].as_i64()).collect() };
    let entry = lake.table_meta_if(&c.table).await?;
    anyhow::ensure!(entry.as_ref().is_none_or(|m| m.filled == c.filled), "{CONFLICT}: a column was added with a value for each row");
    let (uuid, taken) = match entry.is_some_and(|m| told(&m)) {
        true => {
            let out = loaded(lake, &c.table).await?;
            let m = &out["metadata"];
            (m["table-uuid"].as_str().unwrap_or_default().to_string(), ids(&mut m["snapshots"].as_array().into_iter().flatten()))
        }
        false => {
            let st: Published = lake.cat.get(&crate::outside::state_key(&c.table, &VIEW)).await?.unwrap_or_default();
            (st.uuid.clone(), ids(&mut st.snapshots.iter().map(|(s, _)| s)))
        }
    };
    anyhow::ensure!(c.uuid.as_ref().is_none_or(|u| *u == uuid), "{CONFLICT}: it is another table now (a new uuid)");
    let main = taken.last().copied(); // (the current snapshot, listed last)
    let snapshot = |s: Option<i64>| s.map_or("none".to_string(), |s| s.to_string());
    anyhow::ensure!(c.parent.is_none_or(|p| p == main), "{CONFLICT}: main's snapshot is {} now, not {}", snapshot(main), snapshot(c.parent.flatten()));
    anyhow::ensure!(!taken.contains(&c.snapshot), "{CONFLICT}: snapshot id {} is taken", c.snapshot);
    Ok(())
}

/// Has this commit been recorded?
async fn done(lake: &Lake, job: &str) -> Result<bool> { Ok(lake.cat.get::<u64>(&crate::store::producer_key(&format!("job:{job}"))).await?.is_some()) }

/// The writer's files as a table `__incoming` of the table's columns (by name), and the query
/// that reads them in the table's order.
async fn incoming(lake: &Lake, meta: &TableMeta, files: &[DataFile]) -> Result<(datafusion::prelude::SessionContext, String)> {
    let logical = meta.logical_columns();
    let schema = crate::answer::schema(&logical)?;
    let ctx = lake.session();
    let urls: Vec<String> = files.iter().map(|f| crate::scan::as_url(&lake.full(&f.path))).collect();
    let df = ctx.read_parquet(urls, datafusion::prelude::ParquetReadOptions::default().schema(&schema)).await?;
    ctx.register_table("__incoming", df.into_view())?;
    let columns: Vec<String> = logical.iter().map(|(c, _)| format!("\"{}\"", c.replace('"', "\"\""))).collect();
    Ok((ctx, format!("SELECT {} FROM __incoming", columns.join(", "))))
}

/// Is `key` a table property Pondra writes itself (`written-by`, and `pondra.*`)? An engine's commit doesn't set it: refused
/// by name on an own table (`iceberg_own::taken`), passed over on a published one (`iceberg_rest::properties_sql`).
pub(crate) fn pondras_property(key: &str) -> bool { key == "written-by" || key.starts_with("pondra.") }

/// The lock an engine's change of `table`'s definition through the REST door holds on the leader, the cluster over
/// (`iceberg_rest::update`, audit 12-13 L8): the same one a statement's ALTER of the table holds (`write::defining`), so the
/// two run one after the other. A wait past `wait` is 55P03.
#[cfg(feature = "doors")]
pub(crate) type Defining = crate::locks::Definition;

#[cfg(feature = "doors")]
pub(crate) async fn defining(app: &crate::app::App, lake: &Lake, table: &str, wait: std::time::Duration) -> Result<Defining> {
    crate::locks::definition(app, vec![crate::locks::definition_key(lake, table)], wait).await
}

/// Other engines' commits, recorded as one by the leader of `lake` (`record`): this node's lake's through its own
/// (`App::record_iceberg`), an attached lake's sent to that lake's leader (`write::send`). The REST catalog's commits
/// (`iceberg_rest::commit`).
#[cfg(feature = "doors")]
pub(crate) async fn record_at(app: &crate::app::App, lake: &Arc<Lake>, commits: Vec<Commit>) -> Result<Value> {
    match Arc::ptr_eq(lake, &app.lake) {
        true => app.record_iceberg(commits).await,
        false => crate::write::send(&lake.url, crate::write::Request::Iceberg(commits), &lake.node).await,
    }
}

/// Leader, under the lake's lock: record other engines' commits (one table's, or a transaction's
/// over several: all of them or none), once, if each table still stands as the writer read it, as
/// one commit through the log (`adopt::file`): their files the tables' as written (or as copied
/// here), the files they take out gone and the rows they delete by position deleted, the views
/// that follow a table following it — refused by name if one can't take a change
/// (`views::can_follow`). Then each table's next version is published under the writer's snapshot
/// id. Answers the last table as the catalog does.
pub async fn record(lake: &Lake, seq: &crate::log::Sequencer, commits: Vec<Commit>, nodes: &[String], me: &str, retain_ms: u64) -> Result<Value> {
    let mut todo = vec![];
    for c in commits {
        if !done(lake, &c.job()).await? {
            todo.push(c);
        }
    }
    let taken: Vec<String> = todo.iter().filter(|c| !c.removed.is_empty() || !c.deleted.is_empty() || !c.deletes.is_empty() || !c.equality.is_empty()).map(|c| c.table.clone()).collect();
    let _gate = crate::locks::close(lake, &taken).await?; // (rows and files it takes out: no autocommitted write lands in them meanwhile, ADR-067 §7)
    for c in &todo {
        // (a table whose changed rows its files still hold (torn: `TableMeta::torn`) is purged first, so the check below and the
        // files it takes read it whole)
        if lake.table_meta_if(&c.table).await?.is_some_and(|m| m.torn.is_some()) {
            crate::tier::purge(lake, &c.table, nodes, me, retain_ms, true).await?;
        }
    }
    if let Some(c) = todo.iter().find(|c| c.rows.is_some()) {
        anyhow::ensure!(todo.len() == 1, "{REFUSED}: a transaction with keyed table {}: its changes go through the log, a table at a time", c.table);
        check(lake, c).await?;
        if c.marked > 0 && crate::adopt::stale(lake, &c.table).await? {
            up_to_date(lake, &c.table, nodes, me, retain_ms).await?;
            anyhow::bail!("{CONFLICT}: it had rows the writer couldn't read yet (in the log), now in its files: read it again");
        }
        use base64::Engine;
        let rows = crate::query::read_ipc(&base64::engine::general_purpose::STANDARD.decode(c.rows.as_deref().unwrap_or_default())?)?;
        if let Some(rows) = rows.into_iter().next() {
            crate::adopt::upserts(lake, seq, &c.table, rows, &c.job()).await?;
        }
        up_to_date(lake, &c.table, nodes, me, retain_ms).await?; // (its rows in the table's files, as the writer reads them next)
        crate::outside::publish_named(lake, &[Named { table: &c.table, id: c.snapshot, summary: &c.summary }]).await?;
        futures::future::join_all(c.deletes.iter().chain(c.equality.iter().map(|e| &e.0)).map(|f| lake.delete(&f.path))).await; // (its deletes are markers now)
    }
    let mut files = vec![];
    for c in todo.iter().filter(|c| c.rows.is_none()) {
        check(lake, c).await?;
        let changes = !c.removed.is_empty() || !c.deleted.is_empty();
        if changes && crate::adopt::stale(lake, &c.table).await? {
            up_to_date(lake, &c.table, nodes, me, retain_ms).await?;
            anyhow::bail!("{CONFLICT}: it had rows the writer couldn't read yet (in the log, or changed), now in its files: read it again");
        }
        let meta: TableMeta = lake.cat.get(&crate::store::table_key(&c.table)).await?.context("no table")?;
        anyhow::ensure!(!c.adopt || crate::adopt::fits_as_written(&meta), "{CONFLICT}: {} was altered since the writer read it", c.table);
        if changes {
            crate::views::can_follow(lake, &c.table).await.map_err(|e| anyhow::anyhow!("{REFUSED}: {e:#}"))?;
        }
        still_deleting(lake, c, &meta).await?;
        if let Some(w) = &c.written {
            w.go_into(Some(&meta))?;
        }
        let (added, also) = match (&c.written, c.adopt) {
            (_, true) => (c.incoming.clone(), vec![]),
            (Some(w), _) => (w.files.clone(), w.findings(&meta)?), // (copied through the table's checks: what they found, with them)
            (None, _) => (vec![], vec![]),
        };
        files.push(crate::adopt::FileCommit { table: c.table.clone(), job: c.job(), added, removed: c.removed.clone(), deleted: c.deleted.clone(), name: Some((c.snapshot, c.summary.clone())), also, began: c.written.as_ref().and_then(|w| w.began), ..Default::default() });
    }
    if !files.is_empty() {
        crate::adopt::file(lake, seq, &files).await?;
        let named: Vec<Named> = todo.iter().map(|c| Named { table: &c.table, id: c.snapshot, summary: &c.summary }).collect();
        crate::outside::publish_named(lake, &named).await?;
    }
    let now = crate::log::now_ms();
    for c in &todo {
        if !c.adopt {
            futures::future::join_all(c.incoming.iter().map(|f| lake.delete(&f.path))).await; // (its rows are the table's own files now)
        }
        // Its manifests go with the table's replaced files, after the retention period: the writer
        // may read them once more as it cleans up after its commit (Iceberg 1.10 does).
        let key = crate::store::table_key(&c.table);
        if let Some(mut meta) = lake.cat.get::<TableMeta>(&key).await? {
            meta.garbage.extend(c.cleanup.iter().map(|p| (p.clone(), now)));
            lake.cat.commit(vec![(key, json(&meta))], &[]).await?;
        }
    }
    Ok(match todo.last() {
        // (a replace's staged table is published once it takes the table's place: the door answers then)
        Some(c) if crate::sys::staged_for(&c.table).is_none() => loaded(lake, &c.table).await?,
        _ => Value::Null,
    })
}

/// The Iceberg part's hooks for other engines' commits (`adopt::Recording`). A CONST, as `matches::MATCHING` is.
pub(crate) const RECORDING: crate::adopt::Recording = crate::adopt::Recording {
    followable: Layout::followable,
    record: |lake, seq, commits, nodes, me, retain_ms| Box::pin(record(lake, seq, commits, nodes, me, retain_ms)),
};

/// A commit may take out a position-delete file only with every file it names (its own deletes
/// going with them); taking one out of a file it keeps would bring its rows back.
async fn still_deleting(lake: &Lake, c: &Commit, meta: &TableMeta) -> Result<()> {
    if c.undeleted.is_empty() {
        return Ok(());
    }
    let mut files = meta.files.clone();
    for m in crate::manifest::list(lake, meta).await? {
        files.extend(crate::manifest::files(lake, &m).await?.iter().cloned());
    }
    let kept = files.iter().filter(|f| !c.removed.contains(&f.path)).find(|f| f.delete_files().any(|p| c.undeleted.contains(p)));
    anyhow::ensure!(kept.is_none(), "{REFUSED}: it takes out a delete file of {}, which it keeps (a rewrite of deletes: Pondra merges its tables' deletes itself)", kept.map_or("", |f| &f.path));
    Ok(())
}

/// The table's log rows into its files, its changed rows out of them, and its next version
/// published: what another engine reads is then the table as Pondra has it (ADR-029 §3).
async fn up_to_date(lake: &Lake, table: &str, nodes: &[String], me: &str, retain_ms: u64) -> Result<()> {
    crate::tier::all_to_files(lake, table, lake.visible(), nodes, me).await?;
    crate::tier::purge(lake, table, nodes, me, retain_ms, true).await?;
    crate::outside::publish_all(lake).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A column's type is Iceberg's whichever way a file's reader or a frame laid it out in memory.
    #[test]
    fn a_type_is_published_as_its_files_hold_it() {
        for (t, one) in [("BinaryView", "binary"), ("LargeBinary", "binary"), ("Utf8View", "string"), ("Dictionary(Int32, Utf8)", "string"), ("Dictionary(Int8, LargeBinary)", "binary"), ("Dictionary(Int32, Int64)", "long")] {
            assert_eq!(primitive(t).as_deref(), Some(one), "{t}");
        }
        assert_eq!(primitive("Dictionary(Int32, UInt64)"), None);
    }

    /// A listing reads the shown tables of its schema by their own keys: `s.b` (not shown), `c` (another schema) and the
    /// unparsable `s.bad` are left out, and the rest of the lake is not read.
    #[cfg(feature = "doors")]
    #[tokio::test]
    async fn a_listing_reads_only_its_schema_s_shown_tables() {
        let lake = crate::store::Lake::open(&format!("memory://listing-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let made = || crate::store::TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        for name in ["s.a", "s.b", "c"] {
            lake.cat.commit(vec![(crate::store::table_key(name), crate::store::json(&made()))], &[]).await.unwrap();
        }
        lake.cat.commit(vec![(crate::store::table_key("s.bad"), b"not a table entry".to_vec())], &[]).await.unwrap();
        let shown: std::collections::HashSet<&str> = ["a", "bad"].into();
        let served = super::served_in(&lake, "s", &shown).await;
        assert_eq!(served, std::collections::BTreeSet::from(["a".to_string()]));
    }

    /// A table renamed one column of, dropped another and moved a third: its stored places + 1 (`Column.id`).
    fn moved() -> TableMeta {
        TableMeta::made(crate::store::Made { columns: vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into()), ("c".into(), "Int64".into()), ("d".into(), "Utf8".into())], names: [("b".to_string(), "bee".to_string())].into(), dropped: vec!["c".into()], shown: vec!["d".into()], ..Default::default() })
    }

    /// A field's id is its column's (`Column.id`) whatever its name or its place in SQL's order, the fields listed in
    /// that order; a dropped column leaves the schema, its id unused again; a partition's source is its column's id.
    #[test]
    fn a_fields_id_is_its_columns_id() {
        let f = fields(&moved()).unwrap();
        let got: Vec<(u64, &str)> = f.iter().map(|f| (f["id"].as_u64().unwrap(), f["name"].as_str().unwrap())).collect();
        assert_eq!(got, [(4, "d"), (1, "a"), (2, "bee")]);
        let layout = Layout::of(&{ let mut entry = moved(); entry.partition = Some("b".into()); entry });
        assert_eq!((layout.spec()[0]["source-id"].as_u64(), layout.parts()[0].name.as_str()), (Some(2), "bee"));
    }

    /// Several partition fields publish as one spec of Iceberg's, each field its transform's name and each file's record a
    /// value a field (audit 11-20 H3: `region, day(ts)` was read as one field, and its records failed every round).
    #[test]
    fn several_fields_publish_as_one_spec() {
        let columns = vec![("region".into(), "Utf8".into()), ("d".into(), "Date32".into()), ("id".into(), "Int64".into())];
        let meta = { let mut entry = TableMeta::made(crate::store::Made { columns, ..Default::default() }); entry.partition = Some("region, day(d), bucket(4, id), truncate(2, region)".into()); entry };
        let layout = Layout::of(&meta);
        let spec = layout.spec();
        let spec: Vec<(u64, u64, &str, &str)> = spec.as_array().unwrap().iter().map(|f| (f["source-id"].as_u64().unwrap(), f["field-id"].as_u64().unwrap(), f["name"].as_str().unwrap(), f["transform"].as_str().unwrap())).collect();
        assert_eq!(spec, [(1, 1000, "region", "identity"), (2, 1001, "d_day", "day"), (3, 1002, "id_bucket", "bucket[4]"), (1, 1003, "region_trunc", "truncate[2]")]);
        assert_eq!(layout.avro().len(), 4);
        let mut want = vec![];
        long(&mut want, 1);
        bytes(&mut want, b"u/s");
        long(&mut want, 1);
        long(&mut want, 19_723); // (2024-01-01, in days)
        want.push(0); // (a null's bucket)
        long(&mut want, 1);
        bytes(&mut want, b"u/");
        assert_eq!(layout.record("u%2Fs/2024-01-01T00:00:00/null/u%2F").unwrap(), want);
        assert!(Layout::followable(&meta));
        // (a field Iceberg's records here can't hold publishes no partitions, as before: spec 0's files)
        let mut floats = meta.clone();
        floats.add_column("f", "Float64", None, None);
        floats.partition = Some("region, f".into());
        assert!(Layout::of(&floats).partition.is_none() && Layout::of(&floats).record("x/1.5").unwrap().is_empty());
    }

    /// Every spec a table's files were written under publishes (I3-d): ours k as Iceberg's k + 1, or 0 when it has no
    /// partitions or a field Iceberg's records here can't hold; a field again keeps its id and name, and a spec that
    /// publishes none still takes its fields' ids, so the later ones' stay as they were.
    #[test]
    fn every_spec_publishes_and_a_field_keeps_its_id() {
        let columns = vec![("region".into(), "Utf8".into()), ("d".into(), "Date32".into()), ("id".into(), "Int64".into()), ("f".into(), "Float64".into())];
        let mut meta = TableMeta::made(crate::store::Made { columns, ..Default::default() });
        meta.specs = [(0, "day(d)".to_string()), (1, "f".into()), (2, "".into()), (3, "region, day(d)".into())].into();
        (meta.spec, meta.partition) = (4, Some("bucket(4, id)".into()));
        let layout = Layout::of(&meta);
        assert_eq!((0..5).map(|k| layout.id_of(k)).collect::<Vec<_>>(), [1, 0, 0, 4, 5]);
        let fields = |layout: &Layout, id| spec_of(layout.parts_of(id)).as_array().unwrap().iter().map(|f| (f["field-id"].as_u64().unwrap(), f["name"].as_str().unwrap().to_string())).collect::<Vec<_>>();
        assert_eq!(fields(&layout, 1), [(1000, "d_day".to_string())]);
        assert_eq!(fields(&layout, 4), [(1002, "region".to_string()), (1000, "d_day".into())]);
        assert_eq!(fields(&layout, 5), [(1003, "id_bucket".to_string())]);
        assert_eq!((layout.published().map(|(id, _)| id).collect::<Vec<_>>(), layout.last_field()), (vec![1, 4, 5], 1003));
        let mut want = vec![];
        long(&mut want, 1);
        bytes(&mut want, b"eu");
        long(&mut want, 1);
        long(&mut want, 19_723);
        assert_eq!(record_of(layout.parts_of(4), "eu/2024-01-01T00:00:00").unwrap(), want);
        // (a table never altered publishes as before: spec 1, its fields from 1000)
        meta.specs.clear();
        (meta.spec, meta.partition) = (0, Some("region, day(d)".into()));
        let layout = Layout::of(&meta);
        assert_eq!((layout.id_of(0), fields(&layout, 1), layout.last_field()), (1, vec![(1000, "region".to_string()), (1001, "d_day".into())], 1001));
    }

    /// A list's elements keep their field id when a column is added, and no column takes it (audit 11-20 H4: they took the
    /// ids after the columns', so ADD COLUMN gave the new column theirs and moved them, and older files read as NULLs).
    #[test]
    fn a_lists_element_id_stays_when_a_column_is_added() {
        let mut meta = TableMeta::made(crate::store::Made { columns: vec![("v".into(), "Float64[]".into()), ("id".into(), "Int32".into())], ..Default::default() });
        let element = |meta: &TableMeta| fields(meta).unwrap()[0]["type"]["element-id"].as_u64();
        assert_eq!(element(&meta), Some(500_001));
        meta.add_column("w", "Int32", None, None);
        let f = fields(&meta).unwrap();
        assert_eq!((element(&meta), f[2]["id"].as_u64()), (Some(500_001), Some(3)));
        let list = meta.column_list();
        assert_eq!(crate::column::last_id(list.all().iter().map(|c| (c.id, c.dtype.as_str()))), 500_001);
    }

    /// A struct's fields (a FILE's path, version and content type) have ids of their own, by their places, which stay when a
    /// column is added and meet no other id; one with a struct or list in it isn't carried yet.
    #[test]
    fn a_structs_field_ids_stay_when_a_column_is_added() {
        let file = crate::answer::type_name(&crate::column_types::stored("file").unwrap());
        let mut meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int32".into()), ("photo".into(), file)], ..Default::default() });
        let ids = |meta: &TableMeta| fields(meta).unwrap()[1]["type"]["fields"].as_array().unwrap().iter().map(|f| (f["id"].as_u64().unwrap(), f["name"].as_str().unwrap().to_string(), f["required"].as_bool().unwrap())).collect::<Vec<_>>();
        let want = vec![(2_002_000, "path".to_string(), true), (2_002_001, "version".to_string(), false), (2_002_002, "content_type".to_string(), false)];
        assert_eq!(ids(&meta), want);
        meta.add_column("w", "Int32", None, None);
        assert_eq!((ids(&meta), fields(&meta).unwrap()[2]["id"].as_u64()), (want, Some(3)));
        let list = meta.column_list();
        assert_eq!(crate::column::last_id(list.all().iter().map(|c| (c.id, c.dtype.as_str()))), 2_002_002);
        assert!(!carries("Struct(\"a\": Struct(\"b\": Int32))") && !carries("Struct(\"a\": Int32)[]") && carries("Struct(\"a\": Int32)"));
    }

    /// A version lets go of a file only when none of its own is that file: a file moved between our manifests and the
    /// inline ones (sealed, or back inline) isn't let go; one merged into another, rewritten or taken out is.
    #[test]
    fn a_version_lets_go_of_a_file_it_no_longer_names() {
        let set = |fs: &[&str]| fs.iter().map(|f| f.to_string()).collect::<std::collections::BTreeSet<String>>();
        assert!(!lets_go(&set(&[]), &set(&["a"])), "an append");
        assert!(!lets_go(&set(&["a", "b"]), &set(&["a", "b", "c"])), "files sealed into a manifest, and one more");
        assert!(lets_go(&set(&["a", "b"]), &set(&["ab"])), "a merge");
        assert!(lets_go(&set(&["a", "b"]), &set(&["b"])), "a file taken out whole");
    }

    /// A replace in a transaction of several tables, an expiry of snapshots and a change of partitioning are answered with Pondra's way; an
    /// append, or a branch's ref, goes on to `parse`.
    #[test]
    fn what_pondras_sql_does_another_way_is_refused_naming_it() {
        let said = |updates: Value| instead("t", &json!({"updates": updates})).err().map(|(_, b)| b["error"]["message"].as_str().unwrap_or_default().to_string());
        let replace = json!([{"action": "remove-snapshot-ref", "ref-name": "main"}, {"action": "set-current-schema", "schema-id": -1}, {"action": "set-default-spec", "spec-id": -1}]);
        assert!(said(replace).is_some_and(|s| s.contains("CREATE OR REPLACE TABLE t")));
        assert!(said(json!([{"action": "remove-snapshots", "snapshot-ids": [1]}])).is_some_and(|s| s.contains("--retain-secs")));
        assert!(said(json!([{"action": "add-spec", "spec": {}}, {"action": "set-default-spec", "spec-id": -1}])).is_some_and(|s| s.contains("PARTITION BY") && s.contains("add-spec")));
        assert_eq!(said(json!([{"action": "remove-snapshot-ref", "ref-name": "dev"}])), None);
        assert_eq!(said(json!([{"action": "add-snapshot", "snapshot": {}}, {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 1}])), None);
    }

    /// The metadata lists the snapshots from the last that let a file go, the newest always; with none such, all kept.
    #[test]
    fn the_listing_starts_at_the_last_version_that_let_a_file_go() {
        let snaps: Vec<(Value, String)> = (1..=5).map(|v| (json!({"snapshot-id": v, "sequence-number": v}), format!("snap-{v}"))).collect();
        let seqs = |from| listed_from(&snaps, from).iter().map(|(s, _)| s["sequence-number"].as_u64().unwrap()).collect::<Vec<_>>();
        assert_eq!(seqs(0), [1, 2, 3, 4, 5], "never let a file go: every one kept");
        assert_eq!(seqs(3), [3, 4, 5]);
        assert_eq!(seqs(5), [5]);
        assert_eq!(seqs(9), [5], "the newest, whatever");
    }

    /// The REST catalog lists, before those, the snapshots whose next version is younger than half the retention: a writer
    /// that started from one finds it when it tries again.
    #[test]
    fn the_catalog_reaches_back_to_snapshots_whose_files_are_kept() {
        let snaps: Vec<(Value, String)> = (1..=5).map(|v| (json!({"snapshot-id": v, "sequence-number": v, "timestamp-ms": v * 10_000}), format!("snap-{v}"))).collect();
        let seqs = |from, now, retain| reaching_back(&snaps, from, now, retain).iter().map(|(s, _)| s["sequence-number"].as_u64().unwrap()).collect::<Vec<_>>();
        assert_eq!(seqs(4, 45_000, 60_000), [1, 2, 3, 4, 5], "every next version younger than 30 s");
        assert_eq!(seqs(4, 65_000, 60_000), [3, 4, 5], "version 4 at 40 s is 25 s old: 3 is listed; version 3 at 30 s is 35 s old: 2 isn't");
        assert_eq!(seqs(4, 100_000, 60_000), [4, 5], "long past: as the metadata lists them");
        assert_eq!(seqs(4, 50_000, 0), [4, 5], "no retention: a file let go is gone at once");
        assert_eq!(seqs(0, 100_000, 60_000), [1, 2, 3, 4, 5]);
    }

    /// A manifest says of every column with bounds whether a file holds a NULL in it: an engine takes one without a count for
    /// one without a NULL, and drops the file whole for a DELETE its bounds match. A version whose manifests didn't say it is
    /// followed by one that writes them again, each file as it was added.
    #[tokio::test]
    async fn a_manifest_says_which_columns_hold_a_null() {
        let lake = Lake::open(&format!("memory://nulls-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let mut meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into()), ("n".into(), "Int64".into()), ("later".into(), "Int64".into())], ..Default::default() });
        let file = |name: &str, rows: u64, nulls: Option<&str>| DataFile {
            path: format!("data/t/data/{name}.parquet"), rows, bytes: 100,
            stats: ["id", "n"].map(|c| (c.to_string(), ("1".to_string(), "2".to_string()))).into(),
            nulls: nulls.map(|n| n.split_whitespace().map(String::from).collect()),
            ..Default::default()
        };
        meta.files = vec![file("none", 9, Some("")), file("some", 9, Some("n")), file("unknown", 9, None), file("one", 1, None)];
        let counts = async |st: &Published| -> BTreeMap<String, (Vec<(i64, i64)>, i64, u64)> {
            let mut out = BTreeMap::new();
            for a in st.manifests.values().chain(&st.inline) {
                for e in crate::avro::records(&lake.object(&a.path).await.unwrap()).unwrap() {
                    let f = &e["data_file"];
                    let counts = f["null_value_counts"].as_array().unwrap().iter().map(|c| (c["key"].as_i64().unwrap(), c["value"].as_i64().unwrap())).collect();
                    out.insert(f["file_path"].as_str().unwrap().rsplit('/').next().unwrap().to_string(), (counts, e["status"].as_i64().unwrap(), e["sequence_number"].as_u64().unwrap()));
                }
            }
            out
        };
        let (key, state) = publish(&lake, "t", &meta, None, 1).await.unwrap().unwrap();
        let first: Published = serde_json::from_slice(&state).unwrap();
        let of = |n: i64| vec![(1, n / 10), (2, n % 10)]; // (`later` has no bounds in any: no count)
        let want = |status: i64, seq: u64| -> BTreeMap<String, (Vec<(i64, i64)>, i64, u64)> {
            [("none", 0), ("some", 1), ("unknown", 11), ("one", 0)].into_iter().map(|(f, n)| (format!("{f}.parquet"), (of(n), status, seq))).collect()
        };
        assert_eq!(counts(&first).await, want(1, first.version));
        lake.cat.commit(vec![(key.clone(), state.clone())], &[]).await.unwrap();
        assert!(publish(&lake, "t", &meta, None, 1).await.unwrap().is_none(), "nothing new");
        let mut before: Value = serde_json::from_slice(&state).unwrap();
        before.as_object_mut().unwrap().remove("counted").unwrap();
        lake.cat.commit(vec![(key.clone(), before.to_string().into_bytes())], &[]).await.unwrap();
        let (_, state) = publish(&lake, "t", &meta, None, 1).await.unwrap().expect("its manifests are written again");
        let again: Published = serde_json::from_slice(&state).unwrap();
        assert_eq!((again.version, again.snapshots.last().unwrap().0["summary"]["operation"].as_str()), (first.version + 1, Some("replace")));
        assert_eq!(counts(&again).await, want(0, first.version), "each file as the first version added it");
        assert_eq!((again.manifests.len() + again.inline.iter().len(), again.listed_from), (first.manifests.len() + first.inline.iter().len(), first.listed_from), "none twice, and no snapshot let go");
        lake.cat.commit(vec![(key, state)], &[]).await.unwrap();
        assert!(publish(&lake, "t", &meta, None, 1).await.unwrap().is_none(), "once");
    }

    /// A plan from the catalog's record names the files, deletes and partitions the version's manifests list: a delete file
    /// once, named by the file it deletes from only; a date's partition as a date. A change since the version: not in step.
    #[tokio::test]
    async fn a_plan_from_the_record_is_the_plan_from_the_versions_manifests() {
        let lake = Lake::open(&format!("memory://plan-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let mut meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into()), ("day".into(), "Date32".into())], ..Default::default() });
        meta.partition = Some("day".into());
        // (a delete file holds one partition's deletes, as the files it names do)
        let file = |name: &str, day: &str, by: Option<&str>| DataFile {
            path: format!("data/t/data/{name}.parquet"), rows: 3, bytes: 100, part: day.into(), deleted: by.is_some() as u64,
            stats: [("day".to_string(), (day.to_string(), day.to_string()))].into(), // (its day's range, which a filter on day prunes by)
            deletes: by.map(|d| crate::scan::Delete::Positions { path: format!("data/t/data/{d}.parquet"), file: lake.full(&format!("data/t/data/{name}.parquet")), rows: 1, bytes: 10 }).into_iter().collect(),
            ..Default::default()
        };
        meta.files = vec![file("a", "2024-01-31", Some("d")), file("b", "2024-01-31", None), file("c", "2024-02-01", Some("d2"))];
        let (_, state) = publish(&lake, "t", &meta, None, 1).await.unwrap().unwrap();
        let st: Published = serde_json::from_slice(&state).unwrap();
        let layout = Layout::of(&meta);
        let parts = in_step(&lake, "t", &meta, &st).await.unwrap().expect("the record is the version's");
        let filter = json!({"type": "eq", "term": "id", "value": 1});
        let sorted = |mut v: Value| {
            v["file-scan-tasks"].as_array_mut().unwrap().sort_by_key(|t| t["data-file"]["file-path"].as_str().unwrap().to_string());
            v
        };
        let scan = Scan { snapshot: None, filter: filter.clone(), case: true };
        let from_record = recorded(&lake, parts, None).await.unwrap();
        let record = sorted(page_of(&lake, &meta, &from_record, &scan, &Span::default(), PAGE, true).unwrap());
        let mut tasks = from_manifests(&lake, &layout, &list_of(&lake, &st, &st.snapshots.last().unwrap().1).await.unwrap()).await.unwrap();
        tasks.sort_unstable_by(|a, b| path_of(a).cmp(path_of(b)));
        let from_lists = Files::Listed(tasks);
        let listed = sorted(page_of(&lake, &meta, &from_lists, &scan, &Span::default(), PAGE, true).unwrap());
        assert_eq!(record["delete-files"].as_array().unwrap().len(), 2, "{record}");
        let named = |v: &Value| v["file-scan-tasks"].as_array().unwrap().iter().map(|t| t["delete-file-references"].clone()).collect::<Vec<_>>();
        assert_eq!(named(&record), [json!([0]), Value::Null, json!([1])], "each file its own");
        assert_eq!(named(&listed), [json!([0]), json!([0]), json!([1])], "by the manifests, every file of the delete file's partition (as Iceberg reads them)");
        assert_eq!(record["file-scan-tasks"][0]["data-file"]["partition"], json!(["2024-01-31"]));
        assert_eq!(record["file-scan-tasks"][0]["residual-filter"], filter);
        let tasks = |v: &Value| v["file-scan-tasks"].as_array().unwrap().iter().map(|t| t["data-file"].clone()).collect::<Vec<_>>();
        assert_eq!(tasks(&record), tasks(&listed));
        assert_eq!(record["delete-files"], listed["delete-files"]);
        // A plan's pages, a file each, answered by either form: each page names the files of its span, so a commit between
        // pages (the record no longer the version's) or another node answering one names no file twice and skips none; the
        // record's pruning only leaves out files no row of the scan is in (12-05 audit H2).
        let names = |v: &Value| v["file-scan-tasks"].as_array().unwrap().iter().map(|t| t["data-file"]["file-path"].as_str().unwrap().rsplit('/').next().unwrap().to_string()).collect::<Vec<_>>();
        let pages = |first: &Files, later: &Files, scan: &Scan| {
            let plan = page_of(&lake, &meta, first, scan, &Span::default(), 1, true).unwrap();
            let mut all = names(&plan);
            for t in plan["plan-tasks"].as_array().into_iter().flatten() {
                let next: Next = serde_json::from_slice(&crate::avro::unhex(t.as_str().unwrap()).unwrap()).unwrap();
                all.extend(names(&page_of(&lake, &meta, later, &next.scan, &next.span(), 1, false).unwrap()));
            }
            all
        };
        for (first, later) in [(&from_record, &from_lists), (&from_lists, &from_record), (&from_record, &from_record), (&from_lists, &from_lists)] {
            assert_eq!(pages(first, later, &scan), ["a.parquet", "b.parquet", "c.parquet"], "every file once");
        }
        let day = Scan { snapshot: None, filter: json!({"type": "eq", "term": "day", "value": "2024-02-01"}), case: true };
        assert_eq!(pages(&from_record, &from_lists, &day), ["c.parquet"], "the record prunes a and b: one page");
        assert_eq!(pages(&from_lists, &from_record, &day), ["a.parquet", "c.parquet"], "the lists' first page names a, the record's later ones prune b");
        let list = st.snapshots.last().map(|(_, l)| l.as_str());
        let kept = files_of(&lake, "t", &meta, &st, list, true).await.unwrap();
        assert!(matches!(*kept, Files::Record { .. }));
        assert!(Arc::ptr_eq(&kept, &files_of(&lake, "t", &meta, &st, list, true).await.unwrap()), "a version's files are read once");
        meta.files.push(file("e", "2024-02-02", None));
        assert!(in_step(&lake, "t", &meta, &st).await.unwrap().is_none(), "a file since: the version's manifests answer");
        assert!(Arc::ptr_eq(&kept, &files_of(&lake, "t", &meta, &st, list, true).await.unwrap()), "the version kept still answers: its files never change");
    }

    /// A table that publishes no Iceberg is served from its record (step 14d-4): a load writes its version's manifests, list
    /// and metadata, named for what they hold, and keeps nothing in the catalog; another node's load names the same objects;
    /// a later version names its sealed manifest's Iceberg manifest again; an earlier version a client loaded is planned
    /// from its list by its id; a keyed table is refused by name.
    #[tokio::test]
    async fn a_table_not_published_is_served_from_its_record() {
        let lake = Lake::open(&format!("memory://served-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let made = || TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into()), ("day".into(), "Date32".into())], ..Default::default() });
        let mut meta = made();
        meta.partition = Some("day".into());
        let file = |n: usize, by: Option<&str>| DataFile {
            path: format!("data/t/data/f{n}.parquet"), rows: 3, bytes: 100, ord: n as u64, part: format!("2024-01-{:02}", 1 + n % 28), deleted: by.is_some() as u64,
            deletes: by.map(|d| crate::scan::Delete::Positions { path: format!("data/t/data/{d}.parquet"), file: lake.full(&format!("data/t/data/f{n}.parquet")), rows: 1, bytes: 10 }).into_iter().collect(),
            ..Default::default()
        };
        meta.files = (0..crate::manifest::INLINE + 2).map(|n| file(n, (n == 1).then_some("d1"))).collect();
        assert!(crate::manifest::seal(&lake, "t", &mut meta).await.unwrap(), "its oldest files sealed");
        let commit = async |name: &str, meta: &TableMeta| lake.cat.commit(vec![(table_key(name), json(meta))], &[]).await.unwrap();
        commit("t", &meta).await;
        let planned = plan(&lake, "t", &json!({}), None).await.unwrap();
        assert_eq!(planned["file-scan-tasks"].as_array().unwrap().len(), crate::manifest::INLINE + 2, "a plan before any load reads the record");
        let objects = async || lake.store.list(Some(&Path::from("data/t/metadata"))).map_ok(|o| o.location.to_string()).try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(objects().await, Vec::<String>::new(), "and writes nothing");
        let written = || lake.state::<Served>().unwrap().tables.lock().unwrap().peek("t").map(|(_, w, ..)| *w);
        assert_eq!(written(), Some(false), "it keeps the version it made, as not written");
        assert_eq!(plan(&lake, "t", &json!({}), None).await.unwrap()["file-scan-tasks"], planned["file-scan-tasks"], "a second plan reads what the first kept");
        assert_eq!(objects().await, Vec::<String>::new(), "and writes nothing either");
        let (st, out) = derived(&lake, "t", true, true).await.unwrap().expect("the table");
        assert!(!is_published(&lake, "t").await.unwrap() && lake.cat.get::<Published>(&state_key("t", &VIEW)).await.unwrap().is_none(), "a read keeps nothing");
        assert_eq!((st.manifests.len(), st.inline.is_some()), (1, true), "its sealed manifest's, and its inline files'");
        let (snapshot, list) = st.snapshots[0].clone();
        let id = snapshot["snapshot-id"].as_i64().unwrap();
        assert_eq!(out["metadata"]["current-snapshot-id"], json!(id));
        let file_of = format!("data/t/metadata/d-{id}.metadata.json");
        assert_eq!(out["metadata-location"], json!(lake.full(&file_of)));
        assert_eq!(lake.object(&list).await.unwrap().to_vec(), list_bytes(&lake, &st, &snapshot), "its list, written on load");
        assert!(lake.object(&file_of).await.is_ok(), "its metadata, written on load");
        assert_eq!(written(), Some(true), "a load writes what a plan kept, and keeps it as written");
        let names = |v: &[Task]| v.iter().map(|t| t.data["file-path"].as_str().unwrap().to_string()).collect::<std::collections::BTreeSet<_>>();
        let all = |n: usize| (0..n).map(|i| lake.full(&format!("data/t/data/f{i}.parquet"))).collect::<std::collections::BTreeSet<_>>();
        let tasks = from_manifests(&lake, &Layout::of(&meta), &lake.object(&list).await.unwrap()).await.unwrap();
        assert_eq!(names(&tasks), all(crate::manifest::INLINE + 2), "its manifests list every file");
        let f1 = tasks.iter().find(|t| t.data["file-path"] == json!(lake.full("data/t/data/f1.parquet"))).unwrap();
        assert!(f1.deletes.iter().any(|d| d["file-path"] == json!(lake.full("data/t/data/d1.parquet"))), "a delete of sequence number 1 applies to a file of 1");
        // (another node, or one that forgot: the same objects, put if absent)
        let kept = lake.state::<Served>().unwrap();
        (kept.tables.lock().unwrap().clear(), kept.manifests.lock().unwrap().clear());
        let (again, _) = derived(&lake, "t", true, true).await.unwrap().unwrap();
        assert_eq!(again.snapshots[0].1, list, "the same version, the same list");
        assert_eq!(again.manifests.values().map(|a| a.path.clone()).collect::<Vec<_>>(), st.manifests.values().map(|a| a.path.clone()).collect::<Vec<_>>());
        // (a later version: its sealed manifest's named again, its inline files' new)
        meta.files.push(file(500, None));
        commit("t", &meta).await;
        let (later, _) = derived(&lake, "t", true, true).await.unwrap().unwrap();
        let later_id = later.snapshots[0].0["snapshot-id"].as_i64().unwrap();
        assert_ne!(later_id, id, "another version, another print");
        assert_eq!(later.manifests.values().map(|a| a.path.clone()).collect::<Vec<_>>(), st.manifests.values().map(|a| a.path.clone()).collect::<Vec<_>>(), "named again");
        assert_ne!(later.inline.as_ref().unwrap().path, st.inline.as_ref().unwrap().path);
        let count = |v: Value| v["file-scan-tasks"].as_array().unwrap().len();
        assert_eq!(count(plan(&lake, "t", &json!({}), None).await.unwrap()), crate::manifest::INLINE + 3, "the current version, from the record");
        assert_eq!(count(plan(&lake, "t", &json!({"snapshot-id": id}), None).await.unwrap()), crate::manifest::INLINE + 2, "the earlier one a client loaded, from its list");
        assert_eq!(plan(&lake, "t", &json!({"snapshot-id": 12345}), None).await.err().unwrap().0.as_u16(), 400, "a version no client loaded: no such snapshot");
        // (refused by name; no such table)
        let mut keyed = made();
        keyed.key = vec!["id".into()];
        commit("k", &keyed).await;
        let e = derived(&lake, "k", true, true).await.err().unwrap();
        assert!(e.downcast_ref::<Unserved>().is_some_and(|u| u.0.contains("keyed")), "{e}");
        assert_eq!(plan(&lake, "k", &json!({}), None).await.err().unwrap().0.as_u16(), 400);
        assert!(derived(&lake, "nope", true, true).await.unwrap().is_none());
        assert_eq!(plan(&lake, "nope", &json!({}), None).await.err().unwrap().0.as_u16(), 404);
    }

    /// A table served from its record once the record is stamped (lake format 17, `stamps.rs`): its snapshot's id and
    /// sequence number are the commit that made its version, its time the commit's; a load of its history lists the
    /// versions before, each a snapshot (the parent of the next) whose list names that version's files, a sealed manifest's
    /// Iceberg manifests again where that version held all its files; a plan of a past version reads the record; a load of
    /// refs alone lists the current snapshot; the sweep keeps every object a listed snapshot names.
    #[tokio::test]
    async fn a_stamped_tables_versions_are_its_snapshots() {
        let lake = Lake::open(&format!("memory://served-past-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped)
        let file = |n: usize| DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 3, bytes: 100, ord: n as u64, ..Default::default() };
        let commit = async |meta: &TableMeta| -> TableMeta {
            lake.cat.commit(vec![(table_key("t"), json(meta))], &[]).await.unwrap();
            (*lake.table_meta_if("t").await.unwrap().unwrap()).clone()
        };
        let mut meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        meta.files = (0..crate::manifest::INLINE + 2).map(file).collect();
        let mut meta = commit(&meta).await;
        assert!(crate::manifest::seal(&lake, "t", &mut meta).await.unwrap(), "its oldest files sealed");
        let mut meta = commit(&meta).await; // (no file in or out: no version)
        meta.files.push(file(500));
        meta.rows_at = meta.at; // (rows in, as a file commit's: `log::Filing`)
        let mut meta = commit(&meta).await;
        let gone: Vec<DataFile> = meta.files.drain(meta.files.len() - 2..).collect();
        meta.discard(&gone);
        meta.files.push(file(501));
        let meta = commit(&meta).await;
        let versions: Vec<(u64, u64)> = meta.moments.clone();
        assert_eq!(versions.len(), 3, "three versions: {versions:?}");
        let names = |v: &[Task]| v.iter().map(|t| t.data["file-path"].as_str().unwrap().rsplit('/').next().unwrap().to_string()).collect::<std::collections::BTreeSet<_>>();
        let first: std::collections::BTreeSet<String> = (0..crate::manifest::INLINE + 2).map(|n| format!("f{n}.parquet")).collect();
        let mut second = first.clone();
        second.insert("f500.parquet".into());
        let mut third = second.clone();
        third.retain(|f| !gone.iter().any(|g| g.path.ends_with(&format!("/{f}"))));
        third.insert("f501.parquet".into());
        // (refs: the current snapshot alone, numbered and timed by its commit)
        let (st, out) = derived(&lake, "t", true, false).await.unwrap().unwrap();
        let (c, ms) = versions[2];
        assert_eq!(st.snapshots.len(), 1);
        let current = &st.snapshots[0].0;
        assert_eq!((current["snapshot-id"].as_u64(), current["sequence-number"].as_u64(), current["timestamp-ms"].as_u64()), (Some(c), Some(c), Some(ms)));
        assert_eq!((out["metadata"]["current-snapshot-id"].as_u64(), out["metadata"]["last-sequence-number"].as_u64()), (Some(c), Some(c)));
        // (its history: every version its stamps tell, each its own snapshot and list)
        let (st, out) = derived(&lake, "t", true, true).await.unwrap().unwrap();
        let listed: Vec<(u64, u64)> = out["metadata"]["snapshots"].as_array().unwrap().iter().map(|s| (s["snapshot-id"].as_u64().unwrap(), s["timestamp-ms"].as_u64().unwrap())).collect();
        assert_eq!(listed, versions, "the versions told, oldest first");
        assert_eq!(out["metadata"]["snapshot-log"].as_array().unwrap().len(), 3);
        assert_eq!(out["metadata"]["snapshots"][2]["parent-snapshot-id"].as_u64(), Some(versions[1].0), "each the parent of the next");
        assert_eq!(out["metadata"]["current-snapshot-id"].as_u64(), Some(c));
        // (each says how it changed the table and which version of ours it is; the last only rewrote two files into one)
        let said = |k: &str| out["metadata"]["snapshots"].as_array().unwrap().iter().map(|s| s["summary"][k].as_str().unwrap_or_default().to_string()).collect::<Vec<_>>();
        assert_eq!(said("operation"), ["append", "append", "replace"]);
        assert_eq!(said("added-data-files"), [(crate::manifest::INLINE + 2).to_string(), "1".into(), "1".into()]);
        assert_eq!(said(OURS), versions.iter().map(|(c, _)| crate::stamps::logged_at(&meta, *c).unwrap().to_string()).collect::<Vec<_>>(), "each its place in the log");
        // (each entry the version that put its file in: added by that version's snapshot, listed as added before after it)
        let entries = async |list: &str| -> Vec<(String, i64, u64)> {
            let mut out = vec![];
            for m in crate::avro::records(&lake.object(list).await.unwrap()).unwrap() {
                let path = lake.inside(m["manifest_path"].as_str().unwrap()).unwrap();
                for e in crate::avro::records(&lake.object(&path).await.unwrap()).unwrap() {
                    out.push((e["data_file"]["file_path"].as_str().unwrap().rsplit('/').next().unwrap().to_string(), e["status"].as_i64().unwrap(), e["sequence_number"].as_u64().unwrap()));
                }
            }
            out
        };
        let at_second = entries(&st.snapshots[1].1).await;
        assert_eq!(at_second.len(), second.len());
        assert!(at_second.iter().all(|(f, status, seq)| match f.as_str() {
            "f500.parquet" => (*status, *seq) == (1, versions[1].0),
            _ => *seq == versions[0].0,
        }), "{at_second:?}");
        assert_eq!(at_second.iter().filter(|e| e.1 == 0).count(), crate::manifest::SEAL, "the inline files the first put in, listed again");
        let file_of = st.objects.iter().rev().find(|o| o.ends_with(".metadata.json")).unwrap();
        assert!(out["metadata-location"].as_str().unwrap().ends_with(file_of.as_str()) && lake.object(file_of).await.is_ok(), "its metadata written");
        // (refs again, after its history: the current snapshot alone, from the same answer and file)
        let (_, refs) = derived(&lake, "t", true, false).await.unwrap().unwrap();
        let ids = |key: &str| refs["metadata"][key].as_array().unwrap().iter().map(|s| s["snapshot-id"].as_u64()).collect::<Vec<_>>();
        assert_eq!((ids("snapshots"), ids("snapshot-log")), (vec![Some(c)], vec![Some(c)]));
        assert_eq!(refs["metadata-location"], out["metadata-location"]);
        for ((_, list), want) in st.snapshots.iter().zip([&first, &second, &third]) {
            let tasks = from_manifests(&lake, &Layout::of(&meta), &lake.object(list).await.unwrap()).await.unwrap();
            assert_eq!(&names(&tasks), want, "{list}");
        }
        let sealed = st.manifests.values().next().unwrap().path.clone();
        let first_list = lake.object(&st.snapshots[0].1).await.unwrap();
        assert!(String::from_utf8_lossy(&first_list).contains(sealed.rsplit('/').next().unwrap()), "the sealed manifest's Iceberg manifest named again");
        // (a plan of a past version, or of a commit between two, from the record; one before the record tells, refused)
        let count = |v: Value| v["file-scan-tasks"].as_array().unwrap().len();
        assert_eq!(count(plan(&lake, "t", &json!({"snapshot-id": versions[0].0}), None).await.unwrap()), first.len());
        assert_eq!(count(plan(&lake, "t", &json!({"snapshot-id": versions[1].0}), None).await.unwrap()), second.len());
        assert_eq!(count(plan(&lake, "t", &json!({"snapshot-id": versions[1].0 - 1}), None).await.unwrap()), first.len(), "a commit between (the seal's): the version before");
        assert_eq!(count(plan(&lake, "t", &json!({}), None).await.unwrap()), third.len());
        assert_eq!(plan(&lake, "t", &json!({"snapshot-id": versions[0].0 - 1}), None).await.err().unwrap().0.as_u16(), 400, "before the record tells");
        // (a page a plan of the version current then still fetches once later commits have landed: the version is a past one
        // of the record's now, its files by its stamps; daily audit 12-06 M4)
        let token = |c: u64| crate::text::hex(serde_json::to_string(&Next { scan: Scan { snapshot: Some(c as i64), filter: Value::Null, case: true }, after: String::new(), until: None }).unwrap().as_bytes());
        assert_eq!(count(fetched(&lake, "t", &token(versions[1].0)).await.unwrap()), second.len(), "its files, all after the first's path");
        // (the sweep keeps what every listed snapshot names)
        let kept = derived_objects(&lake, "t", &meta).await.unwrap();
        assert!(st.snapshots.iter().all(|(_, l)| kept.contains(l)), "every list");
        assert!(kept.iter().any(|o| o.ends_with(".metadata.json")));
    }

    /// A table that publishes Iceberg on a stamped record is published from it (step 14e-3b), keeping no state: a round
    /// writes its version's metadata, its history in it, as `v{c}.metadata.json` (`c` its commit) and the version hint, and
    /// the REST catalog serves the same snapshots; another engine's commit loads it. One published before the record told its
    /// versions keeps its id and lists the snapshots its state listed before the record's first (`before_record`); a
    /// metadata file of a version no longer listed goes. A CREATE OR REPLACE TABLE keeps a table's id (`kept_id`).
    #[tokio::test]
    async fn a_table_published_from_its_record_keeps_no_state() {
        let lake = Lake::open(&format!("memory://published-record-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped)
        let file = |n: usize| DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 3, bytes: 100, ord: n as u64, ..Default::default() };
        let commit = async |name: &str, meta: &TableMeta| -> TableMeta {
            lake.cat.commit(vec![(table_key(name), json(meta))], &[]).await.unwrap();
            (*lake.table_meta_if(name).await.unwrap().unwrap()).clone()
        };
        let mut meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        meta.publish = vec!["iceberg".into()];
        meta.files = vec![file(0)];
        let mut meta = commit("t", &meta).await;
        let c1 = crate::stamps::newest(&meta).unwrap();
        assert!(told(&meta) && meta.stamped > 1, "told from its record: {}", meta.stamped);
        // (published before its record told its versions: one snapshot of its state, and its metadata files)
        let dir = "data/t/metadata";
        let legacy = "00000000-0000-4000-8000-000000000007";
        let snapshot = json!({"snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 1, "manifest-list": lake.full(&format!("{dir}/snap-1-x.avro")), "schema-id": 0, "summary": {"operation": "append", OURS: "0"}});
        let before = Published { uuid: legacy.into(), version: 1, snapshots: vec![(snapshot, format!("{dir}/snap-1-x.avro"))], ..Default::default() };
        lake.cat.commit(vec![(state_key("t", &VIEW), json(&before))], &[]).await.unwrap();
        lake.put(&format!("{dir}/v0.metadata.json"), b"{}".to_vec()).await.unwrap();
        let v1 = json!({"last-updated-ms": 5, "metadata-log": [{"metadata-file": lake.full(&format!("{dir}/v0.metadata.json")), "timestamp-ms": 1}]});
        lake.put(&format!("{dir}/v1.metadata.json"), v1.to_string().into_bytes()).await.unwrap();
        lake.put(&format!("{dir}/version-hint.text"), b"1".to_vec()).await.unwrap();
        // (a round: no state; its version's file and hint)
        assert!(publish(&lake, "t", &meta, None, meta.at).await.unwrap().is_none(), "no state to record");
        let text = async |path: &str| String::from_utf8(lake.object(path).await.unwrap().to_vec()).unwrap();
        assert_eq!(text(&format!("{dir}/version-hint.text")).await, c1.to_string());
        let file_of = |c: u64| format!("{dir}/v{c}.metadata.json");
        let first: Value = serde_json::from_str(&text(&file_of(c1)).await).unwrap();
        let ids = |m: &Value| m["snapshots"].as_array().unwrap().iter().map(|s| s["snapshot-id"].as_u64().unwrap()).collect::<Vec<_>>();
        assert_eq!(ids(&first), [7, c1], "the snapshot its state listed first, then the record's");
        assert_eq!(first["snapshots"][1]["parent-snapshot-id"], json!(7));
        assert_eq!((first["table-uuid"].as_str(), first["last-sequence-number"].as_u64()), (Some(legacy), Some(c1)), "its id kept");
        let logged = |m: &Value| m["metadata-log"].as_array().unwrap().iter().map(|e| e["metadata-file"].as_str().unwrap().rsplit('/').next().unwrap().to_string()).collect::<Vec<_>>();
        assert_eq!(logged(&first), ["v1.metadata.json"], "the files of versions it lists");
        assert!(lake.object(&format!("{dir}/v0.metadata.json")).await.is_err(), "one of a version it doesn't list, gone");
        assert_eq!(lake.cat.get::<Published>(&state_key("t", &VIEW)).await.unwrap().unwrap().version, 1, "its state as it was");
        // (the REST catalog's answer: the same snapshots; an engine's commit loads it)
        let served_now = served(&lake, "t", &lake.table_meta("t").await.unwrap(), 0, true).await.unwrap();
        assert_eq!(served_now["metadata"]["snapshots"], first["snapshots"]);
        assert_eq!(loaded(&lake, "t").await.unwrap()["metadata"]["current-snapshot-id"].as_u64(), Some(c1));
        // (a second version: its file names the first's)
        meta.files.push(file(1));
        meta.rows_at = meta.at;
        let meta = commit("t", &meta).await;
        let c2 = crate::stamps::newest(&meta).unwrap();
        assert!(publish(&lake, "t", &meta, None, meta.at).await.unwrap().is_none());
        assert_eq!(text(&format!("{dir}/version-hint.text")).await, c2.to_string());
        let second: Value = serde_json::from_str(&text(&file_of(c2)).await).unwrap();
        assert_eq!(ids(&second), [7, c1, c2]);
        assert_eq!(logged(&second), ["v1.metadata.json".to_string(), format!("v{c1}.metadata.json")]);
        assert!(publish(&lake, "t", &meta, None, meta.at).await.unwrap().is_none() && lake.object(&file_of(c2)).await.is_ok(), "a round again: the same");
        // (a table that doesn't publish Iceberg takes no engine's commit; a replace keeps a table's id)
        let mut plain = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        plain.files = vec![file(9)];
        let plain = commit("p", &plain).await;
        assert!(loaded(&lake, "p").await.is_err());
        let kept: Published = serde_json::from_slice(&kept_id(&lake, "t2", &plain)).unwrap();
        assert_eq!((kept.uuid.as_str(), kept.version), (uuid_of(&lake, "t2", &plain, None).as_str(), 0));
        lake.cat.commit(vec![(state_key("p", &VIEW), json(&kept))], &[]).await.unwrap();
        assert!(!is_published(&lake, "p").await.unwrap(), "an id alone: not published");
        assert_eq!(served(&lake, "p", &lake.table_meta("p").await.unwrap(), 0, false).await.unwrap()["metadata"]["table-uuid"].as_str(), Some(kept.uuid.as_str()), "the id it kept");
    }

    /// A manifest made of a record's files is named for its entries' snapshot ids too: the id an engine's commit gave its
    /// version is the commit's number once that version is let go, and the manifest another, of another length.
    #[tokio::test]
    async fn a_manifest_is_named_for_the_ids_it_holds() {
        let lake = Lake::open(&format!("memory://named-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        let files = [DataFile { path: "data/t/data/f.parquet".into(), rows: 3, bytes: 100, since: 9, ..Default::default() }];
        let avro = async |c: u64| {
            let (layout, named) = (Layout::of(&meta), vec![crate::stamps::Name { c, id: 1 << 60, summary: Default::default() }]);
            let mk = Making { lake: &lake, dir: "data/t/metadata".into(), here: lake.full("data/t"), shape: String::new(), schema: schema_of(fields(&meta).unwrap(), &layout), layout, cols: columns(&meta), write: false, named, there: HashSet::new() };
            mk.avros(b"m", &files).await.unwrap().remove(0)
        };
        let (engines, ours, other) = (avro(9).await, avro(8).await, avro(7).await);
        assert!(engines.path != ours.path && engines.bytes != ours.bytes, "{} {}", engines.bytes, ours.bytes);
        assert_eq!(ours.path, other.path, "a version none of its entries is of changes nothing");
    }

    /// A scan's filter prunes files only by what a file's range decides the same way for Iceberg as for SQL: an AND's
    /// sides each, an OR whole, not a NOT or a !=; a value of the column's type, a name as asked (or any case).
    #[test]
    fn a_scans_filter_prunes_only_where_iceberg_and_sql_agree() {
        use datafusion::common::ScalarValue;
        use datafusion::prelude::{lit, Expr};
        let meta = TableMeta::made(crate::store::Made { columns: vec![("id".into(), "Int64".into()), ("day".into(), "Date32".into())], ..Default::default() });
        let schema = meta.schema().unwrap();
        let p = |e: Value, case: bool| pruning(&meta, &schema, &e, case);
        let id = || Expr::Column(datafusion::common::Column::new_unqualified("id"));
        let eq = json!({"type": "eq", "term": "id", "value": 5});
        let prefix = json!({"type": "starts-with", "term": "id", "value": "1"});
        assert_eq!(p(eq.clone(), true), Some(id().eq(lit(5i64))));
        assert_eq!(p(json!({"type": "and", "left": eq, "right": prefix}), true), Some(id().eq(lit(5i64))), "the side it can say");
        assert_eq!(p(json!({"type": "or", "left": eq, "right": prefix}), true), None, "an OR whole or not at all");
        assert_eq!(p(json!({"type": "not", "child": eq}), true), None, "Iceberg's NOT matches a NULL");
        assert_eq!(p(json!({"type": "not-eq", "term": "id", "value": 5}), true), None);
        assert_eq!(p(json!({"type": "in", "term": "id", "values": [1, 2]}), true), Some(id().in_list(vec![lit(1i64), lit(2i64)], false)));
        assert_eq!(p(json!({"type": "lt", "term": "day", "value": "2024-01-31"}), true).map(|e| e.to_string()), Some(Expr::Column(datafusion::common::Column::new_unqualified("day")).lt(lit(ScalarValue::Date32(Some(19753)))).to_string()));
        assert_eq!(p(json!({"type": "eq", "term": "ID", "value": 5}), true), None, "case-sensitive: no such column");
        assert_eq!(p(json!({"type": "eq", "term": "ID", "value": 5}), false), Some(id().eq(lit(5i64))));
        assert_eq!(p(json!({"type": "eq", "term": "id", "value": "x"}), true), None, "not a value of its type");
        assert_eq!(p(json!(false), true), Some(lit(false)));
        assert_eq!(p(json!(true), true), None);
        // (`ID` and `id` both, read in any case: which one is meant isn't known, so neither prunes; asked as written, each its own)
        let two = TableMeta::made(crate::store::Made { columns: vec![("ID".into(), "Int64".into()), ("id".into(), "Int64".into())], ..Default::default() });
        let both = two.schema().unwrap();
        let q = |e: Value, case: bool| pruning(&two, &both, &e, case).map(|e| e.to_string());
        assert_eq!(q(json!({"type": "eq", "term": "id", "value": 5}), false), None, "12-05 audit M13");
        assert_eq!(q(json!({"type": "eq", "term": "ID", "value": 5}), true), Some(Expr::Column(datafusion::common::Column::new_unqualified("ID")).eq(lit(5i64)).to_string()));
    }

    /// A plan past a page answers its first page and a token for each later one, which gives that page alone; a page lists
    /// each delete file once.
    #[test]
    fn a_big_plan_answers_in_pages() {
        let task = |i: usize| Task { data: json!({"file-path": format!("f{i}")}), deletes: if i % 2 == 0 { vec![json!({"file-path": "d"})] } else { vec![] } };
        let tasks: Vec<Task> = (0..5).map(task).collect();
        let (tasks, paths): (Vec<&Task>, Vec<&str>) = (tasks.iter().collect(), tasks.iter().map(path_of).collect());
        let scan = Scan { snapshot: Some(7), filter: json!({"type": "eq", "term": "id", "value": 1}), case: true };
        let first = paged(&tasks[..2], &paths, &scan, 2, true);
        assert_eq!(first["status"], "completed");
        assert_eq!(first["file-scan-tasks"].as_array().unwrap().len(), 2);
        assert_eq!(first["delete-files"].as_array().unwrap().len(), 1, "each delete file once a page");
        assert_eq!(first["file-scan-tasks"][1]["residual-filter"], scan.filter);
        let tokens: Vec<Next> = first["plan-tasks"].as_array().unwrap().iter().map(|t| serde_json::from_slice(&crate::avro::unhex(t.as_str().unwrap()).unwrap()).unwrap()).collect();
        let spans: Vec<(&str, Option<&str>)> = tokens.iter().map(|n| (n.after.as_str(), n.until.as_deref())).collect();
        assert_eq!(spans, [("f1", Some("f3")), ("f3", None)], "each page the paths after the page before's last");
        let by_place = crate::text::hex(br#"{"snapshot":7,"filter":null,"case":true,"from":2}"#);
        assert!(crate::avro::unhex(&by_place).ok().and_then(|b| serde_json::from_slice::<Next>(&b).ok()).is_none(), "a token by place is no plan task");
        assert!(tokens.iter().all(|n| n.scan.snapshot == Some(7) && n.scan.filter == scan.filter && n.scan.case));
        let last = paged(&tasks[4..], &paths[4..], &tokens[1].scan, 2, false);
        assert_eq!(last["file-scan-tasks"].as_array().unwrap().len(), 1);
        assert_eq!(last["file-scan-tasks"][0]["data-file"]["file-path"], "f4");
        assert!(last.get("status").is_none() && last.get("plan-tasks").is_none(), "a fetched page: its tasks alone");
        assert_eq!(paged(&tasks, &paths, &scan, 10, true).get("plan-tasks"), None, "one page: no tokens");
    }

    /// A rollback restores the version of ours its snapshot was published at; a snapshot published before that was kept, its
    /// time; one the metadata doesn't list is refused; any other commit isn't a rollback (redesign step 14a).
    #[test]
    fn a_rollback_restores_the_version_its_snapshot_stands_for() {
        let meta = json!({"snapshots": [
            {"snapshot-id": 1, "timestamp-ms": 1_000, "summary": {"operation": "append"}},
            {"snapshot-id": 2, "timestamp-ms": 2_000, "summary": {"operation": "append", OURS: "41"}}]});
        let to = |id: i64| json!({"updates": [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": id}]});
        let back = |id: i64| rollback(&meta, &to(id)).map(|r| r.map_err(|e| format!("{e:?}")));
        assert_eq!(back(2), Some(Ok((2, "VERSION AS OF 41".to_string()))));
        assert_eq!(back(1), Some(Ok((1, "TIMESTAMP AS OF to_timestamp_micros(1000999)".to_string()))), "published before: its time");
        assert!(back(3).is_some_and(|r| r.is_err()), "not listed");
        assert!(rollback(&meta, &json!({"updates": [{"action": "add-snapshot"}]})).is_none());
    }

    /// A version's metadata built from the catalog's record is the one its `v{N}.metadata.json` holds, version after
    /// version (an append, a delete file, a snapshot listed from an earlier one); a table renamed or moved since reads
    /// its file.
    #[tokio::test]
    async fn a_versions_metadata_from_the_record_is_its_files() {
        let lake = Lake::open(&format!("memory://meta-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let columns = vec![("id".into(), "Int64".into()), ("day".into(), "Date32".into()), ("tag".into(), "Utf8".into())];
        let mut meta = TableMeta::made(crate::store::Made { columns, ..Default::default() });
        meta.partition = Some("day".into());
        let file = |name: &str, day: &str, by: Option<&str>| DataFile {
            path: format!("data/t/data/{name}.parquet"), rows: 3, bytes: 100, part: day.into(), deleted: by.is_some() as u64,
            stats: [("day".to_string(), (day.to_string(), day.to_string()))].into(), // (its day's range, which a filter on day prunes by)
            deletes: by.map(|d| crate::scan::Delete::Positions { path: format!("data/t/data/{d}.parquet"), file: lake.full(&format!("data/t/data/{name}.parquet")), rows: 1, bytes: 10 }).into_iter().collect(),
            ..Default::default()
        };
        let mut st = Published::default();
        for (at, files) in [(1, vec![file("a", "2024-01-31", None)]), (2, vec![file("a", "2024-01-31", None), file("b", "2024-02-01", None)]), (3, vec![file("a", "2024-01-31", Some("d")), file("c", "2024-02-02", None)])] {
            meta.files = files;
            let (key, state) = publish(&lake, "t", &meta, None, at).await.unwrap().expect("a new version");
            lake.cat.commit(vec![(key, state.clone())], &[]).await.unwrap();
            st = serde_json::from_slice(&state).unwrap();
            let file: Value = serde_json::from_slice(&lake.object(&format!("data/t/metadata/v{}.metadata.json", st.version)).await.unwrap()).unwrap();
            assert_eq!(built(&lake, "t", &meta, &st).as_ref(), Some(&file), "version {}", st.version);
        }
        assert!(st.snapshots.len() >= 3, "every version's snapshot is kept");
        let mut renamed = meta.clone();
        renamed.rename_column("id", "key");
        assert_eq!(built(&lake, "t", &renamed, &st), None, "renamed since: the next round publishes it");
        let mut moved = meta.clone();
        moved.folder = Some("elsewhere".into());
        assert_eq!(built(&lake, "t", &moved, &st), None, "moved since");
    }

    /// A version's manifest list and metadata built from the state are the bytes its round wrote, after later rounds too
    /// (a manifest let go of since is listed from `dropped`). Asked (`PONDRA_ICEBERG_FILES=asked`): a round writes no
    /// list, metadata or hint; a plan of an older version reads its manifests with no list written; and a load writes
    /// each list and the metadata, once, the bytes its round would have written (step 14d).
    #[tokio::test]
    async fn a_tables_first_metadata_is_its_entrys_alone() {
        let lake = Lake::open(&format!("memory://first-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        let mut m = TableMeta::with_columns(vec![("a".into(), "Int32".into()), ("b".into(), "Utf8".into())]);
        m.starts_at(7, 1_000);
        let (path, bytes) = first(&lake, "t", &m).unwrap();
        assert_eq!(first(&lake, "t", &m).unwrap(), (path.clone(), bytes.clone()), "the same entry gives the same path and bytes");
        let uuid = crate::table_formats::outside_id(&lake.url, "t", m.made, "iceberg");
        assert_eq!(path, format!("data/t/metadata/00000-{uuid}.metadata.json"));
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["format-version"], 2);
        assert_eq!(v["table-uuid"], uuid.as_str());
        assert_eq!(v["current-snapshot-id"], -1);
        assert_eq!(v["snapshots"], json!([]));
        let names: Vec<&str> = v["schemas"][0]["fields"].as_array().unwrap().iter().map(|f| f["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["a", "b"]);
        m.starts_at(7, 2_000);
        assert_ne!(first(&lake, "t", &m).unwrap().0, path, "a new entry, a new file");
        // (a partition Iceberg's metadata can't say: a DOUBLE column's identity partition is dropped by `Layout::of`)
        let mut p = TableMeta::with_columns(vec![("x".into(), "Float64".into())]);
        p.partition = Some("x".into());
        let e = first(&lake, "t", &p).unwrap_err();
        assert_eq!(crate::codes::of(&e), "0A000");
        assert!(format!("{e:#}").contains("partition_by"), "{e:#}");
    }

    #[tokio::test]
    async fn a_versions_list_and_metadata_from_the_state_are_its_rounds() {
        for asked in [false, true] {
            let lake = Lake::open(&format!("memory://lists-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
            let columns = vec![("id".into(), "Int64".into()), ("day".into(), "Date32".into())];
            let mut meta = TableMeta::made(crate::store::Made { columns, ..Default::default() });
            meta.partition = Some("day".into());
            let file = |name: &str, day: &str, by: Option<&str>| DataFile {
                path: format!("data/t/data/{name}.parquet"), rows: 3, bytes: 100, part: day.into(), deleted: by.is_some() as u64,
                deletes: by.map(|d| crate::scan::Delete::Positions { path: format!("data/t/data/{d}.parquet"), file: lake.full(&format!("data/t/data/{name}.parquet")), rows: 1, bytes: 10 }).into_iter().collect(),
                ..Default::default()
            };
            let dir = "data/t/metadata";
            let (mut st, mut lists, mut metadata) = (Published::default(), vec![], vec![]);
            let rounds = [
                vec![file("a", "2024-01-31", None)],
                vec![file("a", "2024-01-31", None), file("b", "2024-02-01", None)],
                vec![file("a", "2024-01-31", Some("d")), file("c", "2024-02-02", None)],
                vec![file("e", "2024-02-03", None)], // (a and c let go of: a snapshot listed from it on)
            ];
            for (at, files) in rounds.into_iter().enumerate() {
                meta.files = files;
                let (key, state) = publish_as(&lake, "t", &meta, None, at as u64 + 1, asked).await.unwrap().expect("a new version");
                lake.cat.commit(vec![(key, state.clone())], &[]).await.unwrap();
                st = serde_json::from_slice(&state).unwrap();
                let (snapshot, list) = st.snapshots.last().cloned().unwrap();
                let built = metadata_of(&lake, "t", st.frame.as_ref().unwrap(), st.version, snapshot["timestamp-ms"].as_u64().unwrap(), listed_from(&st.snapshots, st.listed_from));
                let file = format!("{dir}/v{}.metadata.json", st.version);
                assert_eq!(on_request(&snapshot, &list), asked);
                if asked {
                    for path in [&list, &file, &format!("{dir}/version-hint.text")] {
                        assert!(lake.object(path).await.is_err(), "asked: version {}'s round writes no {path}", st.version);
                    }
                } else {
                    assert_eq!(lake.object(&list).await.unwrap().to_vec(), list_bytes(&lake, &st, &snapshot), "version {}: its round's list is the state's", st.version);
                    assert_eq!(lake.object(&file).await.unwrap().to_vec(), built.to_string().into_bytes(), "version {}: its round's metadata is the state's", st.version);
                }
                lists.push((list, list_bytes(&lake, &st, &snapshot)));
                metadata.push((file, built));
            }
            assert_eq!(st.snapshots.len(), 4, "every version's snapshot is kept");
            for ((snapshot, list), (was, bytes)) in st.snapshots.iter().zip(&lists) {
                assert_eq!((list, &list_bytes(&lake, &st, snapshot)), (was, bytes), "version {}'s list, from the state after later rounds", snapshot["sequence-number"]);
            }
            // (the first version, from its manifests: a, alone)
            let first = from_manifests(&lake, &Layout::of(&meta), &list_of(&lake, &st, &st.snapshots[0].1).await.unwrap()).await.unwrap();
            assert_eq!(first.iter().map(|t| t.data["file-path"].as_str().unwrap().rsplit('/').next().unwrap().to_string()).collect::<Vec<_>>(), ["a.parquet"]);
            if !asked {
                continue;
            }
            let (file, built) = metadata.last().unwrap();
            let out = json!({"metadata-location": lake.full(file), "metadata": built});
            for again in [false, true] {
                if again {
                    lake.state::<Written>().unwrap().0.lock().unwrap().clear(); // (another node's load, or a forgotten one: put if absent)
                }
                written(&lake, &st, &st.snapshots, &out).await.unwrap();
                for (list, bytes) in &lists {
                    assert_eq!(&lake.object(list).await.unwrap().to_vec(), bytes, "{list}: written on load, as its round would have");
                }
                assert_eq!(lake.object(file).await.unwrap().to_vec(), built.to_string().into_bytes(), "the version's metadata, on load");
                assert!(lake.object(&metadata[0].0).await.is_err(), "an older version's metadata isn't loaded: not written");
            }
        }
    }
}
