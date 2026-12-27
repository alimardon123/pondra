//! The lake: object storage (a local dir or s3://bucket/prefix on S3, R2, MinIO…) with the
//! catalog (SlateDB) inside it. Nothing else holds state.
//!
//! The leader is the catalog's only writer. It also streams every commit to the followers the
//! moment it is durable, and they lay those changes over their own (slightly behind) view of the
//! catalog: every node sees a commit within milliseconds, while the bucket stays the source of truth.
use anyhow::{bail, ensure, Context, Result};
use crate::table_record::{identity_default, Enum, Finish, Identity};
use bytes::Bytes;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManager, DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::spill_file::{SpillFile, TempFileFactory};
use object_store::aws::AmazonS3Builder;
use object_store::{path::Path, prefix::PrefixStore, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use crate::kv::{self, Kv, Written};
use crate::lake_lock::Answer;
use crate::lifecycle::Life;
use crate::node_state::NodeState;
use crate::records::Of;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::{Acquire, Relaxed, Release}};
use std::sync::{Arc, Mutex, Weak};
use crate::clock::Instant;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot, watch, OwnedMutexGuard};

pub type Store = Arc<dyn ObjectStore>;

/// A user's file, next to the tables (`PUT /files`): the one kind of lake object that may be
/// replaced or removed, so no cache keeps it (ADR-034). Everything else is written once.
pub fn replaceable(path: &str) -> bool { path.starts_with("files/") }

/// Where the store keeps `path`. A user's file keeps the letters of its name (`é`, `%`), so what lists it or reads it by name says the
/// name it was put under; until 12-22 they were escaped (`Lake::user_file` finds those). Escaped still: what a Windows disk or a
/// page's store can't have in a name, and the names Pondra gives itself (`files/.versions/`, `.deleted/`, `.deploys/`).
pub fn file_place(path: &str) -> Path {
    let plain = replaceable(path) && !path.starts_with("files/.") && !path.contains(['#', '?', '\\', '*', '<', '>', '|', '"']);
    plain.then(|| Path::parse(path).ok()).flatten().unwrap_or_else(|| Path::from(path)) // (an empty, `.` or `..` part, a control character: `parse` refuses it, `from` drops or escapes it, as before)
}

/// The two places a user's file may be kept under: where `file_place` puts it, and as an escaped name (`Path::from`), which
/// names put before 12-22 are kept under. `Lake::user_file` looks under them, and so does the lake's listing (`ext.rs`).
pub fn spellings(path: &str) -> (Path, Path) { (file_place(path), Path::from(path)) }

/// A lake's path as the store keeps it: a letter outside ASCII, a table's name's, is escaped (`data/Çocuk/x.parquet` is
/// `data/%C3%87ocuk/x.parquet`, `file_place`). An address with the letter as it is names no object (until 12-26 such a table was refused
/// as soon as its rows were in a file).
fn kept(path: &str) -> std::borrow::Cow<'_, str> {
    if path.is_ascii() {
        return path.into();
    }
    let at = file_place(path).to_string();
    if path.ends_with('/') { format!("{at}/").into() } else { at.into() }
}

/// The lake's path the store keeps as `at`, when it holds a letter `kept` escaped.
fn named(at: &str) -> Option<String> {
    let path = Path::from_url_path(at).ok()?.to_string();
    (!path.is_ascii() && at.is_ascii() && kept(&path) == at).then_some(path)
}

pub use crate::store_wire::lake_file;

fn version_of(m: &object_store::ObjectMeta) -> String {
    match &m.e_tag {
        Some(e) => format!("{}:{}", e.trim_matches('"'), m.size),
        None => format!("@{}:{}", m.last_modified.timestamp_micros(), m.size),
    }
}

/// A file replaced since the version an editor read (`If-Match`): `PUT /files` answers 412.
#[derive(Debug)]
pub struct Changed;
impl std::fmt::Display for Changed {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str(crate::lake_files::CHANGED) }
}
impl std::error::Error for Changed {}

/// A table's column fields by stored name, format 5's shape: what a writer outside store.rs hands over to make an entry
/// (`TableMeta::made`) and what an entry written below lake format 6 is read from (`Record`). The entry keeps the list
/// (`Stored`), and readers read it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Made {
    pub columns: Vec<(String, String)>,
    pub names: BTreeMap<String, String>,
    pub dropped: Vec<String>,
    pub shown: Vec<String>,
    pub not_null: Vec<String>,
    pub defaults: BTreeMap<String, String>,
    pub identity: BTreeMap<String, Identity>,
    pub enums: BTreeMap<String, Enum>,
    pub sql_types: BTreeMap<String, String>,
    /// Each column's Arrow type as SQL reads it, by stored name, where its files hold another (`Col::sql_type`): filled
    /// only for another engine's table (`ext::table_meta`).
    pub logical_types: BTreeMap<String, String>,
}

#[cfg(test)]
impl Made {
    fn name_of<'a>(&'a self, stored: &'a str) -> &'a str { self.names.get(stored).map_or(stored, String::as_str) }
}

/// The column edits as piece 6a made them, on the fields by stored name: what the list's own edits (`Stored`'s) are held
/// to, over random sequences of them (`the_list_edits_leave_the_entry_as_the_field_edits_did`).
#[cfg(test)]
impl Made {
    fn add_column(&mut self, name: &str, dtype: &str, held: Option<String>, labels: Option<Enum>) -> String {
        let taken = |s: &str| self.columns.iter().any(|(n, _)| n == s);
        let stored = (1..).map(|i| if i == 1 { name.to_string() } else { format!("{name}~{i}") }).find(|s| !taken(s)).expect("a free name");
        if stored != name {
            self.names.insert(stored.clone(), name.to_string());
        }
        if let Some(e) = labels {
            self.enums.insert(stored.clone(), e); // (ALTER TABLE … ADD COLUMN c mood)
        }
        if let Some(t) = held {
            self.sql_types.insert(stored.clone(), t); // (ALTER TABLE … ADD COLUMN c UUID)
        }
        self.columns.push((stored.clone(), dtype.to_string()));
        stored
    }

    fn rename_column(&mut self, stored: &str, to: &str) {
        match to == stored {
            true => self.names.remove(stored),
            false => self.names.insert(stored.to_string(), to.to_string()),
        };
    }

    fn drop_column(&mut self, stored: &str) {
        self.names.remove(stored);
        self.dropped.push(stored.to_string());
    }

    fn retype_column(&mut self, stored: &str, dtype: String) {
        if let Some(c) = self.columns.iter_mut().find(|(c, _)| c == stored) {
            c.1 = dtype;
        }
    }

    fn hold_column(&mut self, stored: &str, held: Option<String>) {
        match held {
            Some(t) => _ = self.sql_types.insert(stored.to_string(), t),
            None => {
                self.sql_types.remove(stored);
                self.enums.remove(stored);
            }
        }
    }

    fn set_order(&mut self, stored: Vec<String>) {
        let as_stored: Vec<&str> = self.columns.iter().map(|(s, _)| s.as_str()).filter(|s| !self.dropped.iter().any(|d| d == s) && *s != "_deleted").collect();
        self.shown = match as_stored.starts_with(&stored.iter().map(String::as_str).collect::<Vec<_>>()) {
            true => vec![],
            false => stored,
        };
    }

    fn set_default(&mut self, stored: &str, expr: Option<String>) {
        match expr {
            Some(e) => _ = self.defaults.insert(stored.to_string(), e),
            None => _ = self.defaults.remove(stored),
        }
    }

    fn set_not_null(&mut self, stored: &str, not_null: bool) {
        self.not_null.retain(|c| c != stored);
        if not_null {
            self.not_null.push(stored.to_string());
        }
    }
}

/// One column of a table as its entry stores it from lake format 6 (redesign 1b, piece 6b): its id (its Parquet field id,
/// its stored place + 1) and every fact about it, where before format 6 each fact was a map of its own by stored name.
/// Written as `[name, type]`, then `"not null"` and `"dropped"` when they hold, then an object of the facts that aren't
/// at their default (`Facts`), so the list is no bigger than format 5's fields (`entry_size`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Col {
    pub id: u32,
    /// The name SQL knows it by.
    pub name: String,
    /// The name its files and the log hold it under, when it was renamed (otherwise `name`).
    pub stored: Option<String>,
    /// Its Arrow type, as text: its files' (`sql_type` says SQL's, when SQL reads another).
    pub dtype: String,
    /// Its Arrow type as SQL reads it, when its files hold another: a mapped Delta table's struct, whose fields its files
    /// keep under their physical names (`ext::table_meta`), read under SQL's (`query::named`). Read through `sql_type()`.
    pub sql_type: Option<String>,
    pub dropped: bool,
    pub not_null: bool,
    /// `DEFAULT expr`, the SQL expression.
    pub default: Option<String>,
    pub identity: Option<Identity>,
    /// The type a text column is held as (uuid, json, varchar(n): `types.rs`).
    pub held: Option<String>,
    /// An enum column's labels and type.
    pub labels: Option<Enum>,
    /// What it means, beside what it is (`About`).
    pub about: Option<Box<About>>,
}

/// What a column means, beside what it is, by key: the semantic layer plan's *about* (a label, synonyms, a format, a
/// unit, instructions, tags; designs/semantic-layer-plan.md §5), each key's value as JSON. It is kept on the column
/// record, so a rename, a drop, a clone, a `logical()` copy and a description keep it, and no side map by name can lose
/// it. `ALTER TABLE t ALTER COLUMN c SET (…)` sets it (`about.rs`, S1). Format 6's list writes it with the column's facts.
/// Format 5's fields have no place for it, so a lake below format 6 never holds one (S1 refuses to set it there), and an
/// entry written in that shape (a new one, a `logical()` copy) leaves it out.
pub type About = BTreeMap<String, serde_json::Value>;

/// The key of an `About` that holds its tags (`ALTER … SET TAG`, semantic layer S1-5): each tag's name to its value, null
/// for none. Reserved: no `SET (…)` key takes it. `tags` is its one reader and `about::changed` its one writer.
pub const TAGS: &str = "tags";

/// The alias a view's measure is stored under in its SQL: `sum(x) AS MEASURE m` is kept as `sum(x) AS "pondra_measure:m"`
/// (`measures.rs`), so what its columns mean tells its measures from its dimensions (`about.rs`).
pub const MEASURE: &str = "pondra_measure:";

/// Is `column` one of the measures of the view whose stored SQL is `sql` (`MEASURE`)?
pub fn measured(sql: &str, column: &str) -> bool { sql.contains(&format!("\"{MEASURE}{}\"", column.replace('"', "\"\""))) }

/// An `About`'s tags (`TAGS`): each name, and its value if it has one, in name order.
pub fn tags(about: &About) -> impl Iterator<Item = (&str, Option<&str>)> {
    about.get(TAGS).and_then(|t| t.as_object()).into_iter().flatten().map(|(name, value)| (name.as_str(), value.as_str()))
}

/// A table's columns as its entry stores them from lake format 6: every column, dropped ones too, in field-id order, and
/// SQL's order of them by id when it isn't the stored one (before format 6, `shown`). Written as `[columns]`, or
/// `[columns, order]` when a column was moved; a column's id only where it isn't its place + 1.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stored {
    pub columns: Vec<Col>,
    pub order: Vec<u32>,
}

const NOT_NULL: &str = "not null";
const DROPPED: &str = "dropped";
/// `TableMeta::placed` of no columns: FNV-1a's offset basis.
const PLACED_NONE: u64 = 0xcbf29ce484222325;

/// A column's facts past its name, type and flags, as its entry writes them: each left out at its default (the id too,
/// where it is the column's place + 1). (A missing one reads as None: no `default`, which would ask `Default` of each.)
#[derive(Serialize, Deserialize)]
struct Facts<S, I, E, A> {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stored: Option<S>,
    #[serde(skip_serializing_if = "Option::is_none")]
    default: Option<S>,
    #[serde(skip_serializing_if = "Option::is_none")]
    identity: Option<I>,
    #[serde(skip_serializing_if = "Option::is_none")]
    held: Option<S>,
    #[serde(skip_serializing_if = "Option::is_none")]
    labels: Option<E>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sql_type: Option<S>,
    #[serde(skip_serializing_if = "Option::is_none")]
    about: Option<A>,
}

/// A column at its place in the list, for writing: its id is written only when it isn't `place`.
struct At<'a>(&'a Col, u32);

impl Serialize for At<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let (c, place) = (self.0, self.1);
        let facts = Facts { id: (c.id != place).then_some(c.id), stored: c.stored.as_ref(), default: c.default.as_ref(), identity: c.identity.as_ref(), held: c.held.as_ref(), labels: c.labels.as_ref(), sql_type: c.sql_type.as_ref(), about: c.about.as_deref() };
        let any = facts.id.is_some() || c.stored.is_some() || c.default.is_some() || c.identity.is_some() || c.held.is_some() || c.labels.is_some() || c.sql_type.is_some() || c.about.is_some();
        let mut seq = s.serialize_seq(Some(2 + c.not_null as usize + c.dropped as usize + any as usize))?;
        seq.serialize_element(&c.name)?;
        seq.serialize_element(&c.dtype)?;
        if c.not_null {
            seq.serialize_element(NOT_NULL)?;
        }
        if c.dropped {
            seq.serialize_element(DROPPED)?;
        }
        if any {
            seq.serialize_element(&facts)?;
        }
        seq.end()
    }
}

impl Serialize for Stored {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        struct Cols<'a>(&'a [Col]);
        impl Serialize for Cols<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> { s.collect_seq(self.0.iter().zip(1..).map(|(c, place)| At(c, place))) }
        }
        let mut seq = s.serialize_seq(Some(1 + !self.order.is_empty() as usize))?;
        seq.serialize_element(&Cols(&self.columns))?;
        if !self.order.is_empty() {
            seq.serialize_element(&self.order)?;
        }
        seq.end()
    }
}

/// What follows a column's name and type: a flag, or its facts.
enum Rest {
    NotNull,
    Dropped,
    Facts(Facts<String, Identity, Enum, About>),
}

impl<'de> Deserialize<'de> for Rest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Rest, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Rest;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "\"{NOT_NULL}\", \"{DROPPED}\" or a column's facts") }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Rest, E> {
                match v {
                    NOT_NULL => Ok(Rest::NotNull),
                    DROPPED => Ok(Rest::Dropped),
                    _ => Err(E::unknown_variant(v, &[NOT_NULL, DROPPED])),
                }
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(self, m: M) -> std::result::Result<Rest, M::Error> { Deserialize::deserialize(serde::de::value::MapAccessDeserializer::new(m)).map(Rest::Facts) }
        }
        d.deserialize_any(V)
    }
}

impl<'de> Deserialize<'de> for Col {
    /// A column as `At` writes it, its id 0 when the list gives it none (`Stored` gives it its place's).
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Col, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Col;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("a column: [name, type, flags…, facts]") }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Col, A::Error> {
                use serde::de::Error;
                let name = seq.next_element::<String>()?.ok_or_else(|| A::Error::invalid_length(0, &self))?;
                let dtype = seq.next_element::<String>()?.ok_or_else(|| A::Error::invalid_length(1, &self))?;
                let mut c = Col { name, dtype, ..Default::default() };
                while let Some(r) = seq.next_element::<Rest>()? {
                    match r {
                        Rest::NotNull => c.not_null = true,
                        Rest::Dropped => c.dropped = true,
                        Rest::Facts(f) => {
                            c.id = f.id.unwrap_or_default();
                            (c.stored, c.default, c.identity, c.held, c.labels, c.sql_type, c.about) = (f.stored, f.default, f.identity, f.held, f.labels, f.sql_type, f.about.map(Box::new));
                        }
                    }
                }
                Ok(c)
            }
        }
        d.deserialize_seq(V)
    }
}

impl<'de> Deserialize<'de> for Stored {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Stored, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Stored;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("a table's columns: [columns] or [columns, order]") }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Stored, A::Error> {
                let mut columns: Vec<Col> = seq.next_element()?.ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                let order = seq.next_element()?.unwrap_or_default();
                for (c, place) in columns.iter_mut().zip(1..) {
                    if c.id == 0 {
                        c.id = place;
                    }
                }
                Ok(Stored { columns, order })
            }
        }
        d.deserialize_seq(V)
    }
}

impl Stored {
    /// The list from the fields by stored name. Facts for a name no column has are passed over, as every reader did.
    /// The tests' check of `from_fields`, which moves the fields in rather than copying them.
    #[cfg(test)]
    pub fn of(m: &Made) -> Stored {
        // (sets and places, not scans: a wide table's 500 columns against its drops and order were 0.1 ms an entry)
        fn set(v: &[String]) -> std::collections::HashSet<&str> { v.iter().map(String::as_str).collect() }
        let (dropped, not_null) = (set(&m.dropped), set(&m.not_null));
        let columns = m
            .columns
            .iter()
            .enumerate()
            .map(|(i, (s, t))| Col {
                id: i as u32 + 1,
                name: m.name_of(s).to_string(),
                stored: m.names.contains_key(s).then(|| s.clone()),
                dtype: t.clone(),
                dropped: dropped.contains(s.as_str()),
                not_null: not_null.contains(s.as_str()),
                default: m.defaults.get(s).cloned(),
                identity: m.identity.get(s).cloned(),
                held: m.sql_types.get(s).cloned(),
                labels: m.enums.get(s).cloned(),
                sql_type: m.logical_types.get(s).cloned(),
                about: None,
            })
            .collect();
        let mut place = std::collections::HashMap::with_capacity(if m.shown.is_empty() { 0 } else { m.columns.len() });
        if !m.shown.is_empty() {
            for (i, (c, _)) in m.columns.iter().enumerate() {
                place.entry(c.as_str()).or_insert(i as u32 + 1); // (the first, as a scan finds it)
            }
        }
        let order = m.shown.iter().filter_map(|s| place.get(s.as_str()).copied()).collect();
        Stored { columns, order }
    }

    /// `of`, taking the fields: each name, type and fact moved into its column rather than copied (an old-shaped
    /// entry as it is read: format 5's wide entry decoded and listed in about 0.3 ms with copies, where 6b-2 took 0.23).
    pub fn from_fields(mut m: Made) -> Stored {
        fn set(v: &[String]) -> std::collections::HashSet<&str> { v.iter().map(String::as_str).collect() }
        let order = match m.shown.is_empty() {
            true => vec![],
            false => {
                let mut place = std::collections::HashMap::with_capacity(m.columns.len());
                for (i, (c, _)) in m.columns.iter().enumerate() {
                    place.entry(c.as_str()).or_insert(i as u32 + 1); // (the first, as `of`'s scan finds it)
                }
                m.shown.iter().filter_map(|s| place.get(s.as_str()).copied()).collect()
            }
        };
        let (dropped, not_null) = (std::mem::take(&mut m.dropped), std::mem::take(&mut m.not_null));
        let (dropped, not_null) = (set(&dropped), set(&not_null));
        let columns = std::mem::take(&mut m.columns)
            .into_iter()
            .enumerate()
            .map(|(i, (s, dtype))| {
                let (is_dropped, is_not_null) = (dropped.contains(s.as_str()), not_null.contains(s.as_str()));
                let (default, identity, held, labels, sql_type) = (m.defaults.remove(&s), m.identity.remove(&s), m.sql_types.remove(&s), m.enums.remove(&s), m.logical_types.remove(&s));
                let (name, stored) = match m.names.remove(&s) {
                    Some(n) => (n, Some(s)),
                    None => (s, None),
                };
                Col { id: i as u32 + 1, name, stored, dtype, sql_type, dropped: is_dropped, not_null: is_not_null, default, identity, held, labels, about: None }
            })
            .collect();
        Stored { columns, order }
    }

    /// The fields by stored name from the list: `of`'s inverse (the dropped and NOT NULL columns in id order). The tests'
    /// reference for what `Record` writes from the list in format 5's shape.
    #[cfg(test)]
    pub fn fields(&self) -> Made {
        let mut m = Made { columns: Vec::with_capacity(self.columns.len()), ..Default::default() };
        for c in &self.columns {
            let s = c.stored.as_ref().unwrap_or(&c.name);
            m.columns.push((s.clone(), c.dtype.clone()));
            if c.stored.is_some() {
                m.names.insert(s.clone(), c.name.clone());
            }
            if c.dropped {
                m.dropped.push(s.clone());
            }
            if c.not_null {
                m.not_null.push(s.clone());
            }
            if let Some(d) = &c.default {
                m.defaults.insert(s.clone(), d.clone());
            }
            if let Some(i) = &c.identity {
                m.identity.insert(s.clone(), i.clone());
            }
            if let Some(t) = &c.held {
                m.sql_types.insert(s.clone(), t.clone());
            }
            if let Some(e) = &c.labels {
                m.enums.insert(s.clone(), e.clone());
            }
            if let Some(t) = &c.sql_type {
                m.logical_types.insert(s.clone(), t.clone());
            }
        }
        m.shown = self.order.iter().filter_map(|id| self.columns.get(self.place(*id)?)).map(|c| c.stored_name().to_string()).collect();
        m
    }

    /// The list for readers (`column.rs`): each column by id, SQL's order as places.
    fn column_list(&self) -> crate::column::Columns {
        let by_id = self.columns.iter().map(|c| crate::column::Column { id: c.id, name: c.name.clone(), stored: c.stored_name().to_string(), dtype: c.dtype.clone(), dropped: c.dropped }).collect();
        crate::column::Columns::from_parts(by_id, self.sql_places())
    }

    /// The place of the column whose id is `id`: `id - 1` in every list written so far, else found by its id. The format
    /// writes an id only where it isn't the column's place + 1, so nothing takes one for the other: the one reading of an
    /// id (`order`'s, `column::Columns::by_id`'s).
    fn place(&self, id: u32) -> Option<usize> {
        let at = (id as usize).checked_sub(1)?;
        match self.columns.get(at) {
            Some(c) if c.id == id => Some(at),
            _ => self.columns.iter().position(|c| c.id == id),
        }
    }

    /// The id a new column takes: one past the highest (its place + 1, while every id is).
    fn next_id(&self) -> u32 { self.columns.iter().map(|c| c.id).max().unwrap_or(0) + 1 }

    /// The list of a table's replaced rows (`sys::deleted`): `of`'s columns as stored, each with its id, names, type and
    /// drop mark but none of its facts (no write is checked there), in stored order, then `_old_version`.
    pub fn replaced(of: &Stored) -> Stored {
        let mut columns: Vec<Col> = of.columns.iter().map(|c| Col { id: c.id, name: c.name.clone(), stored: c.stored.clone(), dtype: c.dtype.clone(), dropped: c.dropped, ..Default::default() }).collect();
        columns.push(Col { id: of.next_id(), name: "_old_version".into(), dtype: "Int64".into(), ..Default::default() });
        Stored { columns, order: vec![] }
    }

    /// The live columns' places in SQL's order: those `order` names first, then the others as stored.
    fn sql_places(&self) -> Vec<usize> {
        let first: Vec<usize> = self.order.iter().filter_map(|id| self.place(*id)).collect();
        crate::column::places(self.columns.len(), |i| self.columns[i].dropped, &first)
    }

    /// The column stored as `stored` (a dropped one too).
    fn col(&self, stored: &str) -> Option<&Col> { self.columns.iter().find(|c| c.stored_name() == stored) }

    /// `col` for names that come in stored order, as a file's or a batch's fields mostly do: one pass for all of them.
    fn lookup(&self) -> Lookup<'_> { Lookup { columns: &self.columns, next: 0 } }

    /// SQL's view of the list (`TableMeta::logical`): the live columns alone, under SQL's names, each with its facts, and
    /// SQL's order of them. Its places are no longer ids, so it is never written as a list.
    fn logical(&self) -> Stored {
        let mut ids = vec![0; self.columns.len()];
        let columns = self
            .columns
            .iter()
            .zip(&mut ids)
            .filter(|(c, _)| !c.dropped)
            .zip(1..)
            .map(|((c, id), place)| {
                *id = place;
                Col { id: place, stored: None, ..c.clone() }
            })
            .collect();
        let order = self.order.iter().filter_map(|id| ids.get(self.place(*id)?).copied().filter(|&p| p > 0)).collect();
        Stored { columns, order }
    }

    // The edits to a table's columns, on the list itself (redesign 1b, piece 6b-3): each names a column by its stored
    // name, as piece 6a's did on the fields by stored name, and leaves the list those edits' fields would make
    // (`the_list_edits_leave_the_entry_as_the_field_edits_did`).

    /// The column stored as `stored`.
    fn at(&mut self, stored: &str) -> Option<&mut Col> { self.columns.iter_mut().find(|c| c.stored_name() == stored) }

    fn add_column(&mut self, name: &str, dtype: &str, held: Option<String>, labels: Option<Enum>) -> String {
        let taken = |s: &str| self.columns.iter().any(|c| c.stored_name() == s);
        let stored = (1..).map(|i| if i == 1 { name.to_string() } else { format!("{name}~{i}") }).find(|s| !taken(s)).expect("a free name");
        let id = self.next_id();
        self.columns.push(Col { id, name: name.to_string(), stored: (stored != name).then(|| stored.clone()), dtype: dtype.to_string(), held, labels, ..Default::default() });
        stored
    }

    fn rename_column(&mut self, stored: &str, to: &str) {
        if let Some(c) = self.at(stored) {
            (c.name, c.stored) = match to == stored {
                true => (stored.to_string(), None),
                false => (to.to_string(), Some(stored.to_string())),
            };
        }
    }

    fn drop_column(&mut self, stored: &str) {
        if let Some(c) = self.at(stored) {
            (c.name, c.stored, c.dropped) = (stored.to_string(), None, true);
        }
    }

    fn retype_column(&mut self, stored: &str, dtype: String) {
        if let Some(c) = self.at(stored) {
            c.dtype = dtype;
        }
    }

    fn hold_column(&mut self, stored: &str, held: Option<String>) {
        if let Some(c) = self.at(stored) {
            if held.is_none() {
                c.labels = None;
            }
            c.held = held;
        }
    }

    /// The enum labels of a column, set or cleared (none): an enum column's, as its type is changed.
    fn label_column(&mut self, stored: &str, labels: Option<Enum>) {
        if let Some(c) = self.at(stored) {
            c.labels = labels;
        }
    }

    fn set_order(&mut self, stored: Vec<String>) {
        let as_stored: Vec<&str> = self.columns.iter().filter(|c| !c.dropped && c.stored_name() != "_deleted").map(Col::stored_name).collect();
        self.order = match as_stored.starts_with(&stored.iter().map(String::as_str).collect::<Vec<_>>()) {
            true => vec![],
            false => stored.iter().filter_map(|s| self.columns.iter().find(|c| c.stored_name() == s)).map(|c| c.id).collect(),
        };
    }

    fn set_default(&mut self, stored: &str, expr: Option<String>) {
        if let Some(c) = self.at(stored) {
            c.default = expr;
        }
    }

    fn set_not_null(&mut self, stored: &str, not_null: bool) {
        if let Some(c) = self.at(stored) {
            c.not_null = not_null;
        }
    }

    fn append(&mut self, more: impl IntoIterator<Item = (String, String)>) {
        for (name, dtype) in more {
            let id = self.next_id();
            self.columns.push(Col { id, name, dtype, ..Default::default() });
        }
    }
}

/// Columns found by stored name, each first looked for after the last one found (`Stored::lookup`).
struct Lookup<'a> {
    columns: &'a [Col],
    next: usize,
}

impl<'a> Lookup<'a> {
    fn find(&mut self, stored: &str) -> Option<&'a Col> {
        let i = match self.columns.get(self.next) {
            Some(c) if c.stored_name() == stored => self.next,
            _ => self.columns.iter().position(|c| c.stored_name() == stored)?,
        };
        self.next = i + 1;
        Some(&self.columns[i])
    }
}

impl Col {
    /// The name its files and the log hold it under.
    pub fn stored_name(&self) -> &str { self.stored.as_deref().unwrap_or(&self.name) }

    /// Its Arrow type as SQL reads it: `sql_type`, else its files' (`dtype`).
    pub fn sql_type(&self) -> &str { self.sql_type.as_deref().unwrap_or(&self.dtype) }

    /// Its DEFAULT as a listing shows it: an identity column's is its sequence, and Postgres's catalog keeps none for it, but
    /// a serial's.
    pub fn shown_default(&self) -> Option<&String> { self.default.as_ref().filter(|_| self.identity.as_ref().is_none_or(|i| i.serial)) }
}

/// A table's columns as its entry keeps them in memory (redesign 1b, piece 6b): the list (`Stored`), the one shape the
/// column edits and the readers work on, and the shape the entry is written in.
///
/// An entry read as its list is written as its list. An entry read in format 5's shape is written in it again, and so is
/// a new entry and a `logical()` copy: format 5's fields by stored name (`Made`), `columns` always (a 0.80 node needs the
/// field). A lake is format 6 only once every node knows format 6 (`format::raise`), so whatever a 0.80 node reads in a
/// rolling upgrade is in the shape it knows: a table's entry (`t/`), a dropped table's (`dt/`), and what one node hands
/// another (a job, a filing, a query's tables). `Catalog::write` gives each `t/` entry its lake's shape as it commits.
///
/// Writing format 5's fields is the rule for upgrades from 0.80, not the end state: the release that no longer upgrades a
/// lake from 0.80 writes every entry as its list, and this encoder goes (ADR-039).
#[derive(Clone, Default)]
struct Record {
    list: Stored,
    /// Written as the list (format 6's shape), not as format 5's fields.
    listed: bool,
    /// The columns' places by their stored names, for `col` on a wide table: made once, kept by a clone, emptied by an
    /// edit.
    by_stored: crate::memo::Shared<datafusion::common::HashMap<Box<str>, u32>>,
    /// The renamed and the dropped columns, made once from the list: few, or none, on most tables.
    marked: crate::memo::Shared<Marked>,
}

/// The renamed and the dropped columns (`Record::marked`), each by stored name and place, in order of stored name: what
/// `name_of`, `is_dropped` and `mapped` search. (The names kept beside the places: a search reads them without going to
/// each column, as the fields' maps were read.)
#[derive(Default)]
struct Marked {
    renamed: Vec<(Box<str>, u32)>,
    dropped: Vec<(Box<str>, u32)>,
}

/// Up to this many columns, `col` looks through them (quicker than its index, and nothing kept).
const SCANNED: usize = 16;

impl Record {
    /// The list of these fields, to be written in their shape again.
    fn of(m: Made) -> Record { Record { list: Stored::from_fields(m), ..Default::default() } }

    /// The list, written as it or not.
    fn new(list: Stored, listed: bool) -> Record { Record { list, listed, ..Default::default() } }

    /// A decoded entry's: the list it was written as, or the list of its format 5's fields. An identity column's DEFAULT is made
    /// from the sequence it counts in, whatever text the entry keeps: older builds left a name with capitals unquoted there
    /// (`nextval('Mx_id_seq')`), which SQL reads as another sequence's.
    fn read(list: Option<Stored>, m: Made) -> Record {
        let mut r = match list {
            Some(list) => Record::new(list, true),
            None => Record::of(m),
        };
        for c in &mut r.list.columns {
            if let (Some(i), Some(default)) = (c.identity.as_ref().filter(|i| !i.sequence.is_empty()), &mut c.default) {
                *default = identity_default(&i.sequence);
            }
        }
        r
    }

    /// The column stored as `stored`: looked through, or found by its index on a wide table.
    fn col(&self, stored: &str) -> Option<&Col> {
        let c = &self.list.columns;
        if c.len() <= SCANNED {
            return self.list.col(stored);
        }
        let by = self.by_stored.get_ref(|| c.iter().zip(0..).map(|(c, i)| (c.stored_name().into(), i)).collect());
        Some(&c[*by.get(stored)? as usize])
    }

    fn marked(&self) -> &Marked {
        self.marked.get_ref(|| {
            let places = |f: fn(&Col) -> bool| {
                let mut places: Vec<(Box<str>, u32)> = self.list.columns.iter().zip(0..).filter(|(c, _)| f(c)).map(|(c, i)| (c.stored_name().into(), i)).collect();
                places.sort_unstable();
                places
            };
            Marked { renamed: places(|c| c.stored.is_some()), dropped: places(|c| c.dropped) }
        })
    }

    /// Of `marked`'s renamed or dropped columns, the one stored as `stored`.
    fn among(&self, marked: &[(Box<str>, u32)], stored: &str) -> Option<&Col> {
        let i = marked.binary_search_by(|(s, _)| s.as_ref().cmp(stored)).ok()?;
        Some(&self.list.columns[marked[i].1 as usize])
    }

    fn edit<R>(&mut self, f: impl FnOnce(&mut Stored) -> R) -> R {
        (self.by_stored, self.marked) = Default::default();
        f(&mut self.list)
    }
}

impl Serialize for Record {
    /// As a part of its entry (`#[serde(flatten)]`): `"list"`, or format 5's fields, `columns` first and always, each
    /// other one only when it holds anything, as 0.80 wrote them. Format 5's are borrowed from the list as they are
    /// written (`Fields`): no name or fact is copied.
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let (mut m, l) = (s.serialize_map(None)?, &self.list);
        if self.listed {
            m.serialize_entry("list", l)?;
            return m.end();
        }
        m.serialize_entry("columns", &Each(|| l.columns.iter().map(|c| (c.stored_name(), c.dtype.as_str()))))?;
        let f = Fields::of(l);
        macro_rules! unless_empty {
            ($($field:ident),*) => { $(if !f.$field.is_empty() { m.serialize_entry(stringify!($field), &f.$field)?; })* };
        }
        unless_empty!(names, dropped, shown, not_null, defaults, identity, enums, sql_types, logical_types);
        m.end()
    }
}

/// Format 5's fields other than `columns`, borrowed from a list as `Record` writes them: what `Stored::fields` makes,
/// each set of columns in id order and each map in order of stored name.
#[derive(Default)]
struct Fields<'a> {
    names: BTreeMap<&'a str, &'a str>,
    dropped: Vec<&'a str>,
    shown: Vec<&'a str>,
    not_null: Vec<&'a str>,
    defaults: BTreeMap<&'a str, &'a str>,
    identity: BTreeMap<&'a str, &'a Identity>,
    enums: BTreeMap<&'a str, &'a Enum>,
    sql_types: BTreeMap<&'a str, &'a str>,
    logical_types: BTreeMap<&'a str, &'a str>,
}

impl<'a> Fields<'a> {
    fn of(l: &'a Stored) -> Fields<'a> {
        let mut f = Fields::default();
        for c in &l.columns {
            let s = c.stored_name();
            if c.stored.is_some() {
                f.names.insert(s, &c.name);
            }
            if c.dropped {
                f.dropped.push(s);
            }
            if c.not_null {
                f.not_null.push(s);
            }
            if let Some(d) = &c.default {
                f.defaults.insert(s, d);
            }
            if let Some(i) = &c.identity {
                f.identity.insert(s, i);
            }
            if let Some(t) = &c.held {
                f.sql_types.insert(s, t);
            }
            if let Some(e) = &c.labels {
                f.enums.insert(s, e);
            }
            if let Some(t) = &c.sql_type {
                f.logical_types.insert(s, t);
            }
        }
        f.shown = l.order.iter().filter_map(|id| l.columns.get(l.place(*id)?)).map(Col::stored_name).collect();
        f
    }
}

/// A sequence written from what its function gives (a list's columns as format 5's pairs, `Record`).
struct Each<F>(F);

impl<F: Fn() -> I, I: IntoIterator<Item: Serialize>> Serialize for Each<F> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> { s.collect_seq((self.0)()) }
}

/// `TableMeta` as written: the struct, and beside it its decode (redesign 1b, piece 6b-3). `Wire` is the struct's own
/// fields with the column record's two shapes in place of `record` (format 6's `list`, or format 5's nine fields), and
/// `From<Wire>` makes the record once, so an entry decodes in one pass, in either shape, with no `#[serde(flatten)]` on
/// the way in. A new field is added to the struct as to any other: its decode takes it too.
macro_rules! entry {
    ($(#[$m:meta])* pub struct $name:ident { $(#[$rm:meta])* record: Record, $($(#[$fm:meta])* $vis:vis $field:ident: $ty:ty,)* }) => {
        $(#[$m])*
        pub struct $name {
            $(#[$rm])*
            record: Record,
            $($(#[$fm])* $vis $field: $ty,)*
        }

        /// An entry as written, in either shape (`entry!`).
        #[derive(Deserialize)]
        struct Wire {
            #[serde(default)]
            list: Option<Stored>,
            #[serde(default)]
            columns: Vec<(String, String)>,
            #[serde(default)]
            names: BTreeMap<String, String>,
            #[serde(default)]
            dropped: Vec<String>,
            #[serde(default)]
            shown: Vec<String>,
            #[serde(default)]
            not_null: Vec<String>,
            #[serde(default)]
            defaults: BTreeMap<String, String>,
            #[serde(default)]
            identity: BTreeMap<String, Identity>,
            #[serde(default)]
            enums: BTreeMap<String, Enum>,
            #[serde(default)]
            sql_types: BTreeMap<String, String>,
            #[serde(default)]
            logical_types: BTreeMap<String, String>,
            $($(#[$fm])* $field: $ty,)*
        }

        impl From<Wire> for $name {
            fn from(w: Wire) -> $name {
                let (columns, names, dropped, shown, not_null) = (w.columns, w.names, w.dropped, w.shown, w.not_null);
                let made = Made { columns, names, dropped, shown, not_null, defaults: w.defaults, identity: w.identity, enums: w.enums, sql_types: w.sql_types, logical_types: w.logical_types };
                $name { record: Record::read(w.list, made), $($field: w.$field,)* }
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<$name, D::Error> { Wire::deserialize(d).map(Into::into) }
        }
    };
}

/// A merge table's markers (`TableMeta::resets`): on a marker, the commit up to which its key's rows are gone (a group
/// worked out again in a change's commit, `views::rework`); NULL on every other row.
pub const RESET: &str = "_reset";

entry! {
/// A table: columns, the Parquet files already tiered, and the last log segment they cover.
#[derive(Serialize, Clone, Default)]
pub struct TableMeta {
    /// Its columns: a list of them, each with its facts (`Record`, `Stored`), written as the list from lake format 6 and
    /// as format 5's fields by stored name before it. Read through the accessors (`columns()` and the rest, or the list:
    /// `cols`), changed through the column edits (`add_column` and the rest).
    #[serde(flatten)]
    record: Record,
    // (each field below is decoded by `Wire` too: add one here as to any struct)
    /// Its lasting id (`OBJECT_ID`, the governance design's seam), what lineage and the history know it by whatever it is
    /// called: made with it, kept by a rename, CREATE OR REPLACE, UNDROP and a database's clone (a branch of the same
    /// objects), new for `CREATE TABLE … CLONE`. The catalog's write gives it (`Catalog::stamped`): the old entry's, else its
    /// `marks` (one value for both until a replace makes new marks), else a new one. Empty: a table not written since (a node
    /// from before that writes the entry again drops it, as it drops `marks`).
    /// Not `marks`, though it starts as them: the two part at CREATE OR REPLACE. `marks` are a producer's start-over, new with
    /// the replacing table (`replace.rs`), so a batch sent to the old one isn't taken as the new one's; this is the object's
    /// lineage, kept by the replace, since dbt and most ELT rebuild a model with CREATE OR REPLACE every run.
    /// Written right after the column record, so a write that looks for it (`Catalog::identified`, `top_str`) stops there,
    /// not past the files' list.
    #[serde(default, skip_serializing_if = "ObjectId::is_empty")]
    pub object_id: ObjectId,
    #[serde(default)]
    pub key: Vec<String>, // primary key: non-empty = upsert table (latest row per key wins)
    /// The name the key's statement gave it (`CONSTRAINT pk PRIMARY KEY (…)`, `RENAME CONSTRAINT`), which a renamed table keeps, as in
    /// Postgres; empty when it gave none: `{table}_pkey` then (`key_called`). (A node from before that writes the entry again
    /// drops it, and the key goes by that name.)
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub key_name: String,
    #[serde(default)]
    pub merge: BTreeMap<String, String>, // merge table: rows per key combine (column -> sum|min|max)
    pub files: Vec<DataFile>, // the recent files; older ones of append tables are sealed (`manifest.rs`)
    #[serde(default)]
    pub sealed: Option<crate::manifest::Sealed>,
    pub tiered: u64, // every segment <= `tiered` is already inside `files` (or sealed)
    #[serde(default)]
    pub garbage: Vec<(String, u64)>, // replaced files + when; deleted after the retention period
    /// The newest commit with rows in its files (tiered from the log, or a file commit's): it never goes back, so they hold no
    /// row of a commit past it, and is never past the lake's own last commit.
    #[serde(default)]
    pub rows_at: u64,
    /// Where the last fold ended that found `rows_at` as new, of a file commit that landed before it did (`tier::Fold::land`): its
    /// rows came too (`came`). 0: none did. A release from before drops it as it writes the entry again.
    #[serde(default, skip_serializing_if = "is_zero_c")]
    pub folded_late: u64,
    /// An upsert table whose older versions are positions (`tier::shadow`): each round since it
    /// held one generation of files (made, or compacted), so every generation it has is published.
    #[serde(default)]
    pub shadows: bool,
    /// The position-delete files of replaced files, and when: deleted after the retention period
    /// too, unless another of the table's files still names one (a delete file may name several).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub garbage_deletes: Vec<(String, u64)>,
    /// Those files' records, while they are kept: a writer that read the table before they were
    /// replaced names them, and its change is carried over by their rows' ids (`adopt::carry`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replaced: Vec<DataFile>,
    /// A keyed table's past (`tier::keeps_past`): the versions its folds and merges let go, each with the time and the
    /// version its next one came (`_dead_at`, `_dead_in`), kept until that is older than the table's retention. Only `AT`
    /// reads them; its own files keep one row per key. Once some have gone, `past_from` says from where it is whole.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub versions: Vec<DataFile>,
    #[serde(default)]
    pub publish: Vec<String>, // open formats other engines also read it in: "delta", "iceberg"
    #[serde(default)]
    pub cluster: Vec<String>, // append tables: each file's rows sorted by these (see `tier::clustered`)
    #[serde(default)]
    pub ttl: Option<(String, u64)>, // keyed tables: a row whose (timestamp) column is older than this many seconds is gone
    #[serde(default)]
    pub partition: Option<String>, // append tables: every file holds one value of this ("col", "day(col)", "bucket(16, col)", …: `partition.rs`)
    /// Append tables: the id of `partition`, which each file written under it keeps (`DataFile::spec`); ALTER TABLE … SET
    /// (partition_by = …) raises it. 0: the table's first.
    #[serde(default, skip_serializing_if = "is_zero_spec")]
    pub spec: u32,
    /// The specs the table had before, by id, for the files still split by them ("" for none): `spec_of`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub specs: BTreeMap<u32, String>,
    /// Keyed tables: of a key's rows, the one with the greatest value of this column is current
    /// (its event time: a late row doesn't replace a newer one), not the one that came last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sketch: BTreeMap<String, String>, // append tables: each key-like column's distinct values, sketched (`sketch.rs`)
    #[serde(default)]
    pub ids: bool, // every row has its system columns (`sys.rs`): tables made from round 19 on
    /// Its struct columns' fields have their field ids in every one of its files (`column::field_id`): a table made from
    /// 5-TY-c3e on, or one whose files `tier::maintain` checked and rewrote before it first published as Iceberg
    /// (`tier::unchecked`). Pondra wrote none before, and Iceberg's readers, which find a struct's fields by id, read
    /// NULLs from a file without them. A node from before that rewrites the entry drops it, and the check runs once more,
    /// which only reads footers: no format raise.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub struct_ids: bool,
    /// How far that check of a big table has got, over rounds: the last file it read, by path (`tier::without_struct_ids`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub struct_ids_after: Option<String>,
    #[serde(default)]
    pub changed: bool, // append tables: UPDATE, DELETE or MERGE has replaced rows (`{t}$deleted` holds the old ones)
    /// A merge table (a GROUP BY view's) some of whose groups were worked out again (`views::rework`): its rows carry
    /// `_reset` (`RESET`), its markers, which its reads, folds and merges honour (`query::latest_sql`). Never in its
    /// columns: added as its rows are read (`reading`). A node from before would combine markers as rows (format 16).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resets: bool,
    /// A GROUP BY view joins this table (`View::looks_up`, M18b): an INSERT into it is carried out as a change, under the
    /// lake's lock, so the view works out the groups it touches again in its commit.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub looked_up: bool,
    /// A keyed table that views kept from each change follow (`views::made`): its UPDATE, DELETE and upserts are carried out
    /// on the leader, and its INSERTs' and loaders' rows go through the leader's lock (`log::routed`), which hands those views
    /// the rows each replaces (`write::changes_in`, `constraints::append`, `change::appends`, `log::Append::followed`); rows a
    /// node sent without it are stale (`log::commit`). Another engine's change to it is refused (`views::not_taken_back`).
    /// Set only once the lake is at `format::TAKEN_BACK`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub taken_back: bool,
    /// A GROUP BY view with a sum of what may be NULL (a nullable column, or a sum with a FILTER): a change it took back from
    /// its rows could leave a group's sum 0 where SQL says NULL (every value it summed gone), so it doesn't subtract one, it
    /// works the groups out again (`views::subtracts`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub null_sums: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub purges: Vec<(u64, u64)>, // changed tables: (commit, when): the old rows of every change up to it are out of the files (`tier::purge`)
    /// Where its files, manifests and Delta and Iceberg copies are: `data/{folder}/`. None: its
    /// name, as for every table before round 26; a renamed table keeps the folder it had
    /// (`ALTER TABLE … RENAME TO`, ADR-030).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    /// `CHECK` constraints (ADR-036 §3): (name, condition over the columns by their SQL names),
    /// which every row written must not make false (`defaults.rs`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checks: Vec<(String, String)>,
    /// The CHECKs said NOT VALID whose rows no VALIDATE CONSTRAINT has looked at (name, the id it was added with): kept in `checks`
    /// all the same, so every row written meets them, but never looked at again once proved (`constraints.rs`, `check_unproven`).
    /// A node from before that writes the entry again drops the marks, which only says `convalidated` true.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unproven: Vec<(String, String)>,
    /// A table's checks that don't fail a write (step 9, Q1; M19): `EXPECT (…)` (kept, counted) and `CHECK (…) ON
    /// VIOLATION DROP ROW` (left out, kept in `pondra$rejects`). Its CHECKs that must hold stay in `checks`, as Postgres's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expect: Vec<crate::table_record::Expect>,
    /// UNIQUE, and PRIMARY KEY and FOREIGN KEY said NOT ENFORCED, by stored column names
    /// (`constraints.rs`, ADR-057): an enforced UNIQUE has every write checked on the leader.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub constraints: Vec<crate::table_record::Constraint>,
    /// The id of the last ADD COLUMN (or ALTER COLUMN … TYPE written again) that gave the rows there a value (NOT NULL, a DEFAULT,
    /// an identity: `ddl::Filled`, ADR-090). One of the ids a write's rows are held to (`rule_ids`): rows shaped before the column
    /// came, or before its type changed, have no value for it, and would read as NULL in it for good, so their write is sent
    /// again (invariant 535). (A node from before that writes the entry again drops it: in a rolling upgrade's mix, rows on their
    /// way through the ALTER may land without the value.)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled: Option<String>,
    /// The id of the last enforced FOREIGN KEY made that names this table: a write that takes a row or a key of it away looks
    /// for the rows that name it (`links`). The one thing asked of a table no key names. One of the ids a write's rows are held
    /// to (`rule_ids`), so a write worked out before the key came is sent again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept_for: Option<String>,
    /// Not the lake's: files outside it a query reads as a table (`ext.rs`). In the catalog, a table whose versions another
    /// table format keeps (I9: `CREATE TABLE … USING iceberg`): the format's current metadata, its `urls[0]`; such an entry
    /// has no files and no log rows of its own (`kept_by`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ext: Option<crate::table_record::Spec>,
    /// Made on another engine's metadata file (`write::kept_registered`): its DROP without PURGE hands its folder back
    /// (`ddl::RELEASED`), its files stay.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub registered: bool,
    /// Another engine's table (`scan.rs`): what matches its files' columns to its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outside: Option<crate::scan::Table>,
    /// Other engines' properties of the table (Iceberg's: `write.delete.mode`, say), kept and
    /// published for them; Pondra's own options are fields above.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, String>,
    /// A history view's table (SCD type 2, ADR-036 §8): every version of each key as it came;
    /// reads give each its `__start_at` and `__end_at` (`views::history_view`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<crate::table_record::History>,
    /// A GROUP BY view's table whose answers need a last step (avg, stddev, HAVING, …: ADR-055):
    /// its columns are what adds up, and reads give the view's columns from them (`finish.rs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish: Option<Finish>,
    /// `retention = '7 days'` (ADR-043): how long the table's past is kept (`ddl::KEEP_MS` when not
    /// set): read `AT (…)` (`past.rs`), and undropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_secs: Option<u64>,
    /// `file_format = 'vortex'`: what its new files are written in (`file_formats::table`); none: Parquet. Its files
    /// written before keep theirs (`DataFile::format`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file_format: String,
    /// From which commit (and time, ms) on the table can be read as it was: a purge let the old
    /// versions of earlier changes go (`tier::purge`). (0, 0): all of it; None: changed before
    /// this was kept, and whole only from its oldest purge kept (`past::kept_since`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub past_from: Option<(u64, u64)>,
    /// When the table was made: the log's end then and the time (ms). `t AT (…)` before it is
    /// refused (`past::table`); None for a table made before this was kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub made: Option<(u64, u64)>,
    /// Since when (ms) the files a COPY INTO loaded are remembered as its own (`copy::its_own`): when it was first made. A rewrite of its rows
    /// keeps it, where `made` moves; a CREATE OR REPLACE TABLE's table, in the folder of the one it replaced, has its own. None: a table
    /// made before this was kept, whose are all its folder's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loads_since: Option<u64>,
    /// When it took the name it has, after it was made (a swap, a branch's REFRESH, a rename, a clone, an UNDROP: `takes_name`): the log's end then. The log
    /// below it holds, under this name, another table's rows (a dropped one's, or the old owner's of a swapped name), so its
    /// readers start after it (`begins`). None: it has the name it was made with. (A node from before this that writes the
    /// entry again drops it, and the log's readers start at `made` again, as they did.)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_since: Option<u64>,
    /// Its own name for its door producers' marks (`log::mark_name`), new with each table made, a clone too: a producer's
    /// sequence starts over in it. None: a table made before 12-01, whose producers' marks are the lake's, by name alone.
    /// (A node from before that writes the entry again drops it, and the table's producers go back to the lake's marks: in
    /// a rolling upgrade's mix, a batch sent again then may be taken once more.) Not the table's lasting id (`object_id`),
    /// which a CREATE OR REPLACE keeps where these start over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marks: Option<String>,
    /// The commit (the catalog's `c`) that gave it the name it has, where it took it (`name_since`): `stamps::stamp` writes it,
    /// and `whose` tells by it a table from itself before two swaps. 0: made with its name, or not stamped since it took it.
    #[serde(default, skip_serializing_if = "is_zero_c")]
    pub held: u64,
    /// The job of the `CREATE TABLE … AS SELECT` that made it: a definition sent again by that statement is
    /// its own, and another statement's is refused while the table is there (`write::create_table`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub made_by: Option<String>,
    /// The entry this table took the place of (CREATE OR REPLACE), or had before ALTER TABLE … SET USING gave it to another format
    /// (I12a, `ddl::give_out`), kept aside for its retention (`dt/{name}/{at}`, as a drop keeps one): `t AT (…)` before `made`
    /// reads it (I2, `past::table`; I12b for a given table). None: made anew, or the one before wasn't kept (a retention of 0).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_place_of: Option<String>,
    /// A clone's (`CREATE TABLE c CLONE t`, ADR-043): the folders of other tables whose files it
    /// lists too. Files there go only by the orphan sweep, which counts every table listing them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shares: Vec<String>,
    /// What the table itself means (`ALTER TABLE t SET (label = …)`, `about.rs`); its columns' are on their records.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub about: About,
    /// The columns each column's values were written from, by column id: `(object, column)`, added before each write that
    /// read others' (`column_lineage.rs`, Q3), so their tags follow a copy. Kept only once the lake is at `format::FED`: a node
    /// from before drops it as it writes the entry again.
    #[serde(default, deserialize_with = "fed_by_tables", skip_serializing_if = "BTreeMap::is_empty")]
    pub fed: BTreeMap<u32, std::collections::BTreeSet<(String, String)>>,
    /// The commit (the catalog's `c`) that wrote this entry last (`stamps::stamp`): the table's version. 0: last written
    /// before the lake was format 17 (`format::STAMPS`).
    #[serde(default, skip_serializing_if = "is_zero_c")]
    pub at: u64,
    /// The first commit its entry was stamped in: its versions from there on are told by its files' stamps
    /// (`stamps::files_at`). 0: never stamped.
    #[serde(default, skip_serializing_if = "is_zero_c")]
    pub stamped: u64,
    /// The commits since `stamped` that changed its files, oldest first, each with its time (ms): the newest
    /// `stamps::MOMENTS`, the versions other engines are told of.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub moments: Vec<(u64, u64)>,
    /// Each moment's place in the log: its commit, with the log's last commit then (`stamps::logged_at`), the version of
    /// ours its rows are as of, which `VERSION AS OF` takes (an Iceberg snapshot's `pondra.version`, what a rollback to it
    /// restores). A moment stamped without one (by a node before it) is restored by its time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub logged: Vec<(u64, u64)>,
    /// The moments that only rewrote its files, their rows the version's before (a compaction, a merge): Iceberg's
    /// `replace` and Delta's `dataChange: false`, which a reader of the table's changes passes over (`stamps::stamp`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub moved: Vec<u64>,
    /// The moments that took rows out, not only rewrote files: a file let go with its rows, or rows deleted by position.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub took: Vec<u64>,
    /// The moments another engine's commit made, each with that engine's own id for the version (ADR-028).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub named: Vec<crate::stamps::Name>,
    /// The first commit since whose files hold rows that a change took out and no purge has yet (`tier::purge`): every
    /// version from it on, until the purge, is none the table ever was, and no other engine is told of it (`stamps::stamp`).
    /// 0: this write's own. None: its files are whole.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub torn: Option<u64>,
    /// The rules made from this parse, once (`rules`): never in the catalog, and a clone starts without them.
    #[serde(skip)]
    pub rules: crate::memo::Memo<crate::table_record::Table>,
    /// Its column list (`cols`), made once for an entry read from the catalog: a clone's is empty, as `rules`' is.
    #[serde(skip)]
    pub column_memo: crate::memo::Memo<crate::column::Columns>,
}
}

/// `TableMeta::fed`, the files a build before 12-22 kept among the tables left out (each file a load read, by each column it
/// filled: an entry of a megabyte after a few hundred): the entry's next write is without them.
fn fed_by_tables<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<BTreeMap<u32, std::collections::BTreeSet<(String, String)>>, D::Error> {
    let mut fed = BTreeMap::<u32, std::collections::BTreeSet<(String, String)>>::deserialize(d)?;
    fed.retain(|_, from| {
        from.retain(|(object, _)| !crate::ext_spec::is(object));
        !from.is_empty()
    });
    Ok(fed)
}


impl TableMeta {
    /// The table format that keeps this table's versions, for an entry read from the catalog (I9): `iceberg` for a table made
    /// `USING iceberg`, whose files and versions only its format's metadata lists. None: Pondra's own. What reads a table's
    /// files or follows its log asks this first, and refuses or goes to the format's entry (`table_formats`).
    pub fn kept_by(&self) -> Option<&str> { self.ext.as_ref().map(|s| s.format.as_str()) }

    /// The id of CHECK `name` while its rows are not yet looked at (`unproven`): None for a proved one, or one that was never NOT
    /// VALID. Everything that asks whether a CHECK is unproven asks this, so the marks are read one way.
    pub fn check_unproven(&self, name: &str) -> Option<&str> {
        self.unproven.iter().find(|(n, _)| n == name).map(|(_, id)| id.as_str())
    }

    /// Why a table `kept_by` another format isn't read, written or followed as Pondra's own: `what` says what isn't done.
    /// One place for the words (0A000), every refusal of such a table.
    pub fn kept_elsewhere(table: &str, format: &str, what: &str) -> anyhow::Error {
        crate::codes::coded("0A000", format!("{table}'s versions are kept by {format} (CREATE TABLE … USING {format}): {what}"))
    }

    /// Why ALTER TABLE … SET USING doesn't give table `table` to `format` (I12a): `what` says what the table it would be doesn't take, in
    /// `kept_elsewhere`'s words for it (0A000).
    pub fn given_elsewhere(table: &str, format: &str, what: &str) -> anyhow::Error {
        crate::codes::coded("0A000", format!("ALTER TABLE {table} SET USING {format}: {table}'s versions would be kept by {format}, and {what}"))
    }

    /// Does a definition (`spec`, as `write::create_spec` writes it) declare the checks this table has: the ones that fail a write by
    /// their conditions (a check given no name is named as Postgres names it, which tables made before named `{table}_check`),
    /// the ones that keep or leave out a row by condition and what they do.
    pub fn same_checks(&self, spec: &serde_json::Value) -> bool {
        let checks: Vec<(String, String)> = serde_json::from_value(spec["checks"].clone()).unwrap_or_default();
        let expect: Vec<crate::table_record::Expect> = serde_json::from_value(spec["expect"].clone()).unwrap_or_default();
        let sorted = |mut v: Vec<String>| {
            v.sort();
            v
        };
        let rules = |e: &[crate::table_record::Expect]| sorted(e.iter().map(|e| format!("{} {}", e.on.word(), e.check)).collect());
        sorted(checks.into_iter().map(|(_, c)| c).collect()) == sorted(self.checks.iter().map(|(_, c)| c.clone()).collect()) && rules(&expect) == rules(&self.expect)
    }

    /// A number that moves on with each commit that puts rows into its files, a fold's or a file commit's, and with no other: with its
    /// purges, what tells a version that changed its rows from one that only rewrote its files (`stamps::stamp`; `iceberg::publish`: a
    /// `replace`, which writers' conflict checks pass over).
    pub fn came(&self) -> u64 { self.rows_at + self.folded_late }

    /// The changes whose old rows are out of the table's files: reads skip their `{t}$deleted` rows.
    pub fn purged(&self) -> u64 { self.purges.last().map_or(0, |p| p.0) }
    /// The log's last commit before the table was made or took its name (`name_since`): a segment at or below it that holds rows
    /// under this name holds another table's (one this replaced, a dropped one of the same name, the name's owner before a
    /// rename), so the log's readers start after it. A renamed table's own rows before then are under its old name.
    pub fn begins(&self) -> u64 { self.made.map_or(0, |(n, _)| n).max(self.name_since.unwrap_or(0)) }

    /// The entry under a name it takes at `at`, the log's end, its rows before then all in files (a rename, a clone, an UNDROP):
    /// it reads its log rows after `at` (`tiered`), and so do the log's readers (`begins`).
    pub fn takes_name(&mut self, at: u64) {
        self.tiered = self.tiered.max(at);
        self.name_since = Some(at);
    }

    /// A new table, made at `at` (the log's end) and `ms`: it and its log readers (`begins`) start after `at`.
    pub fn starts_at(&mut self, at: u64, ms: u64) {
        self.tiered = at;
        self.made = Some((at, ms));
        self.loads_since = Some(ms);
    }

    /// Its columns as its rows are read and folded: a merge table with markers (`resets`) with `_reset` (`RESET`) last, as
    /// its log rows and files hold it (NULL on a row a marker didn't write).
    pub fn reading(&self) -> std::borrow::Cow<'_, TableMeta> {
        if !self.resets || self.merge.is_empty() || self.columns().any(|(c, _)| c == RESET) {
            return std::borrow::Cow::Borrowed(self);
        }
        let mut m = self.clone();
        m.append_columns(vec![(RESET.into(), "Int64".into())]);
        std::borrow::Cow::Owned(m)
    }

    /// Is this column an upsert table's delete markers (`_deleted`)? Others never see it: published,
    /// its rows are positions (`tier::shadow`), and Iceberg keeps the name for its own.
    pub fn marker(&self, column: &str) -> bool { column == "_deleted" && !self.key.is_empty() }

    // The column record is this file's own (redesign 1b, piece 6b): a reader outside it reads it through these, and a
    // writer through the column edits below (`add_column` and the rest).

    /// The columns' fields by stored name (format 5's shape), made from the list: the tests' reference.
    #[cfg(test)]
    fn fields(&self) -> Made { self.list().fields() }

    /// Its columns as its entry keeps them: every one, dropped ones too, each with its facts, in field-id order.
    pub fn list(&self) -> &Stored { &self.record.list }

    /// Every column the entry keeps, dropped ones too, as (stored name, Arrow type text), in stored order: a file's
    /// schema (`schema`, `read_schema`). SQL's view of them is `sql_columns`, `star` or the list (`cols`).
    pub fn columns(&self) -> impl ExactSizeIterator<Item = (&str, &str)> + Clone + '_ { self.list().columns.iter().map(|c| (c.stored_name(), c.dtype.as_str())) }

    /// `columns`, copied out: for a reader that keeps them or adds to them.
    pub fn to_columns(&self) -> Vec<(String, String)> { self.columns().map(|(c, t)| (c.to_string(), t.to_string())).collect() }

    /// The stored columns' Arrow schema (`columns`), each nullable: a file's, as the table writes it.
    pub fn schema(&self) -> Result<datafusion::arrow::datatypes::SchemaRef> { crate::answer::schema_of(self.columns()) }

    /// `schema` as a scan reads it, text as Utf8View (`query::read_schema`), a column of a column type's (`Col::held`: uuid,
    /// json, jsonb) marked as one (`column_types::mark`), so what plans over it knows its type as the column's own
    /// (`x['k']`, `->` on JSON), not traced from the text.
    pub fn read_schema(&self) -> Result<datafusion::arrow::datatypes::SchemaRef> { Ok(Self::typed(crate::answer::read_schema_of(self.columns())?, &self.list().columns)) }

    /// `schema`, its columns marked as `read_schema`'s are: what a rule or a SET is planned over, whose rows come in the
    /// table's stored shape.
    pub fn typed_schema(&self) -> Result<datafusion::arrow::datatypes::SchemaRef> { Ok(Self::typed(self.schema()?, &self.list().columns)) }

    /// `sql_columns`' Arrow schema, marked the same: what a view's query is planned over where its source's rows come from
    /// outside its scan (a flush's, a change's), so it compares them as the view's filling did.
    pub fn sql_schema(&self) -> Result<datafusion::arrow::datatypes::SchemaRef> { Ok(Self::typed(crate::answer::schema(&self.sql_columns())?, self.in_order())) }

    /// `schema`, of `columns` in this order, each of a column type's (`Col::held`: uuid, json, jsonb, inet) marked as one.
    fn typed<'a>(schema: datafusion::arrow::datatypes::SchemaRef, columns: impl IntoIterator<Item = &'a Col>) -> datafusion::arrow::datatypes::SchemaRef {
        use datafusion::arrow::datatypes::Schema;
        let held: Vec<_> = columns.into_iter().map(|c| c.held.as_deref().and_then(crate::column_types::named)).collect();
        if held.iter().all(Option::is_none) {
            return schema;
        }
        std::sync::Arc::new(Schema::new(schema.fields().iter().zip(held).map(|(f, t)| match t {
            Some(t) => std::sync::Arc::new(crate::column_types::mark(f.as_ref().clone(), t)),
            None => f.clone(),
        }).collect::<Vec<_>>()))
    }

    /// The type the column stored as `stored` is held as (`Col::held`: uuid, inet), if any: what `column_types::parsing`
    /// marks a schema of stored names by.
    pub fn held_of(&self, stored: &str) -> Option<&str> { self.list().columns.iter().find(|c| c.stored_name() == stored).and_then(|c| c.held.as_deref()) }

    /// `b`, its columns under SQL's names, each of a type whose storage isn't text marked as one (`column_types::parsing`), so an answer
    /// shows its text: a row read by its key or from the log has the table's plain schema. A table of no such type: `b` as it came.
    pub fn marked(&self, b: RecordBatch) -> Result<RecordBatch> {
        if self.list().columns.iter().all(|c| c.held.is_none()) {
            return Ok(b);
        }
        let schema = crate::column_types::parsing(b.schema(), |name| self.held_as(name));
        Ok(b.with_schema(schema)?)
    }

    /// `b`, its columns under SQL's names, each of any column type marked as one (`column_types::typed`): a write's or a
    /// change's rows as a query or a comparison by value reads them (a jsonb `1.0` is `1`), as a scan of the table is marked.
    pub fn typed_rows(&self, b: RecordBatch) -> Result<RecordBatch> {
        let schema = crate::column_types::typed(b.schema(), |name| self.held_as(name));
        Ok(b.with_schema(schema)?)
    }

    /// The type the column SQL calls `name` is held as (`Col::held`), if any.
    fn held_as(&self, name: &str) -> Option<&str> { self.list().columns.iter().find(|c| !c.dropped && c.name == name).and_then(|c| c.held.as_deref()) }

    /// The stored columns, taken out of an entry made for the purpose (`described`, `with_sys`).
    pub fn into_columns(self) -> Vec<(String, String)> { self.record.list.columns.into_iter().map(|c| (c.stored.unwrap_or(c.name), c.dtype)).collect() }

    /// One edit of the list: what was made from it (its column list, its rules, its index) is made again.
    fn edit<R>(&mut self, f: impl FnOnce(&mut Stored) -> R) -> R {
        (self.column_memo, self.rules) = Default::default();
        self.record.edit(f)
    }

    /// These columns from now on, written as the list or not: what was made from the old ones is made again.
    fn set_list(&mut self, list: Stored, listed: bool) {
        (self.column_memo, self.rules) = Default::default();
        self.record = Record::new(list, listed);
    }

    /// An entry with these columns (stored name, Arrow type text) in stored order and nothing else: a table being made,
    /// or a test's. The rest is set on it as on any entry (its fields, and the column edits).
    pub fn with_columns(columns: Vec<(String, String)>) -> TableMeta { TableMeta::made(Made { columns, ..Default::default() }) }

    /// An entry with these columns and their facts, and nothing else: a table being made (`Made`'s fields, by stored
    /// name). The rest is set on it as on any entry.
    pub fn made(c: Made) -> TableMeta { TableMeta { record: Record::of(c), ..Default::default() } }

    /// An entry with this list of columns and nothing else: a table made from another's columns (`Stored::replaced`), or
    /// a reader's copy. The rest is set on it as on any entry.
    pub fn with_list(list: Stored) -> TableMeta { TableMeta { record: Record::new(list, false), ..Default::default() } }

    /// Written as its list from now on (format 6's shape), whatever shape it was read in: an entry changed in what only the
    /// list holds (a column's meaning: `about.rs`, `replace::replace`), once the lake is format 6. Read in format 5's (written
    /// before the lake rose), it would be written so again, and that would leave it out.
    pub fn listed_now(&mut self) { self.record.listed = true; }

    /// The entry written as its list (format 6's shape), as an entry read as one is: a test's.
    #[cfg(any(test, feature = "testing"))]
    pub fn as_list(mut self) -> TableMeta {
        self.record.listed = true;
        self
    }

    /// The column stored as `stored` (or named so in `logical()`'s copy), with its facts: a dropped one too.
    pub fn col(&self, stored: &str) -> Option<&Col> { self.record.col(stored) }

    /// Is this column (by the names its entry uses) a uuid, held as text (`types.rs`)?
    pub fn uuid(&self, column: &str) -> bool { self.col(column).is_some_and(|c| c.held.as_deref() == Some("uuid")) }

    /// Does SQL read any column as another type than its files hold (`Col::sql_type`)? Then `query::named` reads it so.
    pub fn relabeled(&self) -> bool { self.list().columns.iter().any(|c| c.sql_type.is_some()) }

    /// Has any column been renamed or dropped (ADR-022)? If not, SQL sees `columns` as stored.
    pub fn mapped(&self) -> bool {
        let m = self.record.marked();
        !m.renamed.is_empty() || !m.dropped.is_empty()
    }

    /// This entry's live columns (under the names it keeps them by: stored, or SQL's in `logical()`'s) in SQL's order
    /// (`shown`, then the others as stored). Without `shown`, `columns` as they are, dropped ones out. Kept to this file:
    /// a reader takes the order from `sql_order`, `sql_columns`, `star`, `sql_names` or the list (`cols`), never works it
    /// out (redesign 1b).
    fn in_order(&self) -> impl Iterator<Item = &Col> {
        let l = self.list();
        l.sql_places().into_iter().map(|i| &l.columns[i])
    }

    /// Its columns as one list (`column.rs`): each with its id, SQL's name and its stored one, in SQL's order (as
    /// `in_order`), the dropped ones marked. Made from the entry's list each time it is asked: `cols` keeps it once for
    /// an entry read from the catalog. Of the entry as stored only: `logical()`'s copy has left out the dropped columns
    /// and taken SQL's names, so its places are no longer ids.
    pub fn column_list(&self) -> crate::column::Columns { self.record.list.column_list() }

    /// `column_list`, made once for this version of the entry (it can't change under an `Arc`: a change is made on a
    /// clone, whose memo is empty).
    pub fn cols(self: &Arc<Self>) -> Arc<crate::column::Columns> { self.column_memo.get_or_init(|| self.column_list()) }

    /// Was a column moved, so SQL's order isn't the stored one (`ALTER COLUMN … FIRST` or `AFTER`, `ADD COLUMN … FIRST`)?
    /// The one test of it: a reader reorders, or a write fills SQL's order, only then (`in_sql_order`).
    pub fn moved(&self) -> bool {
        !self.list().order.is_empty() && self.list().sql_places().windows(2).any(|w| w[0] > w[1])
    }

    /// Rows under SQL's names (`to_logical`'s, a log tail's, the change feed's) with the table's columns in SQL's order,
    /// any other columns (the rows' system columns) where they are: the one reorder the doors use. As they are when no
    /// column was moved.
    pub fn in_sql_order(&self, b: &RecordBatch) -> Result<RecordBatch> {
        match self.moved() {
            true => Ok(crate::answer::batch_reordered(b, &self.sql_order())?),
            false => Ok(b.clone()),
        }
    }

    /// Was the column stored as `stored` dropped?
    pub fn is_dropped(&self, stored: &str) -> bool { self.record.among(&self.record.marked().dropped, stored).is_some() }

    /// The live columns' SQL names in SQL's order (`_deleted` among them, if the table has it): what `SELECT *` lists, and
    /// what an INSERT without a column list fills, first to last (`write::implicit`).
    pub fn sql_order(&self) -> Vec<String> { self.in_order().map(|c| c.name.clone()).collect() }

    /// Where an INSERT without a column list puts each value, as one number: the stored columns in SQL's order (`in_order`).
    /// A move, an added or a dropped column changes it, a rename doesn't. Of the entry as stored. The leader refuses rows a
    /// node placed by an order this entry doesn't place them by (`places`; `log::Ack::moved`, `write::record`): one that
    /// hadn't seen a move yet filled the old order (11-03 audit M9).
    pub fn placed(&self) -> u64 { self.placings().last().unwrap_or(PLACED_NONE) }

    /// Are values put by the order `placed` (`placed`, of the entry a node had) where this entry puts them? They are when it
    /// is this entry's order, or its first columns': a node that hadn't seen an ADD COLUMN at the end yet filled the columns
    /// it knew, and the new one takes its DEFAULT, as here. A move, a dropped column or one added before the others changes
    /// the first columns, so they aren't (11-07 audit L3).
    pub fn places(&self, placed: u64) -> bool { self.placings().any(|p| p == placed) }

    /// `placed` of the whole order (`placings`' last): another when a column is added, dropped or moved, the same when one is
    /// renamed or retyped. A transaction's ALTER notes it of the table it read (`txn::Read`).
    pub fn order_placed(&self) -> u64 { self.placings().last().unwrap_or(PLACED_NONE) }

    /// Would this entry fill an INSERT's rows as `other` did: the values in the same order (`order_placed`), and each column
    /// left out with the same DEFAULT or the same identity's numbers?
    pub fn fills_as(&self, other: &TableMeta) -> bool {
        fn filled(m: &TableMeta) -> impl Iterator<Item = (&str, &Option<String>, &Option<crate::table_record::Identity>)> { m.in_order().map(|c| (c.stored_name(), &c.default, &c.identity)) }
        filled(self).eq(filled(other))
    }

    /// `placed` of the order's first column, of its first two, and on to all of them (FNV-1a over the stored names, each
    /// ended by a 0).
    fn placings(&self) -> impl Iterator<Item = u64> + '_ {
        self.in_order().scan(PLACED_NONE, |h, c| {
            *h = c.stored_name().bytes().chain([0]).fold(*h, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
            Some(*h)
        })
    }

    /// SQL's columns (`logical_columns`) in SQL's order (`in_order`): what `SELECT *` and RETURNING * answer.
    pub fn sql_columns(&self) -> Vec<(String, String)> { self.in_order().map(|c| (c.name.clone(), c.sql_type().to_string())).collect() }

    /// What `SELECT *` lists: `sql_columns` without a keyed table's delete markers (`marker`). What SHOW CREATE writes and
    /// what a view's `*` reads (`ddl::keep_readers`).
    pub fn star(&self) -> Vec<(String, String)> { self.star_cols().map(|c| (c.name.clone(), c.sql_type().to_string())).collect() }

    /// `star`, of a view that finishes its answers or keeps history too: the columns it is read with (`as_read`), not those
    /// it stores. What a grant's filter on its rows may name (`users::columns_of`), and what a rename's readers plan over
    /// (`ddl::star_of`).
    pub fn star_as_read(&self) -> Vec<(String, String)> {
        match self.finish.is_some() || self.history.is_some() {
            true => self.as_read().star(),
            false => self.star(),
        }
    }

    /// `star`'s columns as the list has them, each with its facts (`objects::table_sql`).
    pub fn star_cols(&self) -> impl Iterator<Item = &Col> { self.in_order().filter(|c| !self.marker(&c.name)) }

    /// `sql_order` without `_deleted` (a keyed table's or not): what an INSERT without a column list fills, first to last
    /// (`write::implicit`), and what `ALTER COLUMN … FIRST | AFTER` places a column among.
    pub fn sql_names(&self) -> Vec<String> { self.sql_order().into_iter().filter(|c| c != "_deleted").collect() }

    /// A stored column's name in SQL.
    pub fn name_of<'a>(&'a self, stored: &'a str) -> &'a str { self.record.among(&self.record.marked().renamed, stored).map_or(stored, |c| &c.name) }

    /// Which table the entry under `name` is (`Itself`).
    pub fn itself(&self, name: &str) -> Itself { Itself { made: self.made, marks: self.whose(), folder: self.folder(name).to_string() } }

    /// Whose rows this name's are now: the table's own (`marks`), and since which commit it has had the name (`held`). Rows worked
    /// out before it lost the name to another table and got it back may be the other's (`log::Src::for_table`). None: a table
    /// made before 12-01.
    pub fn whose(&self) -> Option<String> {
        match self.held {
            0 => self.marks.clone(),
            c => self.marks.as_ref().map(|m| format!("{m}@{c}")),
        }
    }

    /// The folder under `data/` its files are in (`name`'s, unless it was renamed).
    pub fn folder<'a>(&'a self, name: &'a str) -> &'a str { self.folder.as_deref().unwrap_or(name) }

    /// The columns SQL sees, as (stored name, name in SQL, type): all but the dropped.
    pub fn live(&self) -> impl Iterator<Item = (&str, &str, &str)> {
        self.list().columns.iter().filter(|c| !c.dropped).map(|c| (c.stored_name(), c.name.as_str(), c.dtype.as_str()))
    }

    /// The column SQL calls `name`: its stored name.
    pub fn stored(&self, name: &str) -> Option<&str> { self.live().find(|(_, n, _)| *n == name).map(|(s, _, _)| s) }

    /// What column `name` of the table as SQL reads it means (`described`'s: a finished view's answers, else its
    /// columns): its stored column's, or a finished view's own for an answer that isn't one (`Finish::about`). None: no
    /// such column.
    pub fn output_about(&self, name: &str) -> Option<About> {
        let kept = self.output_kept(name)?;
        let own = || self.finish.as_ref().and_then(|f| f.about.get(kept));
        Some(self.col(kept).map_or_else(own, |c| c.about.as_deref()).cloned().unwrap_or_default())
    }

    /// The name what is said of column `name`, as SQL reads the table, is kept by (its comment, `objects::comment`): its
    /// stored column's, or its own for a finished view's answer that isn't one. None: no such column.
    pub fn output_kept<'a>(&'a self, name: &'a str) -> Option<&'a str> {
        let answer = |f: &Finish| f.columns.iter().any(|(c, _)| c == name);
        match &self.finish {
            Some(f) if !answer(f) => None,
            f => self.stored(name).or(f.as_ref().map(|_| name)),
        }
    }

    /// Column `name`'s meaning set where `output_about` reads it (none: taken off). False: no such column.
    pub fn set_output_about(&mut self, name: &str, about: About) -> bool {
        if self.output_about(name).is_none() {
            return false;
        }
        if let Some(s) = self.stored(name).map(str::to_string) {
            self.listed_now(); // (an entry written before the lake rose to format 6 is read in format 5's shape, which has no place for it)
            self.set_about(&s, about);
        } else if let Some(f) = self.finish.as_mut() {
            match about.is_empty() {
                true => f.about.remove(name),
                false => f.about.insert(name.to_string(), about),
            };
        }
        true
    }

    /// The table as SQL sees it: columns (and key, clustering, merges, partition, TTL) under their
    /// SQL names, dropped ones gone. Everything that works on SQL names uses this; storage keeps
    /// `self`.
    pub fn logical(&self) -> TableMeta {
        if !self.mapped() {
            return self.clone();
        }
        let n = |c: &String| self.name_of(c).to_string();
        let mut t = self.clone();
        (t.key, t.merge, t.cluster) = (self.sql_key(), self.merge.iter().map(|(c, f)| (n(c), f.clone())).collect(), self.cluster.iter().map(n).collect());
        (t.ttl, t.order, t.partition) = (self.ttl.as_ref().map(|(c, s)| (n(c), *s)), self.order.as_ref().map(n), self.sql_partition());
        t.constraints = self.constraints.iter().map(|c| c.named(&n)).collect();
        t.set_list(self.list().logical(), false); // (SQL's names, the dropped columns gone: its places are no longer ids, so never written as a list)
        t
    }

    /// `logical()`, borrowed when it is the entry itself (no column renamed or dropped): no copy of its files.
    pub fn logical_ref(&self) -> std::borrow::Cow<'_, TableMeta> {
        match self.mapped() {
            true => std::borrow::Cow::Owned(self.logical()),
            false => std::borrow::Cow::Borrowed(self),
        }
    }

    /// The key under SQL's names, as `logical()` has it, without copying the entry.
    pub fn sql_key(&self) -> Vec<String> { self.key.iter().map(|c| self.name_of(c).to_string()).collect() }

    /// `partition_by` under SQL's names (`day(ts)`, or a column), as `logical()` has it, without copying the entry.
    pub fn sql_partition(&self) -> Option<String> {
        self.partition.as_ref().map(|p| crate::partition::renamed(p, |c| self.name_of(c).to_string()))
    }

    /// The spec `f`'s part was split by (stored names): the table's current one, or the one it had when `f` was written.
    /// None: `f` holds no partition.
    pub fn spec_of(&self, f: &DataFile) -> Option<&str> {
        match f.spec == self.spec {
            true => self.partition.as_deref(),
            false => self.specs.get(&f.spec).map(String::as_str).filter(|s| !s.is_empty()),
        }
    }

    /// SQL's columns, as `logical()` has them, without copying the rest of the entry (its files).
    pub fn logical_columns(&self) -> Vec<(String, String)> {
        if !self.mapped() {
            return self.to_columns();
        }
        self.live().map(|(_, n, t)| (n.to_string(), t.to_string())).collect()
    }

    // The edits to a table's columns: the one way DDL changes them (redesign 1b, piece 6a). Each names a column by its
    // stored name and edits the list (piece 6b-3: `Stored`'s), as the fields by stored name were edited before it.

    /// ADD COLUMN `name`: stored under its name, or `name~2`, `name~3`… when an older column (renamed or dropped) is
    /// stored under that, since files are never rewritten. Last in stored order, and in SQL's unless `set_order` puts it
    /// elsewhere. Returns its stored name.
    pub fn add_column(&mut self, name: &str, dtype: &str, held: Option<String>, labels: Option<Enum>) -> String { self.edit(|f| f.add_column(name, dtype, held, labels)) }

    /// RENAME COLUMN: the column stored as `stored` is `to` in SQL from now on (its files keep the stored name).
    pub fn rename_column(&mut self, stored: &str, to: &str) { self.edit(|f| f.rename_column(stored, to)) }

    /// DROP COLUMN: marked dropped, kept in the list (older files still hold it). The table facts that name it (its
    /// clustering, merge, constraints, checks) are the caller's.
    pub fn drop_column(&mut self, stored: &str) { self.edit(|f| f.drop_column(stored)) }

    /// ALTER COLUMN … TYPE that widens it: its Arrow type from now on.
    pub fn retype_column(&mut self, stored: &str, dtype: String) { self.edit(|f| f.retype_column(stored, dtype)) }

    /// The type a text column is held as (a uuid, JSON, a length: `types.rs`), or none: as text, its enum gone too.
    pub fn hold_column(&mut self, stored: &str, held: Option<String>) { self.edit(|f| f.hold_column(stored, held)) }

    /// The enum labels of a column (set, or cleared with none), as ALTER COLUMN … TYPE of an enum makes them.
    pub fn label_column(&mut self, stored: &str, labels: Option<Enum>) { self.edit(|f| f.label_column(stored, labels)) }

    /// SQL's order of the live columns, by stored name: kept only when it isn't the stored order (or its start), so a
    /// table whose columns are back in stored order keeps nothing and pays nothing (`moved`).
    pub fn set_order(&mut self, stored: Vec<String>) { self.edit(|f| f.set_order(stored)) }

    /// This table as it is (its files, its log, its marks), with `other`'s columns (`Stored`: their names, types, order,
    /// DEFAULTs and NOT NULLs): a transaction's ALTER of the table, laid over its entry now (`txn::read_in`).
    pub fn with_columns_of(&self, other: &TableMeta) -> TableMeta {
        let mut m = self.clone();
        m.edit(|f| *f = other.record.list.clone());
        m
    }

    /// SET or DROP DEFAULT.
    pub fn set_default(&mut self, stored: &str, expr: Option<String>) { self.edit(|f| f.set_default(stored, expr)) }

    /// Its identity columns that count in the sequence `a` count in `b` from now on, and those in `b` in `a`, as the two
    /// exchange their names (`seq::again`, `seq::make_way`). Whether one did.
    pub fn renumber(&mut self, a: &str, b: &str) -> bool {
        let mut found = false;
        self.edit(|l| {
            for c in l.columns.iter_mut() {
                if let Some(i) = c.identity.as_mut().filter(|i| i.sequence == a || i.sequence == b) {
                    i.sequence = if i.sequence == a { b } else { a }.to_string();
                    c.default = Some(identity_default(&i.sequence));
                    found = true;
                }
            }
        });
        found
    }

    /// ADD GENERATED … AS IDENTITY: the column is `identity`, its DEFAULT its sequence's next value.
    pub fn set_identity(&mut self, stored: &str, identity: Identity) {
        self.edit(|l| {
            if let Some(c) = l.at(stored) {
                c.default = Some(identity_default(&identity.sequence));
                c.identity = Some(identity);
            }
        })
    }

    /// SET or DROP NOT NULL.
    pub fn set_not_null(&mut self, stored: &str, not_null: bool) { self.edit(|f| f.set_not_null(stored, not_null)) }

    /// The live columns that carry `tag` (`tags`), by their names in SQL: what step 6's rules draw a principal's masks
    /// from (a rule on the columns tagged `pii`), from the entry already loaded.
    pub fn tagged(&self, tag: &str) -> Vec<String> {
        self.live().filter(|(s, _, _)| self.col(s).and_then(|c| c.about.as_deref()).is_some_and(|a| tags(a).any(|(t, _)| t == tag))).map(|(_, n, _)| n.to_string()).collect()
    }

    /// A column's *about* (`About`; `about.rs`), none where it is empty.
    pub fn set_about(&mut self, stored: &str, about: About) {
        self.edit(|l| {
            if let Some(c) = l.at(stored) {
                c.about = (!about.is_empty()).then(|| Box::new(about));
            }
        })
    }

    /// An enum type changed (ALTER TYPE … ADD VALUE or RENAME, `types.rs`): every column of this table of that type
    /// takes it, in the same commit.
    pub fn edit_enums(&mut self, of: &str, mut g: impl FnMut(&mut Enum)) {
        self.edit(|l| l.columns.iter_mut().filter_map(|c| c.labels.as_mut()).filter(|e| e.of.as_deref() == Some(of)).for_each(&mut g))
    }

    /// Columns kept as they are named (a system table's, `sys::with_sys`'s system columns), after the others: no
    /// renamed or dropped column is stored under these names.
    pub fn append_columns(&mut self, more: impl IntoIterator<Item = (String, String)>) { self.edit(|l| l.append(more)) }

    /// The table of `of`'s replaced rows (`sys::deleted`) takes its columns: the same list, `_old_version` after it.
    pub fn follow_columns(&mut self, of: &TableMeta) { self.set_list(Stored::replaced(of.list()), self.record.listed) }

    /// Does a write to this table have to be checked on the leader (a UNIQUE that is checked)? A FOREIGN KEY does not count:
    /// every child table would otherwise be written through the leader.
    pub fn enforced(&self) -> bool { self.constraints.iter().any(|c| c.is_checked_unique()) }

    /// Does a plain INSERT into this table have its key checked on the leader (`constraints.rs`)? A keyed table's key is
    /// its PRIMARY KEY: a plain INSERT of a key the table holds is refused. A GROUP BY view's table (`merge`) combines a
    /// key's rows by design, so it has no such refusal.
    pub fn key_checked(&self) -> bool { !self.key.is_empty() && self.merge.is_empty() }

    /// What the key of this table, called `table`, is called (`table_record::pkey`): asked of a table with a key.
    pub fn key_called(&self, table: &str) -> String { crate::table_record::pkey(&self.key_name, table) }

    /// The FOREIGN KEYs checked on writes: kind ForeignKey, `on` set, `references` set with as many columns as the key
    /// has. The one place that says which constraints are checked links.
    pub fn links(&self) -> impl Iterator<Item = &crate::table_record::Constraint> { self.constraints.iter().filter(|c| c.is_link()) }

    /// The ids a write's rows are held to: EXPECT's, then each link's, then its last filled column's (`Table::rule_ids`).
    pub fn rule_ids(&self) -> impl Iterator<Item = &str> { self.expect.iter().map(|e| e.id.as_str()).chain(self.links().map(|c| c.id.as_str())).chain(self.filled.as_deref()).chain(self.kept_for.as_deref()) }

    /// What a row must be to be written at all, as one number: the CHECKs' conditions, the columns that are NOT NULL, which
    /// have no ids of their own (`rule_ids`), and each column's length or digits (`name\x01varchar(n)`, `name\x01timestamp(3)`, so
    /// it never hashes as a NOT NULL of the same name does). Beside a CHECK, which column each renamed one is (`name\x02stored`), as
    /// its condition says names that may move to other columns. 0 with none.
    pub fn held_to(&self) -> u64 {
        // (asked for every part of a commit: nothing is allocated)
        let live = || self.list().columns.iter().filter(|c| !c.dropped);
        let checks = self.checks.iter().flat_map(|(_, cond)| cond.bytes().chain([0]));
        let given = live().filter(|c| c.not_null).flat_map(|c| c.stored_name().bytes().chain([0]));
        let long = live().filter_map(|c| Some((c.stored_name(), c.held.as_deref().filter(|h| crate::type_names::length(h).is_some() || crate::type_names::rounded_to(h).is_some())?)));
        let renamed = live().filter(|c| !self.checks.is_empty() && c.stored_name() != c.name).flat_map(|c| c.name.bytes().chain([2]).chain(c.stored_name().bytes()).chain([0]));
        let mut said = checks.chain(given).chain(long.flat_map(|(c, held)| c.bytes().chain([1]).chain(held.bytes()).chain([0]))).chain(renamed).peekable();
        match said.peek() {
            None => 0,
            Some(_) => crate::text::fnv_of(said),
        }
    }

    /// The UNIQUEs its leader checks (`enforced`), as one number: which a write says it gives no value of (`Looked::uniques`,
    /// ADR-187). 0 with none.
    pub fn uniques(&self) -> u64 {
        let mut said = self.constraints.iter().filter(|c| c.is_checked_unique()).flat_map(|c| c.columns.iter().flat_map(|n| n.bytes().chain([0])).chain([1])).peekable();
        match said.peek() {
            None => 0,
            Some(_) => crate::text::fnv_of(said),
        }
    }

    /// The rules a write's rows were checked against, when this entry is the one they were shaped for.
    pub fn against(&self) -> crate::log::Against { crate::log::Against { ids: self.rule_ids().map(str::to_string).collect(), held: self.held_to(), parents: Default::default(), locked: None } }

    /// The table a write's rules see (`table_record::Table`), made from the rule fields alone: never `files` or the
    /// statistics. Each column SQL sees (`live`, the one mapping of stored names to SQL's) takes its rules by its
    /// stored name, as the entry keeps them.
    pub fn to_rules(&self) -> Result<crate::table_record::Table> {
        let columns: Vec<crate::table_record::Column> = self
            .list()
            .columns
            .iter()
            .filter(|c| !c.dropped)
            .map(|c| crate::table_record::Column {
                name: c.name.clone(),
                stored: c.stored_name().to_string(),
                not_null: c.not_null,
                default: c.default.clone(),
                always: c.identity.as_ref().is_some_and(|i| i.always),
                held: c.held.clone(),
                labels: c.labels.as_ref().map(|e| (e.of.clone(), e.labels.clone())),
            })
            .collect();
        // (a column whose storage isn't text, INET, is marked: a write's text is read into it, `rules::fit`)
        let plain = crate::answer::schema(&self.logical_columns())?;
        let held = |n: &str| columns.iter().find(|c| c.name == n).and_then(|c| c.held.as_deref());
        let schema = crate::column_types::parsing(plain.clone(), held);
        let typed = crate::column_types::typed(plain, held);
        Ok(crate::table_record::Table {
            schema,
            typed,
            columns,
            key: self.key.iter().map(|c| self.name_of(c).to_string()).collect(),
            key_name: self.key_name.clone(),
            key_checked: self.key_checked(),
            unique: self
                .constraints
                .iter()
                .filter(|c| c.is_checked_unique())
                .map(|c| (c.name.clone(), c.columns.iter().map(|s| self.name_of(s).to_string()).collect()))
                .collect(),
            checks: self.checks.clone(),
            expect: self.expect.clone(),
            mapped: self.mapped(),
            order: self.sql_order(),
            planned: Default::default(),
            planned_expect: Default::default(),
            links: self
                .links()
                .filter_map(|c| {
                    let named = c.named(&|s: &String| self.name_of(s).to_string());
                    let (parent, keys) = c.references.clone()?;
                    Some(crate::table_record::Link {
                        rule: crate::table_record::Expect { name: c.name.clone(), check: self.clause_of(c), on: c.on?, id: c.id.clone() },
                        columns: named.columns.clone(),
                        parent,
                        keys,
                        full: c.full,
                        enforced: c.enforced,
                        held: c.held,
                    })
                })
                .collect(),
            filled: self.filled.clone(),
            kept_for: self.kept_for.clone(),
        })
    }

    /// One of its constraints' clause under SQL's names (`Constraint::clause`): a link's rule's `check` (`to_rules`), and a
    /// FOREIGN KEY no write checks as `pondra.checks` lists it.
    pub fn clause_of(&self, c: &crate::table_record::Constraint) -> String { c.named(&|s: &String| self.name_of(s).to_string()).clause(&crate::kinds::ident) }

    /// The rules of this entry, made once per parse and kept beside it: `Catalog::parsed` hands out one `Arc` per
    /// entry's bytes, so a write takes them with no lookup. An owned or changed entry calls `to_rules` instead.
    pub fn rules(self: &Arc<Self>) -> Result<Arc<crate::table_record::Table>> {
        // (a write's rules: a table another format keeps takes no row through Pondra's log, so none is checked here)
        if let Some(f) = self.kept_by() {
            return Err(Self::kept_elsewhere("this table", f, "its rows aren't written through Pondra's log"));
        }
        self.rules.get_or_try_init(|| self.to_rules())
    }

    /// The table as its readers see it, to describe it (listings, `pg_catalog`, MCP): `logical`, its columns in SQL's order
    /// (`sql_columns`), but a view that finishes its answers (`finish.rs`) shows the columns it answers, not its partial ones.
    /// Only to describe: its `columns` aren't the stored order once a column moved.
    pub fn described(&self) -> TableMeta {
        match &self.finish {
            Some(f) => {
                let mut t = self.logical();
                let mut list = t.described_as(&f.columns);
                for c in list.columns.iter_mut().filter(|c| f.about.contains_key(&c.name)) {
                    c.about = f.about.get(&c.name).cloned().map(Box::new); // (an answer that isn't a stored column: its own)
                }
                t.set_list(list, t.record.listed);
                t.merge = BTreeMap::new();
                t
            }
            None if self.list().order.is_empty() && !self.relabeled() => self.logical(),
            None => {
                let mut t = self.logical();
                let list = Stored { order: vec![], ..t.described_as(&self.sql_columns()) };
                t.set_list(list, t.record.listed);
                t
            }
        }
    }

    /// `described()`, a history view's columns as it is read (`views::history_view`): its versions' without `__delete`
    /// (`table_record::DELETE`), then each version's `__start_at` and `__end_at` (`START`, `END`), of `sequence_by`'s
    /// type. What the catalogs list of it (`pg_catalog`, `pondra.parts`), as the SQL door's listing did before step 8 D2b;
    /// `views::tests::a_history_views_listing_is_what_it_reads` holds the two to each other.
    pub fn as_read(&self) -> TableMeta {
        use crate::table_record::{DELETE, END, START};
        let mut t = self.described();
        let Some(h) = &self.history else { return t };
        let mut list = t.list().clone();
        let at = list.columns.iter().find(|c| c.name == h.sequence_by).cloned();
        let gone: Vec<u32> = list.columns.iter().filter(|c| c.name == DELETE).map(|c| c.id).collect();
        list.columns.retain(|c| c.name != DELETE);
        list.order.retain(|id| !gone.contains(id));
        if let Some(at) = at {
            let next = list.columns.iter().map(|c| c.id).max().unwrap_or(0);
            for (id, name) in [(next + 1, START), (next + 2, END)] {
                let not_null = name == START && at.not_null; // (the end is the next version's start: none for the last)
                list.columns.push(Col { id, name: name.into(), stored: None, not_null, default: None, identity: None, labels: None, about: None, ..at.clone() });
                if !list.order.is_empty() {
                    list.order.push(id);
                }
            }
        }
        t.set_list(list, t.record.listed);
        t
    }

    /// These columns (SQL's name, Arrow type text) in place of this `logical()` copy's (`described`): each with the
    /// facts of the copy's column of its name (the first, if two share one) and its place for an id, and the copy's
    /// order of the names still there.
    fn described_as(&self, columns: &[(String, String)]) -> Stored {
        let mut first = std::collections::HashMap::with_capacity(columns.len());
        for ((c, _), place) in columns.iter().zip(1u32..) {
            first.entry(c.as_str()).or_insert(place);
        }
        let l = self.list();
        let order = l.order.iter().filter_map(|id| l.columns.get(l.place(*id)?)).filter_map(|c| first.get(c.stored_name()).copied()).collect();
        let columns = columns
            .iter()
            .zip(1u32..)
            .map(|((name, dtype), id)| {
                let of = self.col(name);
                let facts = of.filter(|_| first.get(name.as_str()) == Some(&id));
                Col {
                    id,
                    name: name.clone(),
                    stored: None,
                    dtype: dtype.clone(),
                    sql_type: None, // (`dtype` is SQL's already: `sql_columns`)
                    dropped: of.is_some_and(|c| c.dropped),
                    not_null: of.is_some_and(|c| c.not_null),
                    default: facts.and_then(|c| c.default.clone()),
                    identity: facts.and_then(|c| c.identity.clone()),
                    held: facts.and_then(|c| c.held.clone()),
                    labels: facts.and_then(|c| c.labels.clone()),
                    about: facts.and_then(|c| c.about.clone()),
                }
            })
            .collect();
        Stored { columns, order }
    }

    /// `b` (columns by their SQL names) as stored: renamed columns under their stored names. A
    /// column under a name SQL no longer knows (a writer from before a rename or drop) is left
    /// out, never taken for the column now stored under it. Every writer into the log gives SQL's
    /// names (`log::pack` calls this).
    pub fn to_stored(&self, b: &RecordBatch) -> Result<RecordBatch> {
        if !self.mapped() {
            return Ok(b.clone());
        }
        let (mut fields, mut columns) = (vec![], vec![]);
        for (f, c) in b.schema().fields().iter().zip(b.columns()) {
            let name = match self.stored(f.name()) {
                Some(s) => s,
                None if self.col(f.name()).is_some() => continue, // (an old name)
                None => f.name(), // (not the table's: reads leave it out)
            };
            fields.push(Arc::new(f.as_ref().clone().with_name(name)));
            columns.push(c.clone());
        }
        let options = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new_with_metadata(fields, b.schema().metadata().clone())), columns, &options)?)
    }

    /// `b` (as stored) under the names SQL knows its columns by, dropped columns left out.
    pub fn to_logical(&self, b: &RecordBatch) -> Result<RecordBatch> {
        if !self.mapped() {
            return Ok(b.clone());
        }
        let (mut found, mut fields, mut columns) = (self.list().lookup(), vec![], vec![]);
        for (f, c) in b.schema().fields().iter().zip(b.columns()) {
            match found.find(f.name()) {
                Some(col) if col.dropped => continue,
                Some(col) => fields.push(Arc::new(f.as_ref().clone().with_name(&col.name))),
                None => fields.push(f.clone()),
            }
            columns.push(c.clone());
        }
        let options = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new_with_metadata(fields, b.schema().metadata().clone())), columns, &options)?)
    }

    /// The TTL as a SQL condition that keeps live rows ("" if none).
    pub fn ttl_sql(&self) -> String {
        self.ttl.as_ref().map(|(c, s)| format!("{} >= now() - INTERVAL '{s} seconds'", crate::text::quoted(c))).unwrap_or_default()
    }

    /// Is `row` past the TTL, as `ttl_sql` keeps it out? A key lookup applies this to the row it found, so a lookup and a
    /// statement agree (`serve::lookup`, `serve::lookup_versioned`). Its timestamp column (a date counts from its midnight, UTC)
    /// is older than the TTL's seconds before `now_us` (microseconds since the epoch), or NULL, which that comparison keeps out
    /// too. A column the row lacks is NULL. A table with no TTL keeps every row. `row` is one row.
    pub fn past_ttl(&self, row: &RecordBatch, now_us: i64) -> Result<bool> {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::{DataType, TimeUnit, TimestampMicrosecondType};
        let Some((c, secs)) = &self.ttl else { return Ok(false) };
        let Some(column) = row.column_by_name(c) else { return Ok(true) };
        let column = cast(column, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
        let ts = column.as_primitive::<TimestampMicrosecondType>();
        let cutoff = now_us.saturating_sub(i64::try_from(*secs).unwrap_or(i64::MAX).saturating_mul(1_000_000));
        Ok(ts.is_null(0) || ts.value(0) < cutoff)
    }
}

pub use crate::data_file::{DataFile, Lineage};

impl TableMeta {
    /// Files replaced or taken out: they go after the retention period, and their position-delete
    /// files with them (`tier::expire`).
    pub fn discard(&mut self, files: &[DataFile]) {
        let now = crate::log::now_ms();
        self.garbage.extend(files.iter().map(|f| (f.path.clone(), now)));
        self.garbage_deletes.extend(files.iter().flat_map(|f| f.delete_files()).map(|p| (p.clone(), now)));
        self.replaced.extend(files.iter().map(|f| DataFile { stats: Default::default(), sketch: Default::default(), nulls: None, ..f.clone() }));
    }
}

/// Which table an entry is, whatever its rows and columns are by now: when it was made, its marks' own name with since when it
/// has had its name (`TableMeta::whose`), and its folder. An ALTER, or rows added, leave it the same table; a drop, a rename, a
/// swap (one and back again too) or a table made again under the name don't.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Itself {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub made: Option<(u64, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marks: Option<String>,
    pub folder: String,
}

/// One log segment = one node's flush, holding rows for many tables. Small segments are stored
/// inside the catalog write itself (one round trip to object storage per flush); big ones as an
/// object written by the node that received the rows.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Segment {
    pub path: String,                                // empty = inline, under data_key(seg)
    pub parts: BTreeMap<String, Vec<(u64, u64, u64)>>, // table -> (offset, length, rows) of Arrow IPC streams
    pub ts_ms: u64,
    /// A file commit (ADR-029 §7): the files it put into tables and took out of them, whose rows
    /// the log's readers read from the files — the change feed, Kafka topics, `/watch`, tasks.
    /// Queries and tiering don't: the files are the tables' own already.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub files: BTreeMap<String, Filed>,
    /// Who made its rows (W1, `log::By`), each once, in the order they were first named: its parts', then its files'.
    /// Empty: no part said (a segment from before, or rows no one named), and then neither field is written, so its
    /// bytes are as they were.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<crate::log::By>,
    /// Per table, beside `parts[table]` and as long: each part's author, by its place in `authors`. A table missing here:
    /// none of its parts said.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by: BTreeMap<String, Vec<Option<u32>>>,
}

/// One table's files in a file commit, as they were then.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Filed {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added: Vec<DataFile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<DataFile>,
    /// Files it deleted rows of by position: each as it was, with the deletes it took.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted: Vec<(DataFile, Vec<crate::scan::Delete>)>,
    /// Who made its files, by its place in the segment's `authors`. None: not said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<u32>,
}

impl Segment {
    /// Rows of `table` this segment gives the log's readers: its parts', then its files'.
    pub fn rows_of(&self, table: &str) -> u64 {
        let parts = self.parts.get(table).map_or(0, |p| p.iter().map(|x| x.2).sum::<u64>());
        parts + self.files.get(table).map_or(0, |f| f.added.iter().map(|d| d.rows).sum::<u64>())
    }

    /// Who made part `i` of `table`'s rows here (`by`), if it said.
    pub fn author(&self, table: &str, i: usize) -> Option<&crate::log::By> {
        let at = self.by.get(table)?.get(i).copied()??;
        self.authors.get(at as usize)
    }

    /// Who made `table`'s files in this file commit (`Filed::by`), if it said.
    pub fn filed_by(&self, table: &str) -> Option<&crate::log::By> {
        let at = self.files.get(table)?.by?;
        self.authors.get(at as usize)
    }
}

fn is_zero_spec(n: &u32) -> bool { *n == 0 }

fn is_zero_c(n: &u64) -> bool { *n == 0 }

/// A table's entry (`TableMeta`). A table's entry read on a query's path stays `cat.meta(…)` (the parsed cache, `Catalog::meta`);
/// `TABLES.get` parses each time.
pub const TABLES: Of<TableMeta> = Of::new("t/");
pub fn table_key(t: &str) -> String { TABLES.key(t) }

/// The folder table `t`'s files are in, under `data/` (its name, unless it was renamed).
pub async fn folder_of(lake: &Lake, t: &str) -> Result<String> {
    Ok(lake.cat.meta(&table_key(t)).await?.and_then(|m| m.folder.clone()).unwrap_or_else(|| t.to_string()))
}
pub fn seg_key(n: u64) -> String { format!("s/{n:020}") }
pub fn producer_key(p: &str) -> String { format!("p/{p}") }

/// The store's own records in the catalog (`records`): the log's segments and their inline data, each producer's mark,
/// and the commit's numbers.
pub const PREFIXES: &[crate::records::Prefix] = &[
    crate::records::Prefix { prefix: "s/", owner: "store", holds: "the log's segments: each commit's rows and files, by number (seg_key)" },
    crate::records::Prefix { prefix: "d/", owner: "store", holds: "a small segment's data, inside the catalog (data_key)" },
    crate::records::Prefix { prefix: "p/", owner: "store", holds: "each producer's last sequence, for exactly-once (a job's, a feed's, a Kafka group's offsets)" },
    crate::records::Prefix { prefix: "c", owner: "store", holds: "the last commit's number" },
    crate::records::Prefix { prefix: "n", owner: "store", holds: "the next segment's number" },
    crate::records::Prefix { prefix: QUIET, owner: "store", holds: "a commit's mark that a read sees nothing changed (retention's)" },
];

/// How long a producer's mark is kept after its last commit, from its name and the time `now` (ms; 0: kept for
/// good, as every mark was before expiries). Three windows:
/// - the named window, `copy::retention_ms` (64 days): a job a client named (`POST /sql?job=`,
///   `POST /insert/{t}?job=`, the Python client's `job=`, `PONDRA_JOB`) whose name doesn't start `auto-`. The docs
///   promise that a job sent again is applied once, and a daily load may be re-run days later;
/// - the retry window (`job_kept`): an id that starts `auto-` (the clients' own: `auto-until<S>-` ids, which say
///   their last resend time, `client_until`, and the others, `log::auto_job`'s and the older clients'), a
///   transaction's COMMIT and a COPY's chunks, unless a client named the transaction's job;
/// - 0 for the rest: views', tasks', Kafka's and `/append`'s producers, and the records of COPY INTO files
///   (`job:load:`) and of Iceberg snapshots (`job:iceberg:`), which their own code keeps or expires.
///
/// An own Iceberg table's commit through the REST door (`job:rest:{uuid}:…`, `iceberg_own::job_of`) takes the retry
/// window: an engine commits every few seconds, and its retry once the commit is in is answered from the table's metadata
/// (its snapshots there), or is another change (the metadata it was asked on moved). One its caller named
/// (`job:rest:{uuid}:job:{job}`) is kept as that job is.
///
/// The retry window was checked against the paths that send each kind again, not taken on trust:
/// - an `auto-` id is resent only by its client's own retries (the clients' `retry_secs`, python/pondra/client.py,
///   js/index.js), by a fenced `pondra sql` starting over with its job (write.rs ~2299, `PONDRA_JOB` is passed on),
///   and by the inbox: a leader committed the request and died before it deleted it, and the next writer waits out
///   `alive`'s 30 s (terms.rs, inbox.rs);
/// - a transaction's COMMIT (`txn:{id}:{table}`, a fresh id per transaction: txn.rs `start`) is sent once, by
///   the node that runs it (txn.rs `commit`: `write::post` to the leader, or `commit_here` on the leader), and
///   a failed send goes back to the client as an error with the transaction gone, so nothing sends it again;
///   a named transaction (`txn:job-{j}:`) is sent again by its client, so it takes the named window;
/// - a COPY chunk (`copy:{job}`, pg.rs ~642) is appended once, and its error goes back to the client, which
///   can't resume a COPY: nothing sends a chunk again;
/// - a statement's DDL (`ddl:{job}:{op}`, `write::once_mark`): kept as its job is (the `#ddl{i}` and `:{op}` suffixes
///   don't change the window), since a resend of the job's DDL is sent by the same paths as the job's writes.
pub fn kept_ms(producer: &str, now: u64) -> u64 {
    let named = |job: &str| job_kept(job, now);
    if let Some(job) = producer.strip_prefix("sql:") {
        return named(job);
    }
    if let Some(job) = producer.strip_prefix("ddl:") {
        return named(job);
    }
    if let Some(job) = producer.strip_prefix("txn:job-") {
        return named(job);
    }
    if producer.starts_with("txn:") || producer.starts_with("copy:") {
        return retry_ms();
    }
    if producer.starts_with("job:load:") || producer.starts_with("job:iceberg:") {
        return 0;
    }
    if let Some(rest) = producer.strip_prefix("job:rest:") {
        return rest.split_once(':').and_then(|(_, r)| r.strip_prefix("job:")).map_or_else(retry_ms, named);
    }
    if let Some(job) = producer.strip_prefix("job:") {
        return named(job);
    }
    0
}

/// The window of a job id, from its name (`kept_ms`):
/// - `auto-until<S>-…` (a client's id, `S` its last resend time in unix seconds: its first send plus its `retry_secs`):
///   the mark is kept until `S` plus the retry window, so a resend that is still allowed finds it. Measured from `now`
///   (a commit): `max(retry_ms, S - now) + retry_ms`, and 24 hours at most, whatever `S` says;
/// - any other `auto-…` id: the clients' own ids (`log::auto_job`, an older client's `auto-{producer}-{n}`, and the
///   Python client's `producer=`, which is the user's own name, so an `auto-` name a user picks lands here too): the
///   retry window, whatever follows the prefix;
/// - any other job: a name a client chose, which is kept for the named window (`retention_ms`).
fn job_kept(job: &str, now: u64) -> u64 {
    if let Some(until_s) = client_until(job) {
        let left = until_s.saturating_mul(1000).saturating_sub(now);
        return left.max(retry_ms()).saturating_add(retry_ms()).min(UNTIL_CAP_MS);
    }
    if !client_named(job) {
        return retry_ms();
    }
    retention_ms()
}

/// Is `job` a name its client chose, to send the statement or the script again under whenever it likes? Not an `auto-…` id,
/// which only the client's own retries send again, at once (`job_kept`).
pub fn client_named(job: &str) -> bool { !job.is_empty() && !job.starts_with("auto-") }

/// How long a named job's mark is kept (`job_kept`), and so a file's load record (`copy::Load`, whose job is named):
/// Snowflake's 64 days of load metadata. `PONDRA_LOAD_RETENTION_SECS` shortens it, for tests; it is read once.
pub fn retention_ms() -> u64 {
    static NAMED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *NAMED.get_or_init(|| crate::env::secs("PONDRA_LOAD_RETENTION_SECS").as_millis() as u64)
}

/// The most a mark is kept for its client's deadline (`job_kept`): a day.
const UNTIL_CAP_MS: u64 = 24 * 60 * 60 * 1000;

/// `S` of a job id `auto-until<S>-…` (digits, then a dash), if it is one: the last moment its client may send it again.
pub fn client_until(job: &str) -> Option<u64> {
    let (digits, _) = job.strip_prefix("auto-until")?.split_once('-')?;
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then(|| digits.parse().unwrap_or(u64::MAX))
}

/// The retry window (`job_kept`): twice the lease (`lock_lease`, 60 s by default), and at least a minute, so 120 s by
/// default. It has no setting of its own.
pub fn retry_ms() -> u64 {
    static MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *MS.get_or_init(|| 2 * lock_lease().as_secs().max(60) * 1000)
}

/// How long a row lock is held without its holder saying it still holds it (`PONDRA_LOCK_LEASE_SECS`, ADR-067): the
/// locks' lease (`locks::lease`), and the base of the retry window (`retry_ms`).
pub fn lock_lease() -> std::time::Duration { crate::env::secs("PONDRA_LOCK_LEASE_SECS") }
pub fn data_key(seg: u64) -> String { format!("d/{seg:020}") } // small segments live inside the catalog
pub fn json<T: Serialize>(v: &T) -> Vec<u8> { serde_json::to_vec(v).expect("serializable") }

/// The open formats a new table is published in unless it says otherwise (the node's `--publish`).
pub fn default_publish() -> Vec<String> {
    crate::env::get("PONDRA_PUBLISH").unwrap_or_default().split(',').filter(|f| !f.is_empty()).map(String::from).collect()
}

pub const TAIL_BYTES: usize = 256 << 20; // decoded log segments kept in memory, per node
const AHEAD: u64 = 256; // replicated acks: commits acknowledged before the bucket has them, at most
const HURRY: u64 = AHEAD / 4; // and how many before the log goes to the bucket at once, so a busy lake's acks never wait for it (`Kv::hurry`)
const LATE: Duration = Duration::from_millis(20); // or a commit's wait for its followers before it does
const SLOW_COMMIT: Duration = Duration::from_secs(2); // a commit waiting this long is named (`Lake::commits`)
const MANY_UNFOLDED: u64 = 32; // files of its log since the last one that make the catalog's checkpoint due a second on (`Catalog::checkpoint_due`)
const SNAPSHOT_EVERY: Duration = Duration::from_secs(60); // a leader's catalog's snapshot, a minute after the last at most (`Catalog::snapshot_due`)
const SNAPSHOT_FILES: u64 = 32; // or at once, once this many of its log's files were put since the last one (`snapshot_due_at`)
const SNAPSHOT_WAIT: Duration = Duration::from_secs(3); // and never sooner than this after the last try: a snapshot took 3 s at least, however small

/// A leader's catalog snapshot, as its last try left it: the commit and term of the last one written, when it was last tried, and
/// how long to wait before the next try (`snapshot_due_at`).
#[derive(Debug)]
pub(crate) struct Snapshotted {
    last: Option<(u64, u64)>,
    tried: Instant,
    wait: Duration,
}

/// Is a snapshot due at `now`, the catalog's log having `files` files since the last one? Not within `wait` of the last try; then
/// once a minute has passed since it, or at once when `files` of the log are since the last (a reader lays them over it).
fn snapshot_due_at(s: &Snapshotted, now: Instant, files: u64) -> bool {
    let since = now.duration_since(s.tried);
    since >= s.wait && (since >= SNAPSHOT_EVERY || files >= SNAPSHOT_FILES)
}

const RECENT: Duration = Duration::from_secs(30); // replayed to (re)connecting followers…
const RECENT_BYTES: usize = 64 << 20; // …within this much memory (past it, a reconnecting
// follower reads from its own view until it has caught up, instead of the leader buffering more)

/// Query read cache in memory, MB (env PONDRA_MEMORY_CACHE_MB, default 1024).
pub fn cache_mb() -> usize { crate::env::value("PONDRA_MEMORY_CACHE_MB") }

/// Did the user give the read caches (a bucket's byte ranges, lookups' row groups) a budget of their own, `PONDRA_MEMORY_CACHE_MB`?
/// Then they keep it beside the whole line for queries and caches (`ledger::Charged::inside`).
pub fn own_cache_budget() -> bool { crate::env::get("PONDRA_MEMORY_CACHE_MB").is_some() }

/// The folder the node's SSD tiers and replica logs go under: `PONDRA_CACHE_DIR` when set (the operator's own
/// choice), else `pondra-cache-{uid}` in the temp dir, made 0700 and used only while it is this user's alone
/// (`scratch::own_dir`: the temp dir is shared, so a folder with a predictable name may be another user's).
pub(crate) fn cache_base() -> std::io::Result<std::path::PathBuf> {
    match crate::env::get("PONDRA_CACHE_DIR") {
        Some(dir) => Ok(std::path::PathBuf::from(dir)),
        None => crate::scratch::own_dir(&std::env::temp_dir(), "pondra-cache"),
    }
}

/// A lake's SSD tier folder under `base`: its URL made a folder name, with a hash of the URL so two URLs that read
/// alike (`s3://b/a/b`, `s3://b/a_b`) never share one (12-08 audit L3). The folder a release before used (the name
/// alone) is taken over once, so an upgrade keeps its files warm.
fn tier_folder(base: &std::path::Path, url: &str) -> std::path::PathBuf {
    let legacy = url.trim_start_matches("s3://").replace(['/', ':', '\\'], "_");
    let dir = base.join(format!("{legacy}-{:016x}", crate::text::fnv(url.as_bytes())));
    let old = base.join(&legacy);
    if !dir.exists() && old.is_dir() {
        let _ = std::fs::rename(&old, &dir); // (two nodes of this machine at once: one moves it, the other finds it moved)
    }
    dir
}

/// The local SSD tier for a lake on object storage (`serve --cache-dir/--cache-gb`, or env
/// PONDRA_CACHE_DIR / PONDRA_CACHE_GB): under `cache_base`, sized to the disk's room, up to 80% of
/// the disk (`cache::tier_most`), which spills and other files take back as they grow. PONDRA_CACHE_GB
/// caps it. 0 GB turns it off. One per folder on a node (`NodeState::tiers`): a lake and the branches that read it as
/// their base share it, and so do the nodes on one machine, each finding the files the others keep when it opens it.
fn disk_tier(url: &str, store: &Store, node: &Arc<NodeState>) -> Option<Arc<crate::cache::Disk>> {
    let dir = match cache_base() {
        Ok(dir) => dir,
        Err(e) => {
            static SAID: std::sync::Once = std::sync::Once::new(); // (the same for every lake, so said once)
            SAID.call_once(|| eprintln!("no SSD tier ({e}): lakes on object storage read the bucket without one"));
            return None;
        }
    };
    let cap = crate::env::gib("PONDRA_CACHE_GB")
        .map(|bytes| bytes as u64)
        .or_else(|| crate::cache::default_tier_cap(crate::machine::process().space(&dir), crate::machine::hosted(), crate::env::get("PONDRA_CACHE_DIR").is_some()));
    if cap == Some(0) {
        return None;
    }
    let dir = tier_folder(&dir, url); // one folder per lake
    let mut tiers = node.tiers.lock().unwrap();
    if let Some(open) = tiers.get(&dir).and_then(std::sync::Weak::upgrade).and_then(|t| t.downcast::<crate::cache::Disk>().ok()) {
        return Some(open); // (this node has it open already: another lake, or a branch's base, reads these files)
    }
    let disk = crate::cache::Disk::open(dir.clone(), cap, store.clone(), node.clone()).ok()?;
    disk.watch(); // (re-sized every second: the room spills leave it)
    let any: Arc<dyn std::any::Any + Send + Sync> = disk.clone();
    tiers.insert(dir, Arc::downgrade(&any)); // (the lock is let go at the end: two lakes opening at once get one tier)
    Some(disk)
}

/// The most a node's start-up warm-up fetches from the bucket (`Lake::warm`), or half the SSD tier if that is less.
const WARM_MOST: u64 = 8 << 30;

/// Fetches `keys` in order, one at a time through `fetch` (which says how many bytes it fetched), and stops once the bytes
/// fetched reach `cap`: the prefix it takes. Returns those bytes.
async fn warm_up_to<F: std::future::Future<Output = u64>>(keys: impl IntoIterator<Item = String>, cap: u64, fetch: impl Fn(String) -> F) -> u64 {
    let mut got = 0;
    for key in keys {
        if got >= cap {
            break;
        }
        got += fetch(key).await;
    }
    got
}

/// Room a lake on local disk keeps for its own upkeep: a quarter of the disk, 256 MB at most (of
/// a disk of `total` bytes). Commits wait while less is free (`log::Sequencer`), so the catalog can
/// still flush and tiering write the files that let the log go: a disk the lake filled to its last
/// byte had room for neither, and kept a log that never drained. Spills keep it too.
fn lake_keeps(total: u64) -> u64 { (total / 4).min(256 << 20) }

pub fn short_of_room(dir: &std::path::Path) -> Option<(u64, u64)> {
    crate::machine::process().space(dir).map(|(free, total)| (free, lake_keeps(total))).filter(|(free, keep)| free < keep)
}

/// The folder of this process's spills, DataFusion's and a shuffle's (`spill::dir`): the platform's `"spill"` space
/// (`scratch::Scratch`, natively a `scratch::Folder` of this process's own), made by the first spill that needs one. A static's end runs no destructor, so the
/// folder goes when the program ends through `memory::leave` (which `cli.rs` calls before each exit); where
/// that can't remove it (Windows, while its lock file is open), it stays for the next process's sweep. A
/// folder that can't be made is remembered as the reason why.
static SPILLS: std::sync::OnceLock<Result<crate::scratch::Space, String>> = std::sync::OnceLock::new();

/// The folder of this process's spills (`SPILLS`), made on first use. Its error when there is none: DataFusion's
/// spills then go to the OS temp folder, and a shuffle fails with the reason.
pub fn spill_folder() -> std::io::Result<&'static std::path::Path> {
    let folder = SPILLS.get_or_init(|| {
        crate::scratch::process().space("spill").map_err(|e| {
            eprintln!("no spill folder of this process's ({e}): queries spill to the temporary folder, shuffles fail");
            e.to_string()
        })
    });
    match folder {
        Ok(space) => Ok(&space.dir),
        Err(why) => Err(std::io::Error::other(why.clone())),
    }
}

/// `PONDRA_SPILL_GB`: how many GB of spills the node may keep on disk. None when unset (a negative setting is none).
pub(crate) fn spill_gb() -> Option<f64> { crate::env::parse::<f64>("PONDRA_SPILL_GB").filter(|gb| *gb >= 0.0) }

/// The bytes that may spill under `dir`: `PONDRA_SPILL_GB` when set, else `dir`'s disk's free space less `lake_keeps`; None with no `dir`.
/// The lakes in memory spill under the same setting and room, counted with these (`ledger::room`).
pub(crate) fn spill_cap(dir: Option<&std::path::Path>) -> Option<u64> {
    match spill_gb() {
        Some(gb) => Some(gb_bytes(gb)),
        None => dir.and_then(|d| crate::machine::process().space(d)).map(|(free, total)| free.saturating_sub(lake_keeps(total))),
    }
}

/// Where DataFusion's spills go, and how much of the disk they may take (`spill_cap`). Not the
/// OS temp folder, which is held in memory on many Linux systems, where a spill frees nothing. The
/// first spill makes the folder and DataFusion's own directory in it (`Spills`): a lake that never
/// spills makes neither, so nothing is written when it opens. The folder is the user's own, under the
/// disk with the room (`scratch::spill_base`), and folders of processes that ended are swept from it.
/// The cap is the free space when the first spill makes the disk, less the room a lake keeps, or the
/// setting in GB; it is looked at again as queries start (`spill_room`). `0` turns spilling off: a
/// query that needs it is refused (53200). A negative setting is no setting.
fn spill_disk(scratch: &dyn crate::scratch::Scratch, partitions: usize) -> DiskManagerBuilder { spill_disk_merging(scratch, spill_fan_in().unwrap_or_else(|| merge_files(partitions))) }

/// `spill_disk` on `scratch` (a lake's node's, `NodeState::scratch`), its merges reading at most `fan_in` spilled runs at once.
fn spill_disk_merging(scratch: &dyn crate::scratch::Scratch, fan_in: usize) -> DiskManagerBuilder {
    if spill_gb() == Some(0.0) {
        return DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
    }
    if let Some(factory) = scratch.spills() {
        return DiskManagerBuilder::default().with_mode(DiskManagerMode::Custom(factory)).with_max_spill_merge_fan_in(fan_in); // (the platform's own: a page's OPFS)
    }
    // (a page has no folder to spill to (`Scratch::disk`): it spills through its spill file once it is open (web/'s
    // `Scratch::spills`), and with none it has no disk, so a query past its pool is refused (53200) rather than trapping the
    // module in `spill_folder`. Only a lake that opens while the file is open spills through it: `Custom` reserves the sorts'
    // spill memory, so a page with none keeps its pool as it was (designs/l2-page-spill.md, S1).)
    if !scratch.disk() {
        return DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
    }
    // (the lake's own manager holds no file: `Spills` makes the one that does, with this fan-in too, since sorts read it here)
    DiskManagerBuilder::default().with_mode(DiskManagerMode::Custom(Arc::new(Spills { fan_in, made: std::sync::OnceLock::new() }))).with_max_spill_merge_fan_in(fan_in)
}

/// `PONDRA_SPILL_FAN_IN`: how many spilled runs any merge reads at once, in place of `merge_files` and `merge_fan_in`
/// (0 is DataFusion's own, no limit).
fn spill_fan_in() -> Option<usize> { crate::env::parse::<usize>("PONDRA_SPILL_FAN_IN") }

/// How many spilled runs a merge reads at once, one pass whenever its memory holds them all (Alimardon, 10-31: stream, and
/// spill as little as can be): 512 open files over `partitions`, 4 to 64. Memory bounds it before that: a GROUP BY's
/// merge reserves from the aggregate's own fair share of the pool, and a sort's takes runs only while the pool has room.
/// Under a 2 GB cap a GROUP BY of 34 M strings and a three-way join made 25 to 64 runs a partition: merged 5 at a time
/// (#150) they ran 40-90% slower, writing their rows again each pass (B50, 10-31). The sorts feeding a window take fewer
/// (`merge_fan_in`).
fn merge_files(partitions: usize) -> usize { (512 / partitions.max(1)).clamp(4, 64) }

/// How many spilled runs the merge of a sort that feeds a window reads at once (`window_sorts`), with `memory` for queries
/// over `partitions`: as many as half a partition's share holds at about 4 MB a run (the merge reserves a run's largest
/// batch twice, two batches deep), 4 to 64. That reservation is a sort's merge, which no one may take back, so with as
/// many runs as the pool held the window over its rows was refused (invariant 423). Under 2 GB this is 21; at the
/// window check's 256 MB, 8 (it passes at 16 and is refused at 32).
fn merge_fan_in(memory: usize, partitions: usize) -> usize { (memory / partitions.max(1) / (8 << 20)).clamp(4, 64) }

/// `ctx` with the spill disk of the sorts that feed a window (their merges read `merge_fan_in` runs at once) in place of
/// the lake's; the pool, the caches and the stores as they are. `held::HeldInExec` and `windows_by_batch` run their input on it. The disk is made
/// once for the process for each fan-in, as its spill folder is, which the node's memory for queries gives
/// (`env::NodeMemory`); spills off, a disk that can't be made, or a platform with no disk (a page's, whose spills are its
/// lake's own file: `Scratch::disk`) leave `ctx` as it is.
pub fn window_sorts(ctx: Arc<datafusion::execution::TaskContext>) -> Arc<datafusion::execution::TaskContext> {
    if !crate::scratch::process().disk() {
        return ctx;
    }
    static DISKS: Mutex<BTreeMap<usize, Option<Arc<DiskManager>>>> = Mutex::new(BTreeMap::new());
    let memory = crate::env::node_memory_of(ctx.session_config(), memory_limit);
    let fan_in = spill_fan_in().unwrap_or_else(|| merge_fan_in(memory, partitions_of(memory)));
    let disk = DISKS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).entry(fan_in).or_insert_with(|| {
        (spill_gb() != Some(0.0)).then(|| spill_disk_merging(crate::scratch::process(), fan_in).build().ok().map(Arc::new)).flatten()
    }).clone();
    let Some(disk) = disk else { return ctx };
    let built = RuntimeEnvBuilder { disk_manager: Some(disk.clone()), ..RuntimeEnvBuilder::from_runtime_env(&ctx.runtime_env()) }.build_arc();
    let Ok(rt) = built else { return ctx };
    Arc::new(datafusion::execution::TaskContext::new(ctx.task_id(), ctx.session_id(), ctx.session_config().clone(), ctx.scalar_functions().clone(), ctx.higher_order_functions().clone(), ctx.aggregate_functions().clone(), ctx.window_functions().clone(), rt))
}

/// DataFusion's spill disk for one lake, made by its first spill (`TempFileFactory`): the same manager `spill_disk`
/// would have built when the lake opened, in the spill folder (or the OS temp folder, where there is none), with
/// `fan_in` and the cap of `spill_cap`. `made` holds it once it is built, or the reason it could not be. It goes on the
/// spill disk's room list (`ledger::holds`) when it is made, so `spill_room` caps it and `spill_fits` counts what it holds.
struct Spills {
    fan_in: usize,
    made: std::sync::OnceLock<Result<Arc<DiskManager>, String>>,
}

impl TempFileFactory for Spills {
    fn create_temp_file(&self, description: &str) -> datafusion::error::Result<Arc<dyn SpillFile>> {
        let made = self.made.get_or_init(|| {
            let folder = spill_folder().ok();
            let builder = match folder {
                Some(path) => DiskManagerBuilder::default().with_mode(DiskManagerMode::Directories(vec![path.to_path_buf()])),
                None => DiskManagerBuilder::default(), // (no folder: the OS temp folder, as before)
            };
            let builder = builder.with_max_spill_merge_fan_in(self.fan_in);
            let builder = match spill_cap(folder) {
                Some(cap) => builder.with_max_temp_directory_size(cap), // (where the platform can't say, DataFusion's own 100 GB stays)
                None => builder,
            };
            let disk = Arc::new(builder.build().map_err(|e| e.to_string())?);
            if spill_gb() != Some(0.0) {
                crate::ledger::holds(&(disk.clone() as Arc<dyn crate::ledger::Holds>)); // (a disabled one has no cap to set: left out)
            }
            Ok(disk)
        });
        match made {
            Ok(disk) => disk.create_tmp_file(description),
            Err(why) => Err(DataFusionError::ResourcesExhausted(format!("no spill folder to spill to while {description}: {why}"))),
        }
    }
}

/// `gb` gibibytes, in bytes.
fn gb_bytes(gb: f64) -> u64 { (gb * (1u64 << 30) as f64) as u64 }

/// The cap of one disk manager that holds `used` bytes of spills, given the setting and what shuffles hold
/// (`shuffled`) or the folder's disk (`disk`: free and total bytes, where the platform says). With the setting,
/// the shuffles and the spills together stay within it; without, a spill may take the disk's free room beyond
/// what a lake keeps. None where neither is known: the cap stays as it was.
fn room_cap(gb: Option<f64>, used: u64, shuffled: u64, disk: Option<(u64, u64)>) -> Option<u64> {
    match gb {
        Some(gb) => Some(gb_bytes(gb).saturating_sub(shuffled)),
        None => disk.map(|(free, total)| used + free.saturating_sub(lake_keeps(total))),
    }
}

/// Sets the cap of each lake's spill disk from the disk as it is now (`room_cap`). Under the setting, everything else on
/// the spill disk's room list (`ledger::room`: the shuffles, the lakes in memory, the other lakes' spill disks) takes its
/// bytes out of it first (without it, the disk's free room already says what they hold). A window's sorts have a disk of
/// their own (`window_sorts`). (Each was given the whole setting, so a window's sorts and a GROUP BY spilling beside them
/// could take twice it: audit 11-01 M13.)
fn set_room(gb: Option<f64>) {
    let room = crate::ledger::room();
    if !room.iter().any(|(holder, _)| holder.capped()) {
        return; // (no query spill disk made yet, so nothing to size and no disk to look at: a page never makes one, though its lakes in memory are on the list)
    }
    let disk = crate::machine::process().space(&crate::scratch::spill_base()); // (the disk the folder is, or would be on: not made here, the first spill makes it)
    let all: u64 = room.iter().map(|(_, held)| held).sum();
    for (holder, used) in &room {
        let others = gb.map_or(0, |_| all.saturating_sub(*used));
        if let Some(cap) = room_cap(gb, *used, others, disk) {
            holder.cap(cap); // (one with no cap of its own takes none: a shuffle's pieces, a lake in memory)
        }
    }
}

/// Looked at again as each query's session is made (`session_with`), at most every 500 ms: a node started on a
/// full disk spills once room is freed, and one started on an empty disk stops taking room that others need.
/// Two queries at once may both look, which is harmless. Several lakes in a process each get their own spills
/// plus the free room, so together they can overshoot between two looks, by what half a second writes.
pub fn spill_room() {
    static START: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
    static LOOKED: AtomicU64 = AtomicU64::new(u64::MAX); // when the disk was last looked at, ms since `START` (MAX: never)
    let now = START.elapsed().as_millis() as u64;
    let last = LOOKED.load(Relaxed);
    if last != u64::MAX && now.saturating_sub(last) < 500 {
        return;
    }
    LOOKED.store(now, Relaxed);
    set_room(spill_gb());
}

/// Whether `bytes` more fit on the spill disk: within the setting, with `held` already on it (shuffles' pieces
/// and spills), or in its free room beyond what a lake keeps. Where the platform can't say how much room there
/// is, it fits.
pub(crate) fn piece_fits(gb: Option<f64>, held: u64, bytes: u64, disk: Option<(u64, u64)>) -> bool {
    match gb {
        Some(gb) => held.saturating_add(bytes) <= gb_bytes(gb),
        None => disk.map_or(true, |(free, total)| bytes <= free.saturating_sub(lake_keeps(total))),
    }
}

/// Whether a shuffle's piece of `bytes` fits on the spill disk now: `Spill::write` asks before it writes one.
/// No spill folder: it fits, and the write fails with its own error.
pub fn spill_fits(bytes: u64) -> Result<()> {
    let Ok(folder) = spill_folder() else { return Ok(()) };
    let gb = spill_gb();
    let held = gb.map_or(0, |_| crate::ledger::room_held()); // (everything this process spills: `ledger::room`)
    match piece_fits(gb, held, bytes, crate::machine::process().space(folder)) {
        true => Ok(()),
        false => Err(no_room(bytes, gb)),
    }
}

/// The refusal of a piece that doesn't fit (53100): how much more it needed, and the way out. The setting is
/// named only when it is set.
fn no_room(bytes: u64, gb: Option<f64>) -> anyhow::Error {
    let way = match gb {
        Some(gb) => format!("Free space on the spill disk, or raise PONDRA_SPILL_GB (now {gb} GB) to let it spill more."),
        None => "Free space on the spill disk to let it spill more.".to_string(),
    };
    let more = bytes as f64 / (1u64 << 20) as f64;
    crate::codes::coded("53100", format!("The shuffle needed {more:.1} MB more on disk than there is room for. {way}"))
}

/// What a feature does as each lake opens, once its caches are charged and before its writes start (`Lake::open`): a
/// branch opens its bases, so the files it lists there are read (`branch::load`, ADR-047). The feature registers it, and
/// the lake doesn't know whose it is.
#[derive(Default)]
pub struct OpenHooks(Vec<(&'static str, OpenHook)>);

/// One of `OpenHooks`: the lake as it opens.
pub type OpenHook = for<'a> fn(&'a Lake) -> futures::future::BoxFuture<'a, Result<()>>;

impl OpenHooks {
    pub fn add(&mut self, name: &'static str, hook: OpenHook) {
        self.0.push((name, hook));
    }
}

impl crate::registry::Section for OpenHooks {
    const NAME: &'static str = "open hooks";

    fn check(&self, _: &crate::registry::Registry) -> std::result::Result<(), String> {
        match self.0.iter().enumerate().find(|(i, (name, _))| self.0[..*i].iter().any(|(n, _)| n == name)) {
            Some((_, (name, _))) => Err(format!("two open hooks are named {name}")),
            None => Ok(()),
        }
    }
}

/// A lake's sessions' memory pool, the one `session_on`'s `over` takes and gives back.
pub type Pool = Arc<dyn datafusion::execution::memory_pool::MemoryPool>;

/// What the engine gives every lake, registered by it (`engine::ENGINE`): a lake's sessions (`session`, with every
/// function set: `engine::session`; `sessions`, with the lake's own functions in each: `Lake::session_on`), what a page's sessions add (`on_a_page`: `in_task::planned`), and the memory watch's
/// lines and wake (`roots`, `wake`: `oom.rs`). With none (a registry without the engine), a session is DataFusion's own,
/// no line is known, and nothing is woken.
#[derive(Default)]
pub struct EngineHooks {
    pub session: Option<fn(datafusion::prelude::SessionConfig, Arc<RuntimeEnv>) -> datafusion::prelude::SessionContext>,
    pub sessions: Option<fn(&Lake, usize, Option<&dyn Fn(Pool) -> Pool>) -> datafusion::prelude::SessionContext>,
    pub on_a_page: Option<fn(datafusion::prelude::SessionContext) -> datafusion::prelude::SessionContext>,
    pub roots: Option<fn() -> (Option<usize>, Option<usize>)>,
    pub wake: Option<fn()>,
}

impl crate::registry::Section for EngineHooks {
    const NAME: &'static str = "engine hooks";
}

pub fn engine() -> Option<&'static EngineHooks> { crate::registry::get().find::<EngineHooks>() }

/// Open-format files an extension publishes in a lake (Delta's logs, Iceberg's metadata): written, never read, so no
/// disk keeps them (`Lake::put`) and the orphan sweep leaves them (`tier::sweep`). Each extension adds its own.
#[derive(Default)]
pub struct Published(Vec<(&'static str, fn(&str) -> bool)>);

impl Published {
    pub fn add(&mut self, name: &'static str, is: fn(&str) -> bool) { self.0.push((name, is)) }
}

impl crate::registry::Section for Published {
    const NAME: &'static str = "published files";
}

/// Is this one of a lake's published open-format files (`Published`)?
pub fn published(path: &str) -> bool { crate::registry::get().find::<Published>().is_some_and(|p| p.0.iter().any(|(_, is)| is(path))) }

/// Does an error say that no object is there, and not that its bucket couldn't answer? (In a folder, a path under a file and a
/// name longer than a file's may be, too: nothing is there.)
pub fn missing(e: &anyhow::Error) -> bool {
    use std::io::ErrorKind::{InvalidFilename, NotADirectory};
    e.downcast_ref::<object_store::Error>().is_some_and(|e| matches!(e, object_store::Error::NotFound { .. }))
        || e.chain().any(|e| e.downcast_ref::<std::io::Error>().is_some_and(|e| matches!(e.kind(), NotADirectory | InvalidFilename)))
}

/// `_base/<id>/rest` as (id, rest): a branch's path to a file of its base, which the lake reads there (`Lake::full`,
/// ADR-047; `rebase` makes one).
pub fn base_path(path: &str) -> Option<(&str, &str)> { path.strip_prefix("_base/")?.split_once('/') }

/// A base's path as the branch names it: its own files under the base's prefix; a path that
/// names a lake already (`_base/…`, a URL) stays as it is.
pub fn rebase(path: &str, id: &str) -> String {
    match path.is_empty() || path.contains("://") || path.starts_with("_base/") {
        true => path.to_string(),
        false => format!("_base/{id}/{path}"),
    }
}

/// The id of the base an object a branch read belongs to (its paths are that base's).
pub fn base_of(path: &str) -> Option<&str> { base_path(path).map(|(id, _)| id) }

/// A base's file record as the branch keeps it.
pub fn rebase_file(f: &mut DataFile, id: &str) {
    use crate::scan::Delete;
    f.path = rebase(&f.path, id);
    for d in &mut f.deletes {
        match d {
            Delete::Positions { path, .. } | Delete::Vector { path, .. } | Delete::Blob { path, .. } | Delete::Equality { path, .. } => *path = rebase(path, id),
            Delete::Inline { .. } => {}
        }
    }
}

/// A block of row ids reserved from the leader: `(block << 32) + n`, n counting up. A node takes a
/// new block when one runs out (or after a restart: ids are never reused). The log stamps a commit's
/// rows with them (`log::commit`), and `sys.rs` says what they are.
#[derive(Default)]
pub struct Ids {
    held: std::sync::Mutex<Option<(u64, u64)>>, // (block, next n)
    pub asked: tokio::sync::Mutex<()>,          // held by who asks for a block (`log::ids`)
}

impl Ids {
    /// `rows` consecutive ids, if the block has them (else None: reserve a block first).
    pub fn take(&self, rows: u64) -> Option<i64> {
        let mut b = self.held.lock().unwrap();
        let (block, next) = (*b)?;
        if next + rows > 1 << 32 {
            *b = None;
            return None;
        }
        *b = Some((block, next + rows));
        Some(((block << 32) + next) as i64)
    }

    pub fn refill(&self, block: u64) { *self.held.lock().unwrap() = Some((block, 0)); }
}

/// How long a statement on a node that just started waits for it to hold what its leader had committed (`Lake::caught_up`).
const CAUGHT_UP_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// A node's leader refusing its calls (401 or 403) while it catches up (`cluster::catch_up`): since its first refusal in a
/// row, why, and whether its stderr was told.
struct Refused {
    since: crate::clock::Instant,
    why: String,
    said: bool,
}

/// A log segment's rows of one table (`Lake::logged`).
pub enum Logged {
    Held(Rows),        // (decoded: the node keeps them for its queries)
    Parts(Vec<Bytes>), // (the log's own bytes, a part each)
}

impl Logged {
    /// The rows a slice at a time, each decoded as it is asked for (`log::part_slices`).
    pub fn slices(self) -> Box<dyn Iterator<Item = Result<RecordBatch>> + Send> {
        match self {
            Logged::Held(rows) => Box::new((0..rows.len()).map(move |i| Ok(rows[i].clone()))),
            Logged::Parts(parts) => Box::new(parts.into_iter().flat_map(|part| -> Box<dyn Iterator<Item = Result<RecordBatch>> + Send> {
                match crate::log::part_slices(part, None) {
                    Ok(slices) => Box::new(slices),
                    Err(e) => Box::new(std::iter::once(Err(e))),
                }
            })),
        }
    }

    /// What each core takes of it (`Lake::segments_rows`).
    fn pieces(self) -> Result<Vec<Unread>> {
        Ok(match self {
            Logged::Held(rows) => vec![Unread::Held(rows)],
            Logged::Parts(parts) => parts.into_iter().map(crate::log::cut).collect::<Result<Vec<_>>>()?.into_iter().flatten().map(Unread::Slice).collect(),
        })
    }
}

/// A piece of a segment's rows (`Logged::pieces`): all of them, held decoded, or a slice to unpack.
enum Unread {
    Held(Rows),
    Slice(crate::log::Slice),
}

impl Unread {
    /// Its rows, and whether they were unpacked for this: on a core of its own from `ASIDE` bytes.
    async fn rows(self, only: Option<&Arc<Schema>>) -> Result<(Rows, bool)> {
        const ASIDE: usize = 64 << 10; // (some tenths of a millisecond to unpack; a task costs a few hundredths)
        let slice = match self {
            Unread::Held(rows) => return Ok((rows, false)),
            Unread::Slice(slice) => slice,
        };
        let (big, only) = (slice.len() >= ASIDE, only.cloned());
        let read = move || anyhow::Ok(Arc::new(slice.batches(only.as_deref())?.collect::<Result<Vec<_>>>()?));
        Ok((if big { crate::spawns::on_a_core(read).await?? } else { read()? }, true))
    }
}

pub struct Lake {
    pub url: String, // absolute local dir or "s3://bucket/prefix" (gs://, az://, abfss:// too; memory://id in this process)
    pub store: Store,
    pub cat: Catalog,
    /// The last committed segment this node knows of. Read it through `visible`, and never hold a `borrow()` across an await: the
    /// commit loop moves it before it answers, so it would wait for that borrow, and every write behind it.
    pub hwm: watch::Sender<u64>,
    pub backlog: crate::log::Backlog, // leader: rows in the log not yet tiered (all tables)
    pub rt: Arc<RuntimeEnv>,         // shared by all queries: object store registry + Parquet metadata cache
    tail: Arc<TailCell>, // decoded log rows
    kept: (Arc<Footers>, Arc<FileStatistics>), // DataFusion's caches of Parquet footers and of files' statistics (`rt`'s)
    pub disk: Option<Arc<crate::cache::Disk>>, // lakes on object storage: the local SSD tier
    pub manifests: Arc<crate::manifest::Kept>, // its tables' manifests and lists, decompressed (`manifest::object`)
    pub format: crate::format::Held, // what this process holds of its format: made here, what `raise` saw (`format.rs`)
    pub log: crate::log::Kept, // what the log keeps for it between commits: producers to forget, a flush its leader didn't take (`log::Kept`)
    states: crate::lake_state::States, // what engine and extension modules keep for it, by type (`state`): the hot columns, the tables' tails and the lookups' row groups (`hot::Hot`, `query::Tails`, `serve::Groups`), the sequences' blocks (`seq::Blocks`), …
    pub attached: std::sync::RwLock<Vec<(String, Arc<Lake>)>>, // other lakes, read as `name.table` (`--attach`)
    cached: Option<Arc<crate::cache::CachedStore>>, // what DataFusion reads the bucket through
    pub ids: Ids, // the row ids this process stamps rows with (a block reserved from the leader)
    pub caught: watch::Sender<bool>, // false while a node that just started catches up with its leader (`caught_up`)
    refused: std::sync::Mutex<Option<Refused>>, // its leader refusing it while it catches up (`refused_by_leader`)
    pub to: std::sync::OnceLock<crate::log::To>, // where this process's flushes and sequences' values go: its sequencer, or the leader's
    pub owner_key: std::sync::OnceLock<String>, // the key of the program that started this process's node on the lake (`Auth::owner_key`): what its owner's tasks are signed with (`runs::signed`)
    bases: std::sync::RwLock<BTreeMap<String, (String, Option<Store>)>>, // a branch's bases (ADR-047): id -> place, and its store once read
    pub sessions: Mutex<std::collections::HashMap<usize, datafusion::execution::SessionState>>, // (`engine.rs`'s `Lake::session_with`'s, made once a partition count)
    me: std::sync::Weak<Lake>,
    /// The node it is open in, or the program or test that opened it (`node_state.rs`): its lifecycle, which its catalog's
    /// fence and its vital loops' failures stop or restart, and its doors' drain.
    pub node: Arc<NodeState>,
}

impl std::fmt::Debug for Lake {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Lake({})", self.url) }
}

/// How much memory queries may use on this node: `PONDRA_MEMORY_GB`, else the process's line (`root_line`), the whole line
/// they share with the caches (the memory watch's trim line, 72% of RAM on a machine of 3 GB or more), as DuckDB's `memory_limit` is 80%
/// of RAM by default. Past it, sorts, aggregations and joins spill to temporary files, or the query stops with an error: a
/// query never takes the node down. A grow past what the caches leave takes their bytes back first: the caches give way
/// to the queries. What the reservations don't count (the Parquet decoding and the batches in flight around the big hash
/// tables and sort buffers, `array_agg`) runs in the room between the trim line and the stop line, with the watch and its
/// once-more-holding-less retry behind it. (A third of RAM, before, left room the caches took anyway, and spilled TPC-DS
/// q67's last aggregation 8 times at SF10 on 15 GB: 12.6 s, against 5.7 s at 10 GB and DataFusion's 6.3 s.)
pub fn memory_limit() -> usize {
    crate::env::query_memory(root_line)
}

/// The process's line for every node's queries together (`ledger::Root`): its whole line (`root_whole`) where there is one,
/// else 4 GiB; on a page, its device's line's trim line, as a node's is (`env::page_line_share`). A node's own `PONDRA_MEMORY_GB` is its
/// budget on it (`memory_limit`), never the process's. Where no stop line watches the process (`PONDRA_MEMORY_MAX_GB=0`), the
/// queries keep a third of the machine's memory at most (`oom::roots`).
fn root_line() -> usize {
    if let Some(line) = crate::machine::process().line() {
        return crate::env::page_line_share(Some(line)); // (a line the platform draws itself: a page's device's, `Machine::line`)
    }
    match roots() {
        (Some(whole), Some(third)) => whole.min(third),
        (whole, third) => whole.or(third).unwrap_or(4 << 30),
    }
}

/// The memory watch's lines for the process (`oom::roots`, through `EngineHooks`): its trim line, and a third of its memory
/// where no stop line watches it.
fn roots() -> (Option<usize>, Option<usize>) { engine().and_then(|e| e.roots).map_or((None, None), |roots| roots()) }

/// The process's whole line, for every node's queries and caches together (`ledger::Root`): the memory watch's trim line
/// (`oom::trim_line`, of the machine's memory or `PONDRA_MEMORY_MAX_GB`), or none (`usize::MAX`) where it isn't known.
fn root_whole() -> usize {
    roots().0.unwrap_or(usize::MAX)
}

/// Every node's budget in the process now (`ledger::budgets`): the memory watch takes memory back from the caches charged
/// to them (`oom.rs`).
pub fn ledgers() -> Vec<Arc<crate::ledger::Ledger>> {
    crate::ledger::budgets()
}

/// A new lake's pool for its queries: its share of its node's budget (`NodeState::line`), which every lake of the node
/// shares, made with the node's first lake on the process's root (`ledger::root`). The budget is the node's own
/// `PONDRA_MEMORY_GB` (`NodeState::settings`, as it started) where it is set, its queries and caches together; else the
/// root's lines. Past the whole line a grow takes cache bytes back, and a spiller they don't make room for spills.
fn lake_pool(node: &NodeState) -> Arc<crate::ledger::LakePool> { budget(node).pool() }

/// The node's budget of the process's memory, made with its first lake's pool (`lake_pool`) or its first look at its
/// memory (`node_memory`).
fn budget(node: &NodeState) -> &Arc<crate::ledger::Ledger> {
    node.line.get_or_init(|| {
        let root = crate::ledger::root(root_line(), root_whole());
        match node.settings.gib("PONDRA_MEMORY_GB") { // (the node's own budget, as it started: two nodes in a process may differ)
            Some(set) => crate::ledger::Ledger::on(&root, set, set),
            None => crate::ledger::Ledger::on(&root, root.line(), root.whole()),
        }
    })
}

/// How much memory a node's queries may use: its budget's line (`budget`: its own `PONDRA_MEMORY_GB` as it started, else
/// the process's line), which what sizes itself by the queries' memory goes by where the node is at hand (11-09 audit
/// M9): its hot columns on a page, its lakes' sessions (`env::NodeMemory`) and partitions (`partitions_of`).
/// `memory_limit` is the process's, for a reader with no node.
pub fn node_memory(node: &NodeState) -> usize { budget(node).line() }

pub type Rows = Arc<Vec<datafusion::arrow::record_batch::RecordBatch>>;

/// Decoded log rows, each table's by segment, `TAIL_BYTES` at most. A table's log is read only
/// after its `tiered` mark (a read that began before reads its own from the store), so its rows up
/// to the mark go when the node sees the commit that moved it (`arrived`), or a read finds it
/// moved, and past the limit the oldest segment goes. Kept by recent use instead, every node held
/// 256 MB of rows long since in files; kept until a read, a table read once and then only
/// written held them too (fluss_bench: 267 MB of a node's 740 once it was idle).
#[derive(Default)]
struct Tail {
    rows: std::collections::HashMap<String, BTreeMap<u64, Rows>>,
    bytes: usize,
}

/// `Tail` under its `Mutex`, newtyped so the charge can be implemented for it here: the orphan rule.
#[derive(Default)]
struct TailCell(Mutex<Tail>);

impl std::ops::Deref for TailCell {
    type Target = Mutex<Tail>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

/// The log's decoded rows, which the log's readers need until their segments are tiered: kept, and counted.
impl crate::ledger::Charged for TailCell {
    fn held(&self) -> usize { self.lock().unwrap_or_else(std::sync::PoisonError::into_inner).bytes }
}

impl Tail {
    fn size(rows: &Rows) -> usize { rows.iter().map(|b| b.get_array_memory_size()).sum() }

    fn forget(&mut self, table: &str, upto: u64) {
        let Some(t) = self.rows.get_mut(table) else { return };
        let kept = t.split_off(&upto.saturating_add(1));
        self.bytes -= std::mem::replace(t, kept).values().map(Self::size).sum::<usize>();
        if t.is_empty() {
            self.rows.remove(table);
        }
    }

    fn keep(&mut self, table: &str, n: u64, rows: Rows) {
        self.bytes += Self::size(&rows);
        if let Some(old) = self.rows.entry(table.to_string()).or_default().insert(n, rows) {
            self.bytes -= Self::size(&old);
        }
        while self.bytes > TAIL_BYTES {
            let Some((first, oldest)) = self.rows.iter().filter_map(|(t, r)| Some((*r.keys().next()?, t.clone()))).min() else { break };
            self.forget(&oldest, first);
        }
    }
}

/// Open a lake's object store. For a bucket (`s3://`, `gs://`, `az://`, `abfss://`), also returns
/// the bucket-level client that query scans use (DataFusion addresses objects by their full path
/// in the bucket). Credentials and endpoints come from the environment, as each cloud's own tools
/// read them: `AWS_*` (`AWS_ENDPOINT` for R2 and MinIO), `GOOGLE_*`, `AZURE_*`. A lake on another
/// server is read with the key its attachment names (`reaches`: the node's, `NodeState::reaches`), and a read-only one
/// refuses writes. With no `reaches` (a place no statement named: a folder, a lake's own bucket before any node opened it),
/// a bucket is read as the environment says.
pub fn open_store(url: &str, reaches: Option<&crate::reaches::Reaches>) -> Result<(String, Store, Option<(String, Store)>)> {
    if in_memory(url) {
        let url = url.trim_end_matches('/').to_string();
        let held = crate::memory_lake::store(&url);
        return Ok((url.clone(), held.clone(), Some((url, held)))); // (DataFusion reads its files at their URLs, as a bucket's)
    }
    if served(url) {
        // (the store is the node that holds the lake's, read through its door: `served.rs`, as the hosts add it; nothing is
        // connected yet)
        let Some(door) = crate::buckets::get().served else {
            anyhow::bail!("{url}: this form reads no lake through a node's door (pondra://): open its bucket or folder instead");
        };
        let at = url.trim_start_matches("pondra://").trim_end_matches('/');
        anyhow::ensure!(!at.is_empty() && !at.contains('/'), "{url}: a node serves one lake, named by pondra://host:port alone");
        let url = format!("pondra://{at}");
        let store: Store = door(at);
        return Ok((url.clone(), store.clone(), Some((url, store)))); // (the lake and its bucket are one, as in memory)
    }
    if place(url)? == Place::Folder {
        return folder(url);
    }
    let (scheme, rest) = url.split_once("://").filter(|(s, _)| BUCKETS.contains(s)).expect("(a bucket: `place` refused any other URL)");
    let (bucket, prefix) = rest.trim_end_matches('/').split_once('/').unwrap_or((rest, ""));
    let root = format!("{scheme}://{bucket}");
    let reach = reaches.and_then(|r| r.of(url));
    let params = reach.as_ref().and_then(|r| r.params.as_ref());
    let Some(open) = crate::buckets::get().open else { anyhow::bail!("{url}: this form opens no lake in a {scheme}:// bucket") };
    let mut whole: Store = open(&crate::buckets::At { scheme, bucket, root: &root }, params)?; // (the platform's: `hosted::bucket`)
    if reach.as_ref().is_some_and(|r| r.read_only) {
        whole = Arc::new(ReadOnly(whole, url.trim_end_matches('/').to_string())); // (before the prefix: the lake's store and the bucket's refuse alike)
    }
    let store: Store = if prefix.is_empty() { whole.clone() } else { Arc::new(PrefixStore::new(whole.clone(), prefix)) };
    // (the bucket's client, which scans and the SSD tier's misses go through, is counted apart:
    // each request goes through one of the two)
    Ok((url.trim_end_matches('/').to_string(), store, Some((root, whole))))
}

/// The customer's KMS key for the lake's own bucket, from the environment (`AWS_SSE_KMS_KEY_ID`): each object the lake
/// writes there (its tables, its catalog, its backups) is encrypted with it, SSE-KMS. Without one the bucket still encrypts
/// at rest, with its own keys. On its own object_store would ignore the variable, short of `AWS_SERVER_SIDE_ENCRYPTION`,
/// which then says it all (`from_env` reads both). Only the lake's buckets take it (`ext::build`'s `For::Lake`): a bucket
/// reached otherwise, maybe another account's, is sent a key only its own secret names (`kms_key_id`).
pub fn sse_kms_from_env() -> Option<String> {
    crate::env::var("AWS_SSE_KMS_KEY_ID").filter(|k| !k.is_empty() && crate::env::var_os("AWS_SERVER_SIDE_ENCRYPTION").is_none())
}

/// `b` encrypting what it writes with `key`, when there is one (`sse_kms_from_env`, or a secret's `kms_key_id`).
pub fn with_kms(b: AmazonS3Builder, key: Option<String>) -> AmazonS3Builder {
    match key {
        Some(k) => b.with_sse_kms_encryption(k),
        None => b,
    }
}

/// A folder's store, made if it isn't there: the platform's (`buckets::Buckets::folder`, natively `folders::folder`). A page
/// has no folders: its lake is in memory or in a bucket.
fn folder(url: &str) -> Result<(String, Store, Option<(String, Store)>)> {
    let Some(open) = crate::buckets::get().folder else {
        return Err(crate::needs::lacking("a lake in a folder", crate::needs::Need::Disk));
    };
    let (dir, store) = open(url)?;
    Ok((dir, store, None))
}

// Lakes held in this process's memory (`memory://`, DuckDB's `:memory:`) live in `memory.rs`, which
// spills their files to disk past a budget.
use crate::memory_lake::in_memory;

/// Is `url` a lake served by the node that holds it (`pondra://host:port`, ADR-072 §8)?
pub fn served(url: &str) -> bool { url.starts_with("pondra://") }

/// The schemes of a bucket's lake (`s3://bucket/prefix`): `open_store` and `place` both take only these.
#[cfg(not(all(feature = "doors", any(test, feature = "testing", feature = "sim"))))]
const BUCKETS: [&str; 5] = ["s3", "gs", "az", "abfs", "abfss"];

/// (and the sim's members' bucket, in a test or sim build: `sim::store`)
#[cfg(all(feature = "doors", any(test, feature = "testing", feature = "sim")))]
const BUCKETS: [&str; 6] = ["s3", "gs", "az", "abfs", "abfss", "sim"];

/// What a reader of a place with no lake says.
pub fn no_lake(url: &str) -> anyhow::Error { anyhow::anyhow!("{url} {}: start one there (`pondra {url}`, or `pondra serve --dir {url}`), or make a table in it", Lake::NO_LAKE) }

/// The kinds of place a lake can be (`place`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place { Memory, Served, Bucket, Folder }

/// What kind of place `url` is: memory, a node's lake, a bucket, or a folder on this machine (no scheme). Any other
/// scheme is refused here, before anything is opened: a URL no door knows was once made as a folder at a relative path.
pub fn place(url: &str) -> Result<Place> {
    if in_memory(url) {
        return Ok(Place::Memory);
    }
    if served(url) {
        return Ok(Place::Served);
    }
    match url.split_once("://") {
        None => Ok(Place::Folder),
        Some((scheme, _)) if BUCKETS.contains(&scheme) => Ok(Place::Bucket),
        Some(_) => Err(crate::codes::coded("22023", format!("{url} is not a place a lake can be: a folder, a bucket (s3://, gs://, az://, abfs://, abfss://), memory, or a node's lake (pondra://host:port)"))),
    }
}

/// A lake's bucket, as DataFusion names its store (`s3://bucket`), or None for a folder.
pub fn bucket_url(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    Some(format!("{scheme}://{}", rest.split('/').next().unwrap_or_default()))
}

/// A lake's store, counting the requests that cost the most and meet a bucket's rate limits (S3: 3,500 writes a second
/// per prefix) into its node's metrics (`GET /metrics`): writes, lists, deletes and reads; and into the statement that
/// makes them, when one does (`requests.rs`). It wraps an open of a lake (`Lake::open_with`), not a store: a lake in
/// memory's store is one value that every open of its URL shares.
#[derive(Debug)]
pub(crate) struct Counted(Store, Arc<crate::metrics::Metrics>);

/// `store`, its requests counted into `metrics` (a node's: `NodeState::metrics`).
pub fn counted(store: Store, metrics: &Arc<crate::metrics::Metrics>) -> Store {
    let open: Store = Arc::new(Counted(store.clone(), metrics.clone()));
    crate::memory_lake::counts(&open, &store); // (a lake in memory's, it is still that lake's store: `held_in_memory`)
    open
}

impl Counted {
    /// One request of `kind`: the node's, and this task's statement's (`requests::add`).
    fn one(&self, kind: crate::requests::Kind) {
        use crate::requests::Kind;
        let m = &self.1;
        crate::metrics::add(match kind { Kind::Read => &m.object_reads, Kind::List => &m.object_lists, Kind::Write => &m.object_writes, Kind::Delete => &m.object_deletes }, 1);
        crate::requests::add(None, kind, 1);
    }
}

impl std::fmt::Display for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.0.fmt(f) }
}

#[async_trait::async_trait]
impl ObjectStore for Counted {
    async fn put_opts(&self, at: &Path, body: object_store::PutPayload, opts: PutOptions) -> object_store::Result<object_store::PutResult> {
        let r = self.0.put_opts(at, body, opts).await;
        if !matches!(r, Err(object_store::Error::NotSupported { .. } | object_store::Error::NotImplemented { .. })) {
            self.one(crate::requests::Kind::Write); // (a local disk refuses SlateDB's tagged PUT before writing; it tries again untagged)
        }
        r
    }
    async fn put_multipart_opts(&self, at: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.one(crate::requests::Kind::Write);
        Ok(Box::new(CountedParts(self.0.put_multipart_opts(at, opts).await?, self.1.clone(), crate::requests::current())))
    }
    async fn get_opts(&self, at: &Path, opts: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
        self.one(crate::requests::Kind::Read); // (a HEAD too: billed as a GET)
        self.0.get_opts(at, opts).await
    }
    fn delete_stream(&self, at: futures::stream::BoxStream<'static, object_store::Result<Path>>) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
        use futures::StreamExt;
        let (metrics, mine) = (self.1.clone(), crate::requests::current()); // (the stream may be polled elsewhere: its statement's, as it was asked)
        self.0.delete_stream(at.inspect(move |_| {
            crate::metrics::add(&metrics.object_deletes, 1);
            if let Some(r) = &mine {
                crate::requests::add(Some(r), crate::requests::Kind::Delete, 1);
            }
        }).boxed())
    }
    fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.one(crate::requests::Kind::List);
        self.0.list(prefix)
    }
    // (forwarded: the store's own offset, not the trait's default that lists everything)
    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.one(crate::requests::Kind::List);
        self.0.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
        self.one(crate::requests::Kind::List);
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: object_store::CopyOptions) -> object_store::Result<()> {
        self.one(crate::requests::Kind::Write);
        self.0.copy_opts(from, to, opts).await
    }
}

/// A multipart upload's parts and its completion, each a request the bucket bills as a write: the node's, and the
/// statement's that began it.
#[derive(Debug)]
struct CountedParts(Box<dyn object_store::MultipartUpload>, Arc<crate::metrics::Metrics>, Option<Arc<crate::requests::Requests>>);

impl CountedParts {
    fn one(&self) {
        crate::metrics::add(&self.1.object_writes, 1);
        if let Some(r) = &self.2 {
            crate::requests::add(Some(r), crate::requests::Kind::Write, 1);
        }
    }
}

#[async_trait::async_trait]
impl object_store::MultipartUpload for CountedParts {
    fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
        self.one();
        self.0.put_part(data)
    }
    async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
        self.one();
        self.0.complete().await
    }
    async fn abort(&mut self) -> object_store::Result<()> { self.0.abort().await }
}

/// What a node still catching up with its leader answers (57P03: it ran nothing, ask again or
/// another node; `Lake::caught_up`).
pub const CATCHING_UP: &str = "this node just started and is still catching up with its leader: try again in a moment, or ask another node";

/// A lake read with a read-only key (ADR-058): nothing in this process writes or deletes there,
/// whatever the key allows (the bucket would refuse too; this says why first).
#[derive(Debug)]
struct ReadOnly(Store, String);

/// What a write to a lake read with a read-only key gets back.
fn refused(lake: &str, path: &str) -> object_store::Error {
    object_store::Error::PermissionDenied { path: path.to_string(), source: format!("{lake} is read with a read-only key here: nothing on this server writes it (ADR-058)").into() }
}

impl std::fmt::Display for ReadOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{} (read only)", self.0) }
}

#[async_trait::async_trait]
impl ObjectStore for ReadOnly {
    async fn put_opts(&self, at: &Path, _: object_store::PutPayload, _: PutOptions) -> object_store::Result<object_store::PutResult> { Err(refused(&self.1, &at.to_string())) }
    async fn put_multipart_opts(&self, at: &Path, _: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> { Err(refused(&self.1, &at.to_string())) }
    async fn get_opts(&self, at: &Path, opts: object_store::GetOptions) -> object_store::Result<object_store::GetResult> { self.0.get_opts(at, opts).await }
    fn delete_stream(&self, at: futures::stream::BoxStream<'static, object_store::Result<Path>>) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
        use futures::StreamExt;
        let lake = self.1.clone();
        at.map(move |p| Err(refused(&lake, &p.map(|p| p.to_string()).unwrap_or_default()))).boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> { self.0.list(prefix) }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> { self.0.list_with_delimiter(prefix).await }
    async fn copy_opts(&self, _: &Path, to: &Path, _: object_store::CopyOptions) -> object_store::Result<()> { Err(refused(&self.1, &to.to_string())) }
}

/// How often a reader polls the bucket for newer manifests and WAL: a node's, and the CLI's.
pub const READER_POLL: Duration = Duration::from_millis(250);

/// How often a node that follows the leader's commit stream polls the bucket for newer manifests. Once seeded it answers
/// every read from the stream (`Catalog::seed`): its own view only lets it drop the inline data it holds, and catches it up
/// after a gap in the stream. Each poll is two GETs (the next manifest, and SlateDB's GC boundary), so every 250 ms was
/// 480 GETs a minute a follower, idle or not (reviews/storage-requests-2026-11-01.md); every second is 120.
pub const FOLLOWER_POLL: Duration = Duration::from_secs(1);

/// A guest that reads reads one snapshot, for one statement, and never polls: its life is far shorter than this.
pub const READER_ONE_SNAPSHOT: Duration = Duration::from_secs(3600);

impl Lake {
    /// What a node gives back as it stops, in this order: the catalog's snapshot (of a leader, its term `term`; 10 s at most, an
    /// error printed), its close (5 s at most), and the term with where the log ends (`terms::step_down`), once the close
    /// returned in time: nothing of this writer's comes after that file. A snapshot that its store is done with is written
    /// beside the term's (`Kv::snapshot_apart`): whoever leads next finds this one, or the one before it and a longer log.
    /// A newer writer's fence met here ends what was ending, and is not said where all this one committed is in the bucket: the
    /// newer one read it there, and writes its own snapshot.
    pub async fn leave(&self, term: Option<u64>) {
        self.cat.closing.store(true, Relaxed); // (from its first step: one of four `pondra sql` at once, fenced at its snapshot, ended with 101 after its rows were in)
        let failed = |e: anyhow::Error| {
            let kept = *self.cat.durable.borrow() >= self.cat.committed();
            if !(kept && e.downcast_ref::<kv::Error>().is_some_and(kv::Error::is_fenced)) {
                eprintln!("the catalog's snapshot at the stop: {e:#}");
            }
        };
        let taken = match term.filter(|_| !crate::memory_lake::in_memory(&self.url)) {
            // (what its loops committed until a moment ago is in the log by the snapshot's own flush: `snapshot_taken`)
            Some(n) => tokio::time::timeout(Duration::from_secs(10), self.cat.snapshot_taken(n, true)).await.unwrap_or(Ok(None)).unwrap_or_else(|e| { failed(e); None }),
            None => None,
        };
        let mut write = taken.map(|write| Box::pin(async move { if let Ok(Err(e)) = tokio::time::timeout(Duration::from_secs(10), write).await { failed(e) } }));
        if !self.cat.kv.snapshot_apart() {
            if let Some(write) = write.take() {
                write.await;
            }
        }
        let end = match tokio::time::timeout(Duration::from_secs(5), self.cat.close()).await {
            Ok(Ok(())) => self.cat.log_end(),
            _ => None,
        };
        let let_go = async {
            if let Some(n) = term {
                crate::terms::step_down(&self.store, n, &self.node.claims, end).await;
            }
        };
        futures::join!(futures::future::OptionFuture::from(write), let_go);
    }

    /// The catalog as it was opened, written as a snapshot beside whatever comes next (`term`: the lake's newest). It is taken before
    /// this returns, so nothing that this writer commits is in it, and it is true whatever becomes of that. An error is
    /// printed. For a writer that finds many files after the last one (`kv::Viewed::behind`, ADR-098 point 8).
    pub async fn snapshot_beside(self: &Arc<Self>, term: u64) -> tokio::task::JoinHandle<()> {
        let (told, taken) = tokio::sync::oneshot::channel::<()>();
        let me = self.clone();
        let written = crate::spawns::untracked(async move {
            let written = match me.cat.snapshot_taken(term, false).await {
                Ok(Some(write)) => {
                    let _ = told.send(());
                    write.await
                }
                Ok(None) => Ok(()),
                Err(e) => Err(e),
            };
            if let Err(e) = written {
                eprintln!("the catalog's snapshot beside a write: {e:#}");
            }
        });
        let _ = taken.await;
        written
    }

    /// `writer`: the leader. `streamed`: a follower, which also gets every commit streamed from
    /// the leader, so its own catalog view only needs the leader's checkpoints (no log replay).
    /// What opening a folder with no catalog says (a follower of a leader still making one waits).
    pub const NO_LAKE: &'static str = "holds no lake yet";

    pub async fn open(url: &str, writer: bool, streamed: bool, node: Arc<NodeState>) -> Result<Arc<Lake>> {
        Self::open_polled(url, writer, streamed, READER_POLL, node).await
    }

    /// `open`, a reader polling the bucket every `poll` (`READER_POLL`, or `READER_ONE_SNAPSHOT` for a guest's one statement).
    pub async fn open_polled(url: &str, writer: bool, streamed: bool, poll: Duration, node: Arc<NodeState>) -> Result<Arc<Lake>> {
        Self::open_with(url, writer, streamed, poll, None, None, node).await
    }

    /// The lake at `url` for a leader: over the catalog's `view` it may go on from
    /// (`kv::proven`), or with none as `open` opens it for a writer.
    pub async fn open_as(url: &str, view: Option<kv::View>, node: Arc<NodeState>) -> Result<Arc<Lake>> {
        Self::open_with(url, true, false, READER_POLL, None, view, node).await
    }

    /// A reader of the lake at `url` (a memory URL whose store is given: `memory_lake::give`) whose catalog is `kv`, a node's
    /// over `kv::remote` for a joined page (designs/l2-page-joins-cluster.md, J5). Nothing polls `kv`, and the lake's torn
    /// move is not checked here: the node that serves the catalog checks it.
    pub async fn open_on(url: &str, streamed: bool, kv: Arc<dyn Kv>, node: Arc<NodeState>) -> Result<Arc<Lake>> {
        Self::open_with(url, false, streamed, READER_POLL, Some(kv), None, node).await
    }

    /// `open_polled`, `open_on` and `open_as`: a reader's catalog is `given` when one is, else `kv::reader` on the lake's
    /// store; a writer's is `kv::leader` over `view`. (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
    fn open_with<'a>(url: &'a str, writer: bool, streamed: bool, poll: Duration, given: Option<Arc<dyn Kv>>, view: Option<kv::View>, node: Arc<NodeState>) -> futures::future::BoxFuture<'a, Result<Arc<Lake>>> {
        Box::pin(Self::open_with_body(url, writer, streamed, poll, given, view, node))
    }

    /// `open_with`'s body, as its box polls it.
    async fn open_with_body(url: &str, writer: bool, streamed: bool, poll: Duration, given: Option<Arc<dyn Kv>>, view: Option<kv::View>, node: Arc<NodeState>) -> Result<Arc<Lake>> {
        let (url, store, bucket) = open_store(url, Some(&node.reaches))?;
        // (what the lake reads and writes, counted into its node's metrics: `Counted`)
        let (store, bucket) = (counted(store, &node.metrics), bucket.map(|(root, whole)| (root, counted(whole, &node.metrics))));
        let memory = in_memory(&url); // (no bucket to bill or cache: its catalog's garbage goes as a local disk's)
        let local = bucket.is_none() || memory;
        let pool = lake_pool(&node);
        let ledger = pool.ledger().clone();
        // (spills go to `spill_disk`; no listing kept past its statement: DataFusion's own cache of
        // them would hide a file added to a folder outside the lake, ADR-026)
        // (Parquet footers and files' statistics kept by caches of our own, so `cached_bytes` can say
        // what they hold: DataFusion's own, at its own limits)
        use datafusion::execution::cache::cache_manager::{CacheManagerConfig, DEFAULT_FILE_STATISTICS_MEMORY_LIMIT, DEFAULT_METADATA_CACHE_LIMIT};
        let kept = (Arc::new(Footers::new(DEFAULT_METADATA_CACHE_LIMIT).with_name("DefaultFileMetadataCache")), Arc::new(FileStatistics::new(DEFAULT_FILE_STATISTICS_MEMORY_LIMIT).with_name("DefaultFileStatisticsCache")));
        let caches = CacheManagerConfig::default().with_list_files_cache_limit(0).with_file_metadata_cache(Some(kept.0.clone())).with_file_statistics_cache(Some(kept.1.clone()));
        let rt = RuntimeEnvBuilder::new().with_memory_pool(pool).with_cache_manager(caches).with_disk_manager_builder(spill_disk(node.scratch.as_ref(), node_partitions(&node))).build_arc()?;
        let disk = bucket.as_ref().filter(|_| !memory).and_then(|_| disk_tier(&url, &store, &node));
        let mut cached_store = None;
        if let Some((bucket_url, held)) = bucket.as_ref().filter(|_| memory) {
            let read = crate::buckets::get().reader.context("this form gives DataFusion no reader of a lake in memory")?;
            rt.register_object_store(&url::Url::parse(bucket_url)?, read(held.clone())); // (in memory already: read as it is)
        } else if let Some((bucket_url, s3)) = bucket {
            let prefix = url.trim_start_matches(&bucket_url).trim_start_matches('/').to_string();
            let cached = Arc::new(crate::cache::CachedStore::new(s3, cache_mb() << 20, disk.clone().map(|d| (d, prefix.clone())), &prefix));
            rt.register_object_store(&url::Url::parse(&bucket_url)?, cached.clone());
            cached_store = Some(cached);
        }
        // The catalog's own files go on the SSD tier too (next to the lake's objects), so catalog
        // reads — the leader's, a new node's, a reader's without a live leader — are local.
        let cache_dir = disk.as_ref().map(|d| d.dir.with_extension("catalog"));
        // (a view was checked for the torn move where it was made, `kv::view`)
        let check_torn = given.is_none() && view.is_none();
        // (a folder, or a lake served from another machine's: a reader's look at the log is cheap there, `kv::slate::log_reader`)
        let folder = local || served(&url);
        let opening = async {
            Ok::<_, anyhow::Error>(match writer {
                true => {
                    let t0 = Instant::now();
                    let kv = kv::leader(view, store.clone(), &url, cache_dir, local, node.clone()).await?;
                    trace_since("the catalog's writer open", t0);
                    Catalog::writer(kv, t0, &node).await?
                }
                // (a given catalog is a node's: no bucket to wait for, and the store a page holds lists nothing under `catalog/`,
                // so `opened`'s listing after 3 s would fail a slow open)
                false => match given {
                    Some(kv) => Catalog::reader(kv, streamed, &node).await?,
                    None => match Catalog::opened(store.clone(), streamed, kv::reader(store.clone(), streamed, folder, cache_dir, poll), &node).await {
                        Ok(cat) => cat,
                        // (no catalog at all: say so, rather than the database's own words for it)
                        Err(e) => match futures::StreamExt::next(&mut store.list(Some(&object_store::path::Path::from("catalog/manifest")))).await {
                            None => return Err(no_lake(&url)),
                            Some(_) => return Err(e),
                        },
                    },
                },
            })
        };
        // (the place's torn check runs beside the catalog's opening, so a bucket pays no extra round trip; `join`
        // and not `try_join`: a failure of one must not drop the other half way, with SlateDB's tasks still running)
        let (torn, cat) = tokio::join!(async { if check_torn { crate::memory_lake::refuse_torn(&store, &url).await } else { Ok(()) } }, opening);
        torn?;
        let cat = cat?;
        let format = crate::format::check(&cat, &url, writer).await?; // (a lake a newer Pondra wrote: refused before its tables are read, ADR-039)
        cat.made_at.store(format.starts(), Relaxed); // (a lake made here: its entries' ids from its first write, `alone` or `raise` stamps it a moment later)
        let hwm = watch::Sender::new(cat.get::<u64>("n").await?.unwrap_or(1) - 1);
        cat.frozen.store(cat.get::<serde_json::Value>(crate::frozen::KEY).await?.is_some(), Relaxed); // (a backup: ADR-070)
        let lake = Arc::new_cyclic(|me| Lake { url, store, cat, hwm, backlog: Default::default(), rt, tail: Default::default(), kept, disk, manifests: crate::manifest::kept(), format, log: crate::log::Kept::of(crate::replica::Ack::given(&node)), states: Default::default(), attached: Default::default(), ids: Default::default(), cached: cached_store, caught: watch::channel(true).0, refused: Default::default(), to: Default::default(), owner_key: Default::default(), bases: Default::default(), sessions: Default::default(), me: me.clone(), node });
        lake.states.open(crate::registry::get(), &crate::lake_state::Opening { memory, ram: lake.node.machine.ram(), queries: node_memory(&lake.node) }); // (the caches every query reads, charged next among the lake's own)
        for (name, cache) in lake.caches() {
            ledger.charge(name, Arc::downgrade(&cache)); // (they give memory back when the node needs it: the one watch takes it, `oom.rs`)
        }
        ledger.charge("files", Arc::downgrade(&crate::cache::outside())); // (the process's, of files outside the lakes)
        if let Some(wake) = engine().and_then(|e| e.wake) {
            wake(); // (the memory watch, `oom::wake`)
        }
        for (_, opens) in crate::registry::get().find::<OpenHooks>().map_or(&[][..], |h| &h.0[..]) {
            opens(&lake).await?; // (a branch's bases, so its files listed there are read: ADR-047; none in a registry without the engine, the catalog's own tests', which open no branch: silent by design, as every build has the engine)
        }
        if let Some(writes) = lake.cat.unstarted.lock().unwrap().take() {
            let (weak, n) = (Arc::downgrade(&lake), lake.node.clone());
            lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move { Lake::commits(weak, writes, n.life.clone(), &n).await }); // (weak: a lake opened in a process goes when its last handle does)
        }
        Ok(lake)
    }

    /// Leader: commits, in write order. A write is committed — acknowledged, visible here, and
    /// streamed as committed — once it is in the bucket, or (`--ack replicated`, and `auto` in a lake of 3 or more
    /// nodes: `Catalog::need`) once `replicas - 1` member followers hold it, whichever comes first. It reaches the bucket within
    /// about a second either way (`kv::slate::LOG_EVERY`), at once when something waits for that (`Kv::hurry`). A write that fails to reach the bucket (a newer leader fenced
    /// us out) has an unknown outcome: restart and rejoin; the restart reloads the state.
    /// Both loops hold the lake weakly: the writes' sender is the lake's own (`Catalog::writes`), so
    /// a strong hold would keep a lake opened in a process (a backup taken in it) for ever.
    async fn commits(me: std::sync::Weak<Self>, mut writes: mpsc::UnboundedReceiver<Write>, life: Life, node: &crate::node_state::NodeState) {
        let (to_bucket, mut in_bucket) = mpsc::unbounded_channel::<(Arc<dyn Written>, u64)>();
        let (lake, lives) = (me.clone(), life.clone());
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            while let Some((handle, id)) = in_bucket.recv().await {
                if let Err(e) = handle.durable().await {
                    if e.closed() && lake.upgrade().is_some_and(|l| l.cat.staged.load(Relaxed)) {
                        // (another writer's file came before the one a program of one statement wrote, so nothing of it is in: it runs again)
                        lives.restart("another writer was first", &[]);
                    }
                    return unsure("a catalog commit", &e.into(), &*lives);
                }
                let Some(lake) = lake.upgrade() else { return };
                lake.cat.durable.send_replace(id);
                lake.cat.send(Frame::Durable(id));
            }
        });
        let mut said: Option<Instant> = None; // (when a slow commit was last named: one a second at most)
        while let Some((handle, d, done, sent)) = writes.recv().await {
            let Some(lake) = me.upgrade() else { return };
            let cat = &lake.cat;
            let t = cat.stage("queued", sent);
            let need = cat.need();
            lake.log.acked_on(need + 1); // (what flushes here pack for, and `SHOW ack` says: `log::Kept::copies`)
            if need > 0 {
                cat.send(Frame::Change(d.clone())); // followers keep it and say so
            }
            let mut acked = cat.acked.subscribe();
            // (At most AHEAD commits are acknowledged ahead of the bucket: if it stalls, acks wait
            // for it, so what a failover has to recover — and could lose — stays bounded.)
            let ahead = d.id.saturating_sub(*cat.durable.borrow());
            let close = ahead <= AHEAD;
            // (a program of one statement (`answer_staged`): nothing here waits for the bucket or asks it. What it wrote goes out
            // as one file once a wait asks (`wait_durable`, which its end does before anything prints))
            let staged = cat.staged.load(Relaxed);
            let mut hurried = need == 0 || ahead > HURRY;
            if hurried && !staged {
                cat.kv.hurry();
            }
            let mut late = std::pin::pin!(tokio::time::sleep(LATE));
            let mut by = "its followers";
            while !staged {
                if need > 0 && close && cat.holders(d.id) >= need {
                    break;
                }
                tokio::select! {
                    r = handle.durable() => {
                        if let Err(e) = r {
                            return unsure("a catalog commit", &e.into(), &*life);
                        }
                        by = "the bucket";
                        break;
                    }
                    _ = &mut late, if !hurried => {
                        hurried = true;
                        cat.kv.hurry(); // (a follower left, or is slow: the bucket's turn)
                    }
                    _ = acked.changed() => {}
                }
            }
            // (every write's ack waits for its commit, in order: one slow here is a stall of all the
            // writes behind it, named once a second at most, the bucket's slow request beside it: `budget::Gate::slow`)
            if t.elapsed() >= SLOW_COMMIT && said.is_none_or(|s| s.elapsed() >= Duration::from_secs(1)) {
                eprintln!("a commit waited {:.1} s for {by} (commit {}): the writes behind it waited with it", t.elapsed().as_secs_f64(), d.id);
                said = Some(Instant::now());
            }
            let t = cat.stage("durable", t);
            if need == 0 {
                cat.send(Frame::Change(d.clone()));
            }
            lake.readable(&d);
            cat.send(Frame::Committed(d.id));
            let _ = to_bucket.send((handle, d.id));
            let _ = done.send(());
            cat.stage("applied", t);
        }
    }

    /// Follower: a change streamed from the leader; it takes effect once committed.
    pub fn hold(&self, d: Arc<Delta>) {
        self.arrived(&d);
        self.cat.pending.lock().unwrap().insert(d.id, d);
    }

    /// Follower: a new leader's term began (`members::follow`): the changes the old one streamed and never committed are
    /// not the new one's, so they go.
    pub fn drop_pending(&self) {
        self.cat.pending.lock().unwrap().clear();
    }

    /// Follower: lay the committed changes (up to `upto`) over our view of the catalog.
    pub fn commit_upto(&self, upto: u64) {
        let ready: Vec<Arc<Delta>> = {
            let mut p = self.cat.pending.lock().unwrap();
            let later = p.split_off(&(upto + 1));
            std::mem::replace(&mut *p, later).into_values().collect()
        };
        ready.iter().for_each(|d| self.cat.apply(d));
        self.advance(self.cat.visible_n() - 1);
    }

    /// A commit seen here. The recent lake is kept on this node's SSD: every object it brings in (a
    /// log segment another node wrote, a new Parquet file) is fetched in the background, so a query
    /// on any node reads recent data from local disk, not from the bucket. And the files it
    /// replaced leave the hot columns.
    pub fn arrived(&self, d: &Delta) {
        for (key, value) in &d.puts {
            match (key.get(..2), &self.disk) {
                (Some("s/"), Some(disk)) => {
                    if let Ok(s) = serde_json::from_slice::<Segment>(value) {
                        if !s.path.is_empty() && !s.path.starts_with("_base/") {
                            disk.fetch_later(s.path);
                        }
                    }
                }
                (Some("t/"), disk) => {
                    let decoded = self.tail.lock().unwrap().rows.contains_key(&key[2..]);
                    if !(decoded || disk.is_some() || self.states.keep_files()) {
                        continue;
                    }
                    let Ok(m) = serde_json::from_slice::<TableMeta>(value) else { continue };
                    self.tail.lock().unwrap().forget(&key[2..], m.tiered); // (rows now in files: no read asks for them again)
                    self.states.files_gone(&m.garbage); // (the hot columns' old files: `LakeState::files_gone`)
                    // (files a tiering round writes; not a bulk load's big files, which only the queries that need them read)
                    if let Some(disk) = disk {
                        m.files.into_iter().filter(|f| f.bytes <= disk.limit().min(256 << 20) && !f.path.is_empty() && !f.path.starts_with("_base/")).for_each(|f| {
                            disk.fetch_later(f.path); // (started, or there already: nothing to say here)
                        });
                    }
                }
                _ => {} // (keys like "c" and "n" are one character long)
            }
        }
    }

    /// A node starting on a lake in object storage: copy the log tail and the newest table files to local disk in the
    /// background, one object at a time, until `WARM_MOST` (or half the SSD tier) is fetched, so a first query on a fresh
    /// node doesn't wait on the bucket either. One slot at a time: the copies a miss or a commit asks for never queue behind it.
    pub async fn warm(&self) -> Result<()> {
        let Some(disk) = &self.disk else { return Ok(()) };
        let tables = TABLES.all(&self.cat).await?;
        let tiered = tables.iter().map(|(_, m)| m.tiered).min().unwrap_or(0);
        let logs: Vec<String> = self.cat.segments(&seg_key(tiered + 1), "s0").await?.into_iter().map(|(_, seg)| seg.path.clone()).filter(|p| !p.is_empty()).collect();
        let files: Vec<String> = tables.iter().flat_map(|(_, m)| m.files.iter().rev()).map(|f| f.path.clone()).filter(|p| !p.starts_with("_base/")).collect();
        let fetch = |key: String| {
            let disk = disk.clone();
            async move { disk.fetch_now(key).await }
        };
        warm_up_to(logs.into_iter().chain(files), WARM_MOST.min(disk.limit() / 2), fetch).await;
        Ok(())
    }

    /// Its leader refused its call while it catches up (`cluster::catch_up`), saying `why`: kept since its first refusal in
    /// a row, which ends a statement's wait once it has stood that long (`caught_up`), and said on this node's stderr then,
    /// once, by a node that `lives`. Not at once: a follower that just started is refused a moment, until it reads the nodes' key.
    pub fn refused_by_leader(&self, why: String, lives: bool) {
        let mut held = self.refused.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let r = held.get_or_insert_with(|| Refused { since: crate::clock::now(), why: String::new(), said: false });
        r.why = why;
        if lives && !r.said && r.since.elapsed() >= CAUGHT_UP_WAIT {
            r.said = true;
            eprintln!("{}", r.why);
        }
        drop(held);
        self.caught.send_modify(|_| {}); // (its statements waiting to catch up hear it now)
    }

    /// Its leader answered it: no refusal stands (`refused_by_leader`).
    pub fn heard_from_leader(&self) {
        self.refused.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
    }

    /// Wait, 10 s at most, until this node holds what its leader had committed when it started
    /// (`cluster::catch_up`), and refuse (57P03) if it doesn't yet. A node restarted after a
    /// failover would otherwise answer from an older catalog than it did before: its view reads no
    /// WAL, and the new leader flushes what it took over a moment after it leads (a table just
    /// made was "not found"). A node its leader refuses (a `pondra sql` without the cluster's token) is told why, not that
    /// it is still catching up: after the same wait, or at once when the leader has refused it for that long already. Not
    /// at its first refusal: a follower that just started is refused until the loop that reads the nodes' key has it
    /// (`users::node_key_in_hand`), and its statements wait for that as before (`cluster::catch_up`).
    pub async fn caught_up(&self) -> Result<()> {
        let refused = |stood: std::time::Duration| {
            let held = self.refused.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            held.as_ref().filter(|r| r.since.elapsed() >= stood).map(|r| r.why.clone())
        };
        if !*self.caught.borrow() {
            let _ = tokio::time::timeout(CAUGHT_UP_WAIT, self.caught.subscribe().wait_for(|c| *c || refused(CAUGHT_UP_WAIT).is_some())).await;
        }
        if let Some(why) = refused(std::time::Duration::ZERO).filter(|_| !*self.caught.borrow()) {
            anyhow::bail!("{why}");
        }
        anyhow::ensure!(*self.caught.borrow(), "{CATCHING_UP}");
        Ok(())
    }

    /// Table `name`'s entry; None only once this node holds what its leader had committed when it started (`caught_up`):
    /// a node just started, or a follower whose leader was just restarted, may not hold a table yet, and says so (57P03:
    /// a client asks again) rather than that there is none. An entry it holds answers at once.
    pub async fn table_meta_if(&self, name: &str) -> Result<Option<Arc<TableMeta>>> {
        if let Some(meta) = self.cat.meta(&table_key(name)).await? {
            return Ok(Some(meta));
        }
        self.caught_up().await?;
        self.cat.meta(&table_key(name)).await
    }

    /// Table `name`'s entry, or "no table" (42P01), as [`Lake::table_meta_if`] decides it.
    pub async fn table_meta(&self, name: &str) -> Result<Arc<TableMeta>> {
        self.table_meta_if(name).await?.ok_or_else(|| anyhow::anyhow!("no table {name}"))
    }

    /// Non-leaders: catch up with our own catalog view (and prune what it now holds).
    pub async fn refresh(&self) -> Result<()> {
        self.cat.refresh().await?;
        self.advance(self.cat.visible_n() - 1);
        Ok(())
    }

    /// The highest segment this node's reads include right now: on the leader everything that is
    /// durable, on a follower what its own view plus the streamed commits hold. (`hwm` only wakes
    /// readers up; it can be ahead of what a follower can actually read.)
    pub fn visible(&self) -> u64 {
        match self.cat.is_writer() {
            true => *self.hwm.borrow(),
            false => self.cat.visible_n().saturating_sub(1),
        }
    }

    /// The records at `keys` and the log's end, both of one commit (`Records::end`): what a statement reads its tables' rows up to.
    /// (Three tries where this node's own view answers, `end_of`; then the end as it is.)
    pub async fn get_ended(&self, keys: &[String]) -> Result<(Vec<Option<Bytes>>, u64)> {
        let mut left = 3;
        loop {
            left -= 1;
            let Records { found, at, end } = self.cat.get_many(keys).await?;
            let end = match end {
                Some(end) => Some(end),
                None => self.end_of(at, |k| keys.iter().any(|m| m == k)).await?,
            };
            if let Some(end) = end.or_else(|| (left == 0).then(|| self.visible())) {
                return Ok((found, end));
            }
        }
    }

    /// `get_ended`, of every record in [from, to).
    pub async fn scan_ended(&self, from: &str, to: &str) -> Result<(BTreeMap<String, Bytes>, u64)> {
        if let Some(got) = self.cat.scan_ended(from, to) {
            return Ok(got);
        }
        let mut left = 3;
        loop {
            left -= 1;
            let (all, at) = self.cat.scan_raw_at(from, to).await?;
            if let Some(end) = self.end_of(at, |k| from <= k && k < to).await?.or_else(|| (left == 0).then(|| self.visible())) {
                return Ok((all, end));
            }
        }
    }

    /// The log's end for records read from this node's own view as of commit `at` (an attached lake's, a follower's between seeds,
    /// a leader's as it opens: `Records::end` says none), once the view's marks are where its reader is (`Catalog::settle`). None
    /// where a commit since changed one that `among` names: they are read again.
    pub async fn end_of(&self, at: u64, among: impl Fn(&str) -> bool) -> Result<Option<u64>> {
        self.cat.settle().await?;
        let end = self.visible();
        let now = self.cat.commit_now().await?;
        Ok((!self.cat.moved_since("", "\u{10ffff}", at, now, among)).then_some(end))
    }

    /// Leader: commit `d` is readable here. Its rows are, in the log (`visible`), before the version says it is there
    /// (`Catalog::version`): an answer begun at a version has read every commit up to it, and is kept by that. Whoever waits
    /// for rows is woken after both.
    fn readable(&self, d: &Delta) {
        self.cat.apply(d); // our in-memory catalog
        let more = next_in(&d.puts).is_some_and(|n| {
            let (last, mut more) = (n.saturating_sub(1), false);
            self.hwm.send_if_modified(|h| {
                more = last > *h;
                *h = last.max(*h);
                false
            });
            more
        });
        self.cat.committed.store(d.id, Release);
        if more {
            self.hwm.send_modify(|_| ());
        }
    }

    /// Note that segments up to `hwm` are committed (wakes tasks and watchers).
    pub fn advance(&self, hwm: u64) {
        self.hwm.send_if_modified(|h| std::mem::replace(h, (*h).max(hwm)) < hwm);
    }

    /// Read another lake as `name.table` in this one's queries (its bucket's reader goes into our
    /// runtime too: a query here reads its files).
    pub fn attach(&self, name: &str, other: Arc<Lake>) -> Result<()> {
        let name = &crate::text::database(name);
        crate::naming::check(name)?;
        anyhow::ensure!(*name != crate::naming::lake_name(self), "this lake is called {name} already: attach the other under another name");
        match (bucket_url(&other.url), &self.cached) {
            (Some(bucket), Some(ours)) if bucket_url(&self.url).as_ref() == Some(&bucket) => ours.add_lake(other.url[bucket.len()..].trim_start_matches('/'), other.disk.clone()), // (one bucket: our reader, its files cached too, on its own SSD tier)
            (Some(bucket), _) => {
                let url = url::Url::parse(&bucket)?;
                self.rt.register_object_store(&url, other.rt.object_store(datafusion::execution::object_store::ObjectStoreUrl::parse(&bucket)?)?);
            }
            _ => {}
        }
        // (the catalog's sync and an ATTACH may both open it at once, on a bucket for seconds: one is kept)
        let mut attached = self.attached.write().unwrap();
        if !attached.iter().any(|(n, _)| n == name) {
            attached.push((name.to_string(), other));
        }
        Ok(())
    }

    /// How many partitions a query of this lake runs in: its node's (`partitions_of` its memory, `node_memory`).
    pub fn partitions(&self) -> usize { node_partitions(&self.node) }

    /// A fresh SQL session on the shared runtime, in its node's partitions (`Lake::partitions`), or a share of them in a
    /// slice of background work beside the foreground (`pace::partitions`).
    pub fn session(&self) -> datafusion::prelude::SessionContext {
        self.session_with(crate::pace::partitions(self.partitions()))
    }

    /// A session with a fixed number of partitions: 1 for point lookups, where splitting the work
    /// costs more than it saves and many queries run at once. Its functions, planners and rules
    /// are the same for every query, so they are made once (`made`) and copied; each copy gets
    /// catalogs of its own, so the tables a query registers are its alone.
    pub fn session_with(&self, partitions: usize) -> datafusion::prelude::SessionContext { self.session_on(partitions, None) }

    /// `session_with`, its statements' memory going through the pool `over` makes over the lake's when given: a
    /// principal's under `MAX_MEMORY` (`users::capped_session`, `query::session_for`). Only the pool differs: the caches, the
    /// object stores and the spill disk are the lake's.
    ///
    /// The functions are the registry's by their tier (`Tier`): the process's and the lake's are in the session the lake
    /// keeps, so a statement copies them, and only each statement's own are added to the copy.
    /// `session_with`, its statements' memory going through the pool `over` makes over the lake's when given: a
    /// principal's under `MAX_MEMORY` (`users::capped_session`, `query::session_for`). Only the pool differs: the caches, the
    /// object stores and the spill disk are the lake's.
    ///
    /// The functions are the registry's by their tier (`Tier`): the process's and the lake's are in the session the lake
    /// keeps, so a statement copies them, and only each statement's own are added to the copy.
    pub fn session_on(&self, partitions: usize, over: Option<&dyn Fn(Pool) -> Pool>) -> datafusion::prelude::SessionContext {
        let sessions = engine().and_then(|e| e.sessions).expect("the engine makes a lake's sessions (`engine::ENGINE`)");
        sessions(self, partitions, over)
    }

    /// A session made from nothing, with everything every query's session has: every function set in the registry
    /// (`EngineHooks::session`). On a page every plan it makes runs its partitions in the page's task, as the page's own
    /// session's do (`EngineHooks::on_a_page`): a page has no runtime to start a partition's task on, and a plan of one
    /// partition still merges more than one below it. Plans made by hand from it (`fresh.rs`) are planned by it too.
    pub fn made(&self, partitions: usize) -> datafusion::prelude::SessionContext {
        let config = datafusion::prelude::SessionConfig::new().with_target_partitions(partitions).with_default_catalog_and_schema(crate::naming::lake_name(self), crate::text::PUBLIC);
        let config = config.with_extension(Arc::new(crate::env::NodeMemory(node_memory(&self.node)))); // (what sizes itself by it: `env::NodeMemory`)
        let ctx = match engine().and_then(|e| e.session) {
            Some(session) => session(config, self.rt.clone()),
            None => datafusion::prelude::SessionContext::new_with_config_rt(config, self.rt.clone()),
        };
        match engine().and_then(|e| e.on_a_page).filter(|_| crate::machine::process().one_loop()) {
            Some(planned) => planned(ctx), // (one loop: no runtime to start a partition's task on, `Machine::one_loop`)
            None => ctx,
        }
    }

    /// Query memory in use on the node's line, every lake's together, and the line (`ledger::Ledger`).
    pub fn memory(&self) -> (usize, usize) {
        match self.ledger() {
            Some(ledger) => (ledger.reserved(), ledger.line()),
            None => (self.rt.memory_pool.reserved(), node_memory(&self.node)),
        }
    }

    /// The node's line this lake's queries and caches are on (`lake_pool`).
    pub fn ledger(&self) -> Option<&Arc<crate::ledger::Ledger>> {
        Some(self.rt.memory_pool.downcast_ref::<crate::ledger::LakePool>()?.ledger())
    }

    /// What module `P` keeps for this lake (`lake_state.rs`): made the first time it is asked for, charged to the lake's
    /// line when it is a cache, and stopped when the lake goes. Refused when no extension of this build registered `P`.
    pub fn state<P: crate::lake_state::LakeState>(&self) -> Result<Arc<P>> { self.states.get(self.ledger()) }

    /// Takes over `P` from `from`, the lake this one replaces in this process (`States::adopt`): the same state, charged to this
    /// lake's line. Only for a state whose `stop` does nothing. Returns whether `from` held one.
    pub fn adopt<P: crate::lake_state::LakeState>(&self, from: &Lake) -> bool { self.states.adopt::<P>(&from.states, self.ledger()) }

    /// This lake's caches, each by the name `/metrics` gives it, in the order they give memory back when the node needs it
    /// (`ledger::Charged`; each is charged to the lake's line as it opens). The hot columns go first, decoded again from
    /// the files when they are read; then the row groups for lookups and the tables' tails, read again from the files and
    /// the log; then the bucket's byte ranges, fetched again. The log's decoded rows, the catalog's blocks and DataFusion's
    /// footers and statistics keep what they hold by rules of their own, and say what that is.
    pub fn caches(&self) -> Vec<(&'static str, Arc<dyn crate::ledger::Charged>)> {
        let mut caches = self.states.caches(); // (the hot columns, the lookups' row groups and the tables' tails, made as the lake opened: `lake_state::Registered::add_at_open`)
        caches.push(("manifests", self.manifests.clone()));
        if let Some(ranges) = &self.cached {
            caches.push(("ranges", ranges.clone())); // (a lake on a bucket: a local or in-memory one reads its store directly)
        }
        caches.extend([("log", self.tail.clone() as _), ("catalog_blocks", self.cat.blocks()), ("footers", self.kept.0.clone() as _), ("statistics", self.kept.1.clone() as _)]);
        caches.extend(self.cat.kept_parsed());
        caches
    }

    /// What each of the node's caches on this lake's line holds now, by name, in bytes (`/metrics`' `cache_bytes`; the hot
    /// columns are its `hot_bytes`): what fills up to its limit is not memory the node is losing (`tools/soak.py`). A cache
    /// charged to the line (`ledger::Ledger::charge`) is one of them.
    pub fn cached_bytes(&self) -> Vec<(&'static str, usize)> {
        match self.ledger() {
            Some(ledger) => ledger.held_by_name().into_iter().filter(|(name, _)| *name != "hot").collect(),
            None => self.caches().into_iter().filter(|(name, _)| *name != "hot").map(|(name, cache)| (name, cache.held())).collect(), // (a pool not the ledger's: none here)
        }
    }

    /// This lake as an `Arc` (for query plans that outlive the call that made them).
    pub fn arc(&self) -> Arc<Lake> { self.me.upgrade().expect("a lake outlives its queries") }

    /// The lake a function of the session it keeps holds (`engine::Tier::Lake`), while it is open: that session is gone with
    /// the lake, so only a statement's copy that outlived its lake is refused.
    pub fn of(lake: &std::sync::Weak<Lake>) -> datafusion::error::Result<Arc<Lake>> {
        lake.upgrade().ok_or_else(|| datafusion::error::DataFusionError::Execution("the lake this session queried is closed".into()))
    }

    /// The time (ms) by the lake's bucket's clock, as its node reckons it: what its objects' times are compared with.
    pub fn bucket_ms(&self) -> i64 { (self.node.at(&self.url).bucket_us() / 1000) as i64 }

    /// Full URL of an object, as the store keeps it (`kept`): DataFusion lists it by `scan::listed`.
    pub fn full(&self, path: &str) -> String {
        if path.contains("://") {
            return path.to_string(); // (a file outside the lake: `ext.rs`)
        }
        if let Some((id, rest)) = base_path(path) {
            if let Some((url, _)) = self.bases.read().unwrap().get(id) {
                return format!("{url}/{}", kept(rest)); // (a branch's file in its base: ADR-047)
            }
        }
        format!("{}/{}", self.url, kept(path))
    }

    /// A URI (`file:`, `s3a:`, or as `full` names it) as a path in this lake. None when it is outside the lake, or has a `.`,
    /// `..` or empty part, or leaves its folder when escaped (`lake_files::leaves`: `%2e` and a backslash are collapsed by the url crate).
    pub fn inside(&self, uri: &str) -> Option<String> {
        let plain = |u: &str| u.strip_prefix("file://").or_else(|| u.strip_prefix("file:")).unwrap_or(u).replacen("s3a://", "s3://", 1);
        let rest = plain(uri).strip_prefix(&format!("{}/", plain(&self.url).trim_end_matches('/')))?.to_string();
        let rest = named(&rest).unwrap_or(rest);
        (!rest.split('/').any(|p| p == ".." || p == "." || p.is_empty()) && !crate::lake_files::leaves(&rest)).then_some(rest)
    }

    /// A branch's base (ADR-047), so the paths it lists there resolve: DataFusion reads its files
    /// through this lake's bucket reader when they share a bucket, or one of its own. Its files go through its own SSD tier
    /// on this node (N2), the one its own lake uses when that is open here too.
    pub fn add_base(&self, id: &str, url: &str) -> Result<()> {
        if self.bases.read().unwrap().contains_key(id) {
            return Ok(());
        }
        if let Some(share) = crate::buckets::get().share {
            share(url); // (its objects read with a share of the bucket's turns: prod's own nodes come first)
        }
        match (bucket_url(url), &self.cached) {
            (Some(bucket), Some(ours)) if bucket_url(&self.url).as_ref() == Some(&bucket) => ours.add_lake(url[bucket.len()..].trim_start_matches('/'), self.base_tier(url)),
            (Some(bucket), _) => {
                if let Ok((_, _, Some((root, whole)))) = open_store(url, Some(&self.node.reaches)) {
                    let prefix = url[root.len()..].trim_start_matches('/').to_string();
                    let whole = counted(whole, &self.node.metrics);
                    let tier = self.base_tier(url).map(|d| (d, prefix.clone()));
                    self.rt.register_object_store(&url::Url::parse(&bucket)?, Arc::new(crate::cache::CachedStore::new(whole, cache_mb() << 20, tier, &prefix)));
                }
            }
            _ => {}
        }
        self.bases.write().unwrap().insert(id.to_string(), (url.to_string(), None));
        Ok(())
    }

    /// A base's SSD tier on this node, opened by its url as its own lake's is, shared with it when it is open here (`disk_tier`).
    /// None for a base in memory: a lake in memory has no tier either.
    fn base_tier(&self, url: &str) -> Option<Arc<crate::cache::Disk>> {
        if in_memory(url) {
            return None;
        }
        let store = open_store(url, Some(&self.node.reaches)).ok()?.1;
        disk_tier(url, &counted(store, &self.node.metrics), &self.node)
    }

    /// A branch's base's store, for the objects of the base it reads whole (manifests, segments).
    fn base_store(&self, id: &str) -> Result<Store> {
        let url = match self.bases.read().unwrap().get(id) {
            Some((_, Some(store))) => return Ok(store.clone()),
            Some((url, None)) => url.clone(),
            None => anyhow::bail!("no base {id} in this branch"),
        };
        anyhow::ensure!(url.contains("://") || std::path::Path::new(&url).exists(), "this branch's base {url} is gone");
        let store = counted(open_store(&url, Some(&self.node.reaches))?.1, &self.node.metrics);
        if let Some(b) = self.bases.write().unwrap().get_mut(id) {
            b.1 = Some(store.clone());
        }
        Ok(store)
    }

    /// The store DataFusion reads `url` through (for lakes on object storage: the read cache and
    /// the SSD tier in front of the bucket).
    pub fn object_store(&self, url: &datafusion::datasource::listing::ListingTableUrl) -> Result<Arc<dyn object_store_df::ObjectStore>> {
        Ok(self.rt.object_store(url)?)
    }

    /// Write an object only if it does not exist yet: data is never overwritten.
    pub async fn put(&self, path: &str, bytes: impl Into<object_store::PutPayload>) -> Result<()> {
        if self.cat.frozen.load(Relaxed) {
            return Err(crate::frozen::refused(Some(&self.url))); // (a backup's objects are its runs': ADR-070)
        }
        let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
        // (a `Vec` or `Bytes` as it is, or in the pieces it was made in: a page's 232 MB file was held twice while it was put)
        let bytes: object_store::PutPayload = bytes.into();
        let at = self.user_file(path).await;
        let put = self.store.put_opts(&at, bytes.clone(), opts).await;
        // (a create that landed and whose answer was lost meets its own object as it is sent again: the same bytes there are this
        // one's. Not under a published version's name, which is a claim: another node's same bytes hold it as well)
        let ours = matches!(put, Err(object_store::Error::AlreadyExists { .. })) && !published(path) && self.landed(&at, &bytes.clone().into()).await.is_some();
        if !ours {
            put?;
        }
        // (what a node writes, it keeps)
        if let Some(mut file) = self.disk.as_ref().filter(|_| !published(path) && !replaceable(path)).and_then(|d| d.writer(path)) {
            bytes.iter().for_each(|b| file.write(b));
            file.done();
        }
        Ok(())
    }

    /// An object written as it is made (`tier::Encoding::send`): its bytes go to the bucket in parts while the rest is
    /// still being encoded, and to the SSD tier as they come, so a big file is never held whole (`Sending`). A
    /// multipart upload has no `PutMode::Create`: its name is a new uuid's, as a `put` file's is.
    pub async fn send(&self, path: &str) -> Result<Sending> {
        if self.cat.frozen.load(Relaxed) {
            return Err(crate::frozen::refused(Some(&self.url)));
        }
        let up = self.store.put_multipart(&file_place(path)).await?;
        let disk = self.disk.as_ref().filter(|_| !(published(path) || replaceable(path))).and_then(|d| d.writer(path));
        Ok(Sending { path: path.into(), up: Some(up), held: vec![], parts: VecDeque::new(), disk, sent: 0 })
    }

    /// A whole lake object: from the SSD tier if it's there, else from the bucket (and kept). A
    /// user's file (`files/`) may be replaced, so it is always the bucket's (ADR-034).
    pub async fn object(&self, path: &str) -> Result<Bytes> {
        let disk = self.disk.as_ref().filter(|_| !(crate::cache::renewed(path) || replaceable(path)));
        if let Some((file, _)) = disk.and_then(|d| d.get(path)) {
            if let Ok(bytes) = tokio::fs::read(file).await {
                return Ok(bytes.into());
            }
        }
        let bytes = match base_path(path) {
            Some((id, rest)) => self.base_store(id)?.get(&file_place(rest)).await?.bytes().await?, // (a branch's base's: ADR-047)
            None => self.store.get(&self.user_file(path).await).await?.bytes().await?,
        };
        if let Some(disk) = disk {
            disk.put(path, &bytes);
        }
        Ok(bytes)
    }

    /// A range of one of the lake's own objects, read once: from the SSD tier if it is there, else from the bucket (and not kept).
    pub async fn object_piece(&self, path: &str, range: std::ops::Range<u64>) -> Result<Bytes> {
        if let Some((file, _)) = self.disk.as_ref().and_then(|d| d.get(path)) {
            let (mut held, want) = (Vec::with_capacity((range.end - range.start) as usize), range.end - range.start);
            let read = async {
                use tokio::io::{AsyncReadExt, AsyncSeekExt};
                let mut file = tokio::fs::File::open(file).await?;
                file.seek(std::io::SeekFrom::Start(range.start)).await?;
                file.take(want).read_to_end(&mut held).await
            };
            if read.await.is_ok_and(|n| n as u64 == want) {
                return Ok(held.into());
            }
        }
        Ok(self.store.get_range(&file_place(path), range).await?)
    }

    /// Where `path` is read whole, past the caches: this lake's bucket, or a branch's base's (a
    /// backup copies through it, a piece at a time).
    pub fn reader(&self, path: &str) -> Result<(Store, Path)> {
        Ok(match base_path(path) {
            Some((id, rest)) => (self.base_store(id)?, file_place(rest)),
            None => (self.store.clone(), file_place(path)),
        })
    }

    /// A user's file's version, for `If-Match` (`GET /files` gives it): its e-tag and size, or
    /// (a store without e-tags) its time and size.
    pub async fn version(&self, path: &str) -> Result<String> { Ok(version_of(&self.store.head(&self.user_file(path).await).await?)) }

    /// Where a user's file is: under its name, or, when it was put before 12-22 and holds such a letter, under its escaped one. A
    /// plain name has one spelling, and asks the store nothing.
    async fn user_file(&self, path: &str) -> Path {
        let (now, before) = spellings(path);
        if now == before || self.store.head(&now).await.is_ok() || self.store.head(&before).await.is_err() {
            return now;
        }
        before
    }

    /// A user's file and the version of those very bytes (one request: `GET /files`).
    pub async fn file(&self, path: &str) -> Result<(Bytes, String)> {
        let r = self.store.get(&self.user_file(path).await).await?;
        let v = version_of(&r.meta);
        Ok((r.bytes().await?, v))
    }

    /// The version of `at` if it holds `bytes` now: a save whose answer was lost (a 5xx) finds its own text there. One `get`,
    /// its size compared before its body is read.
    async fn landed(&self, at: &Path, bytes: &Bytes) -> Option<String> {
        let r = self.store.get(at).await.ok()?;
        if r.meta.size != bytes.len() as u64 {
            return None;
        }
        let v = version_of(&r.meta);
        (r.bytes().await.ok()? == *bytes).then_some(v)
    }

    /// Replace a user's file (`files/`) that is still the version `expect` (ADR-034): a newer
    /// one, saved meanwhile, is refused (`Changed`), so two editors never overwrite each other
    /// blind. Where the store can, the check and the write are one request (a conditional put).
    pub async fn replace(&self, path: &str, bytes: impl Into<Bytes>, expect: &str) -> Result<String> {
        anyhow::ensure!(replaceable(path), "only the lake's files (files/…) are replaced");
        if self.cat.frozen.load(Relaxed) {
            return Err(crate::frozen::refused(Some(&self.url))); // (ADR-070)
        }
        static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(()); // (a store with no conditional put: this node's saves one at a time)
        let _one = ONE.lock().await;
        let at = self.user_file(path).await;
        let m = match self.store.head(&at).await {
            Ok(m) => m,
            Err(object_store::Error::NotFound { .. }) => return Err(Changed.into()), // (no file is not the version the caller read: 412)
            Err(e) => return Err(e.into()),
        };
        if version_of(&m) != expect {
            return Err(Changed.into());
        }
        let bytes: Bytes = bytes.into();
        let (len, opts) = (bytes.len() as u64, |mode| PutOptions { mode, ..Default::default() });
        let update = PutMode::Update(object_store::UpdateVersion { e_tag: m.e_tag.clone(), version: m.version.clone() });
        let put = match self.store.put_opts(&at, bytes.clone().into(), opts(update)).await {
            Ok(r) => r,
            // (the answer lost on this very save, which landed: its text there is this save's version; other text is a change)
            Err(object_store::Error::Precondition { .. }) => return self.landed(&at, &bytes).await.ok_or_else(|| Changed.into()),
            Err(object_store::Error::NotImplemented { .. } | object_store::Error::NotSupported { .. }) => {
                self.store.put_opts(&at, bytes.into(), opts(PutMode::Overwrite)).await? // (a store with no conditional put: checked just above)
            }
            Err(e) => return Err(e.into()),
        };
        match put.e_tag {
            Some(e) => Ok(format!("{}:{len}", e.trim_matches('"'))), // (the version written: not one another save made since)
            None => self.version(path).await,
        }
    }

    /// Remove a user's file (`files/`): the tables' own objects are removed by Pondra alone.
    pub async fn remove_file(&self, path: &str) -> Result<()> {
        anyhow::ensure!(replaceable(path), "only the lake's files (files/…) are removed this way");
        if self.cat.frozen.load(Relaxed) {
            return Err(crate::frozen::refused(Some(&self.url))); // (ADR-070)
        }
        let at = self.user_file(path).await;
        self.store.head(&at).await?; // (not there: an error that says so)
        self.store.delete(&at).await?;
        Ok(())
    }

    /// The log's segments after `after`, to the newest visible, by number (`Catalog::segments`, so each is
    /// parsed once a node). A key lookup asks only for what was committed since its last one (`serve::Tail`).
    pub async fn segments_after(&self, after: u64) -> Result<Vec<(u64, Arc<Segment>)>> {
        let now = self.visible();
        if after >= now {
            return Ok(vec![]);
        }
        let segs = self.cat.segments(&seg_key(after + 1), &seg_key(now + 1)).await?;
        segs.into_iter().map(|(k, s)| Ok((k[2..].parse::<u64>()?, s))).collect()
    }

    /// A segment's rows of `table`, as they were appended (`segments_rows`).
    pub async fn segment_rows(&self, n: u64, seg: &Segment, table: &str) -> Result<Rows> { Ok(self.segments_rows(&[(n, seg)], table, None).await?.swap_remove(0)) }

    /// Does this node keep segment `n`'s rows of `table` decoded?
    pub fn at_hand(&self, n: u64, table: &str) -> bool { self.tail.lock().unwrap().rows.get(table).is_some_and(|t| t.contains_key(&n)) }

    /// A segment's rows of `table` as this node has them at hand: decoded, or as the log keeps them.
    pub async fn logged(&self, n: u64, seg: &Segment, table: &str) -> Result<Logged> {
        if let Some(rows) = self.tail.lock().unwrap().rows.get(table).and_then(|t| t.get(&n)) {
            return Ok(Logged::Held(rows.clone()));
        }
        let Some(parts) = seg.parts.get(table) else { return Ok(Logged::Held(Rows::default())) };
        let bytes = match seg.path.is_empty() {
            true => self.cat.inline(&data_key(n)).await?,
            false => self.object(&seg.path).await?,
        };
        Ok(Logged::Parts(parts.iter().map(|&(off, len, _)| bytes.slice(off as usize..(off + len) as usize)).collect())) // (fresh row ids: one number in the log)
    }

    /// Each of these segments' rows of `table`, of `only`'s columns when given: the others' bytes are passed over. This node keeps
    /// a segment's rows whole or not at all: rows it keeps answer whichever columns are asked, and rows read in part aren't kept
    /// here.
    ///
    /// Many are fetched at once, as each may be a round trip to the bucket, and big ones are unpacked a row slice at a time
    /// (`log::cut`) on as many cores as a query of this lake has: the first statement after a big load reads what it left in the log.
    /// (Boxed where it is made: one copy of its body in the program, not one in each that awaits it.)
    pub fn segments_rows<'a>(&'a self, segs: &'a [(u64, &'a Segment)], table: &'a str, only: Option<&'a Arc<Schema>>) -> futures::future::BoxFuture<'a, Result<Vec<Rows>>> {
        Box::pin(self.segments_rows_body(segs, table, only))
    }

    /// `segments_rows`' body, as its box polls it.
    async fn segments_rows_body(&self, segs: &[(u64, &Segment)], table: &str, only: Option<&Arc<Schema>>) -> Result<Vec<Rows>> {
        use futures::{stream::iter, StreamExt, TryStreamExt};
        let fetched = iter(segs.iter().enumerate()).map(|(i, (n, seg))| async move { anyhow::Ok((i, self.logged(*n, seg, table).await?)) }).buffered(32);
        let pieces = fetched.map(|f| f.and_then(|(i, logged)| Ok(iter(logged.pieces()?.into_iter().map(move |p| anyhow::Ok((i, p))))))).try_flatten();
        let mut read = pieces.map_ok(|(i, piece)| async move { anyhow::Ok((i, piece.rows(only).await?)) }).try_buffered(self.partitions()).boxed();
        let (mut out, mut new) = (vec![Rows::default(); segs.len()], vec![false; segs.len()]);
        while let Some((i, (rows, unpacked))) = read.try_next().await? {
            new[i] |= unpacked;
            match out[i].is_empty() {
                true => out[i] = rows,
                false => Arc::make_mut(&mut out[i]).extend(rows.iter().cloned()),
            }
        }
        if only.is_some() || !new.contains(&true) {
            return Ok(out);
        }
        let tiered = self.cat.meta(&table_key(table)).await?.map_or(0, |t| t.tiered);
        let mut c = self.tail.lock().unwrap();
        c.forget(table, tiered);
        for (i, (n, _)) in segs.iter().enumerate().filter(|(i, (n, _))| new[*i] && *n > tiered) {
            c.keep(table, *n, out[i].clone());
        }
        Ok(out)
    }

    pub async fn delete(&self, path: &str) {
        if ours(path) {
            self.store.delete(&Path::from(path)).await.ok();
        }
    }

    /// `delete` of each path, in a task of its own: for a drop, which can't wait (`tier::Putting`). None outside a runtime.
    pub fn delete_later(&self, paths: Vec<String>) {
        let paths: Vec<String> = paths.into_iter().filter(|p| ours(p)).collect();
        if paths.is_empty() || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let store = self.store.clone();
        // (untracked: a stop that cut it midway would leave the files for the sweep, as before)
        crate::spawns::untracked(async move {
            for p in paths {
                store.delete(&Path::from(p)).await.ok();
            }
        });
    }
}

/// Catalog entries as parsed, by key, each with the raw bytes it was parsed from: tables' entries
/// (`Catalog::parsed`) and log segments' (`Catalog::segments`). Bounded by count and by bytes, the raw ones
/// and their parsed form's (`charge`): an entry of 128 files' statistics is large, and every query fills the
/// cache, so the least recently used go first.
struct Parsed<T> {
    by_key: crate::ledger::ByteLru<String, (Bytes, Arc<T>)>, // (at most `count` entries and `most` bytes charged)
    charge: fn(&T, usize) -> usize,                          // an entry's bytes, raw and parsed, by its parse and its raw length
}

const PARSED_COUNT: usize = 256;
const PARSED_BYTES: usize = 16 << 20;
/// The most bytes the segments' parses are charged, ~2 KB each for the common entry (`segment_charge`).
const SEGMENTS_BYTES: usize = 64 << 20;
/// The most of them kept: what the bytes above hold, so a pass over more of them (`segments_of`) keeps none, rather than each
/// pushing out another. It is more than a tiering round leaves untiered at a few thousand commits a second (`tier_secs`,
/// 10 s). A pass past it parses each again, as it did before this cache.
const SEGMENTS_COUNT: usize = SEGMENTS_BYTES / 2048;

/// A segment entry's bytes, raw and parsed, as it holds them: ~2 KB for one table's part and its author, ~130 raw, as a map
/// of up to 11 entries is a node of 544 bytes and a list grows by four at once. (By the raw length alone it was charged for
/// what a segment held before it named its authors, and the cache held 1.6 to 1.8 times its charge: 12-21, a soak's nodes
/// by jemalloc's heap profile.) Every field is named, so a new one doesn't compile until it is counted here.
fn segment_charge(s: &Segment, raw: usize) -> usize {
    let Segment { path, parts, ts_ms: _, files, authors, by } = s;
    // (the parse with its two counts, the raw bytes' own copy, the entry's key, and its place in the cache)
    let entry = size_of::<Segment>() + 16 + raw + size_of::<Bytes>() + 24 + 96;
    let parts = map_bytes(parts) + parts.iter().map(|(t, p)| t.capacity() + list_bytes(p)).sum::<usize>();
    let by = map_bytes(by) + by.iter().map(|(t, b)| t.capacity() + list_bytes(b)).sum::<usize>();
    let named = |crate::log::By { user, door, statement }: &crate::log::By| user.capacity() + door.capacity() + statement.as_ref().map_or(0, String::capacity);
    let authors = list_bytes(authors) + authors.iter().map(named).sum::<usize>();
    let files = if files.is_empty() { 0 } else { map_bytes(files) + 4 * raw }; // (their paths and statistics: an estimate)
    entry + path.capacity() + parts + by + authors + files
}

/// A `BTreeMap`'s nodes, bytes: 11 entries' room each, its parent and two counts. Filled in key order, as a parse fills it,
/// a full node leaves 6 behind and sends 1 up.
fn map_bytes<K, V>(m: &BTreeMap<K, V>) -> usize {
    let nodes = match m.len() { 0 => 0, 1..=11 => 1, n => n.div_ceil(7) + 1 };
    nodes * (11 * (size_of::<K>() + size_of::<V>()) + 16)
}

fn list_bytes<T>(v: &Vec<T>) -> usize { v.capacity() * size_of::<T>() }

impl<T> Parsed<T> {
    fn new(count: usize, most: usize, charge: fn(&T, usize) -> usize) -> Self {
        Parsed { by_key: crate::ledger::ByteLru::new(most).with_count(count), charge }
    }

    /// The entry parsed from these bytes, if it was parsed from bytes that are these.
    fn get(&mut self, key: &str, raw: &Bytes) -> Option<Arc<T>> {
        let (held, m) = self.by_key.get(key)?;
        same_bytes(held, raw).then(|| m.clone())
    }

    /// Keeps `m`, parsed from `raw`, unless it alone is charged more than the byte bound. It keeps its own copy of `raw`: the
    /// bytes may be a slice of a larger buffer (on a follower, a frame of its leader's commit stream; on a leader, a block the
    /// store read), and a kept slice holds that whole buffer for as long as the entry lives, far past its charge. Its
    /// followers' memory grew ~1.7 MB a minute on the 11-07 soak days, by ~17 KB of frame buffer per segment entry kept.
    fn put(&mut self, key: &str, raw: &Bytes, m: &Arc<T>) {
        let _ = self.by_key.put(key.to_string(), (Bytes::copy_from_slice(raw), m.clone()), (self.charge)(m, raw.len()));
    }
}

/// The entries kept parsed give memory back when the node needs it, the least recently used first: each is parsed again.
/// `Parsed` under its `Mutex`, newtyped so the charge can be implemented for it here: the orphan rule.
struct ParsedCell<T>(Mutex<Parsed<T>>);

impl<T> std::ops::Deref for ParsedCell<T> {
    type Target = Mutex<Parsed<T>>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl<T: Send + Sync> crate::ledger::Charged for ParsedCell<T> {
    fn held(&self) -> usize { self.lock().unwrap_or_else(std::sync::PoisonError::into_inner).by_key.bytes() }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::give_back_from(&self.0, |p| &mut p.by_key, bytes) }

    fn gives_back(&self) -> bool { true }
}

/// Whether two buffers hold the same bytes. `Bytes` never change, so the same start and length is the same content; any
/// other pair is compared, which is cheap next to a parse (`Parsed` keeps its own copy, so a lookup compares).
fn same_bytes(a: &Bytes, b: &Bytes) -> bool {
    (a.as_ptr() == b.as_ptr() && a.len() == b.len()) || a == b
}

/// The keys the node holds, each with the commit that put it and its value (None: deleted, kept as a tombstone where the
/// node doesn't hold the whole catalog). It counts the live producers' marks (`p/`) and expiries (`g/`, not the old marks'
/// `g/~` pass) as they change, under the same lock, so a scrape reads two numbers instead of scanning the range
/// (`Catalog::tallies`). Every change goes through the methods below, which keep the counts.
#[derive(Default)]
pub struct Overlay {
    map: BTreeMap<String, (u64, Option<Bytes>)>,
    marks: usize,
    expiries: usize,
    past: Vec<(Delta, Found)>, // the changes streamed past a gap, in order, until our view has passed it (`Catalog::apply`)
    past_bytes: usize,
}

impl std::ops::Deref for Overlay {
    type Target = BTreeMap<String, (u64, Option<Bytes>)>;
    fn deref(&self) -> &Self::Target { &self.map }
}

impl Overlay {
    /// Puts `k` as `v`, whatever was there.
    fn set(&mut self, k: String, v: (u64, Option<Bytes>)) {
        let (was, is) = (self.map.get(&k).is_some_and(|(_, old)| old.is_some()), v.1.is_some());
        self.map.insert(k.clone(), v);
        self.tally(&k, was, is);
    }

    /// Puts `k` as `v` if nothing is there.
    fn insert_absent(&mut self, k: String, v: (u64, Option<Bytes>)) {
        if !self.map.contains_key(&k) {
            self.set(k, v);
        }
    }

    fn remove(&mut self, k: &str) {
        if let Some((_, v)) = self.map.remove(k) {
            self.tally(k, v.is_some(), false);
        }
    }

    /// Keeps the entries `keep` says to keep.
    fn retain(&mut self, mut keep: impl FnMut(&str, &(u64, Option<Bytes>)) -> bool) {
        let (mut marks, mut expiries) = (0, 0);
        self.map.retain(|k, v| {
            let kept = keep(k, v);
            if !kept && v.1.is_some() {
                match Self::family(k) {
                    Some(true) => marks += 1,
                    Some(false) => expiries += 1,
                    None => {}
                }
            }
            kept
        });
        self.marks -= marks;
        self.expiries -= expiries;
    }

    /// The newest log segment as of the commit it is as of, where it is the whole catalog: its "n" is the next one's number.
    fn log_end(&self) -> u64 { self.map.get("n").and_then(|(_, v)| serde_json::from_slice::<u64>(v.as_ref()?).ok()).map_or(0, |n| n.saturating_sub(1)) }

    /// Lets go of the changes that wait past a gap.
    fn forget_past(&mut self) { (self.past, self.past_bytes) = Default::default(); }

    /// Whether `k` is a producer's mark (`Some(true)`), an expiry (`Some(false)`), or neither.
    fn family(k: &str) -> Option<bool> {
        if k.starts_with("p/") {
            Some(true)
        } else if k.starts_with(crate::log::EXPIRY) && !k.starts_with("g/~") {
            Some(false)
        } else {
            None
        }
    }

    /// A key went from live (`was`) to live or deleted (`is`): counted if it is one of the two families.
    fn tally(&mut self, k: &str, was: bool, is: bool) {
        if was == is {
            return;
        }
        let count = match Self::family(k) {
            Some(true) => &mut self.marks,
            Some(false) => &mut self.expiries,
            None => return,
        };
        if is {
            *count += 1;
        } else {
            *count -= 1;
        }
    }
}

tokio::task_local! {
    /// The draft that what runs here reads the catalog through, and whether its catalog writes go in it, in place of being made
    /// (`Draft::writing`, `Draft::reading`).
    static DRAFT: (Arc<Draft>, bool);
}

/// Records as a draft has them, by key (None: deleted).
pub type Records = BTreeMap<String, Option<Bytes>>;

/// Catalog writes that are not made: the DDL a transaction keeps for its COMMIT, which its own statements read and no one else's
/// does (ADR-185: `Catalog::drafts`), or what `EXPLAIN CREATE …` says a statement would write (`explain_view`). Every read of the
/// catalog answers from it first, a kind's code as it is, so no kind has code of its own for either.
pub struct Draft {
    of: usize, // (the catalog it is of, by its address: a statement reads other lakes' too)
    over: Records, // what it was begun on: records to be read as they aren't in the catalog yet, and no writes of its own
    beneath: Option<Arc<Draft>>, // what else is to be read under it: an EXPLAIN's in a transaction with DDL
    made: Arc<Mutex<Records>>,
    asked: Arc<Mutex<BTreeSet<String>>>, // the tables' entries its reads named, there or not
    leaned: Arc<AtomicBool>, // did a read of its find, or miss, a record for `over`?
    rows: Option<Arc<Draft>>, // it, as what reads the tables' rows reads through it (`of_rows`)
}

impl Draft {
    /// A draft of `cat` begun on `over`, laid over what `beneath` has: its asker's own (`Catalog::draft`), or none.
    pub fn new(cat: &Catalog, over: Records, beneath: Option<Arc<Draft>>) -> Arc<Draft> {
        Arc::new(Draft { of: cat.at(), over, beneath, made: Default::default(), asked: Default::default(), leaned: Default::default(), rows: None })
    }

    /// A draft in a session's transaction (`new`), whose own tables are read by name from it (`txn::own_in`), over the entries the lake has
    /// for them now: a read of their rows finds those, not `over`'s.
    pub fn of_session(cat: &Catalog, over: Records, beneath: Option<Arc<Draft>>) -> Arc<Draft> {
        let but_tables = over.iter().filter(|(k, _)| !k.starts_with("t/")).map(|(k, v)| (k.clone(), v.clone())).collect();
        let rows = Draft::new(cat, but_tables, beneath.clone());
        let (made, asked, leaned) = (rows.made.clone(), rows.asked.clone(), rows.leaned.clone());
        Arc::new(Draft { of: cat.at(), over, beneath, made, asked, leaned, rows: Some(rows) })
    }

    /// `f`, which reads tables' rows, run in the draft for that where it is to run in a session's (`of_session`). None: it runs as it is.
    pub fn of_rows<F: Future>(f: F) -> std::result::Result<impl Future<Output = F::Output>, F> {
        match DRAFT.try_with(|(d, writes)| d.rows.clone().map(|rows| (rows, *writes))).ok().flatten() {
            Some(rows) => Ok(DRAFT.scope(rows, f)),
            None => Err(f),
        }
    }

    /// Runs `f`, whose catalog writes go in this draft, and whose reads find them.
    pub async fn writing<F: Future>(self: &Arc<Self>, f: F) -> F::Output { DRAFT.scope((self.clone(), true), f).await }

    /// Runs `f`, whose reads of the catalog go through this draft, and whose writes are made.
    pub async fn reading<F: Future>(self: &Arc<Self>, f: F) -> F::Output { DRAFT.scope((self.clone(), false), f).await }

    /// The records it was begun on (`new`).
    pub fn over(&self) -> &Records { &self.over }

    /// The records written in it.
    pub fn made(&self) -> Records { self.made.lock().unwrap().clone() }

    /// The tables whose entries its reads named (`t/…`), there or not.
    pub fn asked(&self) -> BTreeSet<String> { self.asked.lock().unwrap().clone() }

    /// Did what ran in it read a record of what it was begun on? What did not would do the same without them.
    pub fn leaned(&self) -> bool { self.leaned.load(Relaxed) }

    /// What runs in a draft (`writing`) read `table` as the transaction has it, and not from the catalog (`txn::own_in`): it leans on it.
    pub fn beside(table: &str) {
        let _ = DRAFT.try_with(|(d, _)| {
            d.asked.lock().unwrap().insert(table_key(table));
            d.leaned.store(true, Relaxed);
        });
    }

    fn lay(&self, puts: Vec<(String, Vec<u8>)>, gone: &[String]) {
        let mut made = self.made.lock().unwrap();
        made.extend(gone.iter().map(|k| (k.clone(), None)));
        made.extend(puts.into_iter().map(|(k, v)| (k, Some(v.into())))); // (a key put isn't deleted by the same commit: `Kv::write`)
    }

    /// The record at `key` as it has it: None where it says nothing of it.
    fn get(&self, key: &str) -> Option<Option<Bytes>> {
        if key.starts_with("t/") {
            self.asked.lock().unwrap().insert(key.to_string());
        }
        if let Some(v) = self.made.lock().unwrap().get(key) {
            return Some(v.clone());
        }
        if let Some(v) = self.over.get(key) {
            self.leaned.store(true, Relaxed);
            return Some(v.clone());
        }
        self.beneath.as_ref()?.get(key)
    }

    /// Lays its records with keys in [from, to) over `all`.
    fn lay_over(&self, all: &mut BTreeMap<String, Bytes>, from: &str, to: &str) {
        if let Some(b) = &self.beneath {
            b.lay_over(all, from, to);
        }
        let mut lay = |records: &Records| {
            let within = records.range(from.to_string()..to.to_string());
            within.map(|(k, v)| match v {
                Some(v) => all.insert(k.clone(), v.clone()),
                None => all.remove(k),
            }).count()
        };
        if lay(&self.over) > 0 {
            self.leaned.store(true, Relaxed);
        }
        lay(&self.made.lock().unwrap());
    }
}

/// A change to one record's value (`Catalog::write_with`): given the value there (None: no record) it gives the new one,
/// or None to leave it. Run in the catalog's write order, so it changes the value as every write before it left it.
pub type Change<'a> = Box<dyn FnOnce(Option<&[u8]>) -> Result<Option<Vec<u8>>> + Send + 'a>;

/// The catalog is a key-value store inside the lake (`kv`: SlateDB on a node).
/// One process holds the writer (the store fences out any other); any number can read.
pub struct Catalog {
    pub kv: Arc<dyn Kv>,
    pub order: Arc<tokio::sync::Mutex<u64>>, // leader: next commit id; held while writing, so ids follow write order
    sent: Arc<AtomicU64>,           // leader: the last commit id written, on its way to commit (`settled`)
    pub left: Arc<crate::lake_lock::Left>, // leader: the writes whose asker went away before they were committed (`settled`)
    drafts: std::sync::OnceLock<fn() -> Option<Arc<Draft>>>, // the draft of who asks here, their transaction's (`drafts`)
    flushed: AtomicU64,             // leader: `order` at the last memtable flush
    flushed_at: Mutex<Instant>,     // leader: when the catalog last had nothing unflushed (`checkpoint`)
    snapshotted: Mutex<Snapshotted>, // leader: its last snapshot, and when it was last tried (`snapshot_due`)
    along: Arc<Mutex<Option<(&'static str, Vec<u8>)>>>, // leader: a record the next write takes with it (`along`)
    writes: Option<mpsc::UnboundedSender<Write>>, // leader: writes waiting to commit, in order
    unstarted: Mutex<Option<mpsc::UnboundedReceiver<Write>>>, // (until `Lake::open` starts `commits`)
    committed: AtomicU64,           // leader: the last committed write (what reads see)
    pub durable: watch::Sender<u64>,    // leader: the last write that is in the bucket
    pub replicas: usize,            // leader: copies that commit a write (1: the bucket's alone)
    auto: bool,                     // leader: `--ack auto`: the copies count only once two followers do (`need`)
    acks: Mutex<(BTreeMap<String, (u64, u64)>, Vec<String>)>, // leader: follower -> the run of changes it holds; the members whose copies count
    acked: watch::Sender<()>,       // leader: an ack arrived
    pending: Mutex<BTreeMap<u64, Arc<Delta>>>, // follower: changes streamed but not yet committed
    feed: broadcast::Sender<Frame>, // leader: the commit stream
    recent: Recent, // leader: its last RECENT (and their bytes), for (re)connecting followers
    last_n: Arc<AtomicU64>, // the lake's "n" (next segment) after the latest commit written / streamed to us
    // Every commit also writes "c", its number. Follower: the leader's streamed changes (None =
    // deleted), each with its commit number, are laid over our own view of the catalog, which is
    // a few seconds behind. A read uses them only if our view isn't ahead of the stream (else
    // they could be older than what the view has).
    pub overlay: Mutex<Overlay>,
    view: (AtomicU64, AtomicU64), // our own view's "c" and the "n" it had at or before that "c"
    pruned: AtomicU64,            // streamed changes up to this commit were dropped (the view has them)
    pins: Mutex<BTreeMap<u64, usize>>, // scans in progress, by the view "c" they started from
    streamed: AtomicU64,          // the last commit streamed to us; with the view: the whole lake
    gap: AtomicU64,               // commits up to this one never arrived, and our view hasn't them yet: reads stay where the stream was (0: none; `apply`)
    hold: AtomicU64,              // the last gap our view passed: what is streamed lies over a view from there on
    follows: AtomicBool,          // follower / read-only node that gets the commit stream, or follows its store's log (`follow`)
    pub mirror: AtomicBool,           // the overlay holds the whole catalog (but inline data): read only it
    loud: AtomicU64,              // the last commit a remembered answer may depend on (`quiet`, `version`)
    rights: AtomicU64,            // the last commit that changed who may do what (`moves_rights`, `rights_version`)
    rights_moved: watch::Sender<u64>, // `rights` as told once its commit is readable (`rights_changed`, `told_rights`)
    marks: Option<&'static crate::records::Rights>, // the prefixes that do, as the registry has them: read once, here
    metas: Arc<ParsedCell<TableMeta>>, // tables' entries as parsed (`parsed`)
    segs: Arc<ParsedCell<Segment>>,    // log segments' entries as parsed (`segments`)
    pub frozen: AtomicBool,       // a backup (ADR-070): written only by its runs (`frozen::may_write`)
    pub(crate) made_at: AtomicU32, // a lake this process made: the format it starts at (`format::first`), which its stamp may not say yet (`Minting::may`)
    kept: AtomicBool,             // leader: each write keeps its catalog hooks' records (`keep_records`)
    whole: AtomicBool,            // and they are whole and durable, so a reader may take them for the entries (`records_kept`)
    closing: AtomicBool,          // its own node's stop closes it (`Lake::leave`, `close`): an error from it is no fence
    staged: AtomicBool,           // a program of one statement: its commits are answered as the store takes them (`answer_staged`)
    life: Life,                   // what a fence restarts: its lake's (`fatal`)
    metrics: Arc<crate::metrics::Metrics>, // its node's, which count its records read and written
    tasks: crate::spawns::Tasks,  // its node's: a write whose asker goes away is gone on with there (`ordered`)
    stages: Arc<Stages>,          // where its commits spend their time, with `PONDRA_TRACE_COMMIT` (`stage`)
    written: Mutex<Vec<(&'static str, Instant, std::collections::HashSet<String>)>>, // each round that follows the tables committed (`written`): its last read of them all, and the ones since
    pub touched: Mutex<Touched>,      // which commit last changed each table, and what else a read may see (`seen`, `still`)
}

/// Which commit last changed each table, its entry (`t/…`) or its rows (the log's segments), and the last that changed
/// anything else a read may see (`rest`): what a remembered answer or a point plan is kept by (`Catalog::seen`,
/// sqlp1205/R1). Tables written since the node started only (one never written since reads as 0). A staged table's name
/// (`sys::staged`: a replace's, or a transaction's CREATE TABLE … AS) is forgotten once a commit deletes its entry and puts
/// none back (`forget`, `staged_gone`): a staged name is never in a kept answer, so no answer compares its number, and it
/// is the part that would otherwise grow without end. A user's table is never forgotten: a missing name reads as 0 (the
/// number of a table not written since the node started), so forgetting `t` could make a kept `SELECT … FROM t` hold again
/// after `t` is dropped and made anew, where now its later commit makes the answer stale.
/// Also where each table's rows lie in the log (`log`, `Catalog::segments_naming`): the last segment naming it, of those this node
/// saw commit by commit or found in its catalog read whole (`log_from`).
#[derive(Default)]
pub struct Touched {
    rest: u64,
    tables: HashMap<String, (u64, u64, u64)>, // (entry, rows, the last log segment naming it)
    /// Every log segment after `.0` up to `.1` was noted with the tables it names (`note`, `log_from`), and none after `.0` before:
    /// its number is a table's third only where it names that table. None where some weren't (before the node read its
    /// catalog whole, after commits that never arrived, a segment's entry it couldn't read).
    log: Option<(u64, u64)>,
    /// A commit noted since the last `log_from` put a segment that couldn't be read: the next `log_from` can't count on the
    /// segments streamed before it as noted.
    unread: bool,
}

impl Touched {
    /// Notes commit `id`: `t` as `tables_changed` says it (None: anything else changed). A quiet commit (`quiet`: no read sees
    /// it, a round's marks moved and segments let go) changes the entries it puts and nothing a read sees: no rows, no `rest`.
    /// `segs`: the log segments it puts and the tables each names (`segments_in`; None: one couldn't be read).
    fn note(&mut self, id: u64, t: Option<BTreeMap<String, bool>>, quiet: bool, segs: Option<&[(u64, Vec<String>)]>) {
        match segs {
            None => (self.log, self.unread) = (None, true),
            Some(segs) => self.named(segs),
        }
        match t {
            None if quiet => {}
            None => self.rest = self.rest.max(id),
            Some(t) => {
                for (name, entry) in t {
                    let e = self.tables.entry(name).or_default();
                    if !quiet {
                        e.1 = e.1.max(id);
                    }
                    if entry {
                        e.0 = e.0.max(id);
                    }
                }
            }
        }
    }

    /// Notes commits up to `id` as ones that may have changed anything (ones that never arrived, a snapshot read whole).
    /// Their segments weren't noted either: `log` is unknown until `log_from`.
    pub fn all(&mut self, id: u64) {
        self.rest = self.rest.max(id);
        self.log = None;
    }

    /// Notes the catalog read whole, with every log segment at or below `n` in it (`last_segment`) or streamed before it
    /// (`note`): the ones after it are noted as they commit (`log`). `segs`: the segments it holds, each with the tables it
    /// names (`segments_in`), noted too, so a table's first read after a start or a seed reads its own segments, not every
    /// one since its mark. Where one of those couldn't be read (None), or one streamed before it (`unread`), the segments at
    /// or below `n` stay unknown: each read reads them.
    fn log_from(&mut self, n: u64, segs: Option<&[(u64, Vec<String>)]>) {
        let whole = segs.is_some() && !std::mem::take(&mut self.unread);
        self.log = Some((if whole { 0 } else { n }, n));
        self.named(segs.unwrap_or_default());
    }

    /// Notes log segments `segs` with the tables each names: each table's last, and the newest noted (`log`).
    fn named(&mut self, segs: &[(u64, Vec<String>)]) {
        for (n, names) in segs {
            for name in names {
                let e = self.tables.entry(name.clone()).or_default();
                e.2 = e.2.max(*n);
            }
            if let Some((_, noted)) = &mut self.log {
                *noted = (*noted).max(*n);
            }
        }
    }

    /// Forgets the staged tables `names` (`staged_gone`): a later read of one counts as never written.
    fn forget(&mut self, names: Vec<String>) {
        for n in names {
            self.tables.remove(&n);
        }
    }
}

/// The log's next segment number (the lake's "n") that a commit's `puts` say, if they say one.
fn next_in(puts: &[(String, Bytes)]) -> Option<u64> { puts.iter().find(|(k, _)| k == "n").and_then(|(_, v)| serde_json::from_slice(v).ok()) }

/// The staged tables (`sys::staged_for`) commit `d` deletes and puts none back: a replace's old one, or a transaction's
/// staged table once it is renamed to its name (`Touched::forget`).
fn staged_gone(d: &Delta) -> Vec<String> {
    let put = |n: &str| d.puts.iter().any(|(k, _)| k.strip_prefix("t/") == Some(n));
    d.deletes.iter().filter_map(|k| k.strip_prefix("t/")).filter(|n| crate::text::staged_for(n).is_some() && !put(n)).map(str::to_string).collect()
}

/// What `Catalog::get_many` read: each key's record, the commit they are as of, and the log's end as of that commit, where the whole
/// catalog is in memory. A statement reads its tables' rows up to that end: a commit may add rows to one table's files and to another's
/// log (a load, and the view kept over its table), so an end read apart from the entries showed the one without the other.
pub struct Records {
    pub found: Vec<Option<Bytes>>,
    pub at: u64,
    pub end: Option<u64>,
}

/// Which part of a table a kept answer or plan reads: its rows (the log's segments), or only its entry (`t/…`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Rows,
    Entries,
}

/// The last commits that changed what a kept answer or plan reads (`Catalog::seen`): `rest`, and each table's number for `part`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seen {
    rest: u64,
    part: Part,
    tables: Vec<(String, u64)>,
}

/// What a kept answer or plan is kept by: the catalog's version, as before (`At`: still the rule where what it read isn't
/// known), or the last commits that changed what it read (`Seen`, sqlp1205/R1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeptBy {
    At(u64),
    Seen(Seen),
}

impl KeptBy {
    /// Whether it still holds, with the catalog at version `now` (`Catalog::version`).
    pub fn holds(&self, cat: &Catalog, now: u64) -> bool {
        match self {
            KeptBy::At(v) => *v == now,
            KeptBy::Seen(s) => cat.still(s),
        }
    }
}

/// A scan in progress: the streamed changes it may still lay over its (older) view stay.
struct Pin<'a>(&'a Catalog, u64);

impl Drop for Pin<'_> {
    fn drop(&mut self) {
        let mut pins = self.0.pins.lock().unwrap();
        if let Some(n) = pins.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                pins.remove(&self.1);
            }
        }
    }
}

type Recent = Arc<Mutex<(VecDeque<(Instant, Frame)>, usize)>>;

/// The old values one write reads in its order, by key (`Catalog::old`): its stamps, its ids and its hooks share one read.
type Olds = HashMap<String, Option<Bytes>>;

/// The key every kind's entry keeps its lasting id under (`TableMeta::object_id`, `Catalog::identified`): new with the
/// governance design's seam (`id` is taken: a share's Delta Sharing id, a view's filling's).
pub const OBJECT_ID: &str = "object_id";

/// An object's lasting id, as its kind's entry keeps it (`OBJECT_ID`): the catalog's write gives it (`Catalog::identified`),
/// and an entry read and written again, moved by a rename or brought back by UNDROP, carries it. Equal to any other, as it
/// is no part of what the object is: a definition sent again is the one there, whatever ids the two hold.
#[derive(Serialize, Deserialize, Clone, Default, Debug)]
#[serde(transparent)]
pub struct ObjectId(pub String);

impl PartialEq for ObjectId {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for ObjectId {}

impl ObjectId {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// The lasting id an entry's JSON carries (`OBJECT_ID`), found without a parse (`top_str`).
pub fn carried_id(raw: &[u8]) -> Option<&str> { top_str(raw, OBJECT_ID) }

/// The text `key` holds in `raw`, a JSON object (an entry's), found without a parse: its own key, at its top level. A map
/// inside it may hold a key of the name (a merge table's rule or a column's default, by column), and a string may hold the
/// text, escaped, so the walk counts the depth and steps over strings. None for an empty text, or one that holds an
/// escape (an id or a table's marks, a uuid, holds none).
pub fn top_str<'a>(raw: &'a [u8], key: &str) -> Option<&'a str> {
    let at = format!("\"{key}\":\"");
    let (mut depth, mut i) = (0usize, 0);
    while i < raw.len() {
        match raw[i] {
            b'"' if depth == 1 && raw[i..].starts_with(at.as_bytes()) => {
                let start = i + at.len();
                let len = raw[start..].iter().position(|&b| b == b'"')?;
                let text = &raw[start..start + len];
                if text.contains(&b'\\') {
                    return None;
                }
                return std::str::from_utf8(text).ok().filter(|t| !t.is_empty());
            }
            b'"' => {
                i += 1;
                while i < raw.len() && raw[i] != b'"' {
                    i += if raw[i] == b'\\' { 2 } else { 1 };
                }
            }
            b'{' | b'[' => depth += 1,
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
        i += 1;
    }
    None
}

/// The lasting ids one write's entries carry (`kept_id`, `minted`): its puts of the registry's kinds, read once, when the first entry
/// put with none needs them, and each id given since, so no two entries of a write get one id. Most writes read none: an
/// entry written again carries its own.
#[derive(Default)]
struct Carried(Option<HashSet<String>>);

impl Carried {
    fn of(&mut self, puts: &[(String, Bytes)]) -> &mut HashSet<String> {
        self.0.get_or_insert_with(|| puts.iter().filter(|(k, _)| kind_entry(k)).filter_map(|(_, v)| carried_id(v)).map(str::to_string).collect())
    }
}

/// Is `key` an entry of one of the registry's kinds (`Kind::prefix`), an extension's among them?
fn kind_entry(key: &str) -> bool {
    crate::registry::get().find::<crate::kinds::Kinds>().is_some_and(|kinds| kinds.0.iter().any(|k| key.starts_with(k.prefix)))
}

/// Whether a write may mint a new lasting id (`format::OBJECT_IDS`): read from the lake the first time a write needs one, and
/// given already where `Catalog::write` read the format (a table's entry put), so a write that needs none reads none. A lake
/// this process made mints from its first write (`Catalog::at_least`), as `format::fixed` keeps a list's size: no release
/// before has read it, and its stamp comes a moment after a program's or a page's first CREATE may.
struct Minting(Option<bool>);

impl Minting {
    async fn may(&mut self, cat: &Catalog) -> Result<bool> {
        if let Some(may) = self.0 {
            return Ok(may);
        }
        let may = cat.at_least(crate::format::of(cat).await?.format) >= crate::format::OBJECT_IDS;
        self.0 = Some(may);
        Ok(may)
    }
}

/// The lasting id of an entry `puts` put with none (`Catalog::identified`, `stamped`), where it keeps one: its old value's,
/// unless another entry of the same write carries that one (`Carried`: the old one moved there, a rename, and this is a new
/// object of the name); else `seed` (a table's `marks`, the same id at any format, so an older node's drop of it changes none).
/// None when neither gives one: `minted` then gives a new one, at `format::OBJECT_IDS` only. The others are read only here,
/// once a write, for an entry put with none: one that moves, or is written again, carries its own.
fn kept_id(old: Option<&[u8]>, puts: &[(String, Bytes)], carried: &mut Carried, seed: Option<&str>) -> Option<String> {
    let carried = carried.of(puts);
    let id = match old.and_then(carried_id).filter(|id| !carried.contains(*id)) {
        Some(id) => id.to_string(),
        None => seed.filter(|s| !s.is_empty() && !carried.contains(*s))?.to_string(),
    };
    carried.insert(id.clone());
    Some(id)
}

/// A new lasting id (`kept_id` gave none), once the lake is at `format::OBJECT_IDS` (`Minting::may`); else None, and the entry
/// keeps none, as it came.
async fn minted(minting: &mut Minting, cat: &Catalog, puts: &[(String, Bytes)], carried: &mut Carried) -> Result<Option<String>> {
    if !minting.may(cat).await? {
        return Ok(None);
    }
    let id = uuid::Uuid::new_v4().simple().to_string();
    carried.of(puts).insert(id.clone());
    Ok(Some(id))
}

/// `raw`, a JSON object, with `"object_id": id` put last: the rest as it was written, so the entry still begins with its
/// first key (a table's: `table_shape`).
fn with_id(raw: &[u8], id: &str) -> Vec<u8> {
    let close = raw.iter().rposition(|&b| b == b'}').unwrap_or(raw.len());
    let open = raw.iter().position(|&b| b == b'{').map_or(0, |o| o + 1).min(close);
    let empty = raw[open..close].iter().all(u8::is_ascii_whitespace);
    let mut out = Vec::with_capacity(raw.len() + id.len() + 16);
    out.extend_from_slice(&raw[..close]);
    out.extend_from_slice(format!("{}\"{OBJECT_ID}\":\"{id}\"", if empty { "" } else { "," }).as_bytes());
    out.extend_from_slice(&raw[close..]);
    out
}
type Write = (Arc<dyn Written>, Arc<Delta>, oneshot::Sender<()>, Instant); // (when it was handed to `commits`: `Catalog::stage`)

/// One committed catalog write.
#[derive(Clone)]
pub struct Delta {
    pub id: u64, // the commit number, "c"
    pub puts: Vec<(String, Bytes)>,
    pub deletes: Vec<String>,
}

impl Delta {
    fn bytes(&self) -> usize { self.puts.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() + self.deletes.iter().map(String::len).sum::<usize>() }

    /// The same change with only the puts and deletes `keep` names. The id stays, so a stream that filters
    /// its changes shows no gap (`peers::feed`, `objects::readable`).
    pub fn only(&self, keep: impl Fn(&str) -> bool) -> Delta {
        Delta { id: self.id, puts: self.puts.iter().filter(|(k, _)| keep(k)).cloned().collect(), deletes: self.deletes.iter().filter(|k| keep(k)).cloned().collect() }
    }
}

/// What a commit touches, as `Catalog::lay` notes it: its tables (`tables_changed`) and its log segments (`segments_in`).
/// Read before the overlay's lock, which no reader then waits on for it.
struct Found {
    tables: Option<BTreeMap<String, bool>>,
    segs: Option<Vec<(u64, Vec<String>)>>,
}

impl Found {
    fn of(d: &Delta) -> Found {
        let segs = segments_in(d.puts.iter().map(|(k, v)| (k, v)));
        Found { tables: tables_changed(d, segs.as_deref()), segs }
    }
}

/// A commit's key that says nothing a read sees changed (retention's marks: `tier::expire`).
pub const QUIET: &str = "quiet";

/// Does a commit change who may do what? It does when it puts or deletes a key a principal is made from, which its owner
/// marks as it registers its prefix (`records::Rights`): this floor names none of them. The rights version moves then
/// (`Catalog::rights_version`). `marks` are the registry's, which the catalog reads once, as it is made: the registry
/// never changes once built, so a commit checks a short list and never looks in the registry.
pub fn moves_rights(marks: Option<&crate::records::Rights>, d: &Delta) -> bool {
    marks.is_some_and(|m| d.puts.iter().map(|(k, _)| k).chain(&d.deletes).any(|k| m.moves(k)))
}

/// The node's own records, which its writer appends (`history::writer`) and no remembered answer
/// reads (`App::remembers`): the statements' history and the audit log, and the monitors' sweep's rows (`monitors.rs`).
const RECORDS: [&str; 3] = [crate::records::HISTORY, crate::records::AUDIT, crate::records::MONITORS];

/// A commit no remembered answer depends on (`Catalog::version`): only the records' rows, their
/// producers' progress and their tables' entries (`history.rs`, every second on every node; the
/// audit log 50 ms after a DDL statement or a refusal), the lake's own keys (`users::KEYS`, written
/// beside serving when the lake is made, and again when sealed), retention letting segments go and
/// marked `QUIET`, or numbers taken (sequences' and row ids' blocks, a bulk write's commit:
/// `log::commit`, marked too). Counting them, every remembered answer was forgotten every second on
/// a lake nobody wrote to, again 50 ms after each `CREATE TABLE`, and once just after a new lake served.
/// Producers' expiries and the old marks' pass (`log::EXPIRY`), and the marks they delete (`p/`), count
/// neither way: a commit is as quiet as it is without them. So do the catalog hooks' records (`CatalogHook`), which
/// follow their entries (the audit log's table made puts its folder's), and a commit of records alone is quiet
/// (`keep_records` at a leader's start): no answer reads them.
fn quiet(d: &Delta) -> bool {
    let hooks = catalog_hooks();
    let record = |k: &str| hooks.iter().any(|h| k.starts_with(h.records));
    if d.puts.iter().any(|(k, _)| record(k)) || d.deletes.iter().any(|k| record(k)) {
        let rest = Delta { id: d.id, puts: d.puts.iter().filter(|(k, _)| !record(k)).cloned().collect(), deletes: d.deletes.iter().filter(|k| !record(k)).cloned().collect() };
        return (rest.deletes.is_empty() && rest.puts.iter().all(|(k, _)| k == "c")) || quiet(&rest);
    }
    let hex = |id: &str| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit());
    let expiry = |k: &str| k.starts_with(crate::log::EXPIRY);
    let unread = |k: &str| {
        k == crate::records::LAKE_KEYS
            || RECORDS.iter().any(|t| k.strip_prefix("t/") == Some(t) || k.strip_prefix("p/").and_then(|p| p.strip_prefix(t.trim_start_matches("pondra$"))).and_then(|p| p.strip_prefix('-')).is_some_and(hex))
    };
    let marked = d.puts.iter().any(|(k, _)| k == QUIET);
    let only = |s: &Segment| s.files.is_empty() && s.parts.keys().all(|t| RECORDS.contains(&t.as_str()));
    d.deletes.iter().all(|k| k.starts_with("s/") || k.starts_with("d/") || k.starts_with("p/") || expiry(k))
        && (marked || d.puts.iter().any(|(k, _)| unread(k)))
        && d.puts.iter().all(|(k, v)| {
            matches!(k.as_str(), "c" | "n" | "b" | QUIET) || k.starts_with("d/") || unread(k) || expiry(k) || (marked && (k.starts_with("t/") || k.starts_with("sq/")))
                || (k.starts_with("s/") && serde_json::from_slice::<Segment>(v).is_ok_and(|s| only(&s)))
        })
}

/// The log segments among `kv` (a commit's puts, or a catalog read whole), by number, each with the tables it names (its
/// rows', its files'); None where an entry isn't one. Read once a commit, for `tables_changed` and `Touched::note`, and once
/// a catalog read whole, for `Touched::log_from`.
fn segments_in<'a>(kv: impl IntoIterator<Item = (&'a String, &'a Bytes)>) -> Option<Vec<(u64, Vec<String>)>> {
    #[derive(Deserialize)]
    struct Names {
        #[serde(default)]
        parts: BTreeMap<String, serde::de::IgnoredAny>,
        #[serde(default)]
        files: BTreeMap<String, serde::de::IgnoredAny>,
    }
    let mut out = vec![];
    for (k, v) in kv.into_iter().filter(|(k, _)| k.starts_with("s/")) {
        let s: Names = serde_json::from_slice(v).ok()?;
        out.push((k[2..].parse().ok()?, s.parts.into_keys().chain(s.files.into_keys()).collect()));
    }
    Some(out)
}

/// The log segments' entries of a catalog read whole (`writer`, `seed`), oldest first: `last_segment`, `segments_in`.
fn segments_of(all: &BTreeMap<String, Bytes>) -> std::collections::btree_map::Range<'_, String, Bytes> {
    use std::ops::Bound::{Excluded, Included};
    all.range::<str, _>((Included("s/"), Excluded("s0")))
}

/// The newest log segment in a catalog read whole (`writer`, `seed`): its last `s/` key's number, or its "n" (the next
/// segment's number) less one where that is newer: `Touched::log_from`.
pub fn last_segment(all: &BTreeMap<String, Bytes>, n: u64) -> u64 {
    let last = segments_of(all).next_back().and_then(|(k, _)| k[2..].parse().ok());
    last.unwrap_or(0).max(n.saturating_sub(1))
}

/// The tables `d` changes, each true where its entry changed (else only its rows: a segment of the log naming it, of
/// `segs`, `segments_in`'s); None where it changes anything else a read may see (a view, a grant, a function, a
/// setting…): `Touched`. A table kept under another's name (`x$deleted`, the rows a DELETE took from `x`) changes that
/// one's rows too.
fn tables_changed(d: &Delta, segs: Option<&[(u64, Vec<String>)]>) -> Option<BTreeMap<String, bool>> {
    let hooks = catalog_hooks();
    // (what no read sees, or what its own key says: the numbers taken, a producer's progress, a sequence's state (only
    // `nextval`, never remembered, and the system lists), retention's expiries, a catalog hook's records, and COPY INTO's
    // load records (`ld/`: read by COPY INTO and `pondra.loads`, which no kept answer reads: `copy::PREFIXES`))
    let neutral = |k: &str| {
        matches!(k, "c" | "n" | "b" | QUIET) || ["d/", "p/", "sq/", "ld/"].iter().any(|p| k.starts_with(p)) || k.starts_with(crate::log::EXPIRY) || hooks.iter().any(|h| k.starts_with(h.records))
    };
    let mut out: BTreeMap<String, bool> = BTreeMap::new();
    for (k, _) in &d.puts {
        if neutral(k) {
            continue;
        }
        if let Some(t) = k.strip_prefix("t/") {
            out.insert(t.to_string(), true);
        } else if !k.starts_with("s/") {
            return None;
        }
    }
    for n in segs?.iter().flat_map(|(_, names)| names) {
        out.entry(n.clone()).or_insert(false); // (its rows; an entry already true stays so)
    }
    for k in &d.deletes {
        if neutral(k) || k.starts_with("s/") {
            continue; // (tier.rs drops segments only below every table's `tiered`)
        }
        out.insert(k.strip_prefix("t/")?.to_string(), true);
    }
    let owners: Vec<String> = out.keys().filter_map(|n| n.split_once('$').map(|(a, _)| a.to_string())).collect();
    for a in owners {
        out.entry(a).or_insert(false); // (a kept under another's name: that one's rows change too)
    }
    Some(out)
}

/// What the leader streams to the other nodes (`GET /cluster/log`), in order.
#[derive(Clone)]
pub enum Frame {
    /// First on every connection: the leader's term, and whether commits are replicated
    /// (followers then keep each change on disk and acknowledge it; see `replica.rs`).
    Start { term: u64, replicated: bool },
    /// A write, in order. It takes effect with the `Committed` notice that covers it.
    Change(Arc<Delta>),
    /// Every change up to here is committed: apply it.
    Committed(u64),
    /// … and is in the bucket: a follower no longer needs its copy.
    Durable(u64),
    /// The newest form of the catalog's store in the bucket (SlateDB's manifest: `Kv::published`), only to a follower that
    /// asks for it (`/cluster/log?published`; an older one doesn't know the frame): its reader then asks the bucket for
    /// nothing newer (`Kv::heard`).
    Published(u64),
}

impl Frame {
    /// Wire format: u32 length | u8 kind | body. A change's body: u64 id | puts: u32 count,
    /// (key, value)* | deletes: u32 count, key*; every key and value is a u32 length and bytes.
    pub fn encode(&self) -> Bytes {
        let mut b = vec![0u8; 4];
        let field = |b: &mut Vec<u8>, x: &[u8]| {
            b.extend((x.len() as u32).to_le_bytes());
            b.extend(x);
        };
        match self {
            Frame::Start { term, replicated } => {
                b.push(0);
                b.extend(term.to_le_bytes());
                b.push(*replicated as u8);
            }
            Frame::Change(d) => {
                b.push(1);
                b.extend(d.id.to_le_bytes());
                b.extend((d.puts.len() as u32).to_le_bytes());
                for (k, v) in &d.puts {
                    field(&mut b, k.as_bytes());
                    field(&mut b, v);
                }
                b.extend((d.deletes.len() as u32).to_le_bytes());
                for k in &d.deletes {
                    field(&mut b, k.as_bytes());
                }
            }
            Frame::Committed(id) => (b.push(2), b.extend(id.to_le_bytes())).1,
            Frame::Durable(id) => (b.push(3), b.extend(id.to_le_bytes())).1,
            Frame::Published(id) => (b.push(4), b.extend(id.to_le_bytes())).1,
        }
        let n = (b.len() - 4) as u32;
        b[..4].copy_from_slice(&n.to_le_bytes());
        b.into()
    }

    /// Take one whole frame off the front of `buf`, if it has one.
    pub fn take(buf: &mut bytes::BytesMut) -> Result<Option<Frame>> {
        if buf.len() < 4 || buf.len() < 4 + u32::from_le_bytes(buf[..4].try_into()?) as usize {
            return Ok(None);
        }
        let n = u32::from_le_bytes(buf[..4].try_into()?) as usize;
        let mut f = buf.split_to(4 + n).freeze().slice(4..);
        let u64_ = |f: &mut Bytes| -> Result<u64> { Ok(u64::from_le_bytes(next(f, 8)?[..].try_into()?)) };
        Ok(Some(match next(&mut f, 1)?[0] {
            0 => Frame::Start { term: u64_(&mut f)?, replicated: next(&mut f, 1)?[0] == 1 },
            1 => {
                let id = u64_(&mut f)?;
                let puts = (0..count(&mut f)?).map(|_| Ok((String::from_utf8(field(&mut f)?.to_vec())?, field(&mut f)?))).collect::<Result<_>>()?;
                let deletes = (0..count(&mut f)?).map(|_| Ok(String::from_utf8(field(&mut f)?.to_vec())?)).collect::<Result<_>>()?;
                Frame::Change(Arc::new(Delta { id, puts, deletes }))
            }
            2 => Frame::Committed(u64_(&mut f)?),
            3 => Frame::Durable(u64_(&mut f)?),
            4 => Frame::Published(u64_(&mut f)?),
            k => bail!("unknown frame kind {k}"),
        }))
    }
}

fn next(f: &mut Bytes, n: usize) -> Result<Bytes> {
    anyhow::ensure!(f.len() >= n, "truncated frame");
    Ok(f.split_to(n))
}
fn count(f: &mut Bytes) -> Result<u32> { Ok(u32::from_le_bytes(next(f, 4)?[..].try_into()?)) }
fn field(f: &mut Bytes) -> Result<Bytes> {
    let n = count(f)? as usize;
    next(f, n)
}

/// A start's line (`NodeState::trace`), timed from `since`: the catalog's open times its own steps.
pub fn trace_since(what: &str, since: Instant) {
    if crate::env::is_set("PONDRA_TRACE_START") {
        eprintln!("start: {what} {:.2} s", since.elapsed().as_secs_f64());
    }
}

/// DataFusion's caches of Parquet footers and of files' statistics (`Lake::kept`).
type Footers = datafusion::execution::cache::default_cache::DefaultCache<object_store_df::path::Path, datafusion::execution::cache::cache_manager::CachedFileMetadataEntry>;
type FileStatistics = datafusion::execution::cache::default_cache::DefaultCache<datafusion::execution::cache::TableScopedPath, datafusion::execution::cache::cache_manager::CachedFileMetadata>;

/// A catalog let go stops what its store runs for it: a reader's polling, a writer's flushing and its
/// upkeep. SlateDB's tasks outlive its handles, so a lake opened for a moment (a branch's base, a
/// lake detached, a node stopped in a host's process) went on reading its manifest four times a
/// second for the life of the process. (`close` does the same and waits for it: `Node::stop`.)
impl Drop for Catalog {
    fn drop(&mut self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return; // (no runtime: it ended, and SlateDB's tasks with it)
        }
        let kv = self.kv.clone();
        crate::spawns::untracked(async move {
            let _ = kv.close().await; // (a close, which a node's stop must not cut: it ends by itself)
        });
    }
}

impl Catalog {
    /// The catalog as its leader opens it, on `kv` (the leader's store, `kv::writer`). `since`: when its
    /// opening began, for `PONDRA_TRACE_START`.
    async fn writer(kv: Arc<dyn Kv>, since: Instant, node: &NodeState) -> Result<Self> {
        let mut cat = Self::new(kv, node);
        if traced_commits() {
            Stages::sample_lag(Arc::downgrade(&cat.stages), node); // (a leader's commits are what it times)
        }
        (cat.replicas, cat.auto) = match crate::replica::Ack::given(node) {
            crate::replica::Ack::Durable => (1, false),
            crate::replica::Ack::Replicated { copies } => (copies, false),
            crate::replica::Ack::Auto { copies } => (copies, true),
        };
        cat.last_n.store(cat.get::<u64>("n").await?.unwrap_or(1), Relaxed);
        let c = cat.get::<u64>("c").await?.unwrap_or(0);
        *cat.order.lock().await = c + 1;
        let (tx, rx) = mpsc::unbounded_channel();
        (cat.writes, *cat.unstarted.get_mut().unwrap()) = (Some(tx), Some(rx));
        cat.committed.store(c, Relaxed);
        cat.durable.send_replace(c);
        // (what we inherited, replayed from the WAL, reaches every node's view at the first
        // checkpoint: right after the node serves, `main.rs`)
        // The leader too reads the catalog from memory: everything committed, nothing in flight.
        let life = cat.life.clone();
        let mut all = cat.kv.scan_whole(b"".to_vec()..b"d/".to_vec()).await.map_err(|e| fatal(e, &*life))?;
        all.extend(cat.kv.scan_whole(b"d0".to_vec()..vec![0xff]).await.map_err(|e| fatal(e, &*life))?);
        trace_since("the catalog in memory", since);
        let (last, segs) = (last_segment(&all, cat.last_n.load(Relaxed)), segments_in(segments_of(&all)));
        let overlay = cat.overlay.get_mut().unwrap();
        for (k, v) in all {
            overlay.set(k, (c, Some(v)));
        }
        cat.streamed.store(c, Relaxed);
        cat.loud.store(c, Relaxed);
        cat.touched.get_mut().unwrap().all(c); // (what changed before it: not told apart)
        cat.touched.get_mut().unwrap().log_from(last, segs.as_deref()); // (every segment is in `all`)
        cat.rights.store(c, Relaxed);
        cat.told_rights();
        cat.mirror.store(true, Relaxed);
        Ok(cat)
    }

    /// The catalog as a follower or a reader opens it, on `kv` (`kv::reader`): a streamed one follows its store's log (`follow`).
    async fn reader(kv: Arc<dyn Kv>, streamed: bool, node: &NodeState) -> Result<Self> {
        let cat = Self::new(kv, node);
        if streamed && cat.follow().await? {
            return Ok(cat);
        }
        cat.follows.store(streamed, Relaxed);
        cat.refresh().await?; // (one try at the in-memory catalog before serving; later refreshes retry)
        Ok(cat)
    }

    /// Follows the store's log from here, as a streamed follower does: true, with the catalog seeded from its view (`refresh`), where
    /// the store moves on by itself (`Kv::poll`). False, and nothing done, where it can't (the caller reads as it did).
    pub async fn follow(&self) -> Result<bool> {
        if !self.kv.poll(FOLLOWER_POLL) {
            return Ok(false);
        }
        self.follows.store(true, Relaxed);
        self.refresh().await?;
        Ok(true)
    }

    /// A reader, or why there can't be one: SlateDB tries again for as long as the bucket says no,
    /// so a bucket that isn't there, or that refuses the credentials, left `pondra sql` waiting
    /// for ever. When opening takes a while, a listing (after the store's own retries) says
    /// whether there is a catalog to wait for. `reader_open` is the reader's opening: this waits
    /// for it, and for the catalog's first view of the bucket, under the one timeout.
    async fn opened(store: Store, streamed: bool, reader_open: impl std::future::Future<Output = Result<Arc<dyn Kv>, kv::Error>>, node: &NodeState) -> Result<Self> {
        let open = async { Self::reader(reader_open.await?, streamed, node).await };
        tokio::pin!(open);
        if let Ok(cat) = tokio::time::timeout(Duration::from_secs(3), &mut open).await {
            return cat;
        }
        match futures::StreamExt::next(&mut store.list(Some(&object_store::path::Path::from("catalog/manifest")))).await {
            Some(Err(e)) => Err(anyhow::Error::new(e).context("the lake's bucket")),
            Some(Ok(_)) => open.await, // (a catalog, slow to open)
            None => bail!("no catalog"), // (the caller says what to do)
        }
    }

    fn new(kv: Arc<dyn Kv>, node: &NodeState) -> Self {
        let life = node.life.clone();
        let (feed, order, sent, left) = (broadcast::channel(4096).0, Arc::new(tokio::sync::Mutex::new(1)), Default::default(), Default::default());
        let (last_n, view, pruned, pins, streamed, gap, hold, mirror, flushed, committed, loud, rights) = Default::default();
        let (durable, acked, acks, pending, unstarted) = (watch::Sender::new(0), watch::Sender::new(()), Default::default(), Default::default(), Default::default());
        Catalog { kv, order, sent, left, drafts: Default::default(), tasks: node.tasks.clone(), flushed, flushed_at: Mutex::new(Instant::now()), snapshotted: Mutex::new(Snapshotted { last: None, tried: Instant::now(), wait: SNAPSHOT_WAIT }), along: Default::default(), writes: None, unstarted, committed, durable, replicas: 1, auto: false, acks, acked, pending, feed, recent: Default::default(), last_n, overlay: Default::default(), view, pruned, pins, streamed, gap, hold, follows: Default::default(), mirror, loud, rights, rights_moved: watch::Sender::new(0), marks: crate::registry::get().find::<crate::records::Rights>(), metas: Arc::new(ParsedCell(Mutex::new(Parsed::new(PARSED_COUNT, PARSED_BYTES, |_, raw| raw)))), segs: Arc::new(ParsedCell(Mutex::new(Parsed::new(SEGMENTS_COUNT, SEGMENTS_BYTES, segment_charge)))), frozen: Default::default(), made_at: Default::default(), kept: Default::default(), whole: Default::default(), closing: Default::default(), staged: Default::default(), life, metrics: node.metrics.clone(), stages: Arc::new(Stages::new()), written: Default::default(), touched: Default::default() }
    }

    /// What the catalog's block caches hold, in bytes.
    /// Its store's block caches (`/metrics`' `catalog_blocks`), which keep what they hold at their own limits.
    pub fn blocks(&self) -> Arc<dyn crate::ledger::Charged> { self.kv.clone() }

    /// The entries kept parsed, tables' and log segments', as the node's line counts them (`cache_bytes{cache=
    /// "catalog_entries"}`, `"catalog_segments"`; 11-07 audit M4).
    pub fn kept_parsed(&self) -> [(&'static str, Arc<dyn crate::ledger::Charged>); 2] { [("catalog_entries", self.metas.clone() as _), ("catalog_segments", self.segs.clone() as _)] }

    /// The recent frames plus a receiver for every frame from now on: the leader's own stream, or a follower's, which
    /// holds the leader's frames as it relayed them (`relay`). Either serves `GET /cluster/log` the same way.
    /// Leader: the newest form of its catalog's store in the bucket, as it changes (`Kv::published`; None: nothing to tell).
    pub fn published(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        self.kv.published()
    }

    /// Follower: what the leader's stream says of the store's newest form (`Kv::heard`; None: the stream is down).
    pub fn heard(&self, at: Option<u64>) {
        self.kv.heard(at)
    }

    pub fn subscribe(&self) -> (Vec<Frame>, broadcast::Receiver<Frame>) {
        let rx = self.feed.subscribe();
        (self.recent.lock().unwrap().0.iter().map(|(_, f)| f.clone()).collect(), rx)
    }

    /// Follower: relay a frame of the leader's stream as it came (`members::follow`, with `resend`), so the pages that
    /// follow this node get it from `subscribe`, as the leader's followers get its own. A new term's `Start` says whether
    /// this node's own commits are replicated, as its feed's first `Start` does, never the leader's.
    pub(crate) fn relay(&self, f: Frame) {
        self.send(match f {
            Frame::Start { term, .. } => Frame::Start { term, replicated: self.replicas > 1 },
            f => f,
        });
    }

    /// Inline data (`d/`) that one of the last 64 commits wrote: it never changes, so the frame's copy is always good.
    fn recent_inline(&self, key: &str) -> Option<Bytes> {
        let r = self.recent.lock().unwrap();
        let found = r.0.iter().rev().filter_map(|(_, f)| match f {
            Frame::Change(d) => Some(d),
            _ => None,
        }).take(64).find_map(|d| d.puts.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()));
        found
    }

    /// Leader: stream a frame (and keep it for followers that connect later).
    fn send(&self, f: Frame) {
        let mut r = self.recent.lock().unwrap();
        r.1 += if let Frame::Change(d) = &f { d.bytes() } else { 0 };
        r.0.push_back((Instant::now(), f.clone()));
        while r.0.len() > 1 && r.0.front().is_some_and(|(t, _)| t.elapsed() > RECENT || r.1 > RECENT_BYTES) {
            if let Some((_, Frame::Change(old))) = r.0.pop_front() {
                r.1 -= old.bytes();
            }
        }
        drop(r);
        let _ = self.feed.send(f); // no followers listening is fine
    }

    /// Leader: a follower holds every change from `first` to `upto` (replicated mode).
    pub fn ack(&self, from: &str, first: u64, upto: u64) {
        self.acks.lock().unwrap().0.insert(from.to_string(), (first, upto));
        self.acked.send_replace(());
    }

    /// Leader: the followers whose copies count towards committing (listed in the catalog as
    /// "m", so a new leader knows whom to ask for them; see `replica::recover`).
    pub fn set_members(&self, members: Vec<String>) { self.acks.lock().unwrap().1 = members; }

    /// Leader: of its live followers, those whose copies count, as "m" lists them (`replica::members`): every one; under
    /// `--ack auto` none until there are two (`need`). A lake of 2 nodes then lists none, and a leader that follows it
    /// waits for no follower's copies (`replica::recover`): a leader that ran beside one follower, then went, was waited
    /// for 20 s by the next (12-01, CI's upgrade check).
    pub fn counted(&self, live: Vec<String>) -> Vec<String> {
        match self.auto && !crate::replica::Ack::auto_replicates(live.len() + 1) {
            true => vec![],
            false => live,
        }
    }

    /// Leader: the followers' copies a commit waits for before it's acknowledged (0: the bucket's alone). `--ack auto`
    /// waits for none until two followers count: a lake of 3 or more nodes. (Waiting for the bucket is always safe, so a
    /// follower leaving mid-commit only makes that commit wait for it.)
    fn need(&self) -> usize {
        let need = self.replicas.saturating_sub(1);
        match self.auto && !crate::replica::Ack::auto_replicates(self.acks.lock().unwrap().1.len() + 1) {
            true => 0,
            false => need,
        }
    }

    /// Leader: how many members hold change `id`.
    fn holders(&self, id: u64) -> usize {
        let a = self.acks.lock().unwrap();
        a.1.iter().filter(|m| a.0.get(*m).is_some_and(|&(first, upto)| (first..=upto).contains(&id))).count()
    }

    /// A program of one statement (`on`): its commits are answered as the store takes them, and are in the bucket once somebody waits
    /// for that (`wait_durable`), which its end does before anything prints (`Node::finish`, ADR-098). So all it wrote goes in
    /// one file of the log. Off again before it answers anybody else.
    pub fn answer_staged(&self, on: bool) { self.staged.store(on, Relaxed); }

    /// The writer of a node that starts late (ADR-105), while it doesn't rule the lake yet: what a request or a statement that
    /// needs the lake led asks of it first (`Unled::leads`). None once it rules, or for any node that started with its term.
    pub fn late(&self) -> Option<Arc<crate::unled::Unled>> { self.kv.unled().filter(|u| u.lives() && !u.is_ruled()) }

    /// A leader that lives, as it starts: a file of its own is in the log before it answers anybody (ADR-098, point 5). A writer that takes no term may have looked at the lake just before this leader's claim: its file would have the same number, so one of the
    /// two is refused, and none lands unknown to a leader that answers. A store opened whole has put its fence there.
    pub async fn begin(&self) -> Result<()> {
        if self.kv.snapshot_apart() {
            self.commit(vec![], &[]).await?;
            self.wait_durable(self.committed()).await;
        }
        Ok(())
    }

    /// Leader: wait until write `id` is in the bucket.
    pub async fn wait_durable(&self, id: u64) {
        if *self.durable.borrow() < id {
            self.kv.hurry();
        }
        let _ = self.durable.subscribe().wait_for(|&d| d >= id).await;
    }

    /// Leader: the writes whose asker went away before they were committed are committed: read here, and in the bucket
    /// (`lake_lock::Left`). At once when there are none, as there nearly always are.
    pub async fn settled(&self) {
        let landed = async {
            let order = self.order.lock().await; // (one being written is sent on first)
            let sent = self.sent.load(Relaxed);
            drop(order);
            self.wait_durable(sent).await;
            true
        };
        self.left.settle(landed).await
    }

    /// Leader: the last committed write.
    pub fn committed(&self) -> u64 { self.committed.load(Relaxed) }

    /// Do this node's reads include commit `c` (its leader's `committed`)? The leader's, once it committed it; a follower's
    /// whole catalog in memory, once the stream brought it; between seeds, once our view has it, or the stream laid over the
    /// view does (`overlay_ok`). A view's mark moves at `settle`. (Commits, not log segments: a CREATE TABLE adds none.)
    pub fn holds(&self, c: u64) -> bool {
        if self.kv.is_writer() {
            return self.committed() >= c;
        }
        let _o = self.overlay.lock().unwrap(); // (under the lock: see `apply`)
        let (view, streamed) = (self.view.0.load(Relaxed), self.streamed.load(Relaxed));
        match self.mirror.load(Relaxed) {
            true => streamed >= c,
            false => view >= c || (self.overlay_ok(view) && streamed >= c),
        }
    }

    /// Lays commit `d` over what this node's reads see: the leader's own as it commits it, a follower's as it is streamed.
    ///
    /// A gap (commits before `d` that never reached this node: its stream was cut for longer than the leader's `recent`
    /// keeps, or a new leader at the same address goes on after commits this node was never told of) lays nothing: reads
    /// stay where the stream was, as while it is down, `d` and what follows wait in `past`, and all of them go in at once
    /// when our own view has the missing ones (`pass_gap`). Read from our view meanwhile, a node answered from the last
    /// flush, up to five seconds older than it had answered before (12-21, resilience's `restart`: a writer's batch 714,
    /// then 707).
    pub fn apply(&self, d: &Delta) {
        self.forget_segments(d);
        self.take(d, Found::of(d));
        self.pass_gap(); // (at once, where our view has the missing ones already)
    }

    /// `apply`: `d` laid over what this node holds, or set aside past a gap.
    fn take(&self, d: &Delta, found: Found) {
        let mut o = self.overlay.lock().unwrap();
        let (streamed, gap) = (self.streamed.load(Relaxed), self.gap.load(Relaxed));
        if d.id <= self.pruned.load(Relaxed).max(streamed) {
            return; // our own view has it, or a new term's stream sends it again: newer changes to its keys may be here already
            // (a number stands for one commit in every term: a leader that starts without commits it acknowledged says so, `replica::recover`)
        }
        let last = o.past.last().map_or(streamed.max(gap), |(p, _)| p.id); // (the last streamed one, or past a gap the last that waits)
        if d.id > last + 1 && !self.kv.is_writer() {
            // (a leader misses none of its own commits: a branch's or a restored lake's go on after its base's, `start_after`)
            o.forget_past(); // (no use past a second gap: our view has to pass both)
            self.gap.store(d.id - 1, Relaxed);
        } else if gap == 0 {
            return self.lay(&mut o, d, found);
        } else if d.id <= last {
            return; // (it waits already)
        }
        // (a bucket that takes no flush for minutes doesn't fill the memory: our view has to pass these too)
        if o.past_bytes + d.bytes() > RECENT_BYTES {
            o.forget_past();
            return self.gap.store(d.id, Relaxed);
        }
        o.past_bytes += d.bytes();
        o.past.push((d.clone(), found));
    }

    /// Our view has passed the gap in the stream (`apply`), if there is one: what this node held gives way to the view, with
    /// the changes that waited over it. In one step, so no read sees less than one before it: the view has everything the
    /// stream had brought up to the gap. (`refresh` then loads the whole catalog again: `seed`.)
    fn pass_gap(&self) {
        if self.gap.load(Relaxed) == 0 {
            return; // (no lock: every statement of a node between seeds asks)
        }
        let mut o = self.overlay.lock().unwrap();
        let gap = self.gap.load(Relaxed);
        if gap == 0 || self.view.0.load(Relaxed) < gap {
            return;
        }
        let mut old = std::mem::take(&mut *o); // (a whole catalog, dropped below, after the lock)
        self.gap.store(0, Relaxed);
        self.mirror.store(false, Relaxed);
        self.hold.fetch_max(gap, Relaxed);
        self.streamed.fetch_max(gap, Relaxed);
        self.rights.fetch_max(gap, Relaxed); // (any of the missing ones may have changed who may do what)
        self.written.lock().unwrap().clear(); // (the tables those wrote are unknown: each round's next look reads every table)
        self.touched.lock().unwrap().all(gap); // (what those changed is unknown too)
        for (d, found) in std::mem::take(&mut old.past) {
            self.lay(&mut o, &d, found);
        }
        drop(o);
        self.told_rights();
    }

    /// Lays `d` over the overlay `o` (`apply`): nothing between it and what is there is missing.
    fn lay(&self, o: &mut Overlay, d: &Delta, Found { tables, segs }: Found) {
        {
            let mut written = self.written.lock().unwrap(); // (the tables this commit writes, for each round that follows them)
            for (_, _, tables) in written.iter_mut() {
                tables.extend(d.puts.iter().map(|(k, _)| k.as_str()).chain(d.deletes.iter().map(String::as_str)).filter_map(|k| k.strip_prefix("t/")).map(str::to_string));
            }
        }
        if let Some(n) = next_in(&d.puts) {
            self.last_n.fetch_max(n, Relaxed);
        }
        // (The leader reads inline data from its own store; everyone else keeps it until their
        // view has it. With the whole catalog here, a deleted key is simply gone.)
        let writer = self.is_writer();
        for (k, v) in d.puts.iter().filter(|(k, _)| !(writer && k.starts_with("d/"))) {
            o.set(k.clone(), (d.id, Some(v.clone())));
        }
        match self.mirror.load(Relaxed) {
            true => d.deletes.iter().for_each(|k| o.remove(k)),
            false => d.deletes.iter().for_each(|k| o.set(k.clone(), (d.id, None))),
        }
        self.streamed.fetch_max(d.id, Relaxed);
        // (every commit, quiet or not: a marked one may put a table's entry, which `quiet` lets pass, and `seen` keeps by it)
        let quiet = quiet(d);
        {
            let mut touched = self.touched.lock().unwrap(); // (`tables` is None for a commit with other keys too: a replace's; the staged names go either way)
            touched.note(d.id, tables, quiet, segs.as_deref());
            touched.forget(staged_gone(d));
        }
        if !quiet {
            self.loud.fetch_max(d.id, Release);
        }
        if moves_rights(self.marks, d) {
            self.rights.fetch_max(d.id, Relaxed);
        }
        self.told_rights(); // (with the commit's keys in place: a stream woken by it signs in again on what it wrote)
    }

    /// Lets go of the parses of the log segments `d` deletes: the tier drops a segment once every table has its rows, and no
    /// read asks for it again. Kept, a node's cache filled to its bound with them, a few hours into a steady load. (One a
    /// reader parses again just now, or whose delete never arrived here, `apply`'s gap, goes by the cache's bounds.)
    fn forget_segments(&self, d: &Delta) {
        let mut gone = d.deletes.iter().filter(|k| k.starts_with("s/")).peekable();
        if gone.peek().is_some() {
            let mut segs = self.segs.lock().unwrap();
            gone.for_each(|k| drop(segs.by_key.pop(k)));
        }
    }

    /// Tells whoever follows the rights (`rights_changed`) that they moved, once the commit that moved them is readable:
    /// after `lay` and `seed` have put its keys in place, never before (a sign-in made again on the old grants would
    /// carry the new version: L3's review of step 6 piece 4).
    fn told_rights(&self) {
        let now = self.rights.load(Relaxed);
        self.rights_moved.send_if_modified(|told| std::mem::replace(told, now.max(*told)) < now);
    }

    /// The rights version, each time it moves (`rights_version`): what a stream that goes on waits on to ask whether its
    /// caller may still have it (`rights::follow_until`). A revoke is a commit, so the stream sees it as it is applied
    /// here, on every node.
    pub fn rights_changed(&self) -> watch::Receiver<u64> { self.rights_moved.subscribe() }

    /// Whether a read that saw our own view at commit `c` may lay the streamed changes over it.
    /// (Call it while holding the overlay lock: `apply` changes both under it.)
    fn overlay_ok(&self, c: u64) -> bool { self.hold.load(Relaxed) <= c && c <= self.streamed.load(Relaxed) }

    /// Our own view's commit number right now, noted as its mark: what a read is about to answer from it is never behind
    /// what `seed` loads after.
    pub async fn view_now(&self) -> Result<u64> {
        if self.kv.is_writer() {
            return Ok(0);
        }
        let c = self.kv.get("c", false).await?.map(|v| serde_json::from_slice(&v)).transpose()?.unwrap_or(0);
        self.view.0.fetch_max(c, Relaxed);
        Ok(c)
    }

    /// Non-leader: move our view's marks to where the reader is now, past the gap they pass (`pass_gap`). Returns its
    /// commit, or the oldest one a scan still in progress (it started from an older view) holds.
    async fn mark(&self) -> Result<u64> {
        if self.kv.is_writer() {
            return Ok(0);
        }
        let get = |k: &'static str| async move { Ok::<u64, anyhow::Error>(self.kv.get(k, false).await?.map(|v| serde_json::from_slice(&v)).transpose()?.unwrap_or(0)) };
        // "n" BEFORE "c": our view only moves forward, so this `n` is one our view already had
        // at commit `c` (the other way round it could be from a newer view than `c`, and reads
        // held back to an older commit would miss segments this node thought it could read).
        let (n, c) = (get("n").await?.max(1), get("c").await?);
        let upto = {
            let pins = self.pins.lock().unwrap();
            self.view.0.fetch_max(c, Relaxed); // (queries move them too, `settle`: an older read never wins)
            self.view.1.fetch_max(n, Relaxed);
            pins.keys().next().map_or(c, |&p| p.min(c))
        };
        self.pass_gap();
        Ok(upto)
    }

    /// Right after a query read table entries, on a node with no in-memory catalog (an attached
    /// lake, a follower between seeds): those entries are the reader as it is now, which moves on
    /// between refreshes, so the log's end the query reads to (`visible`) is brought up to them.
    /// Behind them, a change's old row was left out while its new one wasn't read yet (an attached
    /// lake's changed row missing from half the reads: `harness.py attached`). Marks only: pruning
    /// and seeding stay `refresh`'s, once a period (invariant 8), and so does a gap in the stream of a node that holds the
    /// whole catalog: passed here, each statement would read its entries from before the gap and the log from after it.
    pub async fn settle(&self) -> Result<()> {
        match self.mirror.load(Relaxed) {
            true => Ok(()),
            false => self.mark().await.map(|_| ()),
        }
    }

    /// Non-leader: looks at our own view now, not at the next `refresh`: what waits for a commit asks this as it waits
    /// (`write::holds`). Nothing to do where the stream brings it.
    pub async fn look(&self) -> Result<()> {
        // (a catalog that follows no leader's stream reads the log itself: its view moves to the log's newest first)
        if !self.follows.load(Relaxed) {
            self.kv.ahead().await?;
        }
        match self.mirror.load(Relaxed) && self.gap.load(Relaxed) == 0 {
            true => Ok(()),
            false => self.mark().await.map(|_| ()),
        }
    }

    /// Non-leader: how far our own catalog view is; drop the streamed changes it now has.
    pub async fn refresh(&self) -> Result<()> {
        if self.kv.is_writer() {
            return Ok(());
        }
        // Drop the streamed copies our view now has, except those a scan still in progress
        // (it started from an older view) may lay over its data.
        let upto = self.mark().await?;
        {
            let mut o = self.overlay.lock().unwrap();
            if self.mirror.load(Relaxed) {
                // The mirror answers every read but inline data without our view, so commits the
                // view already has must still arrive through the stream: `pruned` stays put.
                o.retain(|k, v| v.0 > upto || !k.starts_with("d/"));
            } else {
                self.pruned.fetch_max(upto, Relaxed);
                o.retain(|_, v| v.0 > upto);
            }
        }
        if self.follows.load(Relaxed) && !self.mirror.load(Relaxed) && self.gap.load(Relaxed) == 0 {
            self.seed().await?;
        }
        Ok(())
    }

    /// Follower: load the whole catalog, but inline segment data, into memory. From then on the
    /// commit stream keeps it current and reads are answered from memory, as of the last streamed
    /// commit: the bucket is out of the query path. (Redone after a gap in the stream.)
    async fn seed(&self) -> Result<()> {
        if self.kv.is_writer() {
            return Ok(());
        }
        let _pin = self.pin(); // (the streamed changes after `before` stay while we read)
        let before = self.view_now().await?;
        let mut all = self.kv.scan_whole(b"".to_vec()..b"d/".to_vec()).await?;
        all.extend(self.kv.scan_whole(b"d0".to_vec()..vec![0xff]).await?);
        let after = self.view_now().await?;
        let n = all.get("n").map_or(Ok(1), |v| serde_json::from_slice(v))?;
        let (last, segs) = (last_segment(&all, n), segments_in(segments_of(&all))); // (before the overlay's lock)
        let mut o = self.overlay.lock().unwrap();
        // One consistent picture: the scan saw one view, or the streamed commits we hold cover
        // every change it may have picked up after `before` (they win over it, below). A gap
        // after `before` or still open, or neither, or a view that a read has seen ahead of both since: try again at the
        // next refresh (one try each, never a loop that a busy lake on slow storage could keep failing).
        let (c, streamed) = (before, self.streamed.load(Relaxed));
        let (covered, seen) = (after <= streamed, self.view.0.load(Relaxed));
        if self.hold.load(Relaxed) > c || self.gap.load(Relaxed) > 0 || self.mirror.load(Relaxed) || (after != before && !covered) || seen > c.max(streamed) {
            return Ok(());
        }
        // Streamed changes newer than the snapshot win; everything older gives way to it.
        o.retain(|k, v| v.0 > c || k.starts_with("d/"));
        for (k, v) in all {
            o.insert_absent(k, (c, Some(v)));
        }
        o.retain(|_, v| v.1.is_some()); // (deleted keys: absent from the whole catalog)
        self.pruned.fetch_max(c, Relaxed); // older streamed commits are in the snapshot
        self.streamed.fetch_max(c, Relaxed);
        self.loud.fetch_max(c, Release);
        {
            let mut touched = self.touched.lock().unwrap();
            touched.all(c); // (what changed in it isn't told apart)
            // (it, and every streamed one: those after it are noted as they commit, and those in it were noted as they streamed)
            touched.log_from(last.max(self.last_n.load(Relaxed).saturating_sub(1)), segs.as_deref());
        }
        self.rights.fetch_max(c, Relaxed); // (a whole snapshot: what changed in it isn't told apart)
        self.written.lock().unwrap().clear(); // (…nor which tables: each round's next look reads every table)
        self.last_n.fetch_max(n, Relaxed);
        self.mirror.store(true, Relaxed);
        self.told_rights();
        Ok(())
    }

    /// Before a scan: see `Pin`. Its data will come from a view at least this new.
    fn pin(&self) -> Pin<'_> {
        let mut pins = self.pins.lock().unwrap();
        let c = self.view.0.load(Relaxed);
        *pins.entry(c).or_default() += 1;
        Pin(self, c)
    }

    /// The "n" of the newest commit this node's reads include.
    pub fn visible_n(&self) -> u64 {
        if self.kv.is_writer() {
            return self.last_n.load(Relaxed);
        }
        let _o = self.overlay.lock().unwrap(); // (under the lock: see `apply`)
        let laid = self.last_n.load(Relaxed);
        match self.mirror.load(Relaxed) {
            true => laid, // the whole catalog in memory is the lake as of the last streamed commit
            false => laid.max(self.view.1.load(Relaxed)), // what is laid over our view, or in it already
        }
    }

    pub fn is_writer(&self) -> bool { self.kv.is_writer() }

    /// The tables (their `t/` names) committed since `who` last asked (`apply`: this leader's commits, or those a
    /// follower was streamed), or None when `who` is to read every table instead: the first time it asks, once `sweep`
    /// has passed since it last did (a table this missed waits at most that), and after a gap in a follower's stream. A
    /// round that follows them (`tier::refresh`, `outside::publish_named`) reads only these between sweeps: a commit's work
    /// follows its write set, not the number of tables (designs/redesign/redesign.md §4).
    pub fn written(&self, who: &'static str, sweep: std::time::Duration) -> Option<std::collections::HashSet<String>> {
        let mut written = self.written.lock().unwrap();
        match written.iter_mut().find(|(w, ..)| *w == who) {
            Some((_, swept, tables)) if swept.elapsed() < sweep => Some(std::mem::take(tables)),
            Some((_, swept, tables)) => {
                (*swept, *tables) = (Instant::now(), Default::default());
                None
            }
            None => {
                written.push((who, Instant::now(), Default::default()));
                None
            }
        }
    }

    /// Tables `who` took (`written`) and must look at again next time: the ones its round failed on.
    pub fn again(&self, who: &'static str, tables: impl IntoIterator<Item = String>) {
        if let Some((.., kept)) = self.written.lock().unwrap().iter_mut().find(|(w, ..)| *w == who) {
            kept.extend(tables);
        }
    }

    /// `who` didn't finish reading what `written` gave it (an error part way): its next call reads every table.
    pub fn missed(&self, who: &'static str) {
        self.written.lock().unwrap().retain(|(w, ..)| *w != who);
    }

    /// The catalog version every read here reflects right now — on the leader (durable commits)
    /// or a node that holds the whole catalog in memory — or `None` where reads mix our view with
    /// the stream. A read that starts after this sees at least this version (never older). Quiet
    /// commits don't count: every read but the history's is the same across them. None too for who reads a draft: nothing kept by a
    /// version answers for it, or is made from it.
    pub fn version(&self) -> Option<u64> {
        if self.draft().is_some() {
            return None;
        }
        match self.kv.is_writer() {
            true => Some(self.loud.load(Acquire).min(self.committed.load(Acquire))), // (`Lake::readable`: `apply` comes just before `committed`)
            false => self.mirror.load(Relaxed).then(|| self.loud.load(Acquire)),
        }
    }

    /// The last commit that changed anything other than tables' entries and rows (`Touched::rest`): a round that keeps what
    /// it read of other entries (the monitors' stored views with key facts) reads them again only once this moved.
    pub fn rest(&self) -> u64 { self.touched.lock().unwrap().rest }

    /// What an answer or plan made from the catalog as it was at `at` (`version()` read before anything it is made from) is
    /// kept by, if it reads only `tables`: the last commit that changed each (its rows, or only its entry: `part`), and
    /// `rest`. None where one of those is newer than `at`: it may have changed while the answer was made (sqlp1205/R1).
    pub fn seen(&self, tables: impl IntoIterator<Item = String>, part: Part, at: u64) -> Option<Seen> {
        if self.draft().is_some() {
            return None; // (as `version`)
        }
        let t = self.touched.lock().unwrap();
        if t.rest > at {
            return None;
        }
        let number = |e: &(u64, u64, u64)| match part {
            Part::Rows => e.1,
            Part::Entries => e.0,
        };
        let tables: Vec<(String, u64)> = tables.into_iter().map(|n| (n.clone(), t.tables.get(&n).map_or(0, number))).collect();
        tables.iter().all(|(_, c)| *c <= at).then_some(Seen { rest: t.rest, part, tables })
    }

    /// The log's segments after `after` with keys before `to` (`segments`' bound) that may name `table`: all of them but
    /// those after the last one naming it up to the last this node noted (`Touched::log`), which name it not. A table idle
    /// while 10,000 others were written reads its own segments at its first read, not the 10,000 since its mark (step 5,
    /// piece 10). Others' segments come too: the caller keeps the table's.
    pub async fn segments_naming(&self, table: &str, after: u64, to: &str) -> Result<Vec<(String, Arc<Segment>)>> {
        let known = {
            let t = self.touched.lock().unwrap();
            t.log.map(|(from, noted)| (t.tables.get(table).map_or(0, |e| e.2).max(from).max(after), noted))
        };
        let ranges = match known {
            Some((last, noted)) if last < noted => vec![(after, seg_key(last + 1)), (noted, to.to_string())],
            _ => vec![(after, to.to_string())],
        };
        let mut out = vec![];
        for (from, upto) in ranges {
            let (from, upto) = (seg_key(from + 1), upto.min(to.to_string()));
            if from < upto {
                out.extend(self.segments(&from, &upto).await?);
            }
        }
        Ok(out)
    }

    /// Does a segment of the log after `after`, up to `upto`, name `table`, by what this node noted (`Touched::log`), with no read?
    /// None: it can't tell.
    pub fn named_in_log(&self, table: &str, after: u64, upto: u64) -> Option<bool> {
        let t = self.touched.lock().unwrap();
        let (from, noted) = t.log?;
        match t.tables.get(table).map_or(0, |e| e.2) {
            last if last > after => (last <= upto).then_some(true),
            _ => (from <= after && noted >= upto).then_some(false),
        }
    }

    /// Whether nothing `s` names has changed since.
    pub fn still(&self, s: &Seen) -> bool {
        let t = self.touched.lock().unwrap();
        let number = |e: &(u64, u64, u64)| match s.part {
            Part::Rows => e.1,
            Part::Entries => e.0,
        };
        t.rest == s.rest && s.tables.iter().all(|(n, c)| t.tables.get(n).map_or(0, number) == *c)
    }

    /// The rights version: the last commit that changed who may do what (`moves_rights`), or that may have (commits that never
    /// arrived, a snapshot read whole). A session makes its principal again when this moved since the principal was made
    /// (`auth::Principal::epoch`): one load at each statement, and no timer.
    pub fn rights_version(&self) -> u64 { self.rights.load(Relaxed) }

    /// What `f` reads of the whole catalog in memory, and of the commit it is as of, where this node holds it (`mirror`: a
    /// leader, a follower once seeded). Asked and read under one hold of its lock: a change-over (`pass_gap`, `seed`) comes
    /// before it or after. Asked first, a table was missing for a read that then waited out a change-over for the lock.
    fn from_memory<T>(&self, f: impl FnOnce(&Overlay, u64) -> T) -> Option<T> {
        let o = self.overlay.lock().unwrap();
        self.mirror.load(Relaxed).then(|| f(&o, self.streamed.load(Relaxed)))
    }

    /// `of` says which draft the asker's reads here go through: its session's transaction's (`txn::draft`), if it has one.
    pub fn drafts(&self, of: fn() -> Option<Arc<Draft>>) { let _ = self.drafts.set(of); }

    fn at(&self) -> usize { std::ptr::from_ref(self) as usize }

    /// The draft reads go through here: the one what asks runs in, or its session's transaction's.
    pub fn draft(&self) -> Option<Arc<Draft>> {
        let within = DRAFT.try_with(|(d, _)| (d.of == self.at()).then(|| d.clone())).ok().flatten();
        within.or_else(|| self.drafts.get()?().filter(|d| d.of == self.at()))
    }

    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        self.get_raw(key).await?.map(|v| serde_json::from_slice(&v).context(key.to_string())).transpose()
    }

    /// A table's entry (`t/…`) as parsed, for a read that runs per query or request: see `parsed`.
    pub async fn meta(&self, key: &str) -> Result<Option<Arc<TableMeta>>> {
        self.get_raw(key).await?.map(|raw| self.parsed(key, &raw)).transpose()
    }

    /// The table entry `raw` (read for `key`) as parsed: the copy kept from the last parse when these
    /// are the bytes it was parsed from, else a new parse, which is kept. An entry of 128 files'
    /// statistics is large, and every query reads the entries of the tables it names.
    pub fn parsed(&self, key: &str, raw: &Bytes) -> Result<Arc<TableMeta>> {
        if let Some(m) = self.metas.lock().unwrap().get(key, raw) {
            return Ok(m);
        }
        let m = Arc::new(serde_json::from_slice::<TableMeta>(raw).context(key.to_string())?);
        self.metas.lock().unwrap().put(key, raw, &m);
        Ok(m)
    }

    /// `key` from this node's own view of the bucket, past the mirror: for what a follower needs
    /// before its commit stream opens (the lake's own keys, which signing in to that stream takes:
    /// `users::keys`), or when the key it signed in with is refused (`users::sealed_node_key`).
    pub async fn from_view(&self, key: &str) -> Result<Option<Bytes>> {
        match self.kv.is_writer() {
            true => self.get_raw(key).await,
            false => match self.kv.get(key, false).await? {
                // (a leader on the catalog's log writes it to that log alone until a node follows it, which takes this key: ADR-096.
                // Only a view that skips the log lacks it for long: any other reads the log at each poll)
                None if self.follows.load(Relaxed) => {
                    self.kv.ahead().await?;
                    Ok(self.kv.get(key, false).await?)
                }
                found => Ok(found),
            },
        }
    }

    /// Non-leader: our own view moves to what the bucket holds now, the catalog's log too (`Kv::ahead`). A leader on the log has commits
    /// from before its start there, which its stream doesn't bring: where the whole catalog is in memory here they are a gap like
    /// any other, and the view passes it at once.
    pub async fn ahead(&self) -> Result<()> {
        self.kv.ahead().await?;
        let view = self.view_now().await?;
        {
            let _o = self.overlay.lock().unwrap(); // (under the lock: see `apply`)
            if self.mirror.load(Relaxed) && self.gap.load(Relaxed) == 0 && self.streamed.load(Relaxed) < view {
                self.gap.store(view, Relaxed);
            }
        }
        self.look().await
    }

    pub async fn get_raw(&self, key: &str) -> Result<Option<Bytes>> {
        crate::metrics::add(&self.metrics.catalog_reads, 1); // (a record looked up, there or not: the write-set rule counts it)
        self.get_raw_uncounted(key).await
    }

    async fn get_raw_uncounted(&self, key: &str) -> Result<Option<Bytes>> {
        match self.draft().and_then(|d| d.get(key)) {
            Some(v) => Ok(v),
            None => self.get_made(key).await,
        }
    }

    /// `key` as the catalog has it, past any draft.
    pub async fn get_made(&self, key: &str) -> Result<Option<Bytes>> {
        let held = |o: &Overlay, _| o.get(key).and_then(|(_, v)| v.clone());
        if self.kv.is_writer() {
            return Ok(match key.starts_with("d/") {
                // The leader answers from its in-memory catalog: committed writes only, never ones
                // in flight. Inline segment data is only asked for once its segment is committed.
                true => match self.recent_inline(key) {
                    Some(bytes) => Some(bytes),
                    None => self.kv.get(key, false).await.map_err(|e| self.fenced(e))?,
                },
                false => match self.from_memory(held) {
                    Some(v) => v,
                    None => self.kv.get(key, true).await.map_err(|e| self.fenced(e))?,
                },
            });
        }
        let inline = key.starts_with("d/");
        if let Some(v) = (!inline).then(|| self.from_memory(held)).flatten() {
            return Ok(v);
        }
        // A streamed copy is newer than our view's (unless the view is ahead of the
        // stream); inline segment data never changes, so its streamed copy is always good.
        let c = if inline { 0 } else { self.view_now().await? };
        let copy = {
            let o = self.overlay.lock().unwrap(); // (under the lock: see `apply`)
            match !inline && self.mirror.load(Relaxed) {
                true => return Ok(held(&o, 0)), // (loaded whole meanwhile, `seed`: a key deleted since our view is gone from it, with no mark that says so)
                false => o.get(key).filter(|_| inline || self.overlay_ok(c)).map(|(_, v)| v.clone()),
            }
        };
        Ok(match copy {
            Some(v) => v,
            None => self.kv.get(key, false).await?, // (read after the check: at least as new)
        })
    }

    /// The inline data (`d/`) of a segment the catalog lists, which always arrives. A reader's view can
    /// hold less than its commit number says for a moment while a new writer opens the lake, so a miss
    /// waits here (20 ms, doubling to 500 ms, 10 s in all) rather than failing the read.
    pub async fn inline(&self, key: &str) -> Result<Bytes> {
        let started = Instant::now();
        let mut wait = Duration::from_millis(20);
        loop {
            if let Some(bytes) = self.get_raw(key).await? {
                return Ok(bytes);
            }
            if self.is_writer() || started.elapsed() >= Duration::from_secs(10) {
                let n = key.strip_prefix("d/").and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
                bail!("missing inline segment {n}");
            }
            tokio::time::sleep(wait).await;
            self.mark().await?; // (our view's marks move on, so the next read sees what it has now)
            wait = (wait * 2).min(Duration::from_millis(500));
        }
    }

    /// The log's segment entries with keys in [from, to) (`seg_key`), as `scan` gives them, each parsed once
    /// while its bytes stay the same: a committed segment never changes, and the tier loop (every second), a
    /// table's log tail at each query, key lookups, Kafka fetches, the change feed and live queries read the
    /// same ones again. Every reader of the log's segments reads them here: one cache, one parse each.
    pub async fn segments(&self, from: &str, to: &str) -> Result<Vec<(String, Arc<Segment>)>> {
        self.segments_of(self.scan_raw(from, to).await?)
    }

    /// `segments` over entries already read. A pass over more entries than the cache keeps (a sweep of the
    /// whole log) parses those it hasn't without keeping them, so it doesn't push out the log tail's.
    fn segments_of(&self, raw: BTreeMap<String, Bytes>) -> Result<Vec<(String, Arc<Segment>)>> {
        let keep = raw.len() <= SEGMENTS_COUNT;
        raw.into_iter()
            .map(|(k, v)| {
                let hit = self.segs.lock().unwrap().get(&k, &v);
                let seg = match hit {
                    Some(seg) => seg,
                    None => {
                        let seg = Arc::new(serde_json::from_slice::<Segment>(&v)?);
                        if keep {
                            self.segs.lock().unwrap().put(&k, &v, &seg);
                        }
                        seg
                    }
                };
                Ok((k, seg))
            })
            .collect()
    }

    /// All entries with keys in [from, to).
    pub async fn scan<T: DeserializeOwned>(&self, from: &str, to: &str) -> Result<Vec<(String, T)>> {
        self.scan_raw(from, to).await?.into_iter().map(|(k, v)| Ok((k, serde_json::from_slice(&v)?))).collect()
    }

    /// `scan`, the values as they are kept (JSON), for a caller that decodes only what it hasn't.
    pub async fn scan_raw(&self, from: &str, to: &str) -> Result<BTreeMap<String, Bytes>> {
        Ok(self.scan_raw_at(from, to).await?.0)
    }

    /// `scan_raw`, and the commit the entries are read as of (`at`): the lake as of commit `at`, which a page of a range
    /// is checked against (`kv`, `Remote::scan`). A mirror answers as of its last streamed commit; a view alone as of its own.
    pub async fn scan_raw_at(&self, from: &str, to: &str) -> Result<(BTreeMap<String, Bytes>, u64)> {
        let mut got = self.scan_raw_at_uncounted(from, to).await?;
        if let Some(d) = self.draft().filter(|_| from < to) {
            d.lay_over(&mut got.0, from, to);
        }
        crate::metrics::add(&self.metrics.catalog_reads, got.0.len() as u64); // (each record a scan read)
        Ok(got)
    }

    async fn scan_raw_at_uncounted(&self, from: &str, to: &str) -> Result<(BTreeMap<String, Bytes>, u64)> {
        if from >= to {
            return Ok((BTreeMap::new(), self.at_now().await?));
        }
        let range = from.as_bytes().to_vec()..to.as_bytes().to_vec();
        if self.kv.is_writer() && !self.mirror.load(Relaxed) {
            // (`at` first: a commit after it that the scan sees is one a later page's `moved_since` counts)
            let at = self.committed.load(Relaxed);
            let all = self.kv.scan(range, true).await.map_err(|e| self.fenced(e))?;
            return Ok((all, at));
        }
        loop {
            // (scans never cover inline segment data, which the whole catalog in memory lacks)
            let whole = self.from_memory(|o, at| (o.range(from.to_string()..to.to_string()).filter_map(|(k, (_, v))| Some((k.clone(), v.clone()?))).collect(), at));
            if let Some(got) = whole {
                return Ok(got);
            }
            let _pin = self.pin();
            // Our view is somewhere between `before` and `after` while we read it.
            let before = self.view_now().await?;
            let mut all = self.kv.scan(range.clone(), false).await?;
            let after = self.view_now().await?;
            // Under the lock, so the stream can't move while we decide (see `apply`).
            let streamed = {
                let o = self.overlay.lock().unwrap();
                if self.mirror.load(Relaxed) {
                    continue; // (loaded whole meanwhile, `seed`: from there, as in `get_raw`)
                }
                let streamed = self.streamed.load(Relaxed);
                if self.hold.load(Relaxed) <= before && after <= streamed {
                    for (k, (_, v)) in o.range(from.to_string()..to.to_string()) {
                        match v {
                            Some(v) => all.insert(k.clone(), v.clone()),
                            None => all.remove(k),
                        };
                    }
                    return Ok((all, streamed)); // = the lake as of commit `streamed`
                }
                streamed
            };
            // Our view alone, when it is newer than the stream and stood still while we read it (as the loop below
            // requires: a view that moved mid-read is read again).
            if before >= streamed && before == after {
                return Ok((all, before));
            }
            tokio::time::sleep(Duration::from_millis(1)).await; // our view passed the stream, or a gap in it, mid-read: again
        }
    }

    /// The records at `keys` as of one commit (`Records`): a statement's tables and views, which it reads together
    /// (`query::named_records`). With the whole catalog in memory, under one hold of its lock; otherwise each read and the
    /// reads checked to be of one commit (`moved_since`), and read again if they aren't (three tries; then 40001, as a
    /// statement whose reads raced a commit says it).
    pub async fn get_many(&self, keys: &[String]) -> Result<Records> {
        crate::metrics::add(&self.metrics.catalog_reads, keys.len() as u64); // (each record looked up, there or not)
        let mut got = self.get_many_made(keys).await?;
        if let Some(d) = self.draft() {
            keys.iter().zip(&mut got.found).for_each(|(k, v)| *v = d.get(k).unwrap_or_else(|| v.take()));
        }
        Ok(got)
    }

    /// `get_many` as the catalog has them, past any draft.
    async fn get_many_made(&self, keys: &[String]) -> Result<Records> {
        if let Some(got) = self.from_memory(|o, at| Records { found: keys.iter().map(|k| o.get(k).and_then(|(_, v)| v.clone())).collect(), at, end: Some(o.log_end()) }) {
            return Ok(got);
        }
        let wanted: std::collections::HashSet<&str> = keys.iter().map(String::as_str).collect();
        for _ in 0..3 {
            let since = self.commit_now().await?;
            let mut found = Vec::with_capacity(keys.len());
            for k in keys {
                found.push(self.get_made(k).await?);
            }
            let at = self.commit_now().await?;
            if !self.moved_since("", "\u{10ffff}", since, at, |k| wanted.contains(k)) {
                return Ok(Records { found, at, end: None });
            }
        }
        Err(crate::codes::coded("40001", "could not serialize access: the catalog changed while the statement read its tables three times: run it again"))
    }

    /// `scan_raw` with the log's end as of the same commit, where the whole catalog is in memory (`Records::end`; `Lake::scan_ended`).
    pub fn scan_ended(&self, from: &str, to: &str) -> Option<(BTreeMap<String, Bytes>, u64)> {
        let mut got = self.from_memory(|o, _| (o.range(from.to_string()..to.to_string()).filter_map(|(k, (_, v))| Some((k.clone(), v.clone()?))).collect::<BTreeMap<_, _>>(), o.log_end()))?;
        if let Some(d) = self.draft().filter(|_| from < to) {
            d.lay_over(&mut got.0, from, to);
        }
        crate::metrics::add(&self.metrics.catalog_reads, got.0.len() as u64); // (as `scan_raw_at`'s)
        Some(got)
    }

    /// The commit this node's catalog reads are as of now: the leader's last committed one (its whole catalog in
    /// memory: its last applied), a follower's last streamed one or its view's.
    pub async fn commit_now(&self) -> Result<u64> {
        match self.kv.is_writer() && !self.mirror.load(Relaxed) {
            true => Ok(self.committed()),
            false => self.at_now().await,
        }
    }

    /// The commit a read takes right now: the last streamed one, where this node holds the whole catalog or the stream lies
    /// over our view; else the view's. (The view's alone, the reads of `get_many` were of two commits when one came between
    /// them and the view stood still.)
    async fn at_now(&self) -> Result<u64> {
        if let Some(at) = self.from_memory(|_, at| at) {
            return Ok(at);
        }
        let view = self.view_now().await?;
        let _o = self.overlay.lock().unwrap();
        Ok(match self.mirror.load(Relaxed) || self.overlay_ok(view) {
            true => self.streamed.load(Relaxed),
            false => view,
        })
    }

    /// The first `n` entries with keys in [from, to) that `keep` allows, in key order, and the commit they are read as of
    /// (`scan_raw_at`'s `at`): one page of a range (`kv`). In memory it takes only those `n` (the overlay's range, filtered
    /// and `take`n), so keys `keep` refuses don't cost a page; without the whole catalog here, it reads all of the range.
    pub async fn scan_page(&self, from: &str, to: &str, n: usize, keep: impl Fn(&str) -> bool) -> Result<(Vec<(String, Bytes)>, u64)> {
        let got = self.scan_page_uncounted(from, to, n, keep).await?;
        crate::metrics::add(&self.metrics.catalog_reads, got.0.len() as u64);
        Ok(got)
    }

    async fn scan_page_uncounted(&self, from: &str, to: &str, n: usize, keep: impl Fn(&str) -> bool) -> Result<(Vec<(String, Bytes)>, u64)> {
        if from >= to {
            return Ok((Vec::new(), self.at_now().await?));
        }
        let whole = || self.from_memory(|o, at| (o.range(from.to_string()..to.to_string()).filter(|(k, _)| keep(k.as_str())).filter_map(|(k, (_, v))| Some((k.clone(), v.clone()?))).take(n).collect(), at));
        if let Some(page) = self.draft().is_none().then(whole).flatten() {
            return Ok(page);
        }
        let (all, at) = self.scan_raw_at(from, to).await?;
        Ok((all.into_iter().filter(|(k, _)| keep(k.as_str())).take(n).collect(), at))
    }

    /// Whether a commit between `since` and `at` put or deleted a key in [from, to) that `keep` allows, as far as the changes
    /// `recent` holds say (the leader's own, or a follower's relayed ones): a range read partly as of `since` and partly as of
    /// `at` is then torn (`kv`'s `since`). Only the commits after the older of the two and up to the newer count: later ones
    /// are in neither read. One change per commit, so a commit missing from `recent` (aged out, or a follower's reconnect
    /// that left a hole) counts as moved: it can't tell.
    pub fn moved_since(&self, from: &str, to: &str, since: u64, at: u64, keep: impl Fn(&str) -> bool) -> bool {
        let (after, upto) = (since.min(at), since.max(at));
        if after == upto {
            return false;
        }
        let within = |k: &str| k >= from && k < to && keep(k);
        let r = self.recent.lock().unwrap();
        let mut ids = std::collections::BTreeSet::new();
        let mut touched = false;
        for (_, f) in r.0.iter() {
            if let Frame::Change(d) = f {
                if d.id > after && d.id <= upto {
                    ids.insert(d.id);
                    touched = touched || d.puts.iter().any(|(k, _)| within(k)) || d.deletes.iter().any(|k| within(k));
                }
            }
        }
        touched || (ids.len() as u64) < upto - after
    }

    /// The first `n` entries with keys in [from, to), in key order: a commit's bounded look at a range
    /// (producers' expiries, the old marks' pass). In memory it takes only those `n` (the overlay's range,
    /// `take`), never a copy of the whole range; without the whole catalog here, it reads all of it.
    pub async fn scan_first(&self, from: &str, to: &str, n: usize) -> Result<Vec<(String, Bytes)>> {
        Ok(self.scan_page(from, to, n, |_| true).await?.0)
    }

    /// The producers' marks (`p/` keys) and the expiries (`g/` keys) the catalog holds, when it holds the whole catalog in
    /// memory (the leader's, and a follower's once seeded); `None` otherwise. Counted as the overlay changes, so this is two
    /// numbers, not a scan under the lock (`Overlay`).
    pub fn tallies(&self) -> Option<(usize, usize)> {
        self.from_memory(|o, _| (o.marks, o.expiries))
    }

    /// Leader: persist the catalog memtable if anything was committed since the last time (`checkpoint_due` says when). A
    /// restart then replays only the WAL written since, and the other nodes' views — which read
    /// no WAL — catch up (a follower whose stream missed commits goes on from what it holds until then: `apply`).
    pub async fn checkpoint(&self) -> Result<()> {
        if !self.kv.is_writer() {
            return Ok(());
        }
        let next = *self.order.lock().await; // every commit before it is in the memtable
        let flushed = self.flushed.load(Relaxed);
        if flushed != next {
            let flush = self.kv.checkpoint();
            tokio::pin!(flush);
            // (a flush that takes 30 s is still waited for, not dropped: the line says why it is slow)
            if tokio::time::timeout(Duration::from_secs(30), &mut flush).await.is_err() {
                eprintln!("the catalog's checkpoint has waited 30 s: its level-0 files wait for compaction ({} commits not yet in the bucket's catalog)", next - flushed);
                flush.await?;
            }
            self.flushed.store(next, Relaxed);
        }
        // (a catalog with nothing unflushed counts from here, so a commit after a quiet spell isn't seen as one that waited all of it)
        *self.flushed_at.lock().unwrap() = Instant::now();
        Ok(())
    }

    /// Leader: persist the memtable when it is due: five seconds after the last time when anything was committed since, or
    /// one second after it once `MANY_UNFOLDED` files of its WAL were written since (`Kv::unfolded`). A restart, a new leader, a reader or `pondra sql`
    /// replays those files, so under a steady load a takeover waited on up to five seconds of them (11-30, the sim with the bucket 50 ms away: 7.7 to 9.8 s at 20 commits a second, by where in the five
    /// seconds the kill fell; `sim::tests::a_takeover_under_a_steady_load_replays_little_of_the_catalogs_log`). Files, not commits: on a
    /// bucket the commits made during one PUT share the next, a few files a second at any load. Never more than once a second: each is a level-0 file that SlateDB's
    /// compactor has to keep up with, and writes stall when too many pile up.
    pub async fn checkpoint_due(&self) -> Result<()> {
        let since = self.flushed_at.lock().unwrap().elapsed();
        match since >= Duration::from_secs(5) || (since >= Duration::from_secs(1) && self.kv.unfolded() >= MANY_UNFOLDED) {
            true => self.checkpoint().await,
            false => Ok(()),
        }
    }

    /// Leader: the catalog as it stands, written to the bucket as one object (`kv::snapshot`) that a reader of one view (a
    /// `pondra sql` SELECT, with no node) opens the lake from in a few requests, with the log's changes after it laid over.
    /// Only when it changed since this leader's last (`term`: its own). Whether one was written. The commit turn is held for a
    /// moment: the store's own snapshot taken; the flush and the read of the log after it come after, while writes go on
    /// (ADR-111; l1-wip/catalog-plan.md, piece 2).
    pub async fn snapshot(&self, term: u64) -> Result<bool> {
        match self.snapshot_taken(term, false).await? {
            Some(write) => write.await.map(|()| true),
            None => Ok(false),
        }
    }

    /// `snapshot`, its object still to be written: by what this returns, None when there is nothing to write. `last`: this leader's
    /// loops have ended, so what one of them had on its way as it ended stops nothing where the store copies its state with the log
    /// written out (`Kv::snapshot_apart`): it is in both, or in neither. Only a store that writes its log out apart needs nothing in
    /// flight: the others copy their state and flush their log, and the snapshot holds what the flush wrote.
    pub async fn snapshot_taken(&self, term: u64, last: bool) -> Result<Option<impl std::future::Future<Output = Result<()>> + Send + '_>> {
        if !self.kv.is_writer() {
            return Ok(None);
        }
        let (write, tried) = {
            let id = self.order.lock().await;
            let (done, last) = (self.committed.load(Relaxed), last && self.kv.snapshot_apart());
            let c = if last { done } else { *id - 1 };
            let quiet = !self.kv.snapshot_apart() || last || (done >= c && *self.durable.borrow() >= c);
            if !quiet {
                return Ok(None);
            }
            let held = self.snapshotted.lock().unwrap().last.filter(|&(held, t)| t == term && held >= c);
            // (nothing changed since, and the log has no file since either: a writer that wrote its snapshot and then opened the store
            // has the store's fence as its last file, which is no commit)
            if held.is_some() && self.kv.unsnapshotted() == 0 {
                self.snapshotted.lock().unwrap().tried = Instant::now(); // (nothing changed since: the next one a minute on)
                return Ok(None);
            }
            let tried = Instant::now();
            self.snapshotted.lock().unwrap().tried = tried; // (tried: `wait` to the next, whatever comes of it)
            match self.kv.snapshot(c, term).await.map_err(|e| self.fenced(e)) {
                Ok(Some(write)) => (write, tried),
                Ok(None) => return Ok(None),
                Err(e) => {
                    self.snapshotted.lock().unwrap().wait = SNAPSHOT_EVERY;
                    return Err(e);
                }
            }
        };
        Ok(Some(async move {
            let held = match write.await {
                Ok(held) => held,
                Err(e) => {
                    self.snapshotted.lock().unwrap().wait = SNAPSHOT_EVERY; // (a minute before the next try)
                    return Err(self.fenced(e)); // (its flush may be the first to hear of a newer leader)
                }
            };
            let mut s = self.snapshotted.lock().unwrap();
            s.last = Some((held, term));
            s.wait = SNAPSHOT_WAIT.max(tried.elapsed() * 5); // (a fifth of the time at most goes into snapshots)
            Ok(())
        }))
    }

    /// Leader: `snapshot` when it is due (`snapshot_due_at`), which is looked at each second. An idle catalog writes none.
    pub async fn snapshot_due(&self, term: u64) -> Result<()> {
        let due = snapshot_due_at(&self.snapshotted.lock().unwrap(), Instant::now(), self.kv.unsnapshotted());
        if due {
            self.snapshot(term).await?;
        }
        Ok(())
    }

    /// Leader: the catalog's level-0 files waiting for compaction.
    pub fn crowded(&self) -> bool { self.kv.crowded() }

    /// Leader, its last writes made: the memtable written out as it stops (5 s at most). One that may be too short-lived for a
    /// node's loops, a one-off writer or a program still on its log alone, first does for the store what they would once that is due
    /// (`crowded`): the log folded into it, its level 0 compacted, and the log's files that a minute passed over cleared. So
    /// every 256th file (or 4 MB of its log) or so one program pays for it, 7 s on a far bucket, and no lake needs a node for it (ADR-113).
    pub async fn checkpoint_last(&self) -> Result<()> {
        match self.crowded() && (self.life.one_off() || self.kv.snapshot_apart()) {
            true => self.tidy(8, Duration::from_secs(60), true).await,
            false => tokio::time::timeout(Duration::from_secs(5), self.checkpoint()).await.unwrap_or(Ok(())),
        }
    }

    /// A leader that lives for one statement (`pondra sql`): runs the compactor until fewer than `below` level-0 files
    /// wait (`cap` at most), so a flush doesn't wait on it. Each one-off writer's stop leaves one level-0 file, and none
    /// runs the compactor alone (it starts 10 s on): left so, the catalog's level 0 filled, and every write after it
    /// waited out its flush (10 s a write). `collect`: then the memtable written out, and the garbage collector run once
    /// (old WAL and manifests: a lake no node serves had nobody else to clear them).
    pub async fn tidy(&self, below: usize, cap: Duration, collect: bool) -> Result<()> {
        self.kv.compact(below, cap).await?;
        if collect {
            self.checkpoint().await?;
            self.kv.collect().await;
        }
        Ok(())
    }

    /// A node's CHECKPOINT: the memtable written out (`checkpoint`; a writer still on its log alone opens its store whole
    /// first, as `Kv::compact` does), but where level 0 is half full. A flush would wait there until the compactor took its
    /// turn and the store looked again, 10 s: a script that asked for a CHECKPOINT after each small write waited so at
    /// every 32nd. The log holds each commit all the same, and `checkpoint_due` writes them out seconds later.
    pub async fn fold(&self) -> Result<()> {
        self.kv.compact(usize::MAX, Duration::ZERO).await?;
        match self.crowded() {
            true => Ok(()),
            false => self.checkpoint().await,
        }
    }

    /// Leader: how long, in seconds, the catalog has held commits that no flush has persisted (0 when it has none).
    /// `/metrics` reads it. It reads `committed` and not `order`, which a commit holds while it writes: a stalled
    /// bucket must not stall the scrape that says so. `order` is `committed` + 1 once no commit is in flight, so
    /// commits are unflushed exactly when `committed` has reached `flushed`.
    pub fn unflushed_seconds(&self) -> f64 {
        // (a reader's `committed` and `flushed` are both 0: without this it would count from its open)
        if !self.is_writer() || self.committed.load(Relaxed) < self.flushed.load(Relaxed) {
            return 0.0;
        }
        self.flushed_at.lock().unwrap().elapsed().as_secs_f64()
    }

    /// Lets go of the catalog: its writer flushes what it holds and stops its background tasks, a
    /// reader its polling (`Node::stop`, ADR-061 §4: one process may open another lake after it).
    pub async fn close(&self) -> Result<()> {
        self.closing.store(true, Relaxed);
        Ok(self.kv.close().await?)
    }

    /// The number of its log's last file (`Kv::log_end`).
    pub fn log_end(&self) -> Option<u64> { self.kv.log_end() }

    /// A node follows this leader's commits (`Kv::followed`).
    pub fn followed(&self) { self.kv.followed() }

    /// Leader, each second: what the store does for itself (`Kv::tend`); nothing for a reader. An error is returned as
    /// `checkpoint` returns one, for the caller's loop to say.
    pub async fn tend(&self) -> Result<()> { Ok(self.kv.tend().await?) }

    /// Has its own node's stop closed it (`close`)? Then a read or write that fails was cut by the stop, not gone wrong.
    pub fn closed(&self) -> bool { self.closing.load(Relaxed) }

    /// A new branch's leader (ADR-047): its commits number after its base's, whose rows it holds
    /// with their `_version`s.
    pub async fn start_after(&self, c: u64) {
        let mut order = self.order.lock().await;
        *order = (*order).max(c + 1);
    }

    /// Write puts and deletes atomically and wait until committed (see `Lake::commits`).
    /// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
    pub fn commit<'a>(&'a self, puts: Vec<(String, Vec<u8>)>, deletes: &'a [String]) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(self.commit_body(puts, deletes))
    }

    /// `commit`'s body, as its box polls it.
    async fn commit_body(&self, puts: Vec<(String, Vec<u8>)>, deletes: &[String]) -> Result<()> {
        Ok(self.write(puts, deletes).await?.await?)
    }

    /// The format the lake is at, at least, for what this process writes: `format`, its stamp, or the one a lake this process
    /// made starts at, if more (`made_at`).
    fn at_least(&self, format: u32) -> u32 { format.max(self.made_at.load(Relaxed)) }

    /// Write puts and deletes atomically. The returned answer comes once the write is committed;
    /// writes commit in the order they were made, so a caller can make the next write without
    /// waiting (pipelined commits: one round trip no longer blocks the next).
    pub async fn write(&self, puts: Vec<(String, Vec<u8>)>, deletes: &[String]) -> Result<Answer<()>> {
        match self.write_with(puts, deletes, vec![]).await? {
            Some(done) => Ok(done),
            None => bail!("a write with no changes is always ordered"), // (`write_with` gives None only when changes made nothing)
        }
    }

    /// `write`, with keyed changes as well (`Change`): each gives its record's value as the write order has it by then (a write
    /// still in flight included), and its put is made in this write. None when there were changes, and none of them nor any put
    /// or delete made anything: nothing is ordered then, and no commit number is taken.
    pub async fn write_with<'a>(&self, puts: Vec<(String, Vec<u8>)>, deletes: &[String], changes: Vec<(String, Change<'a>)>) -> Result<Option<Answer<()>>> {
        let keyed = !changes.is_empty();
        if let Some(draft) = DRAFT.try_with(|(d, writes)| writes.then(|| d.clone())).ok().flatten() {
            ensure!(draft.of == self.at(), "a draft of one lake's catalog takes no write of another's");
            // (on any node. A change reads its record as a node reads it: `get_raw`, not the store's copy)
            let mut made: Vec<(String, Vec<u8>)> = vec![];
            let mut left: HashMap<String, Option<Bytes>> = HashMap::new(); // (the values the changes left, for a later change of a key)
            for (key, change) in changes {
                let old = match left.get(&key) {
                    Some(v) => v.clone(),
                    None => self.get_raw(&key).await?,
                };
                if let Some(v) = change(old.as_deref())? {
                    left.insert(key.clone(), Some(Bytes::copy_from_slice(&v)));
                    made.push((key, v));
                }
            }
            if keyed && puts.is_empty() && deletes.is_empty() && made.is_empty() {
                return Ok(None);
            }
            draft.lay(puts.into_iter().chain(made).collect(), deletes);
            return Ok(Some(self.left.answered(())));
        }
        let (true, Some(writes)) = (self.kv.is_writer(), &self.writes) else { bail!("read-only node") };
        crate::metrics::add(&self.metrics.catalog_writes, (puts.len() + deletes.len()) as u64); // (records put or deleted)
        if self.frozen.load(Relaxed) && !crate::frozen::may_write(puts.iter().map(|(k, _)| k).chain(changes.iter().map(|(k, _)| k)).chain(deletes)) {
            return Err(crate::frozen::refused(None)); // (whatever door a write came through: ADR-070)
        }
        let t0 = Instant::now();
        let mut minting = Minting(None); // (whether a new lasting id may be minted: read where one is needed, or given by the format read here)
        let table = puts.iter().any(|(k, _)| k.starts_with("t/")) || changes.iter().any(|(k, _)| k.starts_with("t/"));
        let format = match table {
            true => {
                let format = crate::format::of(self).await?.format;
                minting = Minting(Some(self.at_least(format) >= crate::format::OBJECT_IDS));
                format
            }
            false => 0, // (no table's entry: neither its shape nor its stamps)
        };
        let puts = listed(puts, format);
        let mut puts: Vec<(String, Bytes)> = puts.into_iter().map(|(k, v)| (k, v.into())).collect();
        let mut deletes = deletes.to_vec();
        let id = self.order.clone().lock_owned().await;
        let mut t1 = self.stage("order", t0);
        let mut olds = Olds::new(); // (each old value this write reads, read once, in the write order)
        let mut carried = Carried::default(); // (the ids its entries carry, read if one needs them)
        let mut left: HashMap<String, Option<Bytes>> = HashMap::new(); // (the values the changes below left: `olds` keeps each one's value before this write, for `stamped`)
        for (key, change) in changes {
            let old = match left.get(&key) {
                Some(v) => v.clone(),
                None => self.old(&mut olds, &key).await?,
            };
            let Some(v) = change(old.as_deref())? else { continue };
            for (k, v) in listed(vec![(key, v)], format) {
                let v = Bytes::from(v);
                left.insert(k.clone(), Some(v.clone()));
                puts.push((k, v));
                crate::metrics::add(&self.metrics.catalog_writes, 1); // (a change that writes counts as a record put)
            }
        }
        if keyed && puts.is_empty() && deletes.is_empty() {
            return Ok(None); // (nothing to write: nothing ordered, so no commit number is taken)
        }
        let stamps = format >= crate::format::STAMPS;
        if stamps {
            self.stamped(&mut puts, *id, format >= crate::format::TOLD, &mut olds, &mut carried, &mut minting).await?;
            t1 = self.stage("stamps", t1);
        }
        self.identified(&mut puts, &mut olds, &mut carried, &mut minting, !stamps).await?; // (a table's too, where the lake's format has no stamps yet)
        if self.kept.load(Relaxed) {
            self.hooked(&mut puts, &mut deletes, &mut olds).await?; // (in the write order: each entry's old value is the one this replaces)
        }
        let way = crate::landing::under_way()?; // (once in the order, it lands whoever waits for it)
        Ok(Some(self.ordered(id, writes, puts, deletes, t1).await?.0.on_its_way(way)))
    }

    /// One record changed in the write order (`write_with`): `change` gives the record's new value from the one there, or None
    /// to leave it. True when it wrote. (Boxed where it is made, as `commit` is, step 16.)
    pub fn amend<'a>(&'a self, key: &'a str, change: impl FnOnce(Option<&[u8]>) -> Result<Option<Vec<u8>>> + Send + 'a) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(self.amend_body(key, change))
    }

    /// `amend`'s body, as its box polls it.
    async fn amend_body<'a>(&'a self, key: &'a str, change: impl FnOnce(Option<&[u8]>) -> Result<Option<Vec<u8>>> + Send + 'a) -> Result<bool> {
        let change: Change<'a> = Box::new(change);
        match self.write_with(vec![], &[], vec![(key.to_string(), change)]).await? {
            Some(done) => {
                done.await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// `key`'s value before this write (`Olds`), read from the store the first time this write asks: the memtable's, a write
    /// still in flight included, as the write order holds it.
    async fn old(&self, olds: &mut Olds, key: &str) -> Result<Option<Bytes>> {
        if let Some(v) = olds.get(key) {
            return Ok(v.clone());
        }
        let v = self.kv.get(key, false).await.map_err(|e| self.fenced(e))?;
        crate::metrics::add(&self.metrics.catalog_reads, 1);
        olds.insert(key.to_string(), v.clone());
        Ok(v)
    }

    /// This write's entries of every kind but a table's (`stamped` gives a table's) with their lasting id (`OBJECT_ID`), by one
    /// rule over the registry's kinds, an extension's among them: one put with none takes its old value's, unless another put
    /// of this write carries that one (it moved there: a rename), else a new one, minted only at `format::OBJECT_IDS` (below it
    /// the entry keeps none, as it came: `kept_id`, `minted`). So CREATE gives one with no code
    /// of its kind's, ALTER and CREATE OR REPLACE keep it, and RENAME and UNDROP carry it in the value they move. A value that
    /// isn't a JSON object is left as it came. Few writes put such an entry: most put a table's, or none.
    /// With `tables`, a table's entry too (a lake whose format has no stamps yet, `STAMPS`: `stamped` gives it otherwise), by
    /// the same rule, its marks the seed: the id `stamped` would give it.
    async fn identified(&self, puts: &mut [(String, Bytes)], olds: &mut Olds, carried: &mut Carried, minting: &mut Minting, tables: bool) -> Result<()> {
        for i in 0..puts.len() {
            let (key, value) = &puts[i];
            if key.starts_with("t/") {
                // (a table's entry alone, as `stamped` reads it: what this build doesn't read as one stays as it came)
                if !tables || table_shape(value).is_none() || carried_id(value).is_some() {
                    continue;
                }
                // (as the entry was written, its id put last: no parse, and `stamped`'s rule, its marks the seed)
                let marks = top_str(value, "marks").map(str::to_string);
                let old = self.old(olds, &puts[i].0).await?;
                let id = match kept_id(old.as_deref(), puts, carried, marks.as_deref()) {
                    Some(id) => Some(id),
                    None => minted(minting, self, puts, carried).await?,
                };
                let Some(id) = id else { continue };
                puts[i].1 = Bytes::from(with_id(&puts[i].1, &id));
                continue;
            }
            if !kind_entry(key) || carried_id(value).is_some() || !matches!(serde_json::from_slice::<serde_json::Value>(value), Ok(serde_json::Value::Object(_))) {
                continue;
            }
            let old = self.old(olds, key).await?;
            let id = match kept_id(old.as_deref(), puts, carried, None) {
                Some(id) => Some(id),
                None => minted(minting, self, puts, carried).await?,
            };
            let Some(id) = id else { continue };
            puts[i].1 = Bytes::from(with_id(&puts[i].1, &id));
        }
        Ok(())
    }

    /// Leader: `key`'s record goes in with the next write, whoever's, unless that write puts it too (a later value). For a
    /// record that says nothing until something written after it does (`log::commit`: the row ids' counter), so that it costs
    /// no write; lost with this process if none comes. A write that fails leaves it to the next. One key at a time: a second replaces it.
    pub fn along(&self, key: &'static str, value: Vec<u8>) { *self.along.lock().unwrap() = Some((key, value)); }

    /// The record that waits to go along, if it is `key`'s: newer than what the catalog says.
    pub(crate) fn waits_along(&self, key: &str) -> Option<Vec<u8>> { self.along.lock().unwrap().as_ref().filter(|(k, _)| *k == key).map(|(_, value)| value.clone()) }

    /// A write, in its place in the order (`id`, the order's lock held, which it gives back): numbered, written, and sent on
    /// to commit. All of it, though its caller goes away meanwhile (invariant 531): left between the store's write and the
    /// rest, the store held a write that no catalog in memory was told of, this node's or a follower's, and the next write
    /// took its number.
    async fn ordered(&self, mut id: OwnedMutexGuard<u64>, writes: &mpsc::UnboundedSender<Write>, mut puts: Vec<(String, Bytes)>, deletes: Vec<String>, t1: Instant) -> Result<(Answer<()>, OwnedMutexGuard<u64>)> {
        let taken = self.along.lock().unwrap().take();
        if let Some((key, value)) = taken.as_ref().filter(|(key, _)| !puts.iter().any(|(k, _)| k == key)) {
            puts.push((key.to_string(), value.clone().into()));
        }
        // The commit number is the last put: the store takes the puts as they are, and the `Delta` keeps the same list.
        puts.push(("c".to_string(), Bytes::from(json(&*id))));
        let n: Option<u64> = puts.iter().find(|(k, _)| k == "n").map(|(_, v)| serde_json::from_slice(v)).transpose()?;
        let (kv, writes, stages) = (self.kv.clone(), writes.clone(), self.stages.clone());
        let (sent, last_n, left, along) = (self.sent.clone(), self.last_n.clone(), self.left.clone(), self.along.clone());
        let write = async move {
            let handle = match kv.write(&puts, &deletes).await {
                Ok(handle) => handle,
                Err(e) => {
                    // (a store that failed once may go on, as one still opening does: the next write takes the record, or a newer one)
                    let mut waits = along.lock().unwrap();
                    *waits = waits.take().or(taken);
                    return Err(e);
                }
            };
            let t2 = stages.stage("kv write", t1);
            if let Some(n) = n {
                last_n.store(n, Relaxed);
            }
            let (done, said) = oneshot::channel();
            let _ = writes.send((handle, Arc::new(Delta { id: *id, puts, deletes }), done, t2));
            sent.store(*id, Relaxed);
            *id += 1;
            Ok((left.answer(said), id))
        };
        // (one that ends with nobody waiting for it drops its answer, which counts it as left. Its asker's end counts it too, at
        // once: whoever comes next waits for the order it holds)
        let asked = self.left.asked();
        let wrote = self.tasks.to_its_end(write).await.map_err(|e| self.fenced(e));
        asked.heard();
        wrote
    }

    /// This write's table entries stamped with its commit `c` (`stamps::stamp`), in the write order: each entry's old value
    /// is the memtable's, a write still in flight included, so it is the one this write replaces. An entry written as it was
    /// stays as it was. The new entry, parsed here, is kept as the next read's parse (`parsed`).
    /// Each table entry also gets its lasting id here, by `identified`'s rule, where it has none (`TableMeta::object_id`), a new
    /// one only at `format::OBJECT_IDS`.
    async fn stamped(&self, puts: &mut [(String, Bytes)], c: u64, told: bool, olds: &mut Olds, carried: &mut Carried, minting: &mut Minting) -> Result<()> {
        let now = crate::log::now_ms();
        // (the log's last commit as of this write: the segment it commits, if it commits one, else the last before)
        let next = next_in(puts).unwrap_or_else(|| self.last_n.load(Relaxed));
        let n = next.saturating_sub(1);
        for i in 0..puts.len() {
            if !puts[i].0.starts_with("t/") {
                continue;
            }
            let old = self.old(olds, &puts[i].0).await?;
            if old.as_ref() == Some(&puts[i].1) {
                continue;
            }
            let Ok(mut new) = serde_json::from_slice::<TableMeta>(&puts[i].1) else { continue }; // (not an entry this build reads: as it came)
            if new.object_id.is_empty() {
                let id = match kept_id(old.as_deref(), puts, carried, new.marks.as_deref()) {
                    Some(id) => Some(id),
                    None => minted(minting, self, puts, carried).await?,
                };
                new.object_id = ObjectId(id.unwrap_or_default());
            }
            let (key, value) = &mut puts[i];
            let old = old.and_then(|raw| self.parsed(key, &raw).ok());
            crate::stamps::stamp(old.as_deref(), &mut new, c, n, now, told);
            *value = Bytes::from(json(&new));
            self.metas.lock().unwrap().put(key, value, &Arc::new(new));
        }
        Ok(())
    }

    /// This write's catalog hooks' records (`CatalogHook`): for each entry it puts or deletes that a hook reads, the records
    /// its old value had and its new one hasn't are deleted, and the new one's put. The old value is the memtable's, a write
    /// still in flight included: this runs in the write order, so it is the one this write replaces.
    async fn hooked(&self, puts: &mut Vec<(String, Bytes)>, deletes: &mut Vec<String>, olds: &mut Olds) -> Result<()> {
        let hooks = catalog_hooks();
        let reads: Vec<Vec<&str>> = hooks.iter().map(|h| (h.reads)(crate::registry::get())).collect(); // (a few prefixes each)
        let read = |k: &str| reads.iter().any(|ps| ps.iter().any(|p| k.starts_with(p)));
        // (a key both put and deleted ends deleted: `Kv::write`)
        let mut changed: BTreeMap<String, Option<Bytes>> = puts.iter().filter(|(k, _)| read(k)).map(|(k, v)| (k.clone(), Some(v.clone()))).collect();
        changed.extend(deletes.iter().filter(|k| read(k)).map(|k| (k.clone(), None)));
        let (mut put, mut gone) = (vec![], vec![]);
        for (key, new) in changed {
            let old = self.old(olds, &key).await?;
            if old == new { continue; } // (an entry written as it was: its records are as they were)
            for (h, _) in hooks.iter().zip(&reads).filter(|(_, ps)| ps.iter().any(|p| key.starts_with(p))) {
                let before = old.as_ref().map(|o| (h.derive)(&key, o)).unwrap_or_default();
                let after = new.as_ref().map(|n| (h.derive)(&key, n)).unwrap_or_default();
                gone.extend(before.iter().filter(|(k, _)| !after.iter().any(|(a, _)| a == k)).map(|(k, _)| k.clone()));
                put.extend(after.into_iter().filter(|(k, v)| !before.iter().any(|(b, w)| b == k && w == v)).map(|(k, v)| (k, Bytes::from(v))));
            }
        }
        crate::metrics::add(&self.metrics.catalog_writes, (put.len() + gone.len()) as u64);
        puts.extend(put);
        deletes.extend(gone);
        Ok(())
    }

    /// A leader's start: every catalog hook's records made again from the entries as they are, in one write, and kept by
    /// every write from then on (`hooked`). A release without the hook may have led the lake meanwhile, writing entries
    /// and not their records, and a lake from before has none: so each leader makes them whole once. It reads every entry
    /// the hooks read, in the write order: writes wait for it, once.
    pub async fn keep_records(&self) -> Result<()> {
        let hooks = catalog_hooks();
        let (true, Some(writes), false) = (self.kv.is_writer(), &self.writes, hooks.is_empty()) else { return Ok(()) };
        let t0 = Instant::now();
        let mut id = self.order.clone().lock_owned().await;
        let (mut puts, mut deletes) = (vec![], vec![]);
        for h in hooks {
            let mut all: BTreeMap<String, Vec<u8>> = BTreeMap::new();
            for p in (h.reads)(crate::registry::get()) {
                for (k, v) in self.entries_under(p, *id).await? {
                    all.extend((h.derive)(&k, &v));
                }
            }
            let held = self.entries_under(h.records, *id).await?;
            deletes.extend(held.keys().filter(|k| !all.contains_key(*k)).cloned());
            puts.extend(all.into_iter().filter(|(k, v)| held.get(k).is_none_or(|b| b.as_ref() != v.as_slice())).map(|(k, v)| (k, Bytes::from(v))));
        }
        let mut durable = None;
        if !puts.is_empty() || !deletes.is_empty() {
            crate::metrics::add(&self.metrics.catalog_writes, (puts.len() + deletes.len()) as u64);
            let t1 = self.stage("records", t0);
            let (said, order) = self.ordered(id, writes, puts, deletes, t1).await?;
            (durable, id) = (Some(said), order);
        }
        self.kept.store(true, Relaxed); // (under the order's lock: every write after this one keeps them)
        drop(id);
        if let Some(durable) = durable {
            durable.await?; // (a reader reads what is durable: until then it reads the entries)
        }
        self.whole.store(true, Relaxed);
        Ok(())
    }

    /// Every entry under `prefix`, for `keep_records` under the write order's lock (`next`: the next write's number): from
    /// the catalog in memory when it holds every write before that (a leader's, `open`: a write is in it before it is
    /// `committed`), else from the store. At 100,000 tables the store's two reads were most of the records' time.
    pub async fn entries_under(&self, prefix: &str, next: u64) -> Result<BTreeMap<String, Bytes>> {
        if self.in_memory(prefix, next) {
            let end = format!("{}0", prefix.strip_suffix('/').unwrap_or(prefix)); // (as `range_of`)
            let o = self.overlay.lock().unwrap();
            return Ok(o.range(prefix.to_string()..end).filter_map(|(k, (_, v))| Some((k.clone(), v.clone()?))).collect());
        }
        self.kv.scan_whole(range_of(prefix)).await.map_err(|e| self.fenced(e))
    }

    /// Does the catalog in memory hold every entry under `prefix` as of every write before `next` (`entries_under`)? Not
    /// inline data, which a leader reads from its store.
    pub fn in_memory(&self, prefix: &str, next: u64) -> bool {
        self.mirror.load(Relaxed) && !prefix.starts_with("d/") && self.committed() + 1 >= next
    }

    /// Are the catalog hooks' records whole and durable here (`keep_records`), so a reader may take them for the entries
    /// they index? Not who reads a draft: they index none of its entries (a commit's hooks make them).
    pub fn records_kept(&self) -> bool { self.whole.load(Relaxed) && self.draft().is_none() }
}


/// Records kept with the catalog's entries (redesign step 5, piece 10c): a feature that looks entries of some prefixes up
/// by something other than their key registers one, and each write of such an entry writes its records in the same
/// commit, from the entry's old and new values (`Catalog::hooked`). `ddl`'s keeps the folders each table uses (`fu/`).
#[derive(Clone, Copy)]
pub struct CatalogHook {
    pub name: &'static str,
    /// The prefixes of the entries it reads, as the registry gives them: a hook may read every kind that says it reads
    /// something (`Kind::lineage`), whichever extension adds it.
    pub reads: fn(&crate::registry::Registry) -> Vec<&'static str>,
    /// The prefix of its own records: every key under it is one of them, and no entry it reads is.
    pub records: &'static str,
    /// An entry's records (key and value): none for one it can't read.
    pub derive: fn(&str, &[u8]) -> Vec<(String, Vec<u8>)>,
}

/// The registry's catalog hooks.
#[derive(Default)]
pub struct CatalogHooks(Vec<CatalogHook>);

impl crate::registry::Section for CatalogHooks {
    const NAME: &'static str = "catalog hooks";
    fn check(&self, r: &crate::registry::Registry) -> std::result::Result<(), String> {
        let reads: Vec<Vec<&str>> = self.0.iter().map(|h| (h.reads)(r)).collect();
        for (i, h) in self.0.iter().enumerate() {
            if let Some(o) = self.0.iter().enumerate().find(|(j, o)| *j != i && reads[*j].iter().chain([&o.records]).any(|p| p.starts_with(h.records) || h.records.starts_with(p))) {
                return Err(format!("{}'s records ({}) are under {}'s", h.name, h.records, o.1.name));
            }
            if reads[i].iter().any(|p| p.starts_with(h.records) || h.records.starts_with(p)) {
                return Err(format!("{} reads its own records ({})", h.name, h.records));
            }
        }
        Ok(())
    }
}

impl CatalogHooks {
    pub fn add(&mut self, hook: CatalogHook) {
        self.0.push(hook);
    }
}

/// This build's catalog hooks (none in a build without an extension that adds one).
pub fn catalog_hooks() -> &'static [CatalogHook] {
    crate::registry::get().find::<CatalogHooks>().map_or(&[], |h| &h.0)
}

/// The keys under `prefix` (one that ends in `/`), as a range of the store's.
pub fn range_of(prefix: &str) -> std::ops::Range<Vec<u8>> {
    let end = format!("{}0", prefix.strip_suffix('/').unwrap_or(prefix)); // ('0' follows '/')
    prefix.as_bytes().to_vec()..end.into_bytes()
}

/// A table entry's shape, by its first key, its column record (`TableMeta`'s first field): Some(true) its list
/// (`{"list":`), Some(false) format 5's (`{"columns":`); None, an entry this build doesn't read as a table's.
fn table_shape(v: &[u8]) -> Option<bool> {
    match v {
        _ if v.starts_with(br#"{"list":"#) => Some(true),
        _ if v.starts_with(br#"{"columns":"#) => Some(false),
        _ => None,
    }
}

/// Each table entry is written in its lake's shape (redesign 1b, piece 6b): the one place that is chosen. Once the lake is
/// format 6 (`format::LISTS`), an entry still in format 5's (read before the raise, or new: `Record`) is written as its
/// list; below it, every entry is written in format 5's, so a 0.80 node reads it (one read as a list there came from
/// another lake). An entry begins with its column record (`table_shape`).
/// `format`: the lake's (read for a write with a table's entry).
fn listed(mut puts: Vec<(String, Vec<u8>)>, format: u32) -> Vec<(String, Vec<u8>)> {
    let shape = |k: &str, v: &[u8]| k.starts_with("t/").then(|| table_shape(v)).flatten();
    let lists = format >= crate::format::LISTS;
    for (k, v) in puts.iter_mut() {
        if shape(k, v) == Some(!lists) {
            if let Ok(mut t) = serde_json::from_slice::<TableMeta>(v) {
                t.record.listed = lists;
                *v = json(&t);
            }
        }
    }
    puts
}

/// `PONDRA_TRACE_COMMIT=1`: where a leader's commits spend their time, its catalog's own (`Catalog::stage`). Each stage
/// is the time since the one before it; once a minute one line on stderr gives each stage's p50 and p95 over that minute,
/// and how late a 10 ms sleep woke (`lag`: the runtime's own wait, which every stage pays when the node's cores are busy).
struct Stages(Mutex<(Instant, Vec<(&'static str, Vec<f64>)>)>);

/// Is `PONDRA_TRACE_COMMIT` set? (Read once: a setting.)
fn traced_commits() -> bool {
    static ON: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| crate::env::is_set("PONDRA_TRACE_COMMIT"));
    *ON
}

impl Stages {
    fn new() -> Stages { Stages(Mutex::new((Instant::now(), vec![]))) }

    /// A stage took from `since` to now; returns now, the next stage's start.
    fn stage(&self, stage: &'static str, since: Instant) -> Instant {
        let now = Instant::now();
        if !traced_commits() {
            return now;
        }
        let mut s = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let ms = now.duration_since(since).as_secs_f64() * 1e3;
        match s.1.iter_mut().find(|(n, _)| *n == stage) {
            Some((_, v)) => v.push(ms),
            None => s.1.push((stage, vec![ms])),
        }
        if now - s.0 >= Duration::from_secs(60) {
            let line: Vec<String> = s.1.iter_mut().map(|(n, v)| {
                v.sort_by(f64::total_cmp);
                let q = |p: f64| v[((v.len() - 1) as f64 * p) as usize];
                format!("{n} {:.3}/{:.3} ({})", q(0.5), q(0.95), v.len())
            }).collect();
            eprintln!("commit stages p50/p95 ms (count): {}", line.join(", "));
            *s = (now, vec![]);
        }
        now
    }

    /// How late a 10 ms sleep wakes, as the `lag` stage, while the catalog is (weak: it ends with it).
    fn sample_lag(stages: Weak<Stages>, node: &crate::node_state::NodeState) {
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            loop {
                let t = Instant::now();
                tokio::time::sleep(Duration::from_millis(10)).await;
                let Some(s) = stages.upgrade() else { return };
                s.stage("lag", t + Duration::from_millis(10));
            }
        });
    }
}

impl Catalog {
    /// A commit's stage took from `since` to now, with `PONDRA_TRACE_COMMIT` (`Stages`); returns now, the next stage's
    /// start.
    pub(crate) fn stage(&self, stage: &'static str, since: Instant) -> Instant { self.stages.stage(stage, since) }

    /// `fatal`, unless this node's own stop closed the catalog: then the write or read in flight
    /// fails and the stop goes on to give up the term. Restarting there led the term again, and its
    /// followers waited out the lease (`upgrade_check.py rolling`: a batch waited 5.8 s).
    fn fenced(&self, e: kv::Error) -> anyhow::Error {
        if self.closing.load(Relaxed) {
            return e.into();
        }
        fatal(e, &*self.life)
    }
}

/// A writer that was fenced out (a new leader took over) must stop at once: it restarts and
/// rejoins the cluster as a follower. (The upkeep's failures take this too: `kv::slate`.)
pub(crate) fn fatal(e: kv::Error, life: &dyn crate::lifecycle::Lifecycle) -> anyhow::Error {
    if e.closed() {
        eprintln!("catalog closed: {e}");
        life.restart("the catalog was closed (fenced by a newer leader)", &[]);
    }
    e.into()
}

/// `what` failed, and may have landed all the same: the node starts again, and reads what is there. Not where the store's own
/// runtime has ended (`kv::Error::gone`): the node ends with it, and this returns, for the task that asks to end too. A test that
/// ended with a write on its way restarted its process, which then ran every test over.
pub(crate) fn unsure(what: &str, e: &anyhow::Error, life: &dyn crate::lifecycle::Lifecycle) {
    eprintln!("{what} failed: {e:#}");
    if !e.downcast_ref::<kv::Error>().is_some_and(kv::Error::is_gone) {
        life.restart(&format!("{what} failed"), &[]);
    }
}

/// Test hook: `PONDRA_CRASH=after_seg_put:0.05,after_parquet_put:0.2` aborts the process at
/// that point with that probability, to prove crashes never lose or duplicate rows.
pub fn maybe_crash(point: &str, node: &crate::node_state::NodeState) {
    if node.stops_at(point) {
        panic!("the sim stopped this member at {point}"); // (its other tasks end as it is killed: `sim::Cluster::kill`)
    }
    if crash_rolled(point) {
        if !node.life.owns_process() {
            panic!("PONDRA_CRASH at {point}"); // (a library's node fails, its host stays: a vital loop's panic)
        }
        eprintln!("PONDRA_CRASH: aborting at {point}");
        std::process::abort();
    }
}

/// Whether `PONDRA_CRASH` names `point` and its roll comes up: `maybe_crash`'s test, for a point that
/// fails an operation (`memory::settle`'s second pass) rather than the process.
pub fn crash_rolled(point: &str) -> bool {
    let Some(spec) = crate::env::get("PONDRA_CRASH") else { return false };
    spec.split(',').filter_map(|p| p.split_once(':')).any(|(name, prob)| {
        let roll = (uuid::Uuid::new_v4().as_u128() % 1_000_000) as f64 / 1e6;
        name == point && roll < prob.parse().unwrap_or(0.0)
    })
}

/// How many partitions a query runs in here: one per core (`PONDRA_CORES` stands for another
/// machine's count), at least 2, so every node plans aggregations as partial + final (see
/// spmd.rs), and at most one per 24 MB of query memory. Each partition's sort keeps 10 MB aside to
/// merge what it spilled (DataFusion's default); on 4 cores with 50 MB the reserves took the
/// budget and the merge above them failed, and smaller reserves can't merge at all.
/// This is of `memory` for queries: a lake's are its node's (`Lake::partitions`, of `node_memory`), and a reader with no
/// node takes the process's (`memory_limit`).
pub fn partitions_of(memory: usize) -> usize {
    if crate::machine::process().one_loop() {
        return 1; // (a page has one thread and no runtime to start a partition's task on: `in_task.rs`)
    }
    static CORES: std::sync::OnceLock<usize> = std::sync::OnceLock::new(); // (every session asks: the cores are read from the cgroup's files)
    let cores = *CORES.get_or_init(|| crate::env::parse("PONDRA_CORES").unwrap_or_else(crate::env::cores));
    cores.min(memory / (24 << 20)).max(2)
}

/// A node's partitions: `partitions_of` its memory for queries (`node_memory`).
pub fn node_partitions(node: &NodeState) -> usize { partitions_of(node_memory(node)) }

/// What `Sending` holds before it sends a part: S3's and GCS's parts are 5 MiB at least (but the last).
const PART: usize = 8 << 20;

/// Is the object at `path` this lake's to delete? A branch never deletes its base's files (ADR-047): the base lets them go.
fn ours(path: &str) -> bool { !path.starts_with("_base/") }

/// A lake object on its way in parts (`Lake::send`): two parts at most in flight beside the one it is filling, so what it
/// holds stays about `3 * PART`. Each part is sent on a task of its own while the file goes on being encoded. Dropped
/// before `finish` (its statement failed, or its node stopped), the upload is taken back once its parts have ended, and
/// the SSD tier's file with it.
pub struct Sending {
    path: String,
    up: Option<Box<dyn object_store::MultipartUpload>>,
    held: Vec<u8>,
    parts: VecDeque<tokio::task::JoinHandle<object_store::Result<()>>>,
    disk: Option<crate::cache::DiskWrite>,
    sent: u64,
}

impl Sending {
    /// Where it goes.
    pub fn path(&self) -> &str { &self.path }

    /// `bytes`, after those before.
    pub async fn write(&mut self, bytes: Vec<u8>) -> Result<()> {
        if let Some(disk) = &mut self.disk {
            disk.write(&bytes);
        }
        self.sent += bytes.len() as u64;
        match self.held.is_empty() {
            true => self.held = bytes,
            false => self.held.extend_from_slice(&bytes),
        }
        while self.held.len() >= PART {
            let rest = self.held.split_off(PART);
            let part = std::mem::replace(&mut self.held, rest);
            self.part(part).await?;
        }
        Ok(())
    }

    async fn part(&mut self, bytes: Vec<u8>) -> Result<()> {
        let up = self.up.as_mut().context("an upload already ended")?;
        let sent = up.put_part(object_store::PutPayload::from(bytes));
        self.parts.push_back(crate::spawns::untracked(sent)); // (it ends by itself, soon: a node's stop drops this, whose `Drop` waits for it)
        while self.parts.len() > 2 {
            let first = self.parts.pop_front().expect("three");
            first.await.context("a part's upload")??;
        }
        Ok(())
    }

    /// The last of its bytes sent and the object made whole: its size.
    pub async fn finish(mut self, last: Vec<u8>) -> Result<u64> {
        self.write(last).await?;
        let rest = std::mem::take(&mut self.held);
        if !rest.is_empty() || self.parts.is_empty() {
            self.part(rest).await?;
        }
        while let Some(part) = self.parts.pop_front() {
            part.await.context("a part's upload")??;
        }
        self.up.take().context("an upload already ended")?.complete().await?;
        if let Some(disk) = self.disk.take() {
            disk.done();
        }
        Ok(self.sent)
    }
}

impl Drop for Sending {
    fn drop(&mut self) {
        if let Some(mut up) = self.up.take() {
            let parts = std::mem::take(&mut self.parts);
            // (untracked: a stop that cut it midway would leave the upload's parts kept, unseen, for ever)
            crate::spawns::untracked(async move {
                for part in parts {
                    let _ = part.await;
                }
                let _ = up.abort().await;
            });
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use object_store::local::LocalFileSystem;
    use pondra_platform::folders::Local;

    /// A leader on its log that wrote its snapshot, and has opened the store since (`followed`), writes another as it stops, though it
    /// committed nothing in between: the log then ends with a commit, not with the store's empty file, so the next one goes on from the log.
    #[tokio::test]
    async fn a_store_opened_since_the_last_snapshot_leaves_a_log_that_ends_with_a_commit() -> Result<()> {
        use futures::TryStreamExt;
        let (store, node): (Store, _) = (Arc::new(object_store::memory::InMemory::new()), crate::node_state::NodeState::unhosted());
        // (a bucket's catalog: a folder's log is as cheap to read as a snapshot, so none is due for it)
        let open = |view| crate::kv::leader(view, store.clone(), "memory://t", None, false, node.clone());
        // (commit `n`, put by the store itself: a catalog's own commits wait for a lake's loops)
        async fn commit(cat: &Catalog, n: u64) -> Result<()> {
            let wrote = cat.kv.write(&[("c".to_string(), Bytes::from(n.to_string())), (format!("x/{n}"), Bytes::from_static(b"1"))], &[]).await?;
            cat.kv.hurry();
            Ok(wrote.durable().await?)
        }
        // (as a stop takes it: `Lake::leave`)
        async fn taken(cat: &Catalog, term: u64) -> Result<bool> {
            match cat.snapshot_taken(term, true).await? {
                Some(write) => write.await.map(|()| true),
                None => Ok(false),
            }
        }
        let first = Catalog::writer(open(None).await?, Instant::now(), &node).await?;
        commit(&first, 1).await?;
        assert!(taken(&first, 1).await?, "a snapshot, which a view needs");
        first.close().await?;
        let view = crate::kv::view(&store).await;
        assert!(view.is_some(), "the lake's view");
        let cat = Catalog::writer(open(view).await?, Instant::now(), &node).await?;
        let last = || async {
            let log: Vec<_> = store.list(Some(&"catalog/wal".into())).try_collect().await.unwrap();
            log.into_iter().max_by(|a, b| a.location.cmp(&b.location)).unwrap().size
        };
        commit(&cat, 2).await?;
        assert!(taken(&cat, 2).await?, "its own");
        cat.followed();
        cat.tend().await?;
        assert_eq!(last().await, 0, "the store's own file ends the log");
        assert!(taken(&cat, 2).await?, "another, though nothing was committed");
        assert!(last().await > 0, "a commit ends the log");
        assert!(!taken(&cat, 2).await?, "and no third");
        cat.close().await?;
        assert_eq!(crate::kv::view(&store).await.map(|v| v.last()), cat.log_end(), "the next goes on from there");
        Ok(())
    }

    /// A snapshot is due with 32 log files since the last try after 3 s, and with fewer a minute after it; never within the wait
    /// (3 s, or a minute after an error), and a minute later only after an error.
    #[test]
    fn a_snapshot_is_due_by_its_files_after_its_wait_or_a_minute_after_its_try() {
        let t = Instant::now();
        let at = |wait: Duration| Snapshotted { last: None, tried: t, wait };
        let (three, minute) = (Duration::from_secs(3), Duration::from_secs(60));
        assert!(snapshot_due_at(&at(three), t + three, 32), "32 files after 3 s");
        assert!(!snapshot_due_at(&at(three), t + three, 31), "31 are not enough before a minute");
        assert!(snapshot_due_at(&at(three), t + minute, 0), "a minute after the last try, whatever the files");
        assert!(!snapshot_due_at(&at(three), t + Duration::from_secs(2), 32), "within the wait, whatever the files");
        assert!(!snapshot_due_at(&at(minute), t + Duration::from_secs(30), 32), "after an error: not within a minute");
        assert!(snapshot_due_at(&at(minute), t + minute, 0), "after an error: a minute later");
    }

    /// A lake's `inside` takes what is in the lake, and refuses what leaves its folder, escaped or not (`%2E%2E`, `..\`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inside_refuses_what_leaves_the_lake() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-inside-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let root = dir.display().to_string();
        assert_eq!(lake.inside(&format!("{root}/data/ice/metadata/v1.metadata.json")).as_deref(), Some("data/ice/metadata/v1.metadata.json"));
        assert_eq!(lake.inside(&format!("file://{root}/data/ice/metadata/v1.metadata.json")).as_deref(), Some("data/ice/metadata/v1.metadata.json"));
        assert_eq!(lake.inside(&format!("{root}/data/ice/%2E%2E/o/x")), None, "an escaped `..` leaves the folder");
        assert_eq!(lake.inside(&format!("{root}/data/ice/..\\o\\x")), None, "a backslash `..` leaves it too");
        assert_eq!(lake.inside(&format!("{root}/data/./ice")), None);
        assert_eq!(lake.inside("/elsewhere/data/ice/x"), None, "outside the lake");
        // (a letter outside ASCII is escaped in the store's own name of a file, and so in its address)
        let (file, at) = ("data/Çocuk/a.parquet", format!("{root}/data/%C3%87ocuk/a.parquet"));
        lake.store.put(&Path::from(file), Bytes::from_static(b"1").into()).await?;
        assert_eq!((lake.full(file), lake.inside(&at).as_deref()), (at.clone(), Some(file)));
        assert_eq!(lake.full("data/Çocuk/"), format!("{root}/data/%C3%87ocuk/"));
        assert_eq!(std::fs::read(&at)?, b"1", "the file is at its address");
        assert_eq!(crate::scan::listed("s3://b/data/%C3%87ocuk/a.parquet")?.prefix().as_ref(), "data/%C3%87ocuk/a.parquet", "listed as it is");
        // (a name with a `%`, or one that looks escaped, is that name both ways)
        for own in ["data/a%20b/x", "files/100%.csv", "files/%C3%87.csv", "files/é%.csv", "files/%é%C3%87.csv"] {
            assert_eq!((lake.full(own), lake.inside(&lake.full(own)).as_deref()), (format!("{root}/{own}"), Some(own)));
        }
        Ok(())
    }

    /// Whoever reads the leader's version and then its rows has the rows of every commit up to it (invariant 575): an answer kept by
    /// that version would else be kept without the rows of its last commit, until the table's next one. 300 commits, each of one
    /// segment, watched from another thread all the while.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commits_rows_are_readable_before_the_version_says_it_is_there() -> Result<()> {
        let lake = Lake::open(&format!("memory://seen-{}", uuid::Uuid::new_v4().simple()), true, false, NodeState::unhosted()).await?;
        let (version, rows) = (lake.cat.version().context("a leader's version")?, lake.visible());
        let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watcher = std::thread::spawn({
            let (lake, ended) = (lake.clone(), ended.clone());
            move || {
                let mut behind = vec![];
                while !ended.load(Relaxed) {
                    let commits = lake.cat.version().map_or(0, |v| v - version);
                    let segments = lake.visible() - rows;
                    if segments < commits {
                        behind.push((commits, segments));
                    }
                }
                behind
            }
        });
        for i in 1..=300 {
            lake.cat.write(vec![("n".into(), json(&(rows + 1 + i)))], &[]).await?.await?;
            assert_eq!((lake.cat.version(), lake.visible()), (Some(version + i), rows + i), "commit {i}, answered");
        }
        ended.store(true, Relaxed);
        assert_eq!(watcher.join().unwrap(), vec![], "(commits the version says, segments readable) while they landed");
        Ok(())
    }

    /// A node opens one SSD tier per folder (`disk_tier`): a second call for a url gets the first's, another url gets another,
    /// and once both are gone a call opens a new one. No cache folder on this machine: the test says nothing (returns early).
    #[tokio::test]
    async fn a_node_opens_one_tier_per_folder() {
        let node = NodeState::unhosted();
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let url = format!("s3://pondra-test-{}/lake", uuid::Uuid::new_v4().simple());
        let other = format!("s3://pondra-test-{}/lake", uuid::Uuid::new_v4().simple());
        let Some(first) = disk_tier(&url, &store, &node) else { return }; // (no cache folder here: no tier to share)
        let again = disk_tier(&url, &store, &node).expect("a second lake of this url gets a tier");
        assert!(Arc::ptr_eq(&first, &again), "one tier per folder");
        let second = disk_tier(&other, &store, &node).expect("another folder gets another tier");
        assert!(!Arc::ptr_eq(&first, &second), "another folder, another tier");
        let (dir_first, dir_second) = (first.dir.clone(), second.dir.clone());
        let old = Arc::downgrade(&first); // (a weak pointer keeps the old tier's address from being reused)
        drop((first, again));
        assert!(old.upgrade().is_none(), "the tier goes with the last lake that reads it");
        let third = disk_tier(&url, &store, &node).expect("a new tier once both are gone");
        assert!(!std::ptr::eq(Arc::as_ptr(&third), old.as_ptr()), "a new tier, not the old one");
        for dir in [dir_first, dir_second, third.dir.clone()] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// The warm-up fetches a prefix of its objects, in order, and stops once the bytes it fetched reach the cap; no cap, none.
    #[tokio::test]
    async fn warming_takes_the_objects_up_to_the_cap() {
        let sizes = [4u64, 4, 4, 4];
        let taken = Mutex::new(vec![]);
        let fetch = |key: String| {
            let i: usize = key.parse().unwrap();
            taken.lock().unwrap().push(i);
            async move { sizes[i] }
        };
        let keys = || (0..4).map(|i: usize| i.to_string());
        assert_eq!(warm_up_to(keys(), 10, &fetch).await, 12, "4 + 4 + 4 pass 10: the fourth is not fetched");
        assert_eq!(std::mem::take(&mut *taken.lock().unwrap()), vec![0, 1, 2]);
        assert_eq!(warm_up_to(keys(), 8, &fetch).await, 8, "a cap reached exactly: the second is the last");
        assert_eq!(std::mem::take(&mut *taken.lock().unwrap()), vec![0, 1]);
        assert_eq!(warm_up_to(keys(), 0, &fetch).await, 0, "no cap: nothing");
        assert!(taken.lock().unwrap().is_empty());
    }

    /// A parsed entry keeps a copy of its raw bytes, never a slice of the buffer they came in: a follower's come in its
    /// leader's stream frames, and a kept slice would hold the frame's whole buffer while the entry lives (the 11-07 soak
    /// days' followers grew ~1.7 MB a minute so, with 65,536 segment entries kept). Found again by its bytes.
    #[test]
    fn a_parsed_entry_keeps_a_copy_not_the_buffer_it_came_in() {
        let frame = Bytes::from(vec![7u8; 1 << 20]);
        let raw = frame.slice(10..90);
        let mut parsed = Parsed::<u32>::new(4, 1 << 20, |_, raw| raw);
        parsed.put("k", &raw, &Arc::new(1));
        let (held, _) = parsed.by_key.get("k").expect("kept");
        assert_eq!(held, &raw);
        assert_ne!(held.as_ptr(), raw.as_ptr(), "its own copy, not a slice of the frame");
        drop(frame);
        assert_eq!(parsed.get("k", &raw).as_deref(), Some(&1), "found again by its bytes");
        assert_eq!(parsed.get("k", &Bytes::from_static(&[8; 80])), None, "other bytes: parsed again");
    }

    #[test]
    fn placed_changes_with_the_order_an_insert_fills() {
        // (11-03 audit M9: the leader refuses rows a node put by another order, `log::Ack::moved`)
        let m = TableMeta::with_columns(vec![("a".into(), "Int32".into()), ("b".into(), "Int32".into())]);
        let mut moved = m.clone();
        moved.set_order(vec!["b".into(), "a".into()]);
        let mut back = moved.clone();
        back.set_order(vec!["a".into(), "b".into()]);
        let mut renamed = m.clone();
        renamed.rename_column("a", "x");
        let mut added = m.clone();
        added.add_column("c", "Int32", None, None);
        let mut dropped = added.clone();
        dropped.drop_column("c");
        assert_ne!(m.placed(), moved.placed(), "a move");
        assert_eq!(m.placed(), back.placed(), "moved back: the same places");
        assert_eq!(m.placed(), renamed.placed(), "a rename puts nothing elsewhere");
        assert_ne!(m.placed(), added.placed(), "a column more");
        assert_eq!(m.placed(), dropped.placed(), "a dropped column isn't filled");
        // (11-07 audit L3: values a node put by an order that is the first columns of the table's are where they go)
        assert!(m.places(m.placed()) && moved.places(moved.placed()), "its own order");
        assert!(added.places(m.placed()), "the order before a column was added at the end: its first columns");
        assert!(!m.places(added.placed()), "an order with a column more");
        assert!(!moved.places(m.placed()) && !m.places(moved.placed()), "a move");
        let mut first = m.clone();
        let c = first.add_column("c", "Int32", None, None);
        first.set_order(vec![c, "a".into(), "b".into()]);
        assert!(!first.places(m.placed()), "a column added before the others");
        let mut gone = added.clone();
        gone.drop_column("b");
        assert!(!gone.places(m.placed()) && !gone.places(added.placed()), "a column dropped from among them");
    }

    #[test]
    fn a_place_is_a_folder_a_bucket_memory_or_a_node_and_no_other_scheme() {
        assert_eq!(place("/a").unwrap(), Place::Folder);
        assert_eq!(place("a/b").unwrap(), Place::Folder);
        assert_eq!(place("s3://b/x").unwrap(), Place::Bucket);
        assert_eq!(place("memory://x").unwrap(), Place::Memory);
        #[cfg(feature = "doors")]
        assert_eq!(place("pondra://h:1").unwrap(), Place::Served);
        for url in ["https://../../x", "file:///a", "r2://b"] {
            assert_eq!(crate::codes::of(&place(url).unwrap_err()), "22023", "{url} is no place a lake can be");
            assert!(open_store(url, None).is_err(), "{url} is refused before a folder is made of it");
        }
    }

    #[test]
    fn merges_read_as_many_runs_as_their_memory_and_files_allow() {
        // (B50, 10-31: under a 2 GB cap a GROUP BY's merge took 5 runs at once and made several passes; its runs number
        // up to 64 a partition there. A window's sorts take half a share's worth: at the window check's 256 MB it passes
        // at 16 and is refused at 32)
        assert_eq!(merge_files(4), 64);
        assert_eq!(merge_files(16), 32, "512 files over the partitions");
        assert_eq!(merge_files(256), 4, "4 at least");
        assert_eq!(merge_fan_in(683 << 20, 4), 21);
        assert_eq!(merge_fan_in(256 << 20, 4), 8);
        assert_eq!(merge_fan_in(64 << 20, 4), 4, "4 at least");
        assert_eq!(merge_fan_in(5 << 30, 4), 64, "64 at most");
    }

    #[test]
    fn catching_up_is_cannot_connect_now() {
        assert_eq!(crate::codes::of(&anyhow::anyhow!("{}", CATCHING_UP)), "57P03");
    }

    /// What a read never sees is quiet, and anything else in the same commit makes it loud
    /// (invariant 224): `harness.py remembered` asks around the audit log's line and a new lake's keys.
    #[test]
    fn quiet_is_what_no_read_sees() {
        let id = "0123456789abcdef0123456789abcdef";
        let seg = |table: &str| serde_json::json!({"path": "", "parts": {table: [[0, 10, 1]]}, "ts_ms": 1}).to_string();
        let quiet_of = |puts: &[(&str, &str)]| quiet(&Delta { id: 9, puts: puts.iter().map(|(k, v)| (k.to_string(), Bytes::from(v.to_string()))).collect(), deletes: vec![] });
        let audit = seg(crate::records::AUDIT);
        let (history, user) = (seg(crate::records::HISTORY), seg("r_t"));
        let (audit_p, history_p) = (format!("p/audit-{id}"), format!("p/history-{id}"));
        assert!(quiet_of(&[("t/pondra$audit", "{}"), ("c", "9")]), "the audit log's table made");
        assert!(quiet_of(&[("d/3", "x"), ("s/3", &audit), (&audit_p, "1"), ("n", "4"), ("c", "9")]), "the audit log's rows");
        assert!(quiet_of(&[("d/4", "x"), ("s/4", &history), (&history_p, "1"), ("n", "5"), ("c", "9")]), "the history's rows");
        assert!(quiet_of(&[("n", "4"), ("b", "2"), (QUIET, "true"), ("c", "9")]), "a row-id block taken");
        assert!(quiet_of(&[(crate::records::LAKE_KEYS, "{}"), ("c", "9")]), "the lake's own keys");
        assert!(!quiet_of(&[("n", "4"), ("b", "2"), ("c", "9")]), "unmarked numbers are loud");
        assert!(!quiet_of(&[("t/r_t", "{}"), ("c", "9")]), "a table's entry");
        assert!(!quiet_of(&[("d/3", "x"), ("s/3", &user), ("p/sql:1", "1"), ("n", "4"), ("c", "9")]), "a table's rows");
        assert!(!quiet_of(&[("d/3", "x"), ("s/3", &user), (QUIET, "true"), ("c", "9")]), "a table's rows, marked");
        assert!(!quiet_of(&[("p/audit-x", "1"), ("c", "9")]), "a producer only named like the audit log's");
        assert!(!quiet_of(&[("d/3", "x"), ("s/3", &audit), (&audit_p, "1"), ("v/a_view", "{}"), ("c", "9")]), "the audit log's rows with a view's entry");
        // An installed extension's record moves `rest`, which the engine keeps its list of them by (`extension::listed`).
        let xt = Delta { id: 9, puts: vec![("xt/words".into(), Bytes::from("{}")), ("c".into(), Bytes::from("9"))], deletes: vec![] };
        assert!(!quiet(&xt) && tables_changed(&xt, Some(&[])).is_none(), "an extension's record");
        // A catalog hook's records follow their entries (the engine's folder records, `fu/`): as quiet as the entries.
        for h in catalog_hooks() {
            let record = format!("{}x/pondra$audit", h.records);
            assert!(quiet_of(&[("t/pondra$audit", "{}"), (&record, "own"), ("c", "9")]), "the audit log's table made, with its {} records", h.name);
            assert!(!quiet_of(&[("t/r_t", "{}"), (&record, "own"), ("c", "9")]), "a table's entry, with its {} records", h.name);
            assert!(quiet_of(&[(&record, "own"), ("c", "9")]), "{} records alone (`keep_records`)", h.name);
        }
        // Expiries, the old marks' marker and the marks they delete count neither way (`log::EXPIRY`).
        let expiry = |due: u64, p: &str| format!("{}{due:020}/{p}", crate::log::EXPIRY);
        let quiet_with = |puts: &[(&str, &str)], deletes: &[&str]| quiet(&Delta { id: 9, puts: puts.iter().map(|(k, v)| (k.to_string(), Bytes::from(v.to_string()))).collect(), deletes: deletes.iter().map(|k| k.to_string()).collect() });
        let (expiring, marker) = (expiry(5, "sql:auto-x"), format!("{}~old", crate::log::EXPIRY));
        assert!(quiet_with(&[("d/4", "x"), ("s/4", &history), (&history_p, "1"), ("n", "5"), ("c", "9")], &[&expiring, "p/sql:auto-y"]), "the history's rows, with marks expiring and gone");
        assert!(quiet_with(&[("d/4", "x"), ("s/4", &history), (&history_p, "1"), (&expiring, "1"), (&marker, "\"Done\""), ("n", "5"), ("c", "9")], &[]), "the history's rows, with expiries and the marker put");
        assert!(quiet_with(&[(QUIET, "true"), (&expiring, "1"), ("n", "4"), ("b", "2"), ("c", "9")], &[]), "a row-id block taken, with an expiry put");
        assert!(!quiet_with(&[("d/3", "x"), ("s/3", &user), (&expiring, "1"), ("n", "4"), ("c", "9")], &[]), "a table's rows keep the commit loud");
        assert!(!quiet_with(&[("d/3", "x"), ("s/3", &user), ("c", "9")], &["p/sql:auto-y"]), "a table's rows keep the commit loud, with a mark gone");
        assert!(!quiet_with(&[(&expiring, "1"), (&marker, "\"Done\""), ("n", "4"), ("c", "9")], &[]), "expiries alone are as loud as nothing: unmarked numbers are loud");
    }

    /// `Touched::forget` and `staged_gone`: a staged table a commit deletes and puts none back is forgotten, and a user's
    /// table, a staged one put back, or a name never noted, is kept or ignored as it was.
    #[test]
    fn a_deleted_staged_table_is_forgotten() {
        let d = |puts: &[&str], deletes: &[&str]| Delta { id: 9, puts: puts.iter().map(|k| (k.to_string(), Bytes::from("{}"))).collect(), deletes: deletes.iter().map(|k| k.to_string()).collect() };
        let mut t = Touched::default();
        t.note(1, Some(BTreeMap::from([("a".to_string(), true), ("b".to_string(), true), ("c$new-0123abcd".to_string(), true), ("e$new-0123abcd".to_string(), true)])), false, Some(&[]));
        assert_eq!(staged_gone(&d(&["t/c$new-0123abcd"], &["t/c$new-0123abcd"])), Vec::<String>::new(), "put back: kept");
        assert_eq!(staged_gone(&d(&["t/a"], &["t/e$new-0123abcd"])), vec!["e$new-0123abcd".to_string()], "a staged table renamed in: its old name goes");
        assert_eq!(staged_gone(&d(&[], &["t/a", "t/b"])), Vec::<String>::new(), "a user's dropped table is not forgotten");
        t.forget(staged_gone(&d(&[], &["t/a", "t/b", "t/c$new-0123abcd"])));
        assert!(!t.tables.contains_key("c$new-0123abcd"), "the staged table is forgotten");
        assert!(t.tables.contains_key("a") && t.tables.contains_key("b"), "the user's tables stay");
        assert!(t.tables.contains_key("e$new-0123abcd"), "a staged name no commit deleted stays");
        t.note(10, Some(BTreeMap::from([("c$new-0123abcd".to_string(), true)])), false, Some(&[]));
        assert_eq!(t.tables.get("c$new-0123abcd"), Some(&(10, 10, 0)), "a name made again is noted from its new commit");
    }

    /// Which tables a commit changed, and whether their entries (`tables_changed`): a segment names its tables' rows, a `t/`
    /// key an entry; numbers and sequences' state change none; a view's record or a grant changes what a read may see.
    #[test]
    fn a_commit_says_which_tables_it_changed() {
        let seg = |table: &str| serde_json::json!({"path": "", "parts": {table: [[0, 10, 1]]}, "ts_ms": 1}).to_string();
        let changed = |puts: &[(&str, &str)], deletes: &[&str]| {
            let d = Delta { id: 9, puts: puts.iter().map(|(k, v)| (k.to_string(), Bytes::from(v.to_string()))).collect(), deletes: deletes.iter().map(|k| k.to_string()).collect() };
            tables_changed(&d, segments_in(d.puts.iter().map(|(k, v)| (k, v))).as_deref())
        };
        let says = |t: &[(&str, bool)]| Some(t.iter().map(|(n, e)| (n.to_string(), *e)).collect::<BTreeMap<String, bool>>());
        assert_eq!(changed(&[("s/3", &seg("a")), ("c", "9")], &[]), says(&[("a", false)]), "a plain insert: a's rows");
        assert_eq!(changed(&[("t/a", "{}"), ("c", "9")], &[]), says(&[("a", true)]), "a table's entry");
        assert_eq!(changed(&[("t/a", "{}")], &["t/b"]), says(&[("a", true), ("b", true)]), "a table's entry, and one dropped");
        assert_eq!(changed(&[("t/a", "{}"), ("s/3", &format!("{{\"path\":\"\",\"parts\":{{\"a\":[[0,10,1]],\"b\":[[10,10,1]]}},\"ts_ms\":1}}"))], &[]), says(&[("a", true), ("b", false)]), "an entry and a segment for both");
        assert_eq!(changed(&[("s/3", &seg("a$deleted")), ("c", "9")], &[]), says(&[("a$deleted", false), ("a", false)]), "a DELETE's rows, kept under the table's name");
        assert_eq!(changed(&[("n", "4"), ("b", "2"), ("c", "9")], &[]), says(&[]), "numbers alone change no table");
        assert_eq!(changed(&[("sq/s", "{}"), ("c", "9")], &[]), says(&[]), "a sequence's state");
        assert_eq!(changed(&[("ld/u/9f", "{}"), ("s/3", &seg("u")), ("p/job:x", "1"), ("c", "9")], &[]), says(&[("u", false)]), "a COPY INTO's load record, and its rows");
        assert_eq!(changed(&[("q/v", "{}")], &[]), None, "a view changes what a read may see");
        assert_eq!(changed(&[("t/a", "{}"), ("q/v", "{}")], &[]), None, "a table and a view");
        assert_eq!(changed(&[], &["s/3"]), says(&[]), "a segment dropped by retention");
        assert_eq!(changed(&[("s.t", "{}")], &[]), None, "a key no commit is known to write");
        assert_eq!(changed(&[("s/3", &seg("s.t")), ("c", "9")], &[]), says(&[("s.t", false)]), "a schema's table's rows, whole name");
        for h in catalog_hooks() {
            let record = format!("{}x/pondra$audit", h.records);
            assert_eq!(changed(&[("t/a", "{}"), (&record, "own"), ("c", "9")], &[]), says(&[("a", true)]), "a table's entry, with its {} records", h.name);
        }
    }

    /// A catalog read whole notes its segments' tables, so the log is known from 0 (`Touched::log_from`); but where a segment
    /// streamed before it couldn't be read (`unread`), the segments at or below it stay unknown, until the next one.
    #[test]
    fn a_seed_after_an_unread_segment_keeps_the_log_below_it_unknown() {
        let mut t = Touched::default();
        t.log_from(5, Some(&[(3, vec!["a".to_string()])]));
        assert_eq!((t.log, t.tables["a"].2), (Some((0, 5)), 3), "every segment at or below 5 noted");
        t.note(6, None, false, None);
        t.log_from(7, Some(&[(3, vec!["a".to_string()])]));
        assert_eq!(t.log, Some((7, 7)), "one streamed before it couldn't be read: those at or below 7 stay unknown");
        t.log_from(7, Some(&[(3, vec!["a".to_string()])]));
        assert_eq!(t.log, Some((0, 7)), "the next catalog read whole knows them");
        t.log_from(8, None);
        assert_eq!(t.log, Some((8, 8)), "one of its own it couldn't read: unknown");
    }

    /// A change a page's caller sees keeps its id and only the keys it may hold: a change with nothing kept is still
    /// a change, so the ids the page sees run on without a gap.
    #[test]
    fn only_keeps_the_keys_asked_and_the_id() {
        let d = Delta { id: 7, puts: vec![("t/a".into(), Bytes::from("1")), ("z/auth".into(), Bytes::from("2"))], deletes: vec!["z/old".into(), "t/b".into()] };
        let kept = d.only(|k| !k.starts_with("z/"));
        assert_eq!(kept.id, 7);
        assert_eq!(kept.puts.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(), ["t/a"]);
        assert_eq!(kept.deletes, ["t/b"]);
        assert_eq!(d.only(|_| false).id, 7, "an empty change keeps its id");
        assert!(d.only(|_| false).puts.is_empty() && d.only(|_| false).deletes.is_empty());
    }

    /// `--ack auto` counts followers' copies once two of them do (a lake of 3 or more nodes); `replicated` from the first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn auto_acks_wait_for_copies_from_three_nodes() -> Result<()> {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let mut cat = { let node = NodeState::unhosted(); Catalog::writer(kv::writer(store, "memory://t", None, true, node.clone()).await?, Instant::now(), &node).await? };
        let members = |n: usize| (0..n).map(|i| format!("10.0.0.{i}:8080")).collect::<Vec<_>>();
        (cat.replicas, cat.auto) = (2, true);
        let auto: Vec<usize> = (0..4).map(|n| { cat.set_members(members(n)); cat.need() }).collect();
        assert_eq!(auto, [0, 0, 1, 1], "the bucket's alone below 3 nodes, a follower's copy from 3");
        let listed: Vec<usize> = (0..4).map(|n| cat.counted(members(n)).len()).collect();
        assert_eq!(listed, [0, 0, 2, 3], "\"m\" lists no follower below 3 nodes, so a next leader waits for none");
        (cat.replicas, cat.auto) = (2, false);
        let replicated: Vec<usize> = (0..3).map(|n| { cat.set_members(members(n)); cat.need() }).collect();
        assert_eq!(replicated, [1, 1, 1], "a follower's copy, or the bucket while none holds it");
        assert_eq!(cat.counted(members(1)), members(1), "replicated: every live follower is listed");
        cat.replicas = 1;
        assert_eq!(cat.need(), 0);
        Ok(())
    }

    /// A lake in memory that writes, for the keyed changes' tests (`write_with`): opened, so its commits run and a write's
    /// receiver fires once it is durable.
    async fn in_memory_writer() -> Result<Arc<Lake>> {
        Lake::open(&format!("memory://amend-{}", uuid::Uuid::new_v4().simple()), true, false, NodeState::unhosted()).await
    }

    /// A write whose caller goes away at any moment of it is made whole or not at all (invariant 531): the catalog in memory
    /// holds what the store does, and no two writes share a number. Left between the store's write and the rest, it was in
    /// the store alone, until this node started again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_left_halfway_is_whole_or_nothing() -> Result<()> {
        let lake = in_memory_writer().await?;
        let cat = &lake.cat;
        let (first, mut made) = (*cat.order.lock().await, 0);
        for polls in 0..40 {
            let key = format!("x/{polls}");
            let mut write = Box::pin(cat.write(vec![(key.clone(), b"1".to_vec())], &[]));
            for _ in 0..polls {
                if futures::poll!(&mut write).is_ready() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            drop(write);
            cat.settled().await;
            let (in_store, in_memory) = (cat.kv.get(&key, false).await?, cat.get_raw(&key).await?);
            assert_eq!(in_store, in_memory, "left after {polls} polls");
            made += u64::from(in_store.is_some());
            assert_eq!(*cat.order.lock().await, first + made, "a number each, after {polls} polls");
        }
        assert!(made > 0, "some were made");
        cat.close().await
    }

    /// `amend` reads a write still in flight: the value the write order holds, not the one committed before it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn amend_reads_a_write_still_in_flight() -> Result<()> {
        let lake = in_memory_writer().await?;
        let cat = &lake.cat;
        let _in_flight = cat.write(vec![("x/a".into(), b"1".to_vec())], &[]).await?; // (not awaited)
        assert!(cat.amend("x/a", |old| {
            assert_eq!(old, Some(&b"1"[..]), "the write still in flight");
            Ok(Some(b"2".to_vec()))
        }).await?);
        assert_eq!(cat.get_raw("x/a").await?.as_deref(), Some(&b"2"[..]));
        Ok(())
    }

    /// Waits until a follower's own view of the bucket has commit `c` (its writer checkpointed it), and refreshes it.
    async fn viewed(reader: &Lake, c: u64) -> Result<()> {
        let since = Instant::now();
        while reader.cat.view_now().await? < c {
            anyhow::ensure!(since.elapsed() < Duration::from_secs(10), "the reader's view never had commit {c}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        reader.cat.refresh().await
    }

    /// A follower that missed commits in its stream goes on answering what it answered until its own view has them, then
    /// changes over in one step: no read sees less than one before it, a second gap meanwhile or not, and a write past the
    /// gap is waited for by name (`holds`). It answered from its view at once, as old as the last flush: a writer's batch
    /// 714, then 707 (12-21, resilience's `restart`, a leader back at its own address).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_gap_in_the_stream_takes_no_read_back() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-gap-reads-{}", uuid::Uuid::new_v4()));
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        // Commit `i` puts t/x = i and makes i the log's end; `ids[i]` is its number.
        let puts = |i: u64| vec![("t/x".to_string(), json(&i)), ("n".to_string(), json(&(i + 1)))];
        let mut ids = vec![0];
        let mut commit = async |upto: u64| {
            for i in ids.len() as u64..=upto {
                writer.cat.commit(puts(i), &[]).await?;
                ids.push(writer.cat.committed());
            }
            anyhow::Ok(ids.clone())
        };
        commit(1).await?;
        writer.cat.checkpoint().await?; // (a reader's view sees only what is flushed)
        let reader = Lake::open(dir.to_str().unwrap(), false, true, crate::node_state::NodeState::unhosted()).await?;
        commit(7).await?;
        writer.cat.checkpoint().await?;
        let ids = commit(9).await?;
        let sent = |ids: &[u64], i: u64, more: usize| {
            let id = ids[i as usize];
            let puts = puts(i).into_iter().chain([("c".to_string(), json(&id)), ("d/big".to_string(), vec![0; more])]);
            reader.cat.apply(&Delta { id, puts: puts.map(|(k, v)| (k, Bytes::from(v))).collect(), deletes: vec![] })
        };
        let stream = |i: u64| sent(&ids, i, 0);
        let reads = async || anyhow::Ok((reader.cat.get::<u64>("t/x").await?, reader.visible()));
        assert_eq!(reads().await?, (Some(1), 1), "as it opened");
        (stream(2), stream(3));
        assert_eq!(reads().await?, (Some(3), 3), "as streamed");
        let kept = reader.cat.seen(["x".to_string()], Part::Rows, reader.cat.version().context("it holds the whole catalog")?).context("read at its version")?;
        stream(5);
        assert_eq!(reads().await?, (Some(3), 3), "commit 4 never came: what it answered, not its older view");
        assert!(reader.cat.still(&kept), "so what was made from it holds");
        assert!(reader.cat.holds(ids[3]) && !reader.cat.holds(ids[5]), "a write past the gap isn't here yet");
        (stream(8), stream(9), stream(2));
        assert_eq!(reads().await?, (Some(3), 3), "nor 6 and 7, and an old commit sent again takes nothing back");
        viewed(&reader, ids[7]).await?;
        assert_eq!(reads().await?, (Some(9), 9), "its view has 7: 8 and 9 over it");
        assert!(reader.cat.holds(ids[9]));
        assert!(!reader.cat.still(&kept), "what the missing commits changed is unknown: nothing made before them is kept");
        // A gap its view has already passed as its end comes.
        commit(10).await?;
        writer.cat.checkpoint().await?;
        viewed(&reader, commit(10).await?[10]).await?;
        assert_eq!(reads().await?, (Some(9), 9), "it holds the whole catalog, which only the stream moves");
        let ids = commit(11).await?;
        sent(&ids, 11, 0);
        assert_eq!(reads().await?, (Some(11), 11), "at once");
        reader.cat.refresh().await?; // (loaded whole again)
        // Past `RECENT_BYTES` waiting, they go too: its view has to pass every one of them.
        commit(13).await?;
        writer.cat.checkpoint().await?;
        let ids = commit(15).await?;
        (sent(&ids, 13, 40 << 20), sent(&ids, 14, 40 << 20));
        viewed(&reader, ids[13]).await?;
        assert_eq!(reads().await?, (Some(11), 11), "its view has 13, not 14, which it let go");
        sent(&ids, 15, 0);
        writer.cat.checkpoint().await?;
        viewed(&reader, ids[15]).await?;
        assert_eq!(reads().await?, (Some(15), 15));
        reader.cat.close().await?;
        writer.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A node's CHECKPOINT waits for no compaction, however many came before it: past half of level 0 it leaves the commits to
    /// the log, and they are read from there. (No compactor runs here: a flush past the 32nd file would wait for good.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn many_checkpoints_in_a_row_wait_for_no_compaction() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-many-folds-{}", uuid::Uuid::new_v4()));
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for i in 1..=40_u64 {
            writer.cat.commit(vec![("t/x".to_string(), json(&i))], &[]).await?;
            let folded = tokio::time::timeout(Duration::from_secs(20), writer.cat.fold()).await;
            folded.map_err(|_| anyhow::anyhow!("the CHECKPOINT after write {i} waits"))??;
            assert_eq!(writer.cat.get::<u64>("t/x").await?, Some(i));
        }
        assert!(writer.cat.crowded());
        let reader = Lake::open(dir.to_str().unwrap(), false, false, crate::node_state::NodeState::unhosted()).await?;
        assert_eq!(reader.cat.get::<u64>("t/x").await?, Some(40), "the commits left in the log are read from it");
        reader.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A leader misses none of its own commits, whatever their numbers: a branch's go on after its base's (`start_after`).
    #[tokio::test]
    async fn a_leaders_numbers_jump_without_a_gap() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-jump-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        lake.cat.start_after(1_000).await;
        for i in 1..=2u64 {
            lake.cat.commit(vec![("t/x".to_string(), json(&i))], &[]).await?;
            assert_eq!((lake.cat.committed(), lake.cat.get::<u64>("t/x").await?), (1_000 + i, Some(i)), "read as committed");
        }
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// Reads that run while a follower's stream has gaps, its view passes them and the whole catalog is loaded again: each
    /// is of one commit, none older than the one before it, and nothing there is ever missing. Each commit here moves two
    /// entries and one key on: a read of both entries finds them alike, a scan finds one key, never none and never two (a
    /// deleted one back). A read that asked whether the catalog is in memory, then waited out a change-over for its lock,
    /// found no such table; one that read the view while the catalog was loaded found the deleted key (12-22, in review).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reads_go_forward_through_every_gap() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-gaps-{}", uuid::Uuid::new_v4()));
        let writer = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        // (and the log's next segment, "n": the entries and the log's end read with them say one commit too, `Records::end`, `end_of`)
        let puts = |i: u64| vec![("t/x".to_string(), json(&i)), ("t/y".to_string(), json(&i)), (format!("k/{i}"), json(&i)), ("n".to_string(), json(&(i + 1)))];
        writer.cat.commit(puts(1), &[]).await?;
        writer.cat.checkpoint().await?; // (a reader's view sees only what is flushed)
        let reader = Lake::open(dir.to_str().unwrap(), false, true, crate::node_state::NodeState::unhosted()).await?;
        let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..3).map(|_| {
            let (reader, ended) = (reader.clone(), ended.clone());
            tokio::spawn(async move {
                let (mut last, mut reads) = (1, 0u64);
                while !ended.load(Relaxed) {
                    let one = reader.cat.get::<u64>("t/x").await?.context("t/x is missing")?;
                    let both = match reader.cat.get_many(&["t/x".into(), "t/y".into()]).await {
                        Ok(got) => {
                            let both = got.found.iter().map(|v| v.as_deref().and_then(|v| serde_json::from_slice(v).ok())).collect::<Option<Vec<u64>>>().context("an entry is missing")?;
                            let end = match got.end {
                                Some(end) => Some(end),
                                None => reader.end_of(got.at, |k| k.starts_with("t/")).await?,
                            };
                            anyhow::ensure!(end.is_none_or(|end| end == both[0]), "entries of {both:?}, and a log that ends at {end:?}");
                            both
                        }
                        Err(e) if crate::codes::of(&e) == "40001" => vec![one, one], // (three tries, each with a commit in the middle)
                        Err(e) => return Err(e),
                    };
                    let keys: Vec<u64> = reader.cat.scan_raw("k/", "k0").await?.into_keys().map(|k| k[2..].parse()).collect::<Result<_, _>>()?;
                    let page = reader.cat.scan_first("k/", "k0", 2).await?;
                    anyhow::ensure!(both[0] == both[1] && keys.len() == 1 && page.len() == 1, "of two commits: {both:?}, {keys:?}, {page:?}");
                    anyhow::ensure!(last <= one && one <= both[0] && both[0] <= keys[0], "back in time: {last}, then {one}, {both:?}, {keys:?}");
                    (last, reads) = (keys[0], reads + 1);
                    tokio::task::yield_now().await;
                }
                anyhow::Ok(reads)
            })
        }).collect();
        for i in 2..=120u64 {
            let gone = format!("k/{}", i - 1);
            writer.cat.commit(puts(i), &[gone.clone()]).await?;
            let id = writer.cat.committed();
            if ![3, 4, 7].contains(&(i % 10)) {
                let puts = puts(i).into_iter().chain([("c".to_string(), json(&id))]).map(|(k, v)| (k, Bytes::from(v))).collect();
                reader.cat.apply(&Delta { id, puts, deletes: vec![gone] });
            }
            if i % 10 == 7 {
                writer.cat.checkpoint().await?; // (its view passes the gap while the next ones stream)
            }
            if i % 10 == 9 {
                viewed(&reader, id - 2).await?;
            }
            reader.cat.refresh().await?;
        }
        ended.store(true, Relaxed);
        for r in readers {
            assert!(r.await?? > 0, "it read");
        }
        assert_eq!(reader.cat.get::<u64>("t/x").await?, Some(120));
        reader.cat.close().await?;
        writer.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A change giving None writes nothing: no id is taken in the write order, and the record is as it was.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_change_giving_none_writes_nothing() -> Result<()> {
        let lake = in_memory_writer().await?;
        let cat = &lake.cat;
        cat.write(vec![("x/a".into(), b"1".to_vec())], &[]).await?.await?;
        let order = *cat.order.lock().await;
        assert!(!cat.amend("x/a", |_| Ok(None)).await?);
        assert_eq!(*cat.order.lock().await, order, "no id taken");
        assert_eq!(cat.get_raw("x/a").await?.as_deref(), Some(&b"1"[..]));
        Ok(())
    }

    /// With no record, a change gets None, and it can make one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn with_no_record_a_change_gets_none_and_can_make_one() -> Result<()> {
        let lake = in_memory_writer().await?;
        let cat = &lake.cat;
        assert!(!cat.amend("x/none", |old| {
            assert!(old.is_none(), "no record");
            Ok(None)
        }).await?);
        assert!(cat.amend("x/new", |old| {
            assert!(old.is_none(), "no record");
            Ok(Some(b"new".to_vec()))
        }).await?);
        assert_eq!(cat.get_raw("x/new").await?.as_deref(), Some(&b"new"[..]));
        Ok(())
    }

    /// Two changes of different fields of one JSON record, made at once, keep both fields.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_changes_of_one_record_keep_both_fields() -> Result<()> {
        let lake = in_memory_writer().await?;
        let cat = &lake.cat;
        cat.write(vec![("x/j".into(), br#"{"a":1,"b":1}"#.to_vec())], &[]).await?.await?;
        let (one, two) = tokio::join!(
            cat.amend("x/j", |old| {
                let mut v: serde_json::Value = serde_json::from_slice(old.unwrap_or_default())?;
                v["a"] = serde_json::json!(2);
                Ok(Some(json(&v)))
            }),
            cat.amend("x/j", |old| {
                let mut v: serde_json::Value = serde_json::from_slice(old.unwrap_or_default())?;
                v["b"] = serde_json::json!(3);
                Ok(Some(json(&v)))
            }),
        );
        assert!(one? && two?);
        let got: serde_json::Value = serde_json::from_slice(&cat.get_raw("x/j").await?.unwrap())?;
        assert_eq!(got, serde_json::json!({"a": 2, "b": 3}));
        Ok(())
    }

    /// A catalog its own node's stop closed answers an error, never a restart (invariant 300):
    /// taken for a fence, the write below would exec this test again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closed_by_its_own_stop_is_no_fence() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-closed-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let store: Store = Arc::new(Local(LocalFileSystem::new_with_prefix(&dir)?));
        let cat = { let node = NodeState::unhosted(); Catalog::writer(kv::writer(store, "memory://t", None, true, node.clone()).await?, Instant::now(), &node).await? };
        let _ = cat.write(vec![("t/a".into(), b"1".to_vec())], &[]).await?;
        cat.close().await?;
        assert!(cat.write(vec![("t/b".into(), b"2".to_vec())], &[]).await.is_err());
        assert!(cat.get_raw("d/1").await.is_err());
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A node's lifecycle that writes down what it was told, and unwinds on a restart as a library's node does.
    #[derive(Default)]
    struct Told(Mutex<Vec<String>>);
    impl crate::lifecycle::Lifecycle for Told {
        fn stop(&self, why: String) { self.0.lock().unwrap().push(why) }
        fn restart(&self, why: &str, _: &[(&str, String)]) -> ! {
            self.0.lock().unwrap().push(why.to_string());
            std::panic::resume_unwind(Box::new(crate::lifecycle::Restarting(why.to_string())))
        }
        fn say(&self, _: &str) {}
        fn one_off(&self) -> bool { false }
        fn owns_process(&self) -> bool { false }
        fn program(&self) -> anyhow::Result<std::path::PathBuf> { anyhow::bail!("a test starts no helpers") }
        fn lead_elsewhere<'a>(&'a self, _: &'a str, _: &'a crate::reaches::Reaches) -> futures::future::BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async { anyhow::bail!("a test leads no other lake") })
        }
    }

    /// A catalog closed under its node (a newer leader's fence) restarts that node by the lifecycle its lake was handed, never
    /// the process: of two nodes in one process (step 2's gate), the other is told nothing and goes on writing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fence_restarts_the_node_its_catalog_was_opened_in_and_no_other() -> Result<()> {
        let lives = [Arc::new(Told::default()), Arc::new(Told::default())];
        let dirs = [0, 1].map(|_| std::env::temp_dir().join(format!("pondra-told-{}", uuid::Uuid::new_v4())));
        let mut cats = vec![];
        for (dir, life) in dirs.iter().zip(&lives) {
            std::fs::create_dir_all(dir)?;
            let store: Store = Arc::new(Local(LocalFileSystem::new_with_prefix(dir)?));
            let node = NodeState::new(life.clone());
            cats.push(Catalog::writer(kv::writer(store, "memory://t", None, true, node.clone()).await?, Instant::now(), &node).await?);
        }
        cats[0].kv.close().await?; // (closed under the catalog, as a fence closes it: not by its own node's stop)
        let fenced = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(cats[0].write(vec![("t/a".into(), b"1".to_vec())], &[]))).await;
        let unwound = fenced.err().expect("a fenced catalog's write restarts its node");
        assert!(unwound.downcast_ref::<crate::lifecycle::Restarting>().is_some(), "it unwinds as a node restarting in place");
        assert_eq!(*lives[0].0.lock().unwrap(), ["the catalog was closed (fenced by a newer leader)"]);
        let _ = cats[1].write(vec![("t/a".into(), b"1".to_vec())], &[]).await?;
        assert!(lives[1].0.lock().unwrap().is_empty(), "the other node is told nothing");
        cats[1].close().await?;
        for dir in &dirs {
            std::fs::remove_dir_all(dir)?;
        }
        Ok(())
    }

    /// A node that is leaving and finds a newer writer at the lake (its last snapshot is the first to hear of it) leaves: what it
    /// wrote is in, so nothing starts again. One of four `pondra sql "INSERT …"` at once ended with 101 there, its row written
    /// (its node was halted by then, and a halted node's restart only unwinds: `node::Native::retired`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fence_met_while_leaving_starts_nothing_again() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-leaving-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let (life, url) = (Arc::new(Told::default()), dir.to_string_lossy().into_owned());
        let lake = Lake::open_as(&url, None, NodeState::new(life.clone())).await?;
        lake.cat.commit(vec![("t/a".into(), b"1".to_vec())], &[]).await?;
        lake.cat.wait_durable(lake.cat.committed()).await; // (as a node's stop waits first)
        lake.cat.kv.close().await?; // (closed under the catalog, as a fence closes it: not by its own node's stop)
        let left = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(lake.leave(Some(1)))).await;
        assert!(left.is_ok(), "it unwound: {:?}", life.0.lock().unwrap());
        assert!(life.0.lock().unwrap().is_empty(), "its node is told nothing");
        let next = Lake::open_as(&url, None, NodeState::unhosted()).await?;
        assert_eq!(next.cat.get_raw("t/a").await?.as_deref(), Some(&b"1"[..]), "what it wrote is in");
        next.leave(None).await;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A write that failed restarts its node, whether it landed being unknown; but not one that failed as the store's runtime ended
    /// (`kv::Error::gone`), even where its error was told more since: that restarted a test's process, whose tests all ran again.
    #[test]
    fn a_write_whose_store_went_with_its_runtime_restarts_no_one() {
        let life = crate::lifecycle::Unhosted;
        let failed = |e: kv::Error| {
            let e = anyhow::Error::from(e).context("writing the log");
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsure("the sequencer", &e, &life))).is_ok()
        };
        assert!(failed(kv::Error::gone("its runtime ended")), "returns");
        assert!(!failed(kv::Error::new(false, "the bucket didn't answer")), "starts the node again");
    }

    /// A folder's store takes the conditional overwrites SlateDB's collector makes (`Local`): an update with the
    /// e-tag a put or a head gave goes through, and the next with the e-tag that one gave too; an old e-tag, a
    /// missing object and two updates racing on one e-tag are refused as S3 refuses them; an update with an
    /// attribute is refused by name and changes nothing; creates and overwrites are as they were.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_folder_takes_conditional_overwrites() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-local-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let store: Store = Arc::new(Local(LocalFileSystem::new_with_prefix(&dir)?));
        let at = Path::from("catalog/gc/manifest.boundary");
        let bytes = |b: &'static [u8]| object_store::PutPayload::from_static(b);
        let update = |e_tag: &str| PutOptions { mode: PutMode::Update(object_store::UpdateVersion { e_tag: Some(e_tag.into()), version: None }), ..Default::default() };
        let refused = |r: object_store::Result<object_store::PutResult>| matches!(r, Err(object_store::Error::Precondition { .. }));

        let created = store.put_opts(&at, bytes(b"1"), PutOptions { mode: PutMode::Create, ..Default::default() }).await?;
        let again = store.put_opts(&at, bytes(b"x"), PutOptions { mode: PutMode::Create, ..Default::default() }).await;
        assert!(matches!(again, Err(object_store::Error::AlreadyExists { .. })), "a create over an object: already there");
        let first = created.e_tag.expect("an e-tag");
        assert_eq!(store.head(&at).await?.e_tag.as_deref(), Some(first.as_str()), "a put's e-tag is the one a head gives");

        let second = store.put_opts(&at, bytes(b"2"), update(&first)).await?;
        assert_eq!(second.e_tag, store.head(&at).await?.e_tag, "an update's e-tag is the new object's");
        let second = second.e_tag.expect("an e-tag");
        let third = store.put_opts(&at, bytes(b"3"), update(&second)).await?.e_tag.expect("an e-tag");
        assert_eq!(store.get(&at).await?.bytes().await?, Bytes::from_static(b"3"), "the second update went through");

        assert!(refused(store.put_opts(&at, bytes(b"4"), update(&first)).await), "an old e-tag: a precondition");
        let missing = Path::from("catalog/gc/none.boundary");
        assert!(refused(store.put_opts(&missing, bytes(b"5"), update("any")).await), "a missing object: a precondition");
        assert!(store.head(&missing).await.is_err(), "and nothing was created");

        let mut attributes = object_store::Attributes::new();
        attributes.insert(object_store::Attribute::ContentType, "text/plain".into());
        let tagged = PutOptions { attributes, ..update(&third) };
        assert!(matches!(store.put_opts(&at, bytes(b"6"), tagged).await, Err(object_store::Error::NotImplemented { .. })), "an update with an attribute: refused by name");
        assert_eq!(store.get(&at).await?.bytes().await?, Bytes::from_static(b"3"), "and nothing changed");

        let (a, b) = tokio::join!(store.put_opts(&at, bytes(b"7"), update(&third)), store.put_opts(&at, bytes(b"8"), update(&third)));
        assert_eq!([a.is_ok(), b.is_ok()].iter().filter(|ok| **ok).count(), 1, "of two updates on one e-tag, one is made");
        assert!(refused(if a.is_err() { a } else { b }), "the other is a precondition");
        store.put_opts(&at, bytes(b"9"), PutOptions::default()).await?;
        assert_eq!(store.get(&at).await?.bytes().await?, Bytes::from_static(b"9"), "an overwrite is as it was");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// The answer a `LostAnswer` gives in place of the bucket's.
    #[derive(Debug, Clone, Copy)]
    enum Lost {
        Precondition,
        Exists,
    }

    /// A store that answers the next put to a user's file (`files/`) once it is armed, as a lost answer would: after it lands
    /// (`land`), or without writing, as a file another writer saved would have it.
    #[derive(Debug)]
    struct LostAnswer {
        inner: Store,
        arm: std::sync::Mutex<Option<(Lost, bool)>>,
    }

    impl std::fmt::Display for LostAnswer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{} (answers lost)", self.inner) }
    }

    #[async_trait::async_trait]
    impl ObjectStore for LostAnswer {
        async fn put_opts(&self, at: &Path, body: object_store::PutPayload, opts: PutOptions) -> object_store::Result<object_store::PutResult> {
            let armed = if ["files/", "log/x", "data/t/"].iter().any(|p| at.as_ref().starts_with(p)) { self.arm.lock().unwrap().take() } else { None };
            let Some((answer, land)) = armed else { return self.inner.put_opts(at, body, opts).await };
            if land {
                self.inner.put_opts(at, body, opts).await?;
            }
            let source: Box<dyn std::error::Error + Send + Sync> = "its answer was lost".into();
            let path = at.to_string();
            Err(match answer {
                Lost::Precondition => object_store::Error::Precondition { path, source },
                Lost::Exists => object_store::Error::AlreadyExists { path, source },
            })
        }
        async fn put_multipart_opts(&self, at: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> { self.inner.put_multipart_opts(at, opts).await }
        async fn get_opts(&self, at: &Path, opts: object_store::GetOptions) -> object_store::Result<object_store::GetResult> { self.inner.get_opts(at, opts).await }
        fn delete_stream(&self, at: futures::stream::BoxStream<'static, object_store::Result<Path>>) -> futures::stream::BoxStream<'static, object_store::Result<Path>> { self.inner.delete_stream(at) }
        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> { self.inner.list(prefix) }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> { self.inner.list_with_delimiter(prefix).await }
        async fn copy_opts(&self, from: &Path, to: &Path, opts: object_store::CopyOptions) -> object_store::Result<()> { self.inner.copy_opts(from, to, opts).await }
    }

    /// A save whose answer was lost (a 5xx after the bucket took it) is answered as the save it was: `replace` gives its own
    /// version when its bytes are there and `Changed` when another's are (`landed`); a `put` (a user's file, a log segment, a
    /// table's file) is Ok on its own bytes and refused on another's.
    #[tokio::test]
    async fn a_lost_answer_to_a_save_is_answered_as_that_save() -> Result<()> {
        let url = format!("memory://lost-{}", uuid::Uuid::new_v4().simple());
        let lost = Arc::new(LostAnswer { inner: crate::memory_lake::store(&url), arm: std::sync::Mutex::new(None) });
        crate::memory_lake::give(&url, lost.clone());
        let lake = Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        let arm = |answer: Option<(Lost, bool)>| *lost.arm.lock().unwrap() = answer;
        let changed = |r: Result<String>| r.err().is_some_and(|e| e.downcast_ref::<Changed>().is_some());

        lake.put("files/a.txt", "one").await?;
        let (_, one) = lake.file("files/a.txt").await?;
        arm(Some((Lost::Precondition, true)));
        let two = lake.replace("files/a.txt", "two", &one).await?;
        assert_eq!(two, lake.version("files/a.txt").await?, "a replace that landed, answer lost: the version it wrote");
        assert_eq!(lake.file("files/a.txt").await?.0, Bytes::from_static(b"two"));

        let theirs = lake.replace("files/a.txt", "other", &two).await?;
        arm(Some((Lost::Precondition, false)));
        assert!(changed(lake.replace("files/a.txt", "mine", &theirs).await), "a replace answered as lost over another writer's bytes: a change");
        assert_eq!(lake.file("files/a.txt").await?.0, Bytes::from_static(b"other"), "and nothing was written");

        arm(Some((Lost::Exists, true)));
        lake.put("files/b.txt", "new").await?;
        assert_eq!(lake.file("files/b.txt").await?.0, Bytes::from_static(b"new"), "a create that landed, answer lost: Ok");

        arm(Some((Lost::Exists, false)));
        assert!(lake.put("files/a.txt", "mine").await.is_err(), "a create answered as lost over another writer's bytes: refused");
        assert_eq!(lake.file("files/a.txt").await?.0, Bytes::from_static(b"other"));

        for path in ["log/x.seg", "data/t/x.parquet"] {
            arm(Some((Lost::Exists, true)));
            lake.put(path, "mine").await?;
            assert_eq!(lake.object(path).await?, Bytes::from_static(b"mine"), "{path}: landed, answer lost: Ok");
            arm(None);
            lake.put(path, "mine").await?; // (sent again: its own bytes)
            assert!(lake.put(path, "other").await.is_err(), "{path}: never written over");
        }
        crate::memory_lake::forget_memory(&url);
        Ok(())
    }

    /// Processes sharing a folder take turns at its conditional updates (T13): while another holds the folder's turn
    /// (`TURNS` in `Local::put_opts`; here a second open of its file, which `flock` tells apart as it tells another
    /// process's), an update waits and changes nothing, and goes through once that turn ends. The turns' file isn't in
    /// the folder's listing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_folders_update_waits_for_another_processs_turn() -> Result<()> {
        use futures::TryStreamExt;
        let dir = std::env::temp_dir().join(format!("pondra-turns-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let store: Store = Arc::new(Local(LocalFileSystem::new_with_prefix(&dir)?));
        let at = Path::from("files/a.sql");
        let first = store.put_opts(&at, object_store::PutPayload::from_static(b"1"), PutOptions::default()).await?.e_tag.expect("an e-tag");
        let other = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(dir.join(".pondra-updates#0"))?;
        other.lock()?;
        let update = PutOptions { mode: PutMode::Update(object_store::UpdateVersion { e_tag: Some(first), version: None }), ..Default::default() };
        let (s, a) = (store.clone(), at.clone());
        let mut pending = tokio::spawn(async move { s.put_opts(&a, object_store::PutPayload::from_static(b"2"), update).await });
        assert!(tokio::time::timeout(std::time::Duration::from_millis(300), &mut pending).await.is_err(), "the update waits for the other process's turn");
        assert_eq!(store.get(&at).await?.bytes().await?, Bytes::from_static(b"1"), "and has changed nothing meanwhile");
        other.unlock()?;
        pending.await??;
        assert_eq!(store.get(&at).await?.bytes().await?, Bytes::from_static(b"2"), "the update went through once that turn ended");
        let listed: Vec<String> = store.list(None).map_ok(|m| m.location.to_string()).try_collect().await?;
        assert_eq!(listed, vec!["files/a.sql".to_string()], "the turns' file isn't listed");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// An entry's lasting id (`ObjectId`): found in its JSON without a parse, put last in one that has none, and, for one
    /// put with none, its old value's unless another entry of the same write carries that one (a rename), else the seed (a
    /// table's marks) unless that moved too, else a new one.
    #[test]
    fn an_entry_put_with_no_id_takes_its_old_one_unless_it_moved() {
        assert_eq!(carried_id(br#"{"object_id":"abc","x":1}"#), Some("abc"));
        assert_eq!(carried_id(br#"{"x":1}"#), None);
        assert_eq!(carried_id(br#"{"object_id":"","x":1}"#), None, "an empty one is none");
        let nested = br#"{"merge":{"object_id":"sum"},"list":[{"object_id":"c"}],"x":"\"object_id\":\"no\"","object_id":"yes"}"#;
        assert_eq!(carried_id(nested), Some("yes"), "its own key, at the top: not a map's inside it, nor a string's text");
        assert_eq!(carried_id(br#"{"merge":{"object_id":"sum"}}"#), None);
        assert_eq!(top_str(br#"{"files":[{"marks":"no"}],"marks":"m1"}"#, "marks"), Some("m1"), "a table's marks, the seed below the stamps' format");
        assert_eq!(top_str(br#"{"marks":"a\"b"}"#, "marks"), None, "a text with an escape is none");
        assert_eq!(with_id(br#"{"x":1}"#, "abc"), br#"{"x":1,"object_id":"abc"}"#.to_vec(), "last, the rest as written");
        assert_eq!(with_id(b"{ }\n", "abc"), b"{ \"object_id\":\"abc\"}\n".to_vec(), "an empty object");
        let table = with_id(br#"{"columns":[["x","Int64"]],"marks":"m1"}"#, "m1");
        assert_eq!(table_shape(&table), Some(false), "a table's entry keeps its shape: {}", String::from_utf8_lossy(&table));
        assert_eq!((table_shape(br#"{"list":[]}"#), table_shape(br#"{"i":-1}"#)), (Some(true), None), "what isn't a table's entry has none");
        assert_eq!(carried_id(&with_id(br#"{"x":{"y":2}}"#, "abc")), Some("abc"));
        let put = |k: &str, v: &str| (k.to_string(), Bytes::from(v.to_string()));
        // (a new id here stands for `minted` at the format that mints: the kept ones are the ones under test)
        let id_for = |old: Option<&[u8]>, puts: &[(String, Bytes)], seed: Option<&str>| {
            kept_id(old, puts, &mut Carried::default(), seed).unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string())
        };
        let old = br#"{"object_id":"old","type":"s3"}"#;
        let alone = [put("sq/a", r#"{"type":"gcs"}"#)]; // (a core kind's entries: the catalog's own tests register no others)
        assert_eq!(id_for(Some(old), &alone, None), "old", "an ALTER or a replace keeps it");
        let renamed = [put("sq/b", r#"{"object_id":"old","type":"s3"}"#), put("sq/a", r#"{"type":"gcs"}"#)];
        let new = id_for(Some(old), &renamed, None);
        assert!(new != "old" && new.len() == 32, "the old one moved to sq/b: a new object of the name gets its own ({new})");
        let aside = [put("dt/a/7", r#"{"meta":{"object_id":"old"}}"#), put("sq/a", r#"{"type":"gcs"}"#)];
        assert_eq!(id_for(Some(old), &aside, None), "old", "what isn't a kind's entry (a dropped one kept aside) moves nothing");
        assert_eq!(id_for(None, &alone, Some("marks1")), "marks1", "a table made takes its marks");
        assert_eq!(id_for(Some(br#"{"folder":"t"}"#), &alone, Some("marks1")), "marks1", "an entry from before ids takes its marks");
        let cloned = [put("t/b", r#"{"object_id":"marks1"}"#), put("t/a", r#"{"marks":"marks1"}"#)];
        assert_ne!(id_for(None, &cloned, Some("marks1")), "marks1", "a seed another entry carries is no seed");
        let fresh = id_for(None, &alone, None);
        assert!(fresh.len() == 32 && fresh != id_for(None, &alone, None), "else a new one each time");
        let (two, mut carried) = ([put("sq/a", r#"{"type":"gcs"}"#), put("sq/b", r#"{"type":"gcs"}"#)], Carried::default());
        let first = super::kept_id(Some(old), &two, &mut carried, None);
        assert_eq!(first.as_deref(), Some("old"));
        assert_ne!(super::kept_id(Some(old), &two, &mut carried, None), first, "no two entries of a write get one id");
    }

    /// A table entry is parsed once for its bytes: the same bytes (in the same buffer or another) give the
    /// same parse, changed bytes a new one, and what is kept stays under its count and byte bounds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_entry_is_parsed_once_per_version() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-parsed-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let store: Store = Arc::new(Local(LocalFileSystem::new_with_prefix(&dir)?));
        let cat = { let node = NodeState::unhosted(); Catalog::writer(kv::writer(store, "memory://t", None, true, node.clone()).await?, Instant::now(), &node).await? };
        let entry = |folder: &str| -> Result<Bytes> { Ok(Bytes::from(serde_json::to_vec(&TableMeta { folder: Some(folder.to_string()), ..Default::default() })?)) };
        let raw = entry("x")?;
        let first = cat.parsed("t/a", &raw)?;
        assert!(Arc::ptr_eq(&first, &cat.parsed("t/a", &raw)?), "the same bytes: the same parse");
        assert!(Arc::ptr_eq(&first, &cat.parsed("t/a", &Bytes::copy_from_slice(&raw))?), "equal bytes in another buffer: no parse");
        let second = cat.parsed("t/a", &entry("y")?)?;
        assert!(!Arc::ptr_eq(&first, &second) && second.folder.as_deref() == Some("y"), "changed bytes: a new parse");
        assert!(cat.parsed("t/a", &Bytes::from_static(b"not an entry")).is_err(), "bytes that aren't an entry are an error");
        // Entries of 1 MiB: 16 MiB of raw bytes stay at most, the least recently used out first; one of
        // more than 16 MiB is parsed for its caller and not kept.
        let big = |n: usize| -> Result<Bytes> { Ok(Bytes::from(serde_json::to_vec(&TableMeta { folder: Some(format!("{n}{}", "f".repeat(1 << 20))), ..Default::default() })?)) };
        for n in 0..40 {
            cat.parsed(&format!("t/big{n}"), &big(n)?)?;
        }
        let kept = |cat: &Catalog, key: &str| cat.metas.lock().unwrap().by_key.contains(key);
        assert!(cat.metas.lock().unwrap().by_key.bytes() <= PARSED_BYTES, "the raw bytes kept are within the bound");
        assert!(kept(&cat, "t/big39") && !kept(&cat, "t/big0"), "the least recently used went first");
        let before = cat.metas.lock().unwrap().by_key.bytes();
        cat.parsed("t/huge", &Bytes::from(serde_json::to_vec(&TableMeta { folder: Some("h".repeat(PARSED_BYTES + 1)), ..Default::default() })?))?;
        assert!(!kept(&cat, "t/huge") && cat.metas.lock().unwrap().by_key.bytes() == before, "an entry over the bound is not kept");
        for n in 0..300 {
            cat.parsed(&format!("t/small{n}"), &entry(&n.to_string())?)?;
        }
        assert!(cat.metas.lock().unwrap().by_key.len() <= PARSED_COUNT, "the count bound holds");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A log segment's entry is parsed once for its bytes (`Catalog::segments`): a second pass over the same
    /// entries, in other buffers, gives the same parses; changed bytes a new one; bad bytes an error; each entry
    /// is charged its parsed form too, within the bounds; and a sweep bigger than the cache leaves it as it was.
    /// Prints what a pass over 5,000 entries costs parsed and kept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_segment_entry_is_parsed_once_per_version() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-segments-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let store: Store = Arc::new(Local(LocalFileSystem::new_with_prefix(&dir)?));
        let cat = { let node = NodeState::unhosted(); Catalog::writer(kv::writer(store, "memory://t", None, true, node.clone()).await?, Instant::now(), &node).await? };
        let seg = |n: u64, rows: u64| -> Result<Bytes> {
            let parts = ["pgbench_accounts", "pgbench_tellers", "pgbench_branches", "pgbench_history"].map(|t| (t.to_string(), vec![(n, 300, rows)]));
            Ok(Bytes::from(serde_json::to_vec(&Segment { path: String::new(), parts: parts.into_iter().collect(), ts_ms: n, ..Default::default() })?))
        };
        let entries = |rows: u64| -> Result<BTreeMap<String, Bytes>> { (1..=5000).map(|n| Ok((seg_key(n), seg(n, rows)?))).collect() };
        let t = Instant::now();
        let first = cat.segments_of(entries(2)?)?;
        let parsed = t.elapsed();
        let again = entries(2)?;
        let t = Instant::now();
        let second = cat.segments_of(again)?;
        let kept = t.elapsed();
        eprintln!("5,000 segment entries: {parsed:?} parsed, {kept:?} kept");
        assert_eq!(first.len(), 5000);
        assert!(first.iter().zip(&second).all(|((a, x), (b, y))| a == b && Arc::ptr_eq(x, y)), "equal bytes in other buffers: no parse");
        assert_eq!(second[41].1.parts["pgbench_history"], vec![(42, 300, 2)], "the entry as written");
        let changed = cat.segments_of([(seg_key(42), seg(42, 3)?)].into_iter().collect())?;
        assert!(!Arc::ptr_eq(&changed[0].1, &second[41].1) && changed[0].1.parts["pgbench_history"] == vec![(42, 300, 3)], "changed bytes: a new parse");
        assert!(cat.segments_of([(seg_key(7), Bytes::from_static(b"not a segment"))].into_iter().collect()).is_err(), "bytes that aren't a segment are an error");
        {
            let held = cat.segs.lock().unwrap();
            assert_eq!(held.by_key.bytes(), held.by_key.iter().map(|(_, (raw, s))| segment_charge(s, raw.len())).sum::<usize>(), "each entry charged raw and parsed");
            assert!(held.by_key.len() <= SEGMENTS_COUNT && held.by_key.bytes() <= SEGMENTS_BYTES, "the bounds hold");
        }
        // A sweep of more entries than the cache keeps parses the ones it hasn't without keeping them: the tail's stay.
        let sweep: BTreeMap<String, Bytes> = (1..=SEGMENTS_COUNT as u64 + 1).map(|n| Ok((seg_key(n), seg(n, 2)?))).collect::<Result<_>>()?;
        let swept = cat.segments_of(sweep)?;
        assert_eq!(swept.len(), SEGMENTS_COUNT + 1);
        assert!(Arc::ptr_eq(&swept[0].1, &second[0].1), "a kept entry is a hit");
        let held = cat.segs.lock().unwrap();
        assert_eq!(held.by_key.len(), 5000, "nothing of the sweep's own kept");
        assert!(held.by_key.peek(&seg_key(1)).is_some() && held.by_key.peek(&seg_key(SEGMENTS_COUNT as u64)).is_none());
        drop(held);
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A log segment's parse goes with the segment: a commit that deletes segments takes theirs out of the cache and leaves
    /// the others', also where this node's own view had the commit before the stream brought it (`apply` returns early).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_deleted_segments_parse_is_let_go() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-segments-gone-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let store: Store = Arc::new(Local(LocalFileSystem::new_with_prefix(&dir)?));
        let cat = { let node = NodeState::unhosted(); Catalog::writer(kv::writer(store, "memory://t", None, true, node.clone()).await?, Instant::now(), &node).await? };
        let seg = |n: u64| Bytes::from(json(&Segment { parts: BTreeMap::from([("ev".to_string(), vec![(0, 300, 2)])]), ts_ms: n, ..Default::default() }));
        let parsed = cat.segments_of((1..=10).map(|n| (seg_key(n), seg(n))).collect())?;
        let kept = || { let held = cat.segs.lock().unwrap(); ((1..=10).filter(|&n| held.by_key.peek(&seg_key(n)).is_some()).collect::<Vec<u64>>(), held.by_key.bytes()) };
        assert_eq!(kept().0.len(), 10);
        let gone = |id: u64, segs: std::ops::RangeInclusive<u64>| Delta { id, puts: vec![], deletes: segs.map(seg_key).chain(["t/ev".to_string()]).collect() };
        cat.apply(&gone(1, 1..=4));
        let charged = (5..=10).map(|n| segment_charge(&parsed[n as usize - 1].1, seg(n).len())).sum();
        assert_eq!(kept(), ((5..=10).collect(), charged), "the deleted ones' are gone, and their charge");
        cat.pruned.store(9, Relaxed); // (our view has these commits already)
        cat.apply(&gone(9, 5..=7));
        assert_eq!(kept().0, vec![8, 9, 10], "a commit the view had first");
        cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// `recent_inline` answers a `d/` key that one of the last 64 commits wrote, and no other key: the
    /// frames are sent by hand, as the commit loop would send them, so no commit has to wait for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recent_inline_answers_the_last_64_commits() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-recent-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let store: Store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&dir)?);
        let cat = { let node = NodeState::unhosted(); Catalog::writer(kv::writer(store, "memory://t", None, true, node.clone()).await?, Instant::now(), &node).await? };
        let change = |id: u64, key: String, bytes: &'static [u8]| Frame::Change(Arc::new(Delta { id, puts: vec![(key, Bytes::from_static(bytes))], deletes: vec![] }));
        cat.send(change(1, data_key(1), b"rows"));
        assert_eq!(cat.recent_inline(&data_key(1)).as_deref(), Some(&b"rows"[..]));
        assert_eq!(cat.recent_inline(&data_key(2)), None);
        assert_eq!(cat.get_raw(&data_key(1)).await?.as_deref(), Some(&b"rows"[..]));
        for i in 0..64u64 {
            cat.send(change(2 + i, data_key(100 + i), b"other"));
        }
        assert_eq!(cat.recent_inline(&data_key(1)), None, "the window is the last 64 commits");
        assert_eq!(cat.recent_inline(&data_key(163)).as_deref(), Some(&b"other"[..]));
        cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A node's budget is its own `PONDRA_MEMORY_GB`, as it started (`NodeState::settings`), not its process's: two nodes in one
    /// process given different ones hold different budgets, on the one root, and a node given none goes by the root's lines.
    #[test]
    fn two_nodes_given_different_memory_hold_different_budgets_on_one_root() {
        let start = |given: &[(&'static str, &str)]| crate::node_state::NodeState::starting(crate::lifecycle::unhosted(), crate::settings::Values::of(given));
        let (one, half, none) = (start(&[("PONDRA_MEMORY_GB", "1")]), start(&[("PONDRA_MEMORY_GB", "0.5")]), start(&[]));
        let budget = |node: &NodeState| lake_pool(node).ledger().clone();
        let (a, b, c) = (budget(&one), budget(&half), budget(&none));
        assert_eq!((a.line(), a.whole()), (1 << 30, 1 << 30), "1 GB: its queries and caches together");
        assert_eq!((b.line(), b.whole()), (1 << 29, 1 << 29), "0.5 GB, beside it in the same process");
        assert_eq!((c.line(), c.whole()), (c.root().line(), c.root().whole()), "none given: the root's lines");
        assert!(Arc::ptr_eq(a.root(), b.root()) && Arc::ptr_eq(a.root(), c.root()), "every node's budget on the process's one root");
        assert!(Arc::ptr_eq(&budget(&one), &a), "a node's lakes share the budget its first one made");
    }

    /// The time a leader's `keep_records` takes over 100,000 views (and the commits that wrote them, which derive their records
    /// too): a timing, run with `--ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore]
    async fn keep_records_over_100k_views_timed() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-keep-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let t0 = std::time::Instant::now();
        for chunk in 0..100 {
            let puts: Vec<_> = (chunk * 1000..(chunk + 1) * 1000).map(|i| (format!("q/v{i:06}"), serde_json::json!({"sql": format!("SELECT * FROM t{i} JOIN u ON t{i}.id = u.id")}).to_string().into_bytes())).collect();
            lake.cat.commit(puts, &[]).await?;
        }
        lake.cat.checkpoint().await?;
        eprintln!("100,000 views written: {:?}", t0.elapsed());
        let t1 = std::time::Instant::now();
        lake.cat.keep_records().await?;
        eprintln!("keep_records over 100,000 views: {:?}", t1.elapsed());
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A node started on a full disk (its cap 0 at open) spills again once room is freed: `spill_room` gives a
    /// manager what it holds plus the disk's room beyond a lake's keep. The setting is passed in, not read, so
    /// the test doesn't depend on the environment it runs in.
    #[test]
    fn spill_room_follows_the_disk() {
        let folder = spill_folder().expect("this process's spill folder");
        let manager = DiskManagerBuilder::default().with_mode(DiskManagerMode::Directories(vec![folder.to_path_buf()])).with_max_temp_directory_size(0).build().expect("a disk manager");
        let manager = Arc::new(manager);
        crate::ledger::holds(&(manager.clone() as Arc<dyn crate::ledger::Holds>));
        assert!(crate::ledger::Holds::capped(&*manager), "a query spill disk takes a cap: with one on the list, the disk is looked at");
        set_room(None);
        let cap = manager.max_temp_directory_size();
        assert!(cap >= manager.used_disk_space() + (1 << 20), "a cap of {cap} with the disk's room");
        set_room(Some(1.0));
        assert!(manager.max_temp_directory_size() <= gb_bytes(1.0), "the setting caps the spills");
    }

    /// A lake's spill disk shows no directory of DataFusion's until something spills: its first spill file is made
    /// in the spill folder, and the folder is the one the spill made (`spill_folder`, this process's).
    #[test]
    fn a_lake_makes_no_spill_folder_until_it_spills() {
        if spill_gb() == Some(0.0) {
            return; // (spilling is off: there is no spill disk to make)
        }
        let m = Arc::new(spill_disk(crate::scratch::process(), partitions_of(memory_limit())).build().expect("a spill disk"));
        assert!(m.temp_dir_paths().is_empty(), "no directory before a spill");
        assert!(m.tmp_files_enabled());
        let f = m.create_tmp_file("a test").expect("a spill file");
        let path = f.path().expect("a local file").to_path_buf();
        assert!(path.exists(), "{path:?}");
        if let Ok(folder) = spill_folder() {
            assert!(path.starts_with(folder), "{path:?} is not in {folder:?}");
        }
        // (DataFusion counts a write's bytes on the manager that made the file, through the file's own writer: not asserted here)
        let mut writer = f.open_writer().expect("a writer");
        std::io::Write::write_all(&mut writer, &[7u8; 10]).expect("10 bytes written");
        writer.finish().expect("finished");
    }

    /// A shuffle's piece asks for its room first (`spill_fits`): what doesn't fit is refused with 53100, and the
    /// setting is named only when it is set.
    #[test]
    fn a_piece_that_does_not_fit_is_refused_by_name() {
        assert!(!piece_fits(Some(0.5), 0, 1 << 30, None), "a gigabyte past half a gigabyte");
        assert!(piece_fits(Some(0.5), 1 << 20, 1 << 20, None), "a megabyte more under the setting");
        assert!(!piece_fits(None, 0, 1, Some((0, 1 << 30))), "no free room");
        assert!(piece_fits(None, 0, 1 << 20, Some((1 << 30, 1 << 30))), "a gigabyte free, a lake keeps 256 MB");
        let set = no_room(1 << 20, Some(0.5));
        assert_eq!(crate::codes::of(&set), "53100");
        assert!(set.to_string().contains("PONDRA_SPILL_GB") && !set.to_string().contains("datafusion"), "{set}");
        let unset = no_room(1 << 20, None);
        assert_eq!(crate::codes::of(&unset), "53100");
        assert!(!unset.to_string().contains("PONDRA_SPILL_GB") && !unset.to_string().contains("datafusion"), "{unset}");
        let err = spill_fits(u64::MAX / 2).expect_err("no disk holds that");
        assert_eq!(crate::codes::of(&err), "53100");
        assert_eq!(err.to_string().contains("PONDRA_SPILL_GB"), spill_gb().is_some(), "{err}");
    }

    /// A keyed table with every rule kind: a renamed and a dropped column, both identity kinds with their
    /// defaults, an enum, a uuid, a varchar(3), NOT NULL, DEFAULT, CHECK, an enforced and a NOT ENFORCED UNIQUE.
    fn with_rules() -> TableMeta {
        let col = |c: &str, t: &str| (c.to_string(), t.to_string());
        let set = |v: &[(&str, &str)]| v.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<BTreeMap<String, String>>();
        let id = |always: bool, seq: &str| Identity { always, declared: vec![], sequence: seq.into(), serial: false };
        let unique = |name: &str, c: &str, enforced: bool| crate::table_record::Constraint { name: name.into(), kind: crate::table_record::Kind::Unique, columns: vec![c.into()], references: None, enforced, on: None, full: false, index: false, id: String::new(), held: Default::default(), over: None };
        let mut t = TableMeta::made(Made {
            columns: vec![col("id", "Int64"), col("seq_no", "Int64"), col("c_code", "Utf8"), col("c_status", "Utf8"), col("owner", "Utf8"), col("total", "Int64"), col("doc", "Utf8"), col("gone", "Utf8"), col("_deleted", "Boolean")],
            names: set(&[("c_code", "code"), ("c_status", "status")]),
            dropped: vec!["gone".into()],
            not_null: vec!["id".into(), "c_code".into(), "gone".into()],
            defaults: set(&[("id", "nextval('orders_id_seq')"), ("seq_no", "nextval('orders_seq_no_seq')"), ("total", "0"), ("gone", "'x'")]),
            identity: [("id".to_string(), id(false, "orders_id_seq")), ("seq_no".to_string(), id(true, "orders_seq_no_seq"))].into(),
            enums: [("c_status".to_string(), Enum { of: Some("order_status".into()), labels: vec!["open".into(), "shipped".into()] })].into(),
            sql_types: set(&[("owner", "uuid"), ("c_code", "varchar(3)"), ("doc", "json"), ("gone", "json")]),
            ..Default::default()
        });
        t.key = vec!["id".into()];
        t.checks = vec![("orders_total_check".into(), "total >= 0".into())];
        t.constraints = vec![unique("orders_code_key", "c_code", true), unique("orders_owner_key", "owner", false)];
        t
    }

    /// A FOREIGN KEY checked on writes (`on`) round-trips through the catalog's JSON with its id; one that isn't checked
    /// writes neither key, and `to_rules` makes a link only from the checked one, its columns in SQL's names.
    #[test]
    fn an_enforced_key_round_trips_its_held_parts_and_a_default_is_not_written() -> Result<()> {
        use crate::table_record::{Action, Constraint, Defer, Held, Kind, OnViolation};
        let fk = |held: Held| Constraint { name: "orders_c_code_fkey".into(), kind: Kind::ForeignKey, columns: vec!["c_code".into()], references: Some(("customers".into(), vec!["code".into()])), enforced: true, on: Some(OnViolation::Fail), full: true, index: false, id: String::new(), held, over: None };
        let all = fk(Held { on_delete: Action::SetNull, on_update: Action::Cascade, defer: Defer::Deferred, unproven: true });
        assert_eq!(serde_json::from_str::<Constraint>(&serde_json::to_string(&all)?)?, all);
        let plain = fk(Held::default());
        let json = serde_json::to_value(&plain)?;
        assert!(json.get("held").is_none(), "{json}");
        // (an entry written before the field existed reads to the default)
        let before: Constraint = serde_json::from_str(r#"{"name":"c_fkey","kind":"foreign_key","columns":["c"],"enforced":true,"on":"fail"}"#)?;
        assert_eq!(before.held, Held::default());

        let mut m = with_rules();
        m.constraints = vec![fk(Held::default())];
        assert!(!m.enforced(), "an enforced FOREIGN KEY is not a UNIQUE the leader checks");
        m.constraints = vec![Constraint { name: "u".into(), kind: Kind::Unique, columns: vec!["c_code".into()], references: None, enforced: true, on: None, full: false, index: false, id: String::new(), held: Held::default(), over: None }];
        assert!(m.enforced(), "an enforced UNIQUE is");
        Ok(())
    }

    #[test]
    fn a_constraint_link_round_trips() -> Result<()> {
        use crate::table_record::{Constraint, Kind, OnViolation};
        let fk = |on: Option<OnViolation>, id: &str| Constraint { name: "orders_c_code_fkey".into(), kind: Kind::ForeignKey, columns: vec!["c_code".into()], references: Some(("customers".into(), vec!["code".into()])), enforced: false, on, full: false, index: false, id: id.into(), held: Default::default(), over: None };
        let linked = fk(Some(OnViolation::Drop), "fk_1");
        assert_eq!(serde_json::from_str::<Constraint>(&serde_json::to_string(&linked)?)?, linked);
        let plain = serde_json::to_value(fk(None, ""))?;
        assert!(plain.get("on").is_none() && plain.get("id").is_none() && plain.get("full").is_none(), "{plain}");
        let full = Constraint { full: true, ..linked.clone() };
        assert_eq!(serde_json::from_str::<Constraint>(&serde_json::to_string(&full)?)?, full);

        let mut m = with_rules();
        m.constraints.push(fk(None, ""));
        m.constraints.push(linked.clone());
        let t = m.to_rules()?;
        assert_eq!(t.links.len(), 1, "only the checked FOREIGN KEY is a link");
        let link = &t.links[0];
        assert_eq!(link.columns, ["code"], "SQL's name, after the rename");
        assert_eq!((link.parent.as_str(), link.keys.as_slice()), ("customers", &["code".to_string()][..]));
        assert_eq!(link.rule.name, "orders_c_code_fkey");
        assert_eq!(link.rule.check, "FOREIGN KEY (code) REFERENCES customers(code)");
        assert_eq!((link.rule.on, link.rule.id.as_str()), (OnViolation::Drop, "fk_1"));
        assert!(!link.full, "MATCH SIMPLE by default");
        m.constraints.last_mut().expect("the linked FOREIGN KEY").full = true; // (after the two UNIQUEs of `with_rules`)
        let t = m.to_rules()?;
        assert!(t.links[0].full && t.links[0].rule.check.ends_with("REFERENCES customers(code) MATCH FULL"), "{}", t.links[0].rule.check);
        Ok(())
    }

    /// `logical()` of `with_rules`, as JSON: the golden is the unchanged code's.
    #[test]
    fn logical_is_as_before_rules() {
        // (as JSON values: an entry written as format 5's fields has its column fields first now, the keys the same)
        let json = serde_json::to_value(&with_rules().logical()).unwrap();
        assert!(serde_json::to_string(&with_rules().logical()).unwrap().starts_with(r#"{"columns":"#));
        assert_eq!(json, serde_json::from_str::<serde_json::Value>(r#"{"columns":[["id","Int64"],["seq_no","Int64"],["code","Utf8"],["status","Utf8"],["owner","Utf8"],["total","Int64"],["doc","Utf8"],["_deleted","Boolean"]],"key":["id"],"merge":{},"files":[],"sealed":null,"tiered":0,"garbage":[],"rows_at":0,"shadows":false,"publish":[],"cluster":[],"ttl":null,"partition":null,"ids":false,"changed":false,"not_null":["id","code"],"defaults":{"id":"nextval('orders_id_seq')","seq_no":"nextval('orders_seq_no_seq')","total":"0"},"checks":[["orders_total_check","total >= 0"]],"identity":{"id":{"always":false,"sequence":"orders_id_seq"},"seq_no":{"always":true,"sequence":"orders_seq_no_seq"}},"constraints":[{"name":"orders_code_key","kind":"unique","columns":["code"],"enforced":true},{"name":"orders_owner_key","kind":"unique","columns":["owner"]}],"enums":{"status":{"of":"order_status","labels":["open","shipped"]}},"sql_types":{"code":"varchar(3)","doc":"json","owner":"uuid"}}"#).unwrap());
    }

    /// `to_rules` names everything SQL's way: the dropped column is absent, the renamed one keeps its stored name, and
    /// each rule field is what `logical()` gives under the same names.
    #[test]
    fn to_rules_maps_the_rule_fields_as_logical_does() -> Result<()> {
        let m = with_rules();
        let (t, l) = (m.to_rules()?, m.logical());
        let plain = |name: &str, stored: &str| crate::table_record::Column { name: name.into(), stored: stored.into(), not_null: false, default: None, always: false, held: None, labels: None };
        let want = vec![
            crate::table_record::Column { not_null: true, default: Some("nextval('orders_id_seq')".into()), ..plain("id", "id") },
            crate::table_record::Column { default: Some("nextval('orders_seq_no_seq')".into()), always: true, ..plain("seq_no", "seq_no") },
            crate::table_record::Column { not_null: true, held: Some("varchar(3)".into()), ..plain("code", "c_code") },
            crate::table_record::Column { labels: Some((Some("order_status".into()), vec!["open".into(), "shipped".into()])), ..plain("status", "c_status") },
            crate::table_record::Column { held: Some("uuid".into()), ..plain("owner", "owner") },
            crate::table_record::Column { default: Some("0".into()), ..plain("total", "total") },
            crate::table_record::Column { held: Some("json".into()), ..plain("doc", "doc") },
            plain("_deleted", "_deleted"),
        ];
        assert_eq!(t.columns, want);
        let names: Vec<&str> = t.schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["id", "seq_no", "code", "status", "owner", "total", "doc", "_deleted"], "SQL's names, _deleted among them");
        assert_eq!(t.key, ["id"]);
        assert!(t.key_checked && t.mapped && t.checked() && t.width() == 7);
        assert_eq!(t.unique, [("orders_code_key".to_string(), vec!["code".to_string()])]);
        assert_eq!(t.checks, [("orders_total_check".to_string(), "total >= 0".to_string())]);
        assert!(t.column("gone").is_none() && t.marker("_deleted") && !t.marker("total"));
        // (the key an enforced FOREIGN KEY makes is the table's, and a table no key names has none)
        let mut kept = with_rules();
        kept.kept_for = Some("fk1".into());
        assert_eq!(kept.to_rules()?.kept_for.as_deref(), Some("fk1"));
        assert_eq!(t.kept_for, None);
        assert!(!serde_json::to_string(&m)?.contains("kept_for"), "an entry without one writes none");
        for c in &t.columns {
            assert_eq!(l.fields().not_null.contains(&c.name), c.not_null, "{}", c.name);
            assert_eq!(l.fields().defaults.get(&c.name).cloned(), c.default, "{}", c.name);
            assert_eq!(l.fields().identity.get(&c.name).is_some_and(|i| i.always), c.always, "{}", c.name);
            assert_eq!(l.fields().sql_types.get(&c.name).cloned(), c.held, "{}", c.name);
            assert_eq!(l.fields().enums.get(&c.name).map(|e| (e.of.clone(), e.labels.clone())), c.labels, "{}", c.name);
        }
        assert_eq!(l.key, t.key);
        assert_eq!(l.columns().map(|(n, _)| n).collect::<Vec<_>>(), names);
        assert!(!l.fields().defaults.contains_key("gone") && !l.fields().sql_types.contains_key("gone") && !l.fields().not_null.iter().any(|c| c == "gone"));
        Ok(())
    }

    /// A merge table (a GROUP BY view's) has a key, but its plain INSERTs' keys are not checked.
    #[test]
    fn a_merge_table_is_not_key_checked() -> Result<()> {
        let mut m = TableMeta::with_columns(vec![("day".into(), "Int64".into()), ("n".into(), "Int64".into())]);
        (m.key, m.merge) = (vec!["day".into()], [("n".to_string(), "sum".to_string())].into());
        let t = m.to_rules()?;
        assert!(!t.key_checked && !t.checked() && !t.mapped);
        assert_eq!(t.key, ["day"]);
        assert_eq!(t.key, m.logical().key);
        Ok(())
    }

    /// `rules()` makes a parse's table once: the same `Arc` gives the same tables, a new parse makes its own, and a
    /// clone starts with none.
    #[test]
    fn the_rules_are_made_once_per_parse() -> Result<()> {
        let a = Arc::new(with_rules());
        let (x, y) = (a.rules()?, a.rules()?);
        assert!(Arc::ptr_eq(&x, &y), "the same parse gives the same tables");
        assert_eq!(*x, a.to_rules()?, "and they are the rules of its entry");
        let b = Arc::new((*a).clone());
        assert!(!Arc::ptr_eq(&b.rules()?, &x), "a new parse makes its own");
        let c = (*a).clone();
        assert!(c.rules.get().is_none(), "a clone's memo is empty");
        let made = Arc::new(c).rules()?;
        assert_eq!(*made, *x, "and the clone's rules are the same");
        Ok(())
    }

    /// The one column list (redesign step 1b) agrees with the order the entry's own fields gave before it, for any mix
    /// of renames, drops and moves: SQL's order, ids as stored places + 1, a renamed column's stored name kept, and
    /// dropped columns marked, last. `star` and `sql_names` are the list's, a keyed table's markers out, and the same of
    /// `logical()`'s copy; `sql_key`, `sql_partition` and `logical_columns` are its fields. `cols()` makes it once per parse, and a clone's memo is empty.
    #[test]
    fn the_column_list_is_the_entrys_columns_in_sqls_order() {
        // (the order as `in_order` made it before the list: `shown`'s columns, then the rest as stored, the dropped out)
        fn was(m: &TableMeta) -> Vec<String> {
            let f = m.fields();
            let (shown, dropped) = (&f.shown, &f.dropped);
            let first = shown.iter().filter_map(|s| m.columns().find(|(c, _)| c == s));
            let rest = m.columns().filter(|(c, _)| !shown.iter().any(|s| s == c));
            first.chain(rest).filter(|(c, _)| !dropped.iter().any(|d| d == c)).map(|(c, _)| m.name_of(c).to_string()).collect()
        }
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        for _ in 0..2000 {
            let n = 1 + next(8) as usize;
            let mut f = Made { columns: (0..n).map(|i| (format!("c{i}"), if i % 2 == 0 { "Int64" } else { "Utf8" }.to_string())).collect(), ..Default::default() };
            for i in 0..n {
                match next(6) {
                    0 => f.dropped.push(format!("c{i}")),
                    1 => _ = f.names.insert(format!("c{i}"), format!("r{i}")),
                    _ => {}
                }
            }
            // (delete markers: a keyed table's, or a column of that name in a table without a key)
            let keyed = next(3) == 0;
            if keyed || next(4) == 0 {
                f.columns.push(("_deleted".into(), "Boolean".into()));
            }
            let partition = match next(3) {
                0 => Some(format!("day(c{})", next(n as u64))),
                1 => Some(format!("c{}", next(n as u64))),
                _ => None,
            };
            let n = f.columns.len();
            // (`shown`: some of the columns, each once, in any order, dropped ones among them)
            let mut shown: Vec<String> = (0..n).filter(|_| next(2) == 0).map(|i| format!("c{i}")).collect();
            for i in (1..shown.len()).rev() {
                shown.swap(i, next(i as u64 + 1) as usize);
            }
            f.shown = shown;
            let mut m = TableMeta::made(f);
            if keyed {
                m.key = vec!["c0".into()];
            }
            m.partition = partition;
            let list = m.column_list();
            // (the same entry read back as its list answers the same)
            let back: TableMeta = serde_json::from_slice(&json(&m.clone().as_list())).unwrap();
            assert_eq!((back.column_list(), back.sql_order(), back.star(), back.logical().list()), (list.clone(), m.sql_order(), m.star(), m.logical().list()));
            let sql: Vec<String> = list.sql().map(|c| c.name.clone()).collect();
            assert_eq!(sql, was(&m), "{:?} {:?} {:?}", m.fields().shown, m.fields().dropped, m.fields().names);
            assert_eq!(m.sql_order(), sql);
            let stored: Vec<String> = list.stored_order().map(|c| c.name.clone()).collect();
            assert_eq!(m.moved(), sql != stored, "moved: SQL's order isn't the stored one");
            let star: Vec<(String, String)> = list.sql().filter(|c| !m.marker(&c.stored)).map(|c| (c.name.clone(), c.dtype.clone())).collect();
            assert_eq!(m.star(), star, "what `SELECT *` lists");
            assert_eq!(m.sql_names(), sql.iter().filter(|c| *c != "_deleted").cloned().collect::<Vec<_>>());
            let l = m.logical();
            assert_eq!((l.star(), l.sql_names(), l.sql_order()), (m.star(), m.sql_names(), m.sql_order()), "the same of the logical copy");
            assert_eq!((m.sql_key(), m.sql_partition(), m.logical_columns()), (l.key.clone(), l.partition.clone(), l.to_columns()), "a field without the copy");
            for c in list.all() {
                assert_eq!(m.columns().nth(c.id as usize - 1).map(|(s, _)| s), Some(c.stored.as_str()), "an id is a stored place + 1");
                assert_eq!((c.name.as_str(), c.dropped), (m.name_of(&c.stored), m.fields().dropped.contains(&c.stored)));
            }
            assert_eq!(list.all().len(), n, "every column, the dropped too");
            assert!(list.stored_order().collect::<Vec<_>>().windows(2).all(|w| w[0].id < w[1].id));
        }
        let a = Arc::new(TableMeta::made(Made { columns: vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into())], shown: vec!["b".into()], ..Default::default() }));
        assert!(Arc::ptr_eq(&a.cols(), &a.cols()), "made once per parse");
        assert_eq!(*a.cols(), a.column_list());
        assert!((*a).clone().column_memo.get().is_none(), "a clone's memo is empty");
    }

    /// Format 6's list is no bigger than format 5's fields: the wide entry at or under its 35,088 bytes, and the small
    /// ones at or under their 269 bytes on average (the redesign thread's gate for 6b).
    #[test]
    fn entry_size() {
        let (wide, small) = (wide_entry(), small_entries());
        let avg = |ts: &[TableMeta], listed: bool| ts.iter().map(|t| json(&if listed { t.clone().as_list() } else { t.clone() }).len()).sum::<usize>() / ts.len();
        let (w5, w6) = (json(&wide).len(), json(&wide.clone().as_list()).len());
        let (s5, s6) = (avg(&small, false), avg(&small, true));
        println!("wide: {w5} bytes in format 5's fields, {w6} as format 6's list; small: {s5} and {s6} on average");
        assert!(w5 == 35_088 && s5 == 269, "the measures' entries changed: wide {w5}, small {s5}");
        assert!(w6 <= w5 && s6 <= s5, "format 6's list is bigger: wide {w6}, small {s6}");
        for t in std::iter::once(&wide).chain(&small) {
            assert_eq!(serde_json::to_string(&t.record).unwrap(), written(&t.fields()), "format 5's fields, borrowed from the list");
        }
    }

    /// Format 5's fields as 0.80 wrote them, `columns` first and always, each other one only when it holds anything: what
    /// `Record` writes from the list, without making the fields.
    fn written(f: &Made) -> String {
        let mut parts = vec![format!("\"columns\":{}", serde_json::to_string(&f.columns).unwrap())];
        macro_rules! unless_empty {
            ($($field:ident),*) => { $(if !f.$field.is_empty() { parts.push(format!("\"{}\":{}", stringify!($field), serde_json::to_string(&f.$field).unwrap())); })* };
        }
        unless_empty!(names, dropped, shown, not_null, defaults, identity, enums, sql_types, logical_types);
        format!("{{{}}}", parts.join(","))
    }

    /// `described` makes from the list what it made from the fields by stored name before piece 7e: SQL's columns with
    /// the logical copy's facts and no order, or a finished view's answer columns, each with the facts of its name, and
    /// the copy's order of the names still there.
    #[test]
    fn a_description_is_made_from_the_list_as_from_the_fields() {
        let was = |t: &TableMeta, columns: Vec<(String, String)>, order: bool| {
            let mut f = t.logical().fields();
            f.columns = columns;
            if !order {
                f.shown = vec![];
            }
            Stored::from_fields(f)
        };
        for t in [wide_entry(), with_rules()].into_iter().chain(small_entries()) {
            if !t.list().order.is_empty() {
                assert_eq!(t.described().list(), &was(&t, t.sql_columns(), false), "{:?}", t.list());
            }
            let mut v = t.clone();
            let answers: Vec<(String, String)> = t.sql_columns().into_iter().rev().chain([("x".into(), "Utf8".into())]).collect();
            v.finish = Some(Finish { sql: String::new(), columns: answers.clone(), ..Default::default() });
            let d = v.described();
            assert_eq!(d.list(), &was(&v, answers, true), "{:?}", t.list());
            assert!(d.merge.is_empty());
        }
    }

    /// What writing an entry back costs in each shape (6b-3's before and after): each entry decoded as a lake keeps it and
    /// written as it was read, against decoding it alone. A measure, not a check: `cargo test --release --lib
    /// entry_write_time -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn entry_write_time() {
        let time = |raws: &[Vec<u8>], rounds: u32, write: bool| {
            let best = (0..5)
                .map(|_| {
                    let t = std::time::Instant::now();
                    for _ in 0..rounds {
                        for r in raws {
                            let m: TableMeta = serde_json::from_slice(r).unwrap();
                            std::hint::black_box(if write { serde_json::to_vec(&m).unwrap().len() } else { m.key.len() });
                        }
                    }
                    t.elapsed().as_nanos() as f64 / (rounds as f64 * raws.len() as f64)
                })
                .fold(f64::MAX, f64::min);
            best / 1000.0
        };
        let (wide, small) = (wide_entry(), small_entries());
        for (what, raws, rounds) in [
            ("wide, format 5's fields", vec![json(&wide)], 2000),
            ("small, format 5's fields", small.iter().map(json).collect::<Vec<_>>(), 20),
            ("wide, format 6's list", vec![json(&wide.clone().as_list())], 2000),
            ("small, format 6's list", small.iter().map(|m| json(&m.clone().as_list())).collect(), 20),
        ] {
            let (read, both) = (time(&raws, rounds, false), time(&raws, rounds, true));
            // (and written again: each entry decoded once, then written `rounds` times)
            let entries: Vec<TableMeta> = raws.iter().map(|r| serde_json::from_slice(r).unwrap()).collect();
            entries.iter().for_each(|m| _ = serde_json::to_vec(m).unwrap());
            let again = (0..5)
                .map(|_| {
                    let t = std::time::Instant::now();
                    for _ in 0..rounds {
                        entries.iter().for_each(|m| _ = std::hint::black_box(serde_json::to_vec(m).unwrap().len()));
                    }
                    t.elapsed().as_nanos() as f64 / (rounds as f64 * entries.len() as f64) / 1000.0
                })
                .fold(f64::MAX, f64::min);
            println!("{what}: {both:.1} µs an entry read and written, {read:.1} µs read alone, {again:.1} µs written again, best of 5");
        }
    }

    /// What decoding an entry and making its column list cost (redesign 1b, piece 6b's before and after): a wide table
    /// (500 columns, renames, drops, a move, per-column facts and 200 files) and 2,000 small random ones. A measure, not a
    /// check: `cargo test --release --lib entry_parse_time -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn entry_parse_time() {
        let (wide, small) = (json(&wide_entry()), small_entries().iter().map(json).collect::<Vec<_>>());
        let time = |what: &str, raws: &[&[u8]], rounds: u32| {
            let best = (0..5)
                .map(|_| {
                    let t = std::time::Instant::now();
                    for _ in 0..rounds {
                        for r in raws {
                            let m: TableMeta = serde_json::from_slice(r).unwrap();
                            std::hint::black_box(m.column_list().len());
                        }
                    }
                    t.elapsed().as_nanos() as f64 / (rounds as f64 * raws.len() as f64)
                })
                .fold(f64::MAX, f64::min);
            println!("{what}: {:.1} µs an entry, decoded and listed, best of 5 ({} bytes)", best / 1000.0, raws.iter().map(|r| r.len()).sum::<usize>() / raws.len());
        };
        // (format 6's shape: the same entries kept as the list)
        let listed = |r: &[u8]| json(&serde_json::from_slice::<TableMeta>(r).unwrap().as_list());
        let (wide6, small6): (Vec<u8>, Vec<Vec<u8>>) = (listed(&wide), small.iter().map(|r| listed(r)).collect());
        time("wide (500 columns, 200 files)", &[&wide], 2000);
        time("small (2,000 random)", &small.iter().map(Vec::as_slice).collect::<Vec<_>>(), 20);
        time("wide, format 6's list", &[&wide6], 2000);
        time("small, format 6's list", &small6.iter().map(Vec::as_slice).collect::<Vec<_>>(), 20);
    }

    /// What the entry's own column helpers cost (redesign 1b, piece 7a's before and after: from the fields by stored name
    /// to the list): each on an entry read as format 6's list, asked again ("warm") and first after the read ("first",
    /// the read's own cost taken off). The wide table and the 2,000 small ones of `entry_parse_time`. A measure, not a
    /// check: `cargo test --release --lib column_helpers_time -- --ignored --nocapture` (the engine's helpers of a column,
    /// `types::shown` and `default_sql`, are measured the same way in `rules::rows`).
    #[test]
    #[ignore]
    fn column_helpers_time() {
        let best = |rounds: u32, f: &mut dyn FnMut()| {
            (0..5)
                .map(|_| {
                    let t = std::time::Instant::now();
                    (0..rounds).for_each(|_| f());
                    t.elapsed().as_nanos() as f64 / rounds as f64 / 1000.0
                })
                .fold(f64::MAX, f64::min)
        };
        let helpers: [(&str, fn(&TableMeta) -> usize); 10] = [
            ("columns()", |m| m.columns().map(|(c, t)| c.len() + t.len()).sum()),
            ("described()", |m| m.described().columns().len()),
            ("schema()", |m| m.schema().unwrap().fields().len()),
            ("read_schema()", |m| m.read_schema().unwrap().fields().len()),
            ("logical()", |m| m.logical().columns().len()),
            ("to_rules()", |m| m.to_rules().unwrap().columns.len()),
            ("sql_columns()", |m| m.sql_columns().len()),
            ("placed()", |m| m.placed() as usize),
            ("live()", |m| m.live().count()),
            ("name_of() each column", |m| m.list().columns.iter().map(|c| m.name_of(c.stored_name()).len()).sum()),
        ];
        let (wide, small) = (json(&wide_entry().as_list()), small_entries().iter().map(|m| json(&m.clone().as_list())).collect::<Vec<_>>());
        for (what, raws, rounds) in [("wide", vec![wide], 2000), ("small", small, 20)] {
            let read = || raws.iter().map(|r| serde_json::from_slice::<TableMeta>(r).unwrap()).collect::<Vec<_>>();
            let n = raws.len() as f64;
            let decode = best(rounds, &mut || { std::hint::black_box(read()); }) / n;
            for (helper, f) in helpers {
                let first = best(rounds, &mut || { std::hint::black_box(read().iter().map(f).sum::<usize>()); }) / n - decode;
                let entries = read();
                entries.iter().for_each(|m| _ = f(m));
                let warm = best(rounds, &mut || { std::hint::black_box(entries.iter().map(f).sum::<usize>()); }) / n;
                println!("{what}, {helper}: {warm:.2} µs warm, {first:.2} µs first, an entry, best of 5");
            }
            let m = read().remove(0);
            let b = RecordBatch::new_empty(m.schema().unwrap());
            let warm = best(rounds, &mut || { std::hint::black_box(m.to_logical(&b).unwrap().num_columns()); });
            println!("{what}, to_logical() of a batch of every stored column: {warm:.2} µs warm, the first entry");
        }
    }

    /// A column's *about* (`About`) is kept on its record: written with format 6's facts and read back, through a rename
    /// and a drop, in a `logical()` copy and in a description. Format 5's fields leave it out: they have no place for it.
    #[test]
    fn a_columns_about_is_kept_on_its_record() {
        let about: About = [("label".to_string(), serde_json::json!("Net revenue")), ("synonyms".to_string(), serde_json::json!(["sales", "turnover"]))].into();
        let mut t = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Float64".into()), ("c".into(), "Utf8".into())]).as_list();
        t.edit(|l| {
            for s in ["b", "c"] {
                l.at(s).unwrap().about = Some(Box::new(about.clone()));
            }
        });
        t.rename_column("b", "revenue");
        t.drop_column("c");
        let back: TableMeta = serde_json::from_slice(&json(&t)).unwrap();
        assert_eq!(back.list(), t.list(), "format 6's list, read back");
        assert_eq!([("b", true), ("c", true), ("a", false)].map(|(s, has)| back.col(s).unwrap().about.as_deref() == has.then_some(&about)), [true; 3], "through a rename and a drop");
        assert_eq!(t.logical().col("revenue").and_then(|c| c.about.as_deref()), Some(&about), "SQL's copy");
        let mut v = t.clone();
        v.finish = Some(Finish { sql: String::new(), columns: vec![("revenue".into(), "Float64".into())], ..Default::default() });
        assert_eq!(v.described().col("revenue").and_then(|c| c.about.as_deref()), Some(&about), "a description");
        // (a finished view's answer that isn't a stored column says its own: a sum answered as `total`)
        let mut f = t.clone();
        f.finish = Some(Finish { sql: String::new(), columns: vec![("total".into(), "Float64".into()), ("a".into(), "Int64".into())], ..Default::default() });
        assert!(f.set_output_about("total", about.clone()) && f.set_output_about("a", about.clone()), "an answer, and a stored column it answers");
        assert!(!f.set_output_about("revenue", about.clone()) && f.output_about("revenue").is_none(), "a stored column it doesn't answer");
        let back: TableMeta = serde_json::from_slice(&json(&f)).unwrap();
        let d = back.described();
        assert_eq!(["total", "a"].map(|c| d.col(c).and_then(|c| c.about.as_deref()) == Some(&about)), [true; 2], "{:?}", back.finish);
        assert!(f.set_output_about("total", About::new()) && f.finish.as_ref().is_some_and(|f| f.about.is_empty()), "taken off");
        let older: Finish = serde_json::from_str(r#"{"sql": "SELECT 1", "columns": [["total", "Float64"]]}"#).unwrap();
        assert!(older.about.is_empty() && !serde_json::to_string(&older).unwrap().contains("about"), "a record from before reads with none, and writes the same");
        let mut five = t.clone();
        five.record.listed = false;
        assert!(!String::from_utf8(json(&five)).unwrap().contains("synonyms"), "format 5's fields leave it out");
    }

    /// `tagged` names the live columns that carry a tag (`tags`), by their names in SQL: a renamed one by its new name, a
    /// dropped one never.
    #[test]
    fn tagged_names_the_columns_that_carry_a_tag() {
        let tagged = |t: &[(&str, Option<&str>)]| -> About {
            [(TAGS.to_string(), serde_json::Value::Object(t.iter().map(|(n, v)| (n.to_string(), v.map_or(serde_json::Value::Null, |v| serde_json::json!(v)))).collect()))].into()
        };
        let mut t = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into()), ("c".into(), "Utf8".into())]).as_list();
        t.set_about("a", tagged(&[("pii", None)]));
        t.set_about("b", tagged(&[("domain", Some("sales")), ("pii", None)]));
        t.set_about("c", tagged(&[("pii", None)]));
        t.rename_column("b", "email");
        t.drop_column("c");
        assert_eq!((t.tagged("pii"), t.tagged("domain")), (vec!["a".to_string(), "email".into()], vec!["email".to_string()]));
        assert!(t.tagged("certified").is_empty());
        assert_eq!(tags(t.col("b").unwrap().about.as_deref().unwrap()).collect::<Vec<_>>(), [("domain", Some("sales")), ("pii", None)]);
    }

    /// A list's `order` names columns by id, and an id is its place + 1 only as lists are written so far (the format writes
    /// one where it isn't): SQL's order, `logical()`, format 5's fields as written, the column list and a new column's id all
    /// take an id as an id (`Stored::place`).
    #[test]
    fn an_id_that_isnt_a_place_is_read_as_an_id() {
        let col = |id: u32, name: &str| Col { id, name: name.into(), dtype: "Int64".into(), ..Default::default() };
        let list = Stored { columns: vec![col(3, "a"), col(1, "b"), col(2, "c"), Col { dropped: true, ..col(4, "d") }], order: vec![2, 3] };
        let m = TableMeta { record: Record::new(list, true), ..Default::default() };
        assert_eq!(m.sql_order(), ["c", "a", "b"]);
        assert!(m.moved());
        assert_eq!(m.logical().sql_order(), ["c", "a", "b"]);
        assert_eq!(m.list().fields().shown, ["c", "a"]);
        let mut five = m.clone();
        five.record.listed = false;
        assert!(serde_json::to_string(&five.record).unwrap().contains(r#""shown":["c","a"]"#));
        let cols = m.column_list();
        assert_eq!(cols.sql().map(|c| c.name.as_str()).collect::<Vec<_>>(), ["c", "a", "b"]);
        assert_eq!([3, 1, 4].map(|id| cols.by_id(id).map(|c| c.name.as_str())), [Some("a"), Some("b"), Some("d")]);
        let mut m = m;
        m.add_column("e", "Utf8", None, None);
        m.set_order(vec!["e".into(), "a".into()]);
        assert_eq!((m.col("e").map(|c| c.id), m.list().order.clone(), m.sql_order()), (Some(5), vec![5, 3], vec!["e".to_string(), "a".into(), "b".into(), "c".into()]));
    }

    /// A column SQL reads as another type than its files hold (a mapped Delta table's struct: `Col::sql_type`) keeps it in
    /// either shape, written only where it has one; SQL's columns and the description give SQL's type, the files' stays.
    #[test]
    fn a_columns_sql_type_is_kept_in_either_shape() {
        let (files, sql) = (r#"Struct("col-9": Utf8)"#, r#"Struct("city": Utf8)"#);
        let made = Made {
            columns: vec![("col-1".into(), "Int64".into()), ("col-2".into(), files.into())],
            names: [("col-1", "id"), ("col-2", "addr")].iter().map(|(s, n)| (s.to_string(), n.to_string())).collect(),
            logical_types: [("col-2".to_string(), sql.to_string())].into(),
            ..Default::default()
        };
        let t = TableMeta::made(made.clone());
        assert_eq!((t.col("col-2").map(|c| (c.dtype.as_str(), c.sql_type())), t.relabeled()), (Some((files, sql)), true));
        let (five, six) = (serde_json::to_value(&t).unwrap(), serde_json::to_value(t.clone().as_list()).unwrap());
        assert_eq!(five["logical_types"], serde_json::json!({"col-2": sql}), "{five}");
        assert_eq!(six["list"][0][1][2]["sql_type"], serde_json::json!(sql), "{six}");
        for raw in [five, six] {
            let back: TableMeta = serde_json::from_value(raw.clone()).unwrap();
            assert_eq!(back.list(), t.list(), "{raw}");
        }
        assert_eq!(t.fields(), made, "the fields by stored name again");
        let want = vec![("id".to_string(), "Int64".to_string()), ("addr".into(), sql.into())];
        assert_eq!((t.sql_columns(), t.star()), (want.clone(), want.clone()));
        let described: Vec<(String, String)> = t.described().columns().map(|(c, ty)| (c.to_string(), ty.to_string())).collect();
        assert_eq!((described, t.described().relabeled()), (want, false));
        assert_eq!(t.columns().map(|(_, ty)| ty).collect::<Vec<_>>(), ["Int64", files], "the files' types, as a scan reads them");
        let plain = TableMeta::made(Made { columns: vec![("a".into(), "Int64".into())], ..Default::default() });
        let (five, six) = (serde_json::to_string(&plain).unwrap(), serde_json::to_string(&plain.clone().as_list()).unwrap());
        assert!(!five.contains("logical_types") && !six.contains("sql_type") && !plain.relabeled(), "{five} {six}");
    }

    /// A table's replaced rows (`sys::deleted`) take its columns as stored, ids, names and drop marks kept, and none of
    /// its facts or its order: no write is checked there, and nothing reads it by SQL's order.
    #[test]
    fn the_replaced_rows_take_the_columns_and_nothing_else() {
        let col = |id: u32, name: &str| Col { id, name: name.into(), dtype: "Int64".into(), ..Default::default() };
        let facts = Col { not_null: true, default: Some("1".into()), held: Some("uuid".into()), stored: Some("b0".into()), ..col(1, "b") };
        let of = Stored { columns: vec![col(3, "a"), facts, Col { dropped: true, ..col(2, "c") }], order: vec![1, 3] };
        let r = Stored::replaced(&of);
        let want = [(3, "a", "a", false), (1, "b", "b0", false), (2, "c", "c", true), (4, "_old_version", "_old_version", false)];
        assert_eq!(r.columns.iter().map(|c| (c.id, c.name.as_str(), c.stored_name(), c.dropped)).collect::<Vec<_>>(), want);
        assert!(r.order.is_empty() && r.columns.iter().all(|c| !c.not_null && c.default.is_none() && c.held.is_none()));
        let mut d = TableMeta::default();
        d.follow_columns(&TableMeta::with_list(of));
        assert_eq!(d.list(), &r);
    }

    /// The files an older build kept among a column's sources go as the entry is read; the tables stay.
    #[test]
    fn a_files_name_is_no_column_source() {
        let from = |of: &[(&str, &str)]| of.iter().map(|(o, c)| (o.to_string(), c.to_string())).collect::<std::collections::BTreeSet<_>>();
        let old = TableMeta { fed: BTreeMap::from([(1, from(&[("ext:eyJ1cmxzIjpbXX0", "id")])), (2, from(&[("ext:eyJ1cmxzIjpbXX0", "mail"), ("people", "email")]))]), ..TableMeta::with_columns(vec![("id".into(), "Int64".into())]) };
        let meta: TableMeta = serde_json::from_slice(&json(&old)).unwrap();
        assert_eq!(meta.fed, BTreeMap::from([(2, from(&[("people", "email")]))]));
        assert!(!String::from_utf8(json(&meta)).unwrap().contains("ext:"));
    }

    /// An entry is written in the shape it was read in (`Record`): format 6's as the list alone, format 5's as its fields,
    /// `columns` always (a 0.80 node needs the field), each read back as it was; an edit keeps the shape, and a new entry
    /// and a `logical()` copy are written as format 5's fields.
    #[test]
    fn an_entry_is_written_in_the_shape_it_was_read_in() {
        let t = with_rules();
        let (old, new) = (serde_json::to_value(&t).unwrap(), serde_json::to_value(t.clone().as_list()).unwrap());
        assert!(old.get("columns").is_some() && old.get("names").is_some() && old.get("list").is_none(), "{old}");
        assert!(["columns", "names", "dropped", "not_null", "defaults", "identity", "enums", "sql_types"].iter().all(|k| new.get(k).is_none()), "{new}");
        let back: TableMeta = serde_json::from_value(new.clone()).unwrap();
        assert!(back.record.listed && serde_json::to_value(&back).unwrap() == new);
        assert_eq!((back.to_columns(), &back.fields().names, &back.fields().not_null, &back.fields().identity), (t.to_columns(), &t.fields().names, &t.fields().not_null, &t.fields().identity));
        let again: TableMeta = serde_json::from_value(old.clone()).unwrap();
        assert!(!again.record.listed && serde_json::to_value(&again).unwrap() == old, "format 5's, field for field");
        let mut edited = back.clone();
        edited.add_column("more", "Utf8", None, None);
        assert!(json(&edited).starts_with(br#"{"list":"#), "an edit keeps the shape");
        assert!(json(&back.logical()).starts_with(br#"{"columns":"#), "a logical copy: SQL's names, so never a list");
        assert!(json(&TableMeta::default()).starts_with(br#"{"columns":[]"#), "a new entry, with no columns: still written");
    }

    /// The column edits on the list (piece 6b-3) leave the entry as piece 6a's edits on the fields by stored name did,
    /// over random sequences of ADD, RENAME, DROP, a type, a held type, a default, NOT NULL, a move, an enum's new label
    /// and system columns appended: the list those fields make, the same answers, and the same JSON in either shape.
    #[test]
    fn the_list_edits_leave_the_entry_as_the_field_edits_did() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n.max(1)
        };
        let mood = || Enum { of: Some("mood".into()), labels: vec!["sad".into(), "ok".into()] };
        for round in 0..500 {
            // (`a` edits its list; `r` is the reference, the fields edited as 6a did; `c` is an entry read as its list)
            let (mut a, mut r, mut c) = (TableMeta::default(), Made::default(), TableMeta::default().as_list());
            for step in 0..12 {
                let live: Vec<String> = a.live().map(|(s, _, _)| s.to_string()).collect();
                let pick = |i: u64| live.get(i as usize).cloned();
                match next(10) {
                    0 => {
                        let name = format!("c{}", next(4));
                        if a.live().any(|(_, n, _)| n == name) {
                            continue;
                        }
                        let (held, labels) = match next(4) {
                            0 => (Some("uuid".to_string()), None),
                            1 => (None, Some(mood())),
                            _ => (None, None),
                        };
                        let s = a.add_column(&name, "Utf8", held.clone(), labels.clone());
                        assert_eq!(c.add_column(&name, "Utf8", held.clone(), labels.clone()), s);
                        assert_eq!(r.add_column(&name, "Utf8", held, labels), s, "the same stored name");
                    }
                    1 => {
                        let (Some(s), to) = (pick(next(live.len() as u64)), format!("r{}", next(4))) else { continue };
                        if a.live().any(|(_, n, _)| n == to) {
                            continue;
                        }
                        a.rename_column(&s, &to);
                        c.rename_column(&s, &to);
                        r.rename_column(&s, &to);
                    }
                    2 => {
                        let Some(s) = pick(next(live.len() as u64)).filter(|_| live.len() > 1) else { continue };
                        a.drop_column(&s);
                        c.drop_column(&s);
                        r.drop_column(&s);
                    }
                    3 => {
                        let Some(s) = pick(next(live.len() as u64)) else { continue };
                        a.retype_column(&s, "LargeUtf8".into());
                        c.retype_column(&s, "LargeUtf8".into());
                        r.retype_column(&s, "LargeUtf8".into());
                    }
                    4 => {
                        let Some(s) = pick(next(live.len() as u64)) else { continue };
                        let held = (next(2) == 0).then(|| "varchar(9)".to_string());
                        a.hold_column(&s, held.clone());
                        c.hold_column(&s, held.clone());
                        r.hold_column(&s, held);
                    }
                    5 => {
                        let Some(s) = pick(next(live.len() as u64)) else { continue };
                        let expr = (next(2) == 0).then(|| "'x'".to_string());
                        a.set_default(&s, expr.clone());
                        c.set_default(&s, expr.clone());
                        r.set_default(&s, expr);
                    }
                    6 => {
                        // (SET NOT NULL only on a column that isn't: defaults.rs refuses the rest by the rows it finds)
                        let Some(s) = pick(next(live.len() as u64)) else { continue };
                        let on = !r.not_null.contains(&s);
                        a.set_not_null(&s, on);
                        c.set_not_null(&s, on);
                        r.set_not_null(&s, on);
                    }
                    7 => {
                        // (a move: every live column in a random order, as ddl.rs's `place_column` gives it)
                        let mut order = live.clone();
                        for i in (1..order.len()).rev() {
                            order.swap(i, next(i as u64 + 1) as usize);
                        }
                        a.set_order(order.clone());
                        c.set_order(order.clone());
                        r.set_order(order);
                    }
                    8 => {
                        // (ALTER TYPE mood ADD VALUE: every column of the type takes it)
                        let label = format!("l{step}");
                        a.edit_enums("mood", |e| e.labels.push(label.clone()));
                        c.edit_enums("mood", |e| e.labels.push(label.clone()));
                        r.enums.values_mut().filter(|e| e.of.as_deref() == Some("mood")).for_each(|e| e.labels.push(label.clone()));
                    }
                    _ => {
                        // (a system table's columns, kept as they are named: none is stored under them yet)
                        let more = vec![(format!("_sys{round}_{step}"), "Int64".to_string())];
                        a.append_columns(more.clone());
                        c.append_columns(more.clone());
                        r.columns.extend(more);
                    }
                }
                let want = TableMeta::made(r.clone());
                assert_eq!(a.list(), &Stored::of(&r), "the list of the fields 6a's edits leave: {:?}", r);
                assert_eq!(a.fields(), Stored::of(&r).fields(), "and its fields are theirs, each set in id order");
                assert_eq!(serde_json::to_string(&a.record).unwrap(), written(&a.fields()), "written as those fields, borrowed from the list");
                assert_eq!((a.sql_columns(), a.star(), a.sql_names(), a.column_list()), (want.sql_columns(), want.star(), want.sql_names(), want.column_list()));
                assert_eq!(a.to_rules().unwrap(), want.to_rules().unwrap(), "the rules");
                assert_eq!(a.logical().list(), want.logical().list(), "the logical copy");
                assert_eq!(json(&a.clone().as_list()), json(&want.clone().as_list()), "the same list, as written");
                assert!(!a.record.listed && c.record.listed, "an edit keeps the shape");
                assert_eq!(json(&c), json(&a.clone().as_list()), "an entry read as its list, edited the same: the same list");
                assert_eq!(Stored::of(&a.list().fields()), *a.list(), "list -> fields -> list is the identity");
            }
            let mut d = TableMeta::default();
            d.follow_columns(&a);
            assert_eq!(d.columns().last().map(|(c, _)| c), Some("_old_version"));
            assert_eq!((&d.fields().names, &d.fields().dropped, d.columns().len()), (&a.fields().names, &a.fields().dropped, a.columns().len() + 1));
        }
    }


    /// Keeps every table entry (`t/`) and dropped table's record (`dt/`) of each release's lake since 0.22 as it wrote
    /// them, for `old_entries_read_as_before`: `python3 tools/upgrade_check.py lakes --work DIR`, then
    /// `PONDRA_OLD_LAKES=DIR cargo test --release --lib keep_old_entries -- --ignored` (its `lake-{v}-as-released`).
    #[tokio::test]
    #[ignore]
    async fn keep_old_entries() -> Result<()> {
        let dir = std::env::var("PONDRA_OLD_LAKES").context("PONDRA_OLD_LAKES: upgrade_check.py's --work")?;
        let version = |v: &str| v.split('.').map(|p| p.parse::<u32>().unwrap_or(0)).collect::<Vec<_>>();
        let mut lakes: Vec<(String, std::path::PathBuf)> = std::fs::read_dir(&dir)?
            .filter_map(|e| {
                let p = e.ok()?.path();
                let v = p.file_name()?.to_str()?.strip_prefix("lake-")?.strip_suffix("-as-released")?.to_string();
                Some((v, p))
            })
            .collect();
        lakes.sort_by_key(|(v, _)| version(v));
        let mut out = String::new();
        for (v, at) in lakes {
            // (a copy: opening a lake may write to it)
            let copy = std::env::temp_dir().join(format!("pondra-old-{v}-{}", uuid::Uuid::new_v4()));
            anyhow::ensure!(std::process::Command::new("cp").arg("-r").arg(&at).arg(&copy).status()?.success(), "copying {at:?}");
            let lake = Lake::open(copy.to_str().expect("a path"), true, false, crate::node_state::NodeState::unhosted()).await?;
            for (from, to) in [("t/", "t0"), ("dt/", "dt0")] {
                for (k, raw) in lake.cat.scan_raw(from, to).await? {
                    out += &format!("{{\"release\":\"{v}\",\"key\":{},\"entry\":{}}}\n", serde_json::to_string(&k)?, std::str::from_utf8(&raw)?);
                }
            }
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&copy);
        }
        std::fs::write(OLD_ENTRIES, out)?;
        Ok(())
    }

    /// The entries every release since 0.22 wrote (`keep_old_entries`) read as they did (redesign 1b, piece 6b-3). Each
    /// decodes to the list its fields make, read on their own as 6b-2 and 0.80 read them; written again below format 6 its
    /// column fields are the release's; old → list → old is the identity, each set of columns (NOT NULL, dropped) in id
    /// order; and the list answers as the fields did. A dropped table's record holds its entry: the same of that.
    #[test]
    fn old_entries_read_as_before() {
        let text = std::fs::read_to_string(OLD_ENTRIES).expect("the old entries");
        let (mut releases, mut entries) = (std::collections::BTreeSet::new(), 0);
        for line in text.lines() {
            let l: serde_json::Value = serde_json::from_str(line).unwrap();
            let (v, k) = (l["release"].as_str().unwrap(), l["key"].as_str().unwrap());
            releases.insert(v.to_string());
            let at = format!("{v} {k}");
            let metas = match k.starts_with("dt/") {
                true => {
                    // (and the record reads as a dropped table's: `ddl::tests::old_dropped_records_read_as_before`)
                    [Some(&l["entry"]["meta"]), l["entry"].get("deleted").filter(|d| !d.is_null())].into_iter().flatten().collect()
                }
                false => vec![&l["entry"]],
            };
            for raw in metas {
                entries += 1;
                old_entry_reads_as_before(&at, raw);
            }
        }
        println!("{entries} entries of {} releases: {releases:?}", releases.len());
        assert!(releases.contains("0.22.0") && releases.len() >= 10 && entries >= 100, "{releases:?}, {entries} entries");
    }

    /// An identity column's DEFAULT is read from the sequence it counts in, whichever shape the entry has (`Record::read`): an
    /// older build left a name with capitals unquoted there, which SQL reads as another's. A DEFAULT of one's own stays as written.
    #[test]
    fn an_identitys_default_is_read_from_its_sequence() {
        let own = "nextval('Mx_Id_seq')".to_string();
        let made = Made {
            columns: vec![("Id".into(), "Int64".into()), ("n".into(), "Int64".into())],
            defaults: [("Id".to_string(), own.clone()), ("n".to_string(), own)].into(),
            identity: [("Id".to_string(), Identity { sequence: "Mx_Id_seq".into(), ..Default::default() })].into(),
            ..Default::default()
        };
        for r in [Record::read(None, made.clone()), Record::read(Some(Stored::of(&made)), Made::default())] {
            let defaults: Vec<Option<&str>> = r.list.columns.iter().map(|c| c.default.as_deref()).collect();
            assert_eq!(defaults, [Some("nextval('\"Mx_Id_seq\"')"), Some("nextval('Mx_Id_seq')")]);
        }
    }

    fn old_entry_reads_as_before(at: &str, raw: &serde_json::Value) {
        const FIELDS: [&str; 9] = ["columns", "names", "dropped", "shown", "not_null", "defaults", "identity", "enums", "sql_types"];
        let t: TableMeta = serde_json::from_value(raw.clone()).expect(at);
        assert!(!t.record.listed, "{at}: format 5's shape");
        // (its column fields, read on their own: each missing one empty)
        fn field<T: serde::de::DeserializeOwned + Default>(raw: &serde_json::Value, k: &str) -> T {
            raw.get(k).filter(|v| !v.is_null()).map(|v| serde_json::from_value(v.clone()).unwrap()).unwrap_or_default()
        }
        let f = Made {
            columns: field(raw, "columns"),
            names: field(raw, "names"),
            dropped: field(raw, "dropped"),
            shown: field(raw, "shown"),
            not_null: field(raw, "not_null"),
            defaults: field(raw, "defaults"),
            identity: field(raw, "identity"),
            enums: field(raw, "enums"),
            sql_types: field(raw, "sql_types"),
            logical_types: field(raw, "logical_types"),
        };
        assert_eq!(t.list(), &Stored::of(&f), "{at}: the list its fields make");
        let empty = |v: Option<&serde_json::Value>| v.is_none_or(|v| v.is_null() || v.as_array().is_some_and(Vec::is_empty) || v.as_object().is_some_and(|o| o.is_empty()));
        let again = serde_json::to_value(&t).unwrap();
        for k in FIELDS {
            assert!(again.get(k) == raw.get(k) || empty(again.get(k)) && empty(raw.get(k)) && k != "columns", "{at}: {k} written again as the release wrote it");
        }
        // (old -> list -> old: the fields with each set of columns in id order, and no fact of a column the entry hasn't)
        let place = |s: &String| f.columns.iter().position(|(c, _)| c == s);
        let mut sorted = f.clone();
        sorted.not_null.sort_by_key(place);
        sorted.dropped.sort_by_key(place);
        let listed: TableMeta = serde_json::from_slice(&json(&t.clone().as_list())).unwrap();
        let mut back = listed.clone();
        back.record.listed = false;
        assert_eq!(back.fields(), sorted, "{at}: old -> list -> old is the identity");
        assert_eq!(
            (listed.sql_columns(), listed.star(), listed.column_list(), listed.logical().list(), listed.to_rules().ok()),
            (t.sql_columns(), t.star(), t.column_list(), t.logical().list(), t.to_rules().ok()),
            "{at}: every answer the same from the list"
        );
    }

    /// `past_ttl` keeps out what `ttl_sql` does: a timestamp older than the TTL's seconds, a NULL, a row without the column.
    /// A row exactly the TTL old is kept (`>=`), a date counts from its midnight, and a table with no TTL keeps every row.
    #[test]
    fn a_row_past_its_ttl_is_the_one_ttl_sql_keeps_out() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Date32Array, Int64Array, TimestampMicrosecondArray};
        let hour = 3_600_000_000i64; // µs
        let now = 1_800_000_000_000_000i64; // µs since the epoch: 08:00 UTC
        let ttl = |secs: u64| TableMeta { ttl: Some(("seen".into(), secs)), ..Default::default() };
        let one = |a: ArrayRef| RecordBatch::try_from_iter([("seen", a)]);
        let at = |v: Option<i64>| one(Arc::new(TimestampMicrosecondArray::from(vec![v])) as ArrayRef);
        let old = at(Some(now - 2 * hour))?;
        assert!(ttl(3600).past_ttl(&old, now)?, "two hours old, a one hour TTL");
        assert!(!ttl(3600).past_ttl(&at(Some(now - hour / 2))?, now)?, "half an hour old");
        assert!(!ttl(3600).past_ttl(&at(Some(now - hour))?, now)?, "exactly the TTL old is kept");
        assert!(ttl(3600).past_ttl(&at(None)?, now)?, "a NULL is gone: SQL keeps no NULL");
        let no_column = RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(vec![1i64])) as ArrayRef)])?;
        assert!(ttl(3600).past_ttl(&no_column, now)?, "a row without the column reads it as NULL");
        assert!(!TableMeta::default().past_ttl(&old, now)?, "no TTL, no row is past it");
        let date = one(Arc::new(Date32Array::from(vec![Some(20833)])) as ArrayRef)?; // 08:00 UTC is eight hours past its midnight
        assert!(ttl(3600).past_ttl(&date, now)?, "a date is its midnight: eight hours old");
        assert!(!ttl(864_000).past_ttl(&date, now)?, "ten days' TTL keeps it");
        Ok(())
    }

    /// Two nodes that open one lake in memory share its store, and each counts only its own requests (`counted`).
    #[tokio::test]
    async fn two_opens_of_one_store_count_apart() {
        let url = format!("memory://counted-{}", uuid::Uuid::new_v4().simple());
        let held = crate::memory_lake::store(&url);
        let (one, other) = (NodeState::unhosted(), NodeState::unhosted());
        let (a, b) = (counted(held.clone(), &one.metrics), counted(held, &other.metrics));
        a.put(&Path::from("x"), Bytes::from_static(b"1").into()).await.unwrap();
        assert_eq!(&b.get(&Path::from("x")).await.unwrap().bytes().await.unwrap()[..], b"1", "one store under both");
        let counts = |n: &NodeState| (n.metrics.object_writes.load(Relaxed), n.metrics.object_reads.load(Relaxed));
        assert_eq!((counts(&one), counts(&other)), ((1, 0), (0, 1)));
        assert!(crate::memory_lake::held_in_memory(&a) && crate::memory_lake::held_in_memory(&b), "each still the lake in memory's store (no lock file for its terms)");
        crate::memory_lake::forget_memory(&url);
        assert!(!crate::memory_lake::held_in_memory(&a), "nor once the lake is let go");
    }

    /// A request counts to its node and to the statement that makes it (`requests.rs`), each kind as the node counts it: a
    /// multipart upload's parts and a delete stream's paths too, wherever they are polled; the node's own work, to the
    /// node alone.
    #[tokio::test]
    async fn a_request_counts_to_its_node_and_its_statement() {
        use crate::requests::{counting, Counts, Requests};
        use futures::{StreamExt, TryStreamExt};
        let node = NodeState::unhosted();
        let store = counted(Arc::new(object_store::memory::InMemory::new()), &node.metrics);
        let mine = Requests::within_current();
        let (deletes, mut upload) = counting(mine.clone(), async {
            store.put(&Path::from("a"), Bytes::from_static(b"1").into()).await.unwrap();
            store.head(&Path::from("a")).await.unwrap();
            store.get(&Path::from("a")).await.unwrap().bytes().await.unwrap();
            store.list(None).try_collect::<Vec<_>>().await.unwrap();
            store.list_with_delimiter(None).await.unwrap();
            store.copy(&Path::from("a"), &Path::from("b")).await.unwrap();
            let upload = store.put_multipart(&Path::from("c")).await.unwrap();
            (store.delete_stream(futures::stream::iter([Ok(Path::from("a")), Ok(Path::from("b"))]).boxed()), upload)
        })
        .await;
        assert_eq!(deletes.try_collect::<Vec<_>>().await.unwrap().len(), 2, "polled outside its statement");
        upload.put_part(Bytes::from_static(b"2").into()).await.unwrap();
        upload.complete().await.unwrap();
        store.get(&Path::from("c")).await.unwrap(); // (the node's own)
        assert_eq!(mine.counts(), Counts { reads: 2, lists: 2, writes: 5, deletes: 2, ..Default::default() });
        let m = &node.metrics;
        let all = [&m.object_reads, &m.object_lists, &m.object_writes, &m.object_deletes].map(|c| c.load(Relaxed));
        assert_eq!(all, [3, 2, 5, 2], "the node's: the statement's and its own");
    }

    /// Two URLs that read alike get their own tier folders, and the same URL always the same one (12-08 audit L3).
    #[test]
    fn two_lakes_that_read_alike_get_their_own_tier_folders() {
        let base = std::env::temp_dir().join(format!("pondra-tier-{}", uuid::Uuid::new_v4().simple()));
        let a = tier_folder(&base, "s3://b/a/b");
        let b = tier_folder(&base, "s3://b/a_b");
        assert_ne!(a, b);
        assert_eq!(a, tier_folder(&base, "s3://b/a/b"), "the same url, the same folder");
        assert!(a.file_name().unwrap().to_string_lossy().starts_with("b_a_b-"));
        let _ = std::fs::remove_dir_all(&base);
    }

    /// A folder a release before made under the name alone is taken over, with its files (12-08 audit L3).
    #[test]
    fn a_tier_folder_of_a_release_before_is_taken_over() {
        let base = std::env::temp_dir().join(format!("pondra-tier-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(base.join("b_a_b")).unwrap();
        std::fs::write(base.join("b_a_b").join("f"), b"x").unwrap();
        let dir = tier_folder(&base, "s3://b/a/b");
        assert!(dir.join("f").is_file(), "its files are in the new folder");
        assert!(!base.join("b_a_b").exists(), "and the old one is gone");
        let _ = std::fs::remove_dir_all(&base);
    }

    /// A history view is listed as it is read (`as_read`): its versions' columns without `__delete`, then `__start_at` and
    /// `__end_at` of `sequence_by`'s type. Any other table as `described` lists it.
    #[test]
    fn a_history_view_is_listed_as_it_is_read() {
        let columns = |cs: &[(&str, &str)]| cs.iter().map(|(c, t)| (c.to_string(), t.to_string())).collect::<Vec<_>>();
        let mut m = TableMeta::with_columns(columns(&[("id", "Int64"), ("name", "Utf8"), ("at", "Int64"), ("__delete", "Boolean")]));
        assert_eq!(m.as_read().to_columns(), m.described().to_columns());
        m.history = Some(crate::table_record::History { key: vec!["id".into()], sequence_by: "at".into(), deletes: true });
        assert_eq!(m.as_read().to_columns(), columns(&[("id", "Int64"), ("name", "Utf8"), ("at", "Int64"), ("__start_at", "Int64"), ("__end_at", "Int64")]));
    }
}

/// The entries of every release's lake since 0.22, as each release wrote them (`keep_old_entries`): a line each,
/// `{"release", "key", "entry"}`.
#[cfg(any(test, feature = "testing"))]
pub const OLD_ENTRIES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../tests/fixtures/old-entries.jsonl");

/// The parse and size measures' wide entry: 500 columns, renames, drops, a moved order, NOT NULLs, defaults, held
/// types and 200 files.
#[cfg(any(test, feature = "testing"))]
pub fn wide_entry() -> TableMeta {
    let mut m = TableMeta::made(Made {
        columns: (0..500).map(|i| (format!("column_{i}"), if i % 3 == 0 { "Int64" } else { "Utf8" }.to_string())).collect(),
        names: (0..500).step_by(10).map(|i| (format!("column_{i}"), format!("renamed_{i}"))).collect(),
        dropped: (5..500).step_by(25).map(|i| format!("column_{i}")).collect(),
        shown: ["column_499", "column_1", "column_2"].map(String::from).to_vec(),
        not_null: (0..100).map(|i| format!("column_{i}")).collect(),
        defaults: (100..150).map(|i| (format!("column_{i}"), "'x'".to_string())).collect(),
        sql_types: (200..230).map(|i| (format!("column_{i}"), "uuid".to_string())).collect(),
        ..Default::default()
    });
    m.key = vec!["column_0".into()];
    m.files = (0..200).map(|i| crate::data_file::DataFile { path: format!("data/t/{i:08}.parquet"), rows: 1000, bytes: 1 << 20, ..Default::default() }).collect();
    m
}

/// Their 2,000 small entries: 1 to 8 columns, some renamed, some with a column dropped.
#[cfg(any(test, feature = "testing"))]
pub fn small_entries() -> Vec<TableMeta> {
    (0..2000u64)
        .map(|i| {
            let n = 1 + (i % 8) as usize;
            let mut f = Made { columns: (0..n).map(|c| (format!("c{c}"), "Int64".to_string())).collect(), ..Default::default() };
            if i % 3 == 0 {
                f.names.insert("c0".into(), "r0".into());
            }
            if i % 5 == 0 && n > 1 {
                f.dropped.push(format!("c{}", n - 1));
            }
            TableMeta::made(f)
        })
        .collect()
}
