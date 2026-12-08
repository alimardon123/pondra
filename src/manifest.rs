//! Table metadata that stays small at any size (append tables).
//!
//! Every Parquet file carries its columns' min and max (`DataFile::stats`). A table's recent
//! files are listed inline in its catalog entry; once there are more than `INLINE`, all but the
//! newest `SEAL` are sealed into immutable *manifest* objects (their `DataFile`s, up to `BIG` per
//! manifest, grouped by partition), and the table keeps
//! one *manifest list* object naming its manifests with each one's totals and min/max. Commits
//! stay the same size however big the table grows, and a query reads the list, skips every
//! manifest whose ranges can't match its filters, then skips files the same way: it opens only
//! the files that can hold its rows, without reading the others' footers. (Iceberg's manifests,
//! kept by Pondra's leader.) Small manifests are merged, so a list stays short: about one entry
//! per `BIG` files.
//!
//! Manifests and lists are written once and never changed; a replaced list goes to the table's
//! garbage like a replaced Parquet file. Every node caches them in memory (and the SSD tier).
use crate::store::{DataFile, Lake, TableMeta};
use anyhow::Result;
use futures::TryStreamExt;
use datafusion::arrow::array::{ArrayRef, BooleanArray};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::common::pruning::PruningStatistics;
use datafusion::common::{Column, ScalarValue};
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::{Accumulator, Expr};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

pub const INLINE: usize = 128; // at most this many files in the catalog entry…
pub const SEAL: usize = 64; // …then all but the newest this many are sealed
const BIG: u64 = 4096; // files per manifest at most; smaller manifests are merged, 16 at a time

pub use crate::data_file::{text, Stats};
pub use crate::bounds::Values;
use crate::bounds::Ranged;

/// A manifest's entry in the table's list: where it is, what it holds, its columns' ranges.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Manifest {
    pub path: String,
    pub files: u64,
    pub rows: u64,
    pub bytes: u64,
    pub stats: Stats, // (always written: a node from before format 8 needs it)
    /// The same, typed (`bounds.rs`), as its files keep them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bounds: crate::bounds::Bounds,
    /// The columns any of its files holds a NULL in (None: some file doesn't say).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nulls: Option<Vec<String>>,
}

/// A table's sealed files: its manifest list object, and totals.
#[derive(Serialize, Deserialize, Clone, Default, PartialEq)]
pub struct Sealed {
    pub list: String,
    pub files: u64,
    pub rows: u64,
    pub bytes: u64,
}

// ---------------------------------------------------------------- statistics

/// What a file's rows show as they are written, a batch at a time (`tier::Encoding`): which of its
/// first 32 columns hold a NULL, and its floats' ranges. Every other column's range is read from the
/// file's footer (`stats`), whose statistics the writer kept as it went: no second pass over the rows.
pub struct Seen {
    schema: SchemaRef,
    nulls: Vec<bool>,
    floats: Vec<(usize, MinAccumulator, MaxAccumulator)>,
}

impl Seen {
    pub fn new(schema: SchemaRef) -> Self {
        let floats = schema.fields().iter().enumerate().filter(|(i, f)| ranged(*i, f) && f.data_type().is_floating())
            .filter_map(|(i, f)| Some((i, MinAccumulator::try_new(f.data_type()).ok()?, MaxAccumulator::try_new(f.data_type()).ok()?))).collect();
        Seen { nulls: vec![false; schema.fields().len().min(32)], floats, schema }
    }

    pub fn add(&mut self, b: &RecordBatch) -> Result<()> {
        for (i, held) in self.nulls.iter_mut().enumerate() {
            *held |= b.column(i).null_count() > 0;
        }
        for (i, lo, hi) in &mut self.floats {
            lo.update_batch(&[b.column(*i).clone()])?;
            hi.update_batch(&[b.column(*i).clone()])?;
        }
        Ok(())
    }

    /// The columns (of the first 32, as `stats`) that hold a NULL.
    pub fn nulls(&self) -> Vec<String> { self.nulls.iter().enumerate().filter(|(_, held)| **held).map(|(i, _)| self.schema.field(i).name().clone()).collect() }

    /// The min and max of each of the first 32 columns that has an order (as Delta does, so a wide
    /// table's entries stay small; strings only up to 64 characters, where a cut-off value would no
    /// longer bound them), and of the system columns (`sys.rs`: a purge finds changed rows by them).
    /// Floats' come from their rows (Parquet leaves NaN out of its own, and a NaN must not be pruned
    /// away), the rest from what the file's format kept (`file_formats::FileStats`: Parquet's footer),
    /// when exact: Parquet cuts a value at 64 bytes, which a file keeps no range of anyway (`bounds::kept`).
    pub fn ranges(&mut self, written: &dyn crate::file_formats::FileStats) -> Values {
        let mut out = Values::new();
        let floats: BTreeMap<usize, (ScalarValue, ScalarValue)> = self.floats.iter_mut().filter_map(|(i, lo, hi)| Some((*i, (lo.evaluate().ok()?, hi.evaluate().ok()?)))).collect();
        for (i, f) in self.schema.fields().iter().enumerate().filter(|(i, f)| ranged(*i, f)) {
            let range = match f.data_type().is_floating() {
                true => floats.get(&i).cloned(),
                false => written.range(&self.schema, f.name()),
            };
            if let Some((lo, hi)) = range.filter(|(lo, hi)| !lo.is_null() && !hi.is_null()) {
                out.insert(f.name().clone(), (lo, hi));
            }
        }
        out
    }
}

/// Whether a file keeps column `i`'s range: the first 32 columns that have an order, and the
/// system columns (every file format's writer asks this: `file_formats::vortex`).
pub(crate) fn ranged(i: usize, f: &datafusion::arrow::datatypes::Field) -> bool { (i < 32 || crate::text::NAMES.contains(&f.name().as_str())) && orderable(f.data_type()) }

/// Column `name`'s min and max from a file's footer: over its row groups' own, when every row
/// group that holds a value has them, exact (not cut short).
pub fn from_footer(md: &ParquetMetaData, schema: &datafusion::arrow::datatypes::Schema, name: &str) -> Option<(ScalarValue, ScalarValue)> {
    use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
    let c = StatisticsConverter::try_new(name, schema, md.file_metadata().schema_descr()).ok()?;
    let groups = || md.row_groups().iter();
    let (lo, hi, nulls) = (c.row_group_mins(groups()).ok()?, c.row_group_maxes(groups()).ok()?, c.row_group_null_counts(groups()).ok()?);
    let (lo_exact, hi_exact) = (c.row_group_is_min_value_exact(groups()).ok()?, c.row_group_is_max_value_exact(groups()).ok()?);
    let complete = groups().enumerate().all(|(j, g)| {
        nulls.value(j) as i64 == g.num_rows() || (lo.is_valid(j) && hi.is_valid(j) && lo_exact.value(j) && hi_exact.value(j))
    });
    complete.then(|| crate::sketch::min_max(&[lo]).zip(crate::sketch::min_max(&[hi]))).flatten().map(|((lo, _), (_, hi))| (lo, hi))
}

/// Each column of no fixed width in a file, its bytes before compression as the footer `md` says (`DataFile::sizes`).
pub fn sizes(md: &ParquetMetaData) -> std::collections::BTreeMap<String, u64> {
    use datafusion::parquet::basic::Type::{DOUBLE, FLOAT, INT32, INT64, INT96};
    let fixed = |name: &str| md.file_metadata().schema_descr().columns().iter().any(|c| c.path().parts()[0] == name && c.path().parts().len() == 1 && matches!(c.physical_type(), INT32 | INT64 | INT96 | FLOAT | DOUBLE));
    let mut out = std::collections::BTreeMap::new();
    for c in md.row_groups().iter().flat_map(|g| g.columns()) {
        let name = &c.column_path().parts()[0];
        if !fixed(name) {
            *out.entry(name.clone()).or_insert(0) += c.uncompressed_size().max(0) as u64;
        }
    }
    out
}

/// A type whose files keep a range (floats too, from their rows: Parquet leaves NaN out of its own).
pub fn orderable(t: &DataType) -> bool {
    t.is_integer() || t.is_floating() || matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Decimal128(..) | DataType::Boolean)
}

/// The ranges covering a table's whole contents: its manifests' and its files'. What a query's
/// planning knows about the values in each column (`query::facts`, kept once per version of the table).
pub fn ranges(manifests: &[Manifest], files: &[DataFile], schema: &SchemaRef) -> Values {
    let parts: Vec<&dyn Ranged> = manifests.iter().map(|m| m as &dyn Ranged).chain(files.iter().map(|f| f as &dyn Ranged)).collect();
    union(&parts, schema)
}

/// The ranges covering all of `parts` (a column missing from any of them has no range).
fn union(parts: &[&dyn Ranged], schema: &SchemaRef) -> Values {
    let mut out = Values::new();
    for f in schema.fields().iter().filter(|_| !parts.is_empty()) {
        let Some(ranges) = parts.iter().map(|p| p.range(f.name(), f.data_type())).collect::<Option<Vec<_>>>() else { continue };
        let lo = ranges.iter().map(|r| &r.0).min_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let hi = ranges.iter().map(|r| &r.1).max_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        if let (Some(lo), Some(hi)) = (lo, hi) {
            out.insert(f.name().clone(), (lo.clone(), hi.clone()));
        }
    }
    out
}

/// Which of the containers (files or manifests, by their ranges) can hold rows matching all of
/// `filters`. Anything the ranges can't decide is kept.
pub fn keep(parts: &[&dyn Ranged], filters: &[Expr], schema: &SchemaRef) -> Vec<bool> {
    crate::scan::may_match(&View { parts, schema }, filters, schema)
}

struct View<'a> {
    parts: &'a [&'a dyn Ranged],
    schema: &'a SchemaRef,
}

impl View<'_> {
    fn values(&self, c: &Column, max: bool) -> Option<ArrayRef> {
        let t = self.schema.field_with_name(&c.name).ok()?.data_type().clone();
        let null = ScalarValue::try_from(&t).ok()?;
        ScalarValue::iter_to_array(self.parts.iter().map(|p| p.end(&c.name, &t, max).unwrap_or(null.clone()))).ok()
    }
}

impl PruningStatistics for View<'_> {
    fn min_values(&self, c: &Column) -> Option<ArrayRef> { self.values(c, false) }
    fn max_values(&self, c: &Column) -> Option<ArrayRef> { self.values(c, true) }
    fn num_containers(&self) -> usize { self.parts.len() }
    fn null_counts(&self, _: &Column) -> Option<ArrayRef> { None }
    fn row_counts(&self) -> Option<ArrayRef> { None }
    fn contained(&self, _: &Column, _: &HashSet<ScalarValue>) -> Option<BooleanArray> { None }
}

// ---------------------------------------------------------------- reading

/// A lake's decompressed metadata objects (its tables' manifests and lists), newest used kept, up to 256 MB (they never
/// change), charged to the lake's line, which takes them back when it needs the memory (`Lake::caches`). The lake's own
/// (`Lake::manifests`): a path is the lake's, so two lakes in a process never share an entry.
pub type Kept = Mutex<crate::ledger::ByteLru<String, Arc<Vec<u8>>>>;

/// A lake's empty cache of its manifests and lists (`Lake::open`).
pub fn kept() -> Arc<Kept> { Arc::new(Mutex::new(crate::ledger::ByteLru::new(CACHE_BYTES))) }
const CACHE_BYTES: usize = 256 << 20;

async fn object(lake: &Lake, path: &str) -> Result<Arc<Vec<u8>>> {
    if let Some(b) = lake.manifests.lock().unwrap().get(path) {
        return Ok(b.clone());
    }
    let b = Arc::new(zstd::decode_all(&lake.object(path).await?[..])?);
    let left = lake.manifests.lock().unwrap().put(path.to_string(), b.clone(), b.len());
    drop(left); // (let go of outside the lock)
    Ok(b)
}

/// The table's manifests (none if nothing is sealed).
pub async fn list(lake: &Lake, meta: &TableMeta) -> Result<Vec<Manifest>> {
    match &meta.sealed {
        Some(s) => {
            let mut all: Vec<Manifest> = serde_json::from_slice(&object(lake, &s.list).await?)?;
            if let Some(id) = crate::branch::base_of(&s.list) {
                all.iter_mut().for_each(|m| m.path = crate::branch::rebase(&m.path, id)); // (a branch's base's list names its paths: ADR-047)
            }
            Ok(all)
        }
        None => Ok(vec![]),
    }
}

/// The files in one manifest.
pub async fn files(lake: &Lake, m: &Manifest) -> Result<Vec<DataFile>> {
    let mut all: Vec<DataFile> = serde_json::from_slice(&object(lake, &m.path).await?)?;
    if let Some(id) = crate::branch::base_of(&m.path) {
        all.iter_mut().for_each(|f| crate::branch::rebase_file(f, id));
    }
    Ok(all)
}

/// The files that can hold rows matching `filters`: manifests pruned first, then files.
/// `manifests`: the list to look in (a distributed query's slice, or a table's list the caller holds), else the table's list.
pub async fn pruned(lake: &Lake, meta: &TableMeta, manifests: Option<&[Manifest]>, filters: &[Expr], schema: &SchemaRef) -> Result<Vec<DataFile>> {
    let owned;
    let listed: &[Manifest] = match manifests {
        Some(m) => m,
        None => {
            owned = list(lake, meta).await?;
            &owned
        }
    };
    let wanted: Vec<&Manifest> = listed.iter().zip(lists_kept(listed, filters, schema)).filter(|(_, k)| *k).map(|(m, _)| m).collect();
    let loads: Vec<_> = wanted.into_iter().map(|m| files(lake, m)).collect();
    let loaded: Vec<DataFile> = futures::StreamExt::buffered(futures::stream::iter(loads), 32).try_collect::<Vec<Vec<DataFile>>>().await?.into_iter().flatten().collect();
    // (the entry's own files are judged where they are: only those kept are copied)
    let kept = may_match(meta, &loaded.iter().chain(&meta.files).collect::<Vec<_>>(), filters, schema);
    let (from_lists, from_entry) = kept.split_at(loaded.len());
    let mut files: Vec<DataFile> = loaded.into_iter().zip(from_lists).filter(|(_, k)| **k).map(|(f, _)| f).collect();
    files.extend(meta.files.iter().zip(from_entry).filter(|(_, k)| **k).map(|(f, _)| f.clone()));
    let total = listed.iter().map(|m| m.files).sum::<u64>() + meta.files.len() as u64;
    crate::metrics::add(&lake.node.metrics.files_scanned, files.len() as u64);
    crate::metrics::add(&lake.node.metrics.files_skipped, total - files.len() as u64);
    Ok(files)
}

/// Which of a table's manifests (`listed`) can hold rows matching `filters`, by their ranges: `pruned`'s first step.
pub fn lists_kept(listed: &[Manifest], filters: &[Expr], schema: &SchemaRef) -> Vec<bool> {
    keep(&listed.iter().map(|m| m as &dyn Ranged).collect::<Vec<_>>(), filters, schema)
}

/// Which of a table's `files` can hold rows matching `filters`: by their ranges, then by their parts (a bucket's files by
/// their parts: no range says which bucket a file holds; each file under the spec it was split by). `pruned`'s second step,
/// and a plan's of the files a node keeps (`iceberg::Versions`).
pub fn may_match(meta: &TableMeta, files: &[&DataFile], filters: &[Expr], schema: &SchemaRef) -> Vec<bool> {
    let mut kept = keep(&files.iter().map(|f| *f as &dyn Ranged).collect::<Vec<_>>(), filters, schema);
    if meta.partition.is_some() || !meta.specs.is_empty() {
        let list = meta.column_list();
        let mut keeps: BTreeMap<u32, Option<Box<dyn Fn(&str) -> bool + Send + Sync>>> = BTreeMap::new();
        for (f, k) in files.iter().zip(kept.iter_mut()).filter(|(_, k)| **k) {
            let wanted = keeps.entry(f.spec).or_insert_with(|| meta.spec_of(f).and_then(|spec| crate::partition::wanted(spec, filters, |c| list.of_stored(c).map(|c| c.name.clone()), schema)));
            *k = wanted.as_ref().is_none_or(|wanted| wanted(&f.part));
        }
    }
    kept
}

// ---------------------------------------------------------------- sealing (the leader)

async fn put(lake: &Lake, dir: &str, value: &impl Serialize) -> Result<String> {
    let path = format!("{dir}/{}.json.zst", uuid::Uuid::new_v4());
    lake.put(&path, zstd::encode_all(&serde_json::to_vec(value)?[..], 3)?).await?;
    Ok(path)
}

/// `files` as manifests of up to `BIG` files each.
async fn write(lake: &Lake, dir: &str, files: &[DataFile], schema: &SchemaRef) -> Result<Vec<Manifest>> {
    let puts = files.chunks(BIG as usize).map(|chunk| async move { Ok::<_, anyhow::Error>(summary(put(lake, dir, &chunk).await?, chunk, schema)) });
    futures::future::try_join_all(puts).await
}

fn summary(path: String, files: &[DataFile], schema: &SchemaRef) -> Manifest {
    let values = union(&files.iter().map(|f| f as &dyn Ranged).collect::<Vec<_>>(), schema);
    // (typed when its files are: only a lake at format 8 has any)
    let (stats, bounds) = crate::bounds::kept(&values, files.iter().any(|f| !f.bounds.is_empty()));
    let nulls = files.iter().map(|f| f.nulls.clone()).collect::<Option<Vec<_>>>().map(|n| n.concat().into_iter().collect::<std::collections::BTreeSet<_>>().into_iter().collect());
    Manifest { path, files: files.len() as u64, rows: files.iter().map(|f| f.rows).sum(), bytes: files.iter().map(|f| f.bytes).sum(), stats, bounds, nulls }
}

/// Leader, in `tier::maintain`: seal the oldest inline files once there are too many, and merge
/// small manifests. Writes the new objects and changes `meta` (the caller commits it); a replaced
/// list goes to the garbage. Returns whether anything changed.
/// The files the next `seal` takes, which it takes by this (12-07 audit L1): the oldest, all but the newest `SEAL`, once
/// there are more than `INLINE`; in a table its commits stamp, only those a commit has stamped (a file this write puts in is
/// sealed by a later one, once its commit has stamped it: `stamps::stamp` reads no manifest).
pub fn to_seal(meta: &TableMeta) -> Vec<&DataFile> {
    if !meta.key.is_empty() || meta.files.len() <= INLINE {
        return vec![];
    }
    let stamped = meta.stamped > 0;
    let mut by_age: Vec<&DataFile> = meta.files.iter().collect();
    by_age.sort_by_key(|f| (stamped && f.since == 0, f.ord));
    let n = (meta.files.len() - SEAL).min(by_age.iter().take_while(|f| !stamped || f.since > 0).count());
    by_age.truncate(n);
    by_age
}

pub async fn seal(lake: &Lake, table: &str, meta: &mut TableMeta) -> Result<bool> {
    let taking: std::collections::HashSet<String> = to_seal(meta).into_iter().map(|f| f.path.clone()).collect();
    if taking.is_empty() {
        return Ok(false);
    }
    let (dir, schema) = (format!("data/{}/_manifests", meta.folder(table)), crate::row_stamps::with_sys(meta).schema()?);
    let (mut sealing, kept): (Vec<DataFile>, Vec<DataFile>) = std::mem::take(&mut meta.files).into_iter().partition(|f| taking.contains(&f.path));
    meta.files = kept;
    meta.files.sort_by_key(|f| f.ord);
    sealing.sort_by(|a, b| (&a.part, a.ord).cmp(&(&b.part, b.ord))); // (a manifest covers few partitions)
    let mut list = list(lake, meta).await?;
    list.extend(write(lake, &dir, &sealing, &schema).await?);
    // Merge the newest run of small manifests once there are 16 (lists stay about files / BIG long).
    let small = list.iter().rev().take_while(|m| m.files < BIG).count();
    if small >= 16 {
        let run: Vec<Manifest> = list.split_off(list.len() - small);
        let mut merged = vec![];
        for m in &run {
            merged.extend(files(lake, m).await?);
        }
        list.extend(write(lake, &dir, &merged, &schema).await?);
        let now = crate::log::now_ms();
        meta.garbage.extend(run.into_iter().map(|m| (m.path, now)));
    }
    let old = meta.sealed.take();
    let (files, rows, bytes) = list.iter().fold((0, 0, 0), |(f, r, b), m| (f + m.files, r + m.rows, b + m.bytes));
    meta.sealed = Some(Sealed { list: put(lake, &dir, &list).await?, files, rows, bytes });
    if let Some(old) = old {
        meta.garbage.push((old.list, crate::log::now_ms()));
    }
    Ok(true)
}

/// Sixteen bytes that name `body` by what it holds, the first half of its SHA-256: a sealed manifest's file name
/// (`sealed_into`) and an Avro file's sync marker (`iceberg::ocf`), so the same contents make the same bytes.
pub fn named_by(body: &[u8]) -> [u8; 16] {
    crate::crypto::sha256(body)[..16].try_into().expect("a SHA-256 has 32 bytes")
}

/// `files` sealed under `dir` of another lake's `store` (a backup's: ADR-070), as `seal` keeps them:
/// manifests of up to `BIG` files and their list, each named by its contents, so a run that seals
/// the same files again writes nothing new. What it names goes in `written`.
pub async fn sealed_into(store: &crate::store::Store, dir: &str, files: &[DataFile], schema: &SchemaRef, written: &mut Vec<String>) -> Result<Sealed> {
    async fn put(store: &crate::store::Store, dir: &str, value: &impl Serialize, written: &mut Vec<String>) -> Result<String> {
        use object_store::ObjectStore;
        let body = serde_json::to_vec(value)?;
        let name = crate::text::hex(&named_by(&body));
        let path = format!("{dir}/{name}.json.zst");
        let opts = object_store::PutOptions { mode: object_store::PutMode::Create, ..Default::default() };
        match store.put_opts(&object_store::path::Path::from(path.as_str()), zstd::encode_all(&body[..], 3)?.into(), opts).await {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
            Err(e) => return Err(anyhow::Error::new(e).context(format!("writing {path}"))),
        }
        written.push(path.clone());
        Ok(path)
    }
    let mut list = vec![];
    for chunk in files.chunks(BIG as usize) {
        list.push(summary(put(store, dir, &chunk, written).await?, chunk, schema));
    }
    let (n, rows, bytes) = list.iter().fold((0, 0, 0), |(f, r, b), m| (f + m.files, r + m.rows, b + m.bytes));
    Ok(Sealed { list: put(store, dir, &list, written).await?, files: n, rows, bytes })
}

/// Take manifests `which` (of `list`, the table's) apart: their files back inline, the list
/// without them (a purge is about to replace some of their files; `seal` puts the rest away again).
pub async fn unseal(lake: &Lake, table: &str, meta: &mut TableMeta, mut list: Vec<Manifest>, which: &[usize]) -> Result<()> {
    if which.is_empty() {
        return Ok(());
    }
    let now = crate::log::now_ms();
    let stamped = crate::format::of(&lake.cat).await?.format >= crate::format::STAMPS;
    for i in which.iter().rev() {
        let m = list.remove(*i);
        // (back as it was: one sealed before the lake stamped as one put there before then, since 1, not this commit; and,
        // stamped, what deletes it has, so the write's stamp tells those it adds: `stamps::stamp`)
        meta.files.extend(files(lake, &m).await?.into_iter().map(|mut f| {
            f.since = f.since.max(1);
            if stamped {
                f.deletes_added.push((0, f.deletes.len() as u32, f.deleted));
            }
            f
        }));
        meta.garbage.push((m.path, now));
    }
    let old = meta.sealed.take();
    if !list.is_empty() {
        let (files, rows, bytes) = list.iter().fold((0, 0, 0), |(f, r, b), m| (f + m.files, r + m.rows, b + m.bytes));
        let dir = format!("data/{}/_manifests", meta.folder(table));
        meta.sealed = Some(Sealed { list: put(lake, &dir, &list).await?, files, rows, bytes });
    }
    meta.garbage.extend(old.map(|o| (o.list, now)));
    Ok(())
}

#[cfg(test)]
mod tests {
    /// A file a write puts in isn't sealed before its commit stamps it (`stamps::stamp` reads no manifest), so each sealed
    /// file carries the commit that put it in; a record not stamped yet seals as before.
    #[tokio::test]
    async fn a_file_is_sealed_once_its_commit_has_stamped_it() -> anyhow::Result<()> {
        use crate::store::{DataFile, Made, TableMeta};
        let lake = crate::store::Lake::open(&format!("memory://seal-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let file = |n: usize, since: u64| DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 1, bytes: 10, ord: n as u64, since, ..Default::default() };
        for stamped in [5, 0] {
            let mut meta = TableMeta::made(Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
            meta.stamped = stamped;
            meta.files = (0..super::INLINE).map(|n| file(n, stamped)).chain((super::INLINE..super::INLINE + 100).map(|n| file(n, 0))).collect();
            let told: std::collections::BTreeSet<u64> = super::to_seal(&meta).iter().map(|f| f.ord).collect();
            let all: std::collections::BTreeSet<u64> = meta.files.iter().map(|f| f.ord).collect();
            assert!(super::seal(&lake, &format!("t{stamped}"), &mut meta).await?);
            let inline: Vec<u64> = meta.files.iter().map(|f| f.ord).collect();
            assert_eq!(told, all.difference(&inline.iter().copied().collect()).copied().collect(), "to_seal tells what seal takes (12-07 audit L1)");
            match stamped {
                0 => assert_eq!(inline, (super::INLINE + 100 - super::SEAL..super::INLINE + 100).map(|n| n as u64).collect::<Vec<_>>(), "the newest SEAL"),
                _ => assert_eq!(inline, (super::INLINE..super::INLINE + 100).map(|n| n as u64).collect::<Vec<_>>(), "the new ones, all of them"),
            }
        }
        Ok(())
    }

    /// A merge whose round seals in the same write (`tier::tidy`): its merged file takes an old file's place in the order,
    /// yet stays inline till its commit has stamped it, so an earlier version doesn't hold it beside the files it replaced
    /// (daily audit 12-06 H1: a share read at a past version counted the merged rows twice).
    #[tokio::test]
    async fn a_merge_sealed_in_its_round_is_not_in_the_versions_before_it() -> anyhow::Result<()> {
        use crate::store::{json, table_key, DataFile, Made, TableMeta};
        let lake = crate::store::Lake::open(&format!("memory://merge-seal-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::format::alone(&lake).await?; // (format 17: every entry stamped)
        let file = |n: usize| DataFile { path: format!("data/t/data/f{n}.parquet"), rows: 2, bytes: 10, ord: n as u64, ..Default::default() };
        let commit = async |meta: &TableMeta| -> anyhow::Result<TableMeta> {
            lake.cat.commit(vec![(table_key("t"), json(meta))], &[]).await?;
            Ok((*lake.table_meta_if("t").await?.expect("there")).clone())
        };
        let mut meta = TableMeta::made(Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        meta.files = (0..super::INLINE + 40).map(file).collect();
        let mut meta = commit(&meta).await?;
        let first = meta.at;
        // (the two oldest merged into one that takes the first's place in the order, then sealed in the same write)
        let gone: Vec<DataFile> = meta.files.drain(..2).collect();
        meta.discard(&gone);
        meta.files.push(DataFile { path: "data/t/data/merged.parquet".into(), rows: 4, ord: 0, ..file(0) });
        assert!(super::seal(&lake, "t", &mut meta).await?);
        let meta = commit(&meta).await?;
        let mut held: Vec<String> = crate::stamps::files_at(&meta, first).expect("told").map(|f| f.path.clone()).collect();
        for m in super::list(&lake, &meta).await? {
            held.extend(super::files(&lake, &m).await?.into_iter().filter(|f| crate::stamps::held_at(f, first)).map(|f| f.path));
        }
        held.sort();
        let mut want: Vec<String> = (0..super::INLINE + 40).map(|n| file(n).path).collect();
        want.sort();
        assert_eq!(held, want, "the first version's files: not the merged one");
        Ok(())
    }

    /// A lake's manifests are its own (`Lake::manifests`): the same path in two lakes of one process reads each lake's object,
    /// and what one lake reads is kept in its cache alone. (They were the node's, keyed by path alone: a second lake with an
    /// object at the same path read the first one's.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_same_path_in_two_lakes_reads_each_lakes_own_object() -> anyhow::Result<()> {
        use crate::ledger::Charged;
        let dirs = [0, 1].map(|_| std::env::temp_dir().join(format!("pondra-manifests-{}", uuid::Uuid::new_v4())));
        let a = crate::store::Lake::open(dirs[0].to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let b = crate::store::Lake::open(dirs[1].to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let path = "tables/t/list-of-a-test.zst";
        for (lake, words) in [(&a, "a's"), (&b, "b's")] {
            lake.put(path, zstd::encode_all(words.as_bytes(), 3)?).await?;
        }
        assert_eq!(super::object(&a, path).await?.as_slice(), b"a's");
        assert!(a.manifests.held() > 0 && b.manifests.held() == 0, "a's read is kept in a's cache alone");
        assert_eq!(super::object(&b, path).await?.as_slice(), b"b's", "b reads its own object at the same path");
        for (lake, dir) in [a, b].into_iter().zip(&dirs) {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(dir);
        }
        Ok(())
    }
}
