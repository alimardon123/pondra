//! Other engines' table formats (step 5, the Iceberg review's I5 and I9; designs/redesign/redesign.md §6): each is an
//! entry that says what Pondra does with a table of it, so a door asks the entry and names no format. Iceberg's is the
//! `iceberg` extension's (`read_iceberg::FORMAT`), Delta's the `delta` extension's (`read_delta::FORMAT`). A table of
//! a catalog attached `(TYPE iceberg)` and a file table (`delta_scan('…')`) go through the same entry. What an entry
//! doesn't declare is refused naming the format and what it does take (`refused`).
use crate::store::{Lake, TableMeta};
use crate::table_record::Spec;
use anyhow::Result;
use futures::future::BoxFuture;
use std::sync::{Arc, Weak};

/// What Pondra does with a format's tables. One an entry doesn't declare is refused by name.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Ability {
    Read,
    /// `AT (…)` and the format's own version options: a read of its past.
    AsOf,
    Insert,
    CopyTo,
    Delete,
    Update,
    Merge,
    /// Its columns and partitioning changed. (This and the two below: declared so a refusal names them; no format takes
    /// them yet, step 9 and step 11 do.)
    #[allow(dead_code)]
    Alter,
    /// `RESTORE`: a write of its past (`AsOf` is a read).
    #[allow(dead_code)]
    Restore,
    /// Its own maintenance: `VACUUM`, `OPTIMIZE`.
    #[allow(dead_code)]
    Maintain,
}

impl Ability {
    /// As a refusal lists it.
    pub fn said(self) -> &'static str {
        match self {
            Ability::Read => "reads",
            Ability::AsOf => "AT",
            Ability::Insert => "INSERT",
            Ability::CopyTo => "COPY … TO",
            Ability::Delete => "DELETE",
            Ability::Update => "UPDATE",
            Ability::Merge => "MERGE",
            Ability::Alter => "ALTER",
            Ability::Restore => "RESTORE",
            Ability::Maintain => "VACUUM and OPTIMIZE",
        }
    }
}

/// A table's files as a format's current version lists them (`TableFormat::resolve`).
pub struct Resolved {
    pub meta: TableMeta,
    /// A folder whose files its catalog vouched for (a table's location, read with the catalog's credentials): its files
    /// need no secret of the caller's (`ext::check_files`).
    pub vouched: Option<String>,
    /// Done to the table once its files are checked: its files named as the store that reads them names them.
    pub then: Option<Box<dyn FnOnce(&mut TableMeta) + Send>>,
}

/// A table format: what a door asks instead of naming it.
pub struct TableFormat {
    /// As a spec's `format` names it (`ATTACH … (TYPE iceberg)`, `iceberg_scan`), lower case.
    pub name: &'static str,
    /// What Pondra does with its tables.
    pub abilities: &'static [Ability],
    /// The options a table of it takes (`version`, …).
    pub options: &'static [&'static str],
    /// Those of `options` that read its past (`AsOf`): a read asking one is refused where the format doesn't declare it.
    pub past: &'static [&'static str],
    /// Its current files, with their columns.
    pub resolve: for<'a> fn(&'a Lake, &'a Spec, &'a crate::rights::Scope) -> BoxFuture<'a, Result<Resolved>>,
    /// Before a node reads its share of a spread query: what it needs that the coordinator's list doesn't carry (an
    /// attached catalog's delegated store). None: nothing.
    pub prime: Option<for<'a> fn(&'a Lake, &'a Spec, &'a TableMeta, &'a crate::rights::Scope) -> BoxFuture<'a, Result<()>>>,
    /// Its tables' files cut into splits of about the bytes given, where the format knows better than its files' own
    /// format does (`splits`). None: by its files' format (every format's today).
    pub splits: Option<fn(&TableMeta, u64) -> Vec<Split>>,
    /// A new table it keeps (`CREATE TABLE … USING x`, I9c): its first metadata's lake-relative path and bytes, of the entry
    /// alone (the same entry, the same file). None: this build makes none (Delta's come in 1.1).
    pub first: Option<fn(&Lake, &str, &TableMeta) -> Result<(String, Vec<u8>)>>,
    /// A Pondra table it takes on (`ALTER TABLE t SET USING x`, I12a, `ddl::give_out`): its first metadata's lake-relative path and bytes, of
    /// the files and deletes the entry names, its one snapshot numbered and timed by `made` (the log's version at the give-out, and its time;
    /// the objects it names written). None: this build gives it none (Delta's come in 1.1).
    pub given: Option<for<'a> fn(&'a Lake, &'a str, &'a TableMeta, (u64, u64)) -> BoxFuture<'a, Result<(String, Vec<u8>)>>>,
    /// A table it keeps kept up (I9g, `tier::own_upkeep`, hourly): its snapshots past what `Keep` keeps let go, as its next metadata
    /// file, and what only they named. None: it keeps none of the lake's tables (Delta's come in 1.1).
    pub upkeep: Option<for<'a> fn(&'a Lake, &'a str, &'a TableMeta, Keep) -> BoxFuture<'a, Result<Upkept>>>,
    /// The version hint of a table it keeps (`hint_own`): the file in its folder that names its current metadata, and the name it
    /// says (`hint_of`). None: it keeps none (Delta's come in 1.1).
    pub hint: Option<fn(&TableMeta, &str) -> Option<(String, String)>>,
    /// A table it keeps made on a metadata file another engine wrote in the lake (C2: `CREATE TABLE t USING x FROM '…'`, the REST
    /// door's register), of the table's name and the file as given (a URL, or lake-relative): the file checked, and what the entry
    /// takes of it (`Registered`). None: this build registers none (Delta's come in 1.1).
    pub registered: Option<for<'a> fn(&'a Lake, &'a str, &'a str) -> BoxFuture<'a, Result<Registered>>>,
    /// Its tables' writer (`write_outside`: INSERT, a guest INSERT's columns, COPY … TO, an own table's write), its part's. None: this
    /// build reads its tables and writes none.
    pub write: Option<&'static Write>,
}

/// The version hint of own table `table` as its entry names its metadata now (`TableFormat::hint`), None when the format keeps none
/// or its metadata isn't in its folder.
pub(crate) fn hint_of(meta: &TableMeta, table: &str) -> Option<(String, String)> {
    let format = named(meta.kept_by()?)?;
    (format.hint?)(meta, table)
}

/// Writes own table `table`'s version hint after a move of its pointer committed (on the leader), in a task no commit waits on:
/// the bucket's PUT, and the entry read again after it (`put_hint`). A move by an old leader still in flight after a leader change
/// is accepted: the next move writes it again.
pub(crate) fn hint_own(lake: &Lake, table: &str) {
    let (lake, table) = (lake.arc(), table.to_string());
    crate::spawns::untracked(async move {
        if let Err(e) = put_hint(&lake, &table).await {
            eprintln!("{table}: its version hint not written: {e:#}");
        }
    });
}

/// The hint of own table `table` as its entry names it now (`hint_of`), or, the table dropped, as its newest drop names it while
/// that drop keeps the folder (`ddl::keeping_folder`): a plain DROP keeps the folder for UNDROP, hint and all.
async fn hint_now(lake: &Lake, table: &str) -> anyhow::Result<Option<(String, String)>> {
    if let Some(m) = lake.cat.get::<TableMeta>(&crate::store::table_key(table)).await? {
        return Ok(hint_of(&m, table));
    }
    #[cfg(feature = "lake")]
    if let Some(d) = crate::ddl::keeping_folder(lake, table).await? {
        return Ok(hint_of(&d.meta, table));
    }
    Ok(None)
}

/// What `hint_own` writes: the hint as `hint_now` names it, then that read again, and done once it reads the same (at most three
/// rounds). Once it names none, the hint this wrote is deleted: a drop that doesn't keep the folder (a purge, or one past its time)
/// can't see a write made after it (`tier::own_folder_gone` deletes only what was written by the drop's end). A name read again
/// after a delete (an UNDROP between the entry's read and the drop's) is written again.
pub(crate) async fn put_hint(lake: &Lake, table: &str) -> anyhow::Result<()> {
    use object_store::{path::Path, ObjectStoreExt};
    let mut written: Option<String> = None;
    for _ in 0..3 {
        let seen = hint_now(lake, table).await?;
        match &seen {
            Some((path, stem)) => {
                lake.store.put(&Path::from(path.as_str()), stem.clone().into_bytes().into()).await?; // (only a hint)
                written = Some(path.clone());
            }
            None => match written.take() {
                Some(path) => lake.delete(&path).await,
                None => return Ok(()),
            },
        }
        if hint_now(lake, table).await? == seen {
            return Ok(());
        }
    }
    if let Some(path) = written {
        if hint_now(lake, table).await?.is_none() {
            lake.delete(&path).await;
        }
    }
    Ok(())
}

/// What an own table registered on another engine's metadata file takes of it (C2, `TableFormat::registered`): checked where the
/// statement is planned, outside the lake's lock, and carried in its definition (`write::TableSpec`), whose leader reads the file once
/// more to find it the same (`hash`) before it writes anything (`write::kept_registered`).
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Registered {
    /// The metadata file given, lake-relative.
    pub file: String,
    /// Its bytes' SHA-256, in hex.
    pub hash: String,
    /// The metadata file its entry points at, lake-relative, in its folder's `metadata/`: `file`, or the path of a copy of it named as
    /// Pondra's writers name theirs, which the leader writes once nothing refused it.
    pub pointer: String,
    /// Its folder under `data/` (one part, as every table's), which no other table may have.
    pub folder: String,
    /// Its columns, as its record keeps them (a name and the type a read of the metadata gives it).
    pub columns: Vec<(String, String)>,
}

impl Registered {
    /// Its `file` and `pointer` are metadata files of its folder (`folder` one part under `data/`), as the check made them: so a
    /// definition naming others is refused by the leader too, whoever sent it.
    pub fn in_its_folder(&self) -> bool {
        let at = format!("data/{}/metadata/", self.folder);
        let shaped = |p: &str| p.strip_prefix(&at).is_some_and(|f| !f.contains('/') && f.ends_with(".metadata.json")) && !crate::lake_files::leaves(p);
        !self.folder.is_empty() && !self.folder.contains('/') && shaped(&self.file) && shaped(&self.pointer)
    }
}

/// What an own table's upkeep keeps (I9g, `TableFormat::upkeep`), in ms: its snapshots current at or after `snapshots_from`, and its
/// past metadata files current at or after `metadata_from`. `named`: it says every object its kept chain names too (the orphan pass's,
/// `tier::own_upkeep`).
#[derive(Clone, Copy, Debug)]
pub struct Keep {
    pub snapshots_from: u64,
    pub metadata_from: u64,
    pub named: bool,
}

/// What an own table's upkeep did (I9g). `to`: the next metadata file it wrote (lake-relative), its snapshots let go left out (and its small
/// manifests merged, `write_iceberg::merged`), which the entry is to point at (None: nothing to let go or merge, nothing written). `past_from_ms`: its oldest snapshot kept on its main line, when
/// one before it went (its past is whole from then: the entry's `past_from`). `gone`: what only what it let go named (lake-relative,
/// in its folder), the entry's garbage once it points at `to` (deleted past the lake's grace, `tier::own_point`). `named`: when asked (`Keep::named`) or when it let a snapshot go, every object its kept
/// chain names (lake-relative, in its folder): `to` or its current metadata, the past metadata its log keeps, its kept snapshots'
/// lists, their manifests and the files those name, and their statistics files (else only what it wrote, and the metadata).
#[derive(Debug, Default)]
pub struct Upkept {
    pub to: Option<String>,
    pub past_from_ms: Option<u64>,
    pub gone: Vec<String>,
    pub named: std::collections::HashSet<String>,
}

/// One piece of a table that a member of a spread query reads (step 11.9 deals them): a file, or a range of its bytes,
/// read as `PartitionedFile::range` reads one (Parquet's reader takes the row groups whose middle falls in it), so the
/// ranges of a file, end to end, read each of its row groups once wherever they are cut.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Split {
    pub file: crate::data_file::DataFile,
    pub range: Option<(u64, u64)>,
}

impl Split {
    /// What it reads of its file: its range's length, or the file's bytes.
    pub fn bytes(&self) -> u64 { self.range.map_or(self.file.bytes, |(from, to)| to - from) }
}

impl std::fmt::Debug for Split {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self.range {
            Some((from, to)) => write!(f, "{} [{from}, {to})", self.file.path),
            None => write!(f, "{}", self.file.path),
        }
    }
}

/// The lake's own table's files as splits, each whole: its scan reads its files whole (`scan::own`).
#[cfg(test)]
pub fn whole(meta: &TableMeta) -> Vec<Split> { meta.files.iter().map(|f| Split { file: f.clone(), range: None }).collect() }

/// The files of a table read through `scan::read` (another engine's, of table format `format`, or a file table's, of
/// none) as splits of about `target` bytes: as its format cuts them (`TableFormat::splits`), or each file whole but one
/// bigger than `target` whose file format reads by range (`TableFileFormat::ranges`), cut into equal ranges. A range that
/// reaches another reader is refused, never read whole twice (`scan::Ranges`).
pub fn splits(format: Option<&TableFormat>, meta: &TableMeta, target: u64) -> Vec<Split> {
    if let Some(own) = format.and_then(|f| f.splits) {
        return own(meta, target);
    }
    let mut out = vec![];
    for f in &meta.files {
        by_file_format(f, target, &mut out);
    }
    out
}

/// One file as splits by its file format: whole, or cut into equal ranges when it is bigger than `target` and its format
/// reads by range.
fn by_file_format(f: &crate::data_file::DataFile, target: u64, out: &mut Vec<Split>) {
    let ranges = crate::file_formats::of(f).is_ok_and(|ff| ff.ranges());
    match if ranges && target > 0 { f.bytes.div_ceil(target) } else { 1 } {
        0 | 1 => out.push(Split { file: f.clone(), range: None }),
        n => out.extend((0..n).map(|i| Split { file: f.clone(), range: Some((i * f.bytes / n, (i + 1) * f.bytes / n)) })),
    }
}

/// An Iceberg table's files as splits (`TableFormat::splits`): each file with `split_offsets` cut at its row groups' starts,
/// greedily, so a range is at least `target` bytes long (the last may be shorter). A file without them, no bigger than
/// `target`, or of a file format that doesn't read by range (`TableFileFormat::ranges`), goes by its file format
/// (`by_file_format`), so no range of one is ever read whole twice.
pub fn by_offsets(meta: &TableMeta, target: u64) -> Vec<Split> {
    let mut out = vec![];
    for f in &meta.files {
        if f.split_offsets.is_empty() || target == 0 || f.bytes <= target || !crate::file_formats::of(f).is_ok_and(|ff| ff.ranges()) {
            by_file_format(f, target, &mut out);
            continue;
        }
        let (mut start, mut cuts) = (0, vec![]);
        for &o in &f.split_offsets[1..] {
            if o.saturating_sub(start) >= target {
                cuts.push((start, o));
                start = o;
            }
        }
        let one = cuts.is_empty();
        cuts.push((start, f.bytes));
        out.extend(cuts.into_iter().map(|r| Split { file: f.clone(), range: (!one).then_some(r) }));
    }
    out
}

impl TableFormat {
    pub fn takes(&self, a: Ability) -> bool { self.abilities.contains(&a) }
}

/// The registry's table formats section.
#[derive(Default)]
pub struct TableFormats(Vec<&'static TableFormat>);

impl crate::registry::Section for TableFormats {
    const NAME: &'static str = "table formats";

    /// A format's name is lower case and no other's, and it reads: every other ability is of a table it can read.
    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let mut seen = std::collections::HashSet::new();
        for f in &self.0 {
            if f.name != f.name.to_ascii_lowercase() || !seen.insert(f.name) {
                return Err(format!("{}: a table format's name is lower case and no other format's", f.name));
            }
            if !f.takes(Ability::Read) {
                return Err(format!("{}: a table format reads its tables", f.name));
            }
            if f.past.iter().any(|o| !f.options.contains(o)) {
                return Err(format!("{}: a table format's options for its past are among its options", f.name));
            }
        }
        Ok(())
    }
}

impl TableFormats {
    pub fn add(&mut self, f: &'static TableFormat) { self.0.push(f) }
}

/// A format's writer of its tables, which its part fills (`TableFormat::write`: `write_delta::WRITE`, `write_iceberg::WRITE`), on the
/// engine's rows and files (`write_outside`): the engine's INSERT and COPY … TO name no format's module, so a build may leave one out.
pub struct Write {
    /// Rows into the table `spec` names (`write_outside::Rows`): added, or (`replace`) instead of its rows. The answer: its rows,
    /// its version, or a duplicate's.
    #[allow(clippy::type_complexity)]
    pub rows: for<'a> fn(&'a Lake, &'a Spec, crate::write_outside::Rows, &'a str, bool, &'a crate::rights::Scope) -> BoxFuture<'a, Result<serde_json::Value>>,
    /// The table's columns as SQL names them, in its order: what a guest's INSERT that names some of them fills the rest of with NULL.
    pub columns: for<'a> fn(&'a Lake, &'a Spec, &'a crate::rights::Scope) -> BoxFuture<'a, Result<Vec<String>>>,
    /// What a folder holding a table of it holds (`/_delta_log/`), as COPY … TO finds one there.
    pub marker: &'static str,
    /// COPY … TO's new table at a folder that holds none (its URL, its name, its columns and their types): its first files. False:
    /// another writer made one there first.
    #[allow(clippy::type_complexity)]
    pub make: for<'a> fn(&'a Lake, &'a str, &'a str, &'a [(String, String)], &'a crate::rights::Scope) -> BoxFuture<'a, Result<bool>>,
    /// An own table's write (I9d, `write_outside::own`, its entry given): an INSERT's rows (`query`, into the columns the list names), or
    /// none in place of its rows (`query` None: TRUNCATE), as its next snapshot, whose metadata the leader then points its entry at.
    /// With a base (I9t: in a transaction, the metadata its last INSERT wrote, else its entry's), on top of that one, the pointer left
    /// where it is: the answer names the file it put (`staged`), which the transaction's COMMIT moves the pointer to. None: it keeps
    /// none of the lake's tables.
    #[allow(clippy::type_complexity)]
    pub own: Option<for<'a> fn(&'a crate::app::App, &'a str, &'a TableMeta, Option<Vec<String>>, Option<&'a str>, &'a str, &'a crate::rights::Scope, Option<&'a str>) -> BoxFuture<'a, Result<serde_json::Value>>>,
}

/// The table format a spec's `format` names, if one does.
pub fn named(format: &str) -> Option<&'static TableFormat> {
    crate::registry::get().find::<TableFormats>()?.0.iter().copied().find(|f| f.name == format)
}

/// The table formats, as a refusal lists them: `delta, iceberg`.
pub fn names() -> String { listed(|_| true) }

/// The table formats this build writes, as a refusal lists them.
pub fn writers() -> String { listed(|f| f.write.is_some()) }

fn listed(keep: impl Fn(&TableFormat) -> bool) -> String {
    let mut n: Vec<&str> = crate::registry::get().find::<TableFormats>().map(|t| t.0.iter().filter(|f| keep(f)).map(|f| f.name).collect()).unwrap_or_default();
    n.sort_unstable();
    n.join(", ")
}

/// Is `format` a table format's (not a file format's, a topic's or a share's)?
pub fn is(format: &str) -> bool { named(format).is_some() }

/// `table`'s format may do `a`, or the refusal that says what it takes.
pub fn may(table: &str, format: &str, a: Ability) -> Result<&'static TableFormat> {
    match named(format) {
        Some(f) if f.takes(a) => Ok(f),
        Some(f) => Err(refused(table, f, a)),
        None => Err(anyhow::anyhow!("{table}: not another engine's table ({format})")),
    }
}

/// Why `f`'s tables can't do `a`: one sentence, from what the entry declares, so a door never words it.
pub fn refused(table: &str, f: &TableFormat, a: Ability) -> anyhow::Error {
    let takes: Vec<&str> = f.abilities.iter().map(|a| a.said()).collect();
    crate::codes::coded("0A000", format!("{table}: another engine's table ({}), of which Pondra takes {}; {}: not yet; until then, use only what Pondra takes", f.name, takes.join(", "), a.said()))
}

/// The id a table's copy in `format` is known by (Iceberg's `table-uuid`, Delta's table id), made at its first version there
/// and kept in its record from then on (`x/`, `i/`): a rename moves the record (`ddl::move_entry`), and a CREATE OR REPLACE
/// keeps Iceberg's (`iceberg::reset`). It is worked out, not drawn, from where the lake is, the table's name and when it was
/// made (`TableMeta::made`), so a first version written again (an attempt that crashed before it was recorded, the next
/// leader's) is the same bytes (redesign step 14a). A table from before `made` was kept gets one worked out from its lake
/// and name alone: a table served from its record keeps no id anywhere, so every node, and every load, must name the same.
#[cfg(feature = "lake")] // (its hash is the lake's: `users::sha256`)
pub(crate) fn outside_id(lake: &str, table: &str, made: Option<(u64, u64)>, format: &str) -> String {
    let said = match made {
        Some((n, ms)) => crate::users::sha256(&format!("{lake}\u{1f}{table}\u{1f}{n}\u{1f}{ms}\u{1f}{format}")), // (64 hex digits)
        None => crate::users::sha256(&format!("{lake}\u{1f}{table}\u{1f}{format}")),
    };
    let bytes = uuid::Uuid::parse_str(&said[..32]).map_or([0; 16], |u| *u.as_bytes());
    uuid::Builder::from_custom_bytes(bytes).into_uuid().to_string()
}

/// The current metadata of the tables another format keeps (I9b), by metadata file: each file read once, whoever reads its
/// table next (`at_pointer`), charged to the lake's line as the manifests are (`read_iceberg::Manifests`): the newest 256,
/// and 64 MiB of them.
pub struct Current(std::sync::Mutex<crate::ledger::ByteLru<String, Kept>>);

/// A metadata file's resolved table: the record it was made from (weakly: a read of another record re-uses its files, and
/// a read of this one gets this entry), and the entry a read of that record gets.
struct Kept {
    record: Weak<TableMeta>,
    entry: Arc<TableMeta>,
}

impl crate::lake_state::LakeState for Current {
    const NAME: &'static str = "kept_tables";
    const ABOUT: &'static str = "its tables another format keeps, as their current metadata lists them, by metadata file";

    fn make() -> Self { Current(std::sync::Mutex::new(crate::ledger::ByteLru::new(64 << 20).with_count(256))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Current {
    fn held(&self) -> usize { crate::ledger::Charged::held(&self.0) }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::Charged::give_back(&self.0, bytes) }

    fn gives_back(&self) -> bool { true }
}

#[cfg(test)]
impl Current {
    /// Is `url` (a metadata file's full URL) remembered?
    pub(crate) fn holds(&self, url: &str) -> bool { self.0.lock().unwrap_or_else(|e| e.into_inner()).contains(url) }
}

/// An own table's current metadata, as a read of it reads it (`kept_by` set): the metadata its entry names first
/// (`at_pointer`), never its folder's newest. A table with no `ext` is its own record, as it is.
pub fn current<'a>(lake: &'a Lake, name: &'a str, meta: &'a Arc<TableMeta>, scope: &'a crate::rights::Scope) -> BoxFuture<'a, Result<Arc<TableMeta>>> {
    Box::pin(async move {
        let Some(spec) = meta.ext.as_ref() else { return Ok(meta.clone()) };
        match spec.urls.first() {
            Some(pointer) => at_pointer(lake, name, meta, pointer, scope).await,
            None => Err(TableMeta::kept_elsewhere(name, &spec.format, "it names no metadata")),
        }
    })
}

/// Where an own table's pointer may point: at a metadata file in its folder's `metadata/`, never beside it or out of it. Its
/// folder (`data/{folder}/`), if so. Every read and every move of an own table's pointer is checked here.
pub fn own_folder(name: &str, meta: &TableMeta, pointer: &str) -> Result<String> {
    let folder = format!("data/{}/", meta.folder(name));
    match pointer.starts_with(&format!("{folder}metadata/")) && pointer.ends_with(".metadata.json") && !crate::lake_files::leaves(pointer) {
        true => Ok(folder),
        false => Err(TableMeta::kept_elsewhere(name, meta.kept_by().unwrap_or("iceberg"), &format!("its metadata {pointer} isn't a metadata file in its folder"))),
    }
}

/// An own table's pointer (lake-relative), the metadata file its entry names first, and its folder: checked (`own_folder`).
pub fn own_pointer<'a>(name: &str, meta: &'a TableMeta) -> Result<(&'a str, String)> {
    let pointer = meta.ext.as_ref().and_then(|s| s.urls.first()).ok_or_else(|| TableMeta::kept_elsewhere(name, meta.kept_by().unwrap_or("iceberg"), "it names no metadata"))?;
    Ok((pointer, own_folder(name, meta, pointer)?))
}

/// The metadata at an own table's pointer (lake-relative, `own_pointer`'s or one the leader answered), and the file's URL.
pub async fn own_metadata(lake: &Lake, name: &str, pointer: &str) -> Result<(String, serde_json::Value)> {
    use anyhow::Context;
    let bytes = lake.object(pointer).await.with_context(|| format!("{name}: reading its metadata {pointer}"))?;
    Ok((lake.full(pointer), serde_json::from_slice(&bytes)?))
}

/// An own table's record `meta` as its metadata file `pointer` lists it: its files (full URLs, read through the format's own
/// resolve in the table's folder: `ext::in_kept_folder`), its columns matched by name, and the entry's `urls` naming
/// `pointer`. Cached by the file (`Current`); a read of a record made again since re-uses the cached files.
pub fn at_pointer<'a>(lake: &'a Lake, name: &'a str, meta: &'a Arc<TableMeta>, pointer: &'a str, scope: &'a crate::rights::Scope) -> BoxFuture<'a, Result<Arc<TableMeta>>> {
    read_pointer(lake, name, meta, pointer, None, scope)
}

/// `at_pointer`'s read: at the file's current snapshot (`past` None: kept in `Current`), or at the one its format's option for its past names
/// (`as_of`, I9f: not kept, since `Current` holds each file's current snapshot).
fn read_pointer<'a>(lake: &'a Lake, name: &'a str, meta: &'a Arc<TableMeta>, pointer: &'a str, past: Option<(&'static str, String)>, scope: &'a crate::rights::Scope) -> BoxFuture<'a, Result<Arc<TableMeta>>> {
    Box::pin(async move {
        let Some(format) = meta.kept_by() else {
            return Err(crate::codes::coded("40001", format!("{name} changed while the statement read it: run it again")));
        };
        if format != "iceberg" {
            return Err(TableMeta::kept_elsewhere(name, format, "reads of it come in a later piece"));
        }
        let folder = own_folder(name, meta, pointer)?;
        let Some(fmt) = named(format) else {
            return Err(crate::codes::coded("0A000", format!("this build reads no {format} table: {}", crate::codes::IN_THE_STANDARD_BUILD)));
        };
        let at = lake.full(pointer);
        let kept = lake.state::<Current>().ok().filter(|_| past.is_none()); // (a past read neither takes nor leaves a file's current snapshot, I9f)
        // (the hit is copied out of the lock first: no guard lives across the fetch below)
        let hit = match &kept {
            Some(c) => {
                let mut g = c.0.lock().unwrap_or_else(|e| e.into_inner());
                let found = g.get(&at).map(|k| (k.record.upgrade(), k.entry.clone()));
                found
            }
            None => None,
        };
        let (files, outside) = match hit {
            Some((Some(record), k)) if Arc::ptr_eq(&record, meta) => return Ok(k),
            Some((_, k)) => (k.files.clone(), k.outside.clone()), // (a record changed since, by a COMMENT or a tag: the same files)
            None => {
                let spec = Spec { format: format.to_string(), urls: vec![at.clone()], options: past.iter().map(|(k, v)| (k.to_string(), v.clone())).collect() };
                let r = crate::ext::in_kept_folder(folder.clone(), (fmt.resolve)(lake, &spec, scope)).await?;
                let mut fetched = r.meta;
                // (a file the metadata names outside the folder is refused: its own table's files are in it)
                let rename = |p: &str| -> Result<String> {
                    lake.inside(p).filter(|rel| rel.starts_with(&folder)).map(|rel| lake.full(&rel)).ok_or_else(|| TableMeta::kept_elsewhere(name, format, &format!("its metadata names {p}, outside its folder")))
                };
                for f in fetched.files.iter_mut() {
                    f.path = rename(&f.path)?;
                    for d in f.outside.iter_mut().flat_map(|o| o.deletes.iter_mut()) {
                        match d {
                            crate::scan::Delete::Vector { path, .. } | crate::scan::Delete::Blob { path, .. } | crate::scan::Delete::Positions { path, .. } | crate::scan::Delete::Equality { path, .. } => *path = rename(path.as_str())?,
                            crate::scan::Delete::Inline { .. } => {}
                        }
                    }
                }
                // (the record's live columns, by the name SQL gives them: a column the metadata doesn't name is refused, never NULL)
                let mut outside = fetched.outside.take().unwrap_or_default();
                let mut ids = std::collections::BTreeMap::new();
                for (stored, sql, _) in meta.live() {
                    let id = outside.field_ids.get(sql).copied().ok_or_else(|| crate::codes::coded("0A000", format!("{name}'s column {sql} isn't in the schema of {pointer}: the table keeps it, so its metadata must too")))?;
                    ids.insert(stored.to_string(), id);
                }
                outside.field_ids = ids;
                (fetched.files, Some(outside))
            }
        };
        let mut e = (**meta).clone(); // (the record's columns, rights and tags: this read's own)
        e.files = files;
        e.outside = outside;
        e.sealed = None;
        e.changed = false;
        if let Some(s) = e.ext.as_mut() {
            s.urls = vec![pointer.to_string()];
        }
        let entry = Arc::new(e);
        if let Some(c) = kept {
            let bytes = crate::store::json(&entry.files).len();
            let left = c.0.lock().unwrap_or_else(|e| e.into_inner()).put(at, Kept { record: Arc::downgrade(meta), entry: entry.clone() }, bytes);
            drop(left); // (what the put made room by, let go after the lock)
        }
        Ok(entry)
    })
}

/// A moment of an own table's past (I9f, `as_of`): its snapshot of an id (`AT (VERSION => id)`, `VERSION AS OF id`), or the one current at a
/// time (microseconds since 1970, UTC: `AT (TIMESTAMP => …)`, `AT (OFFSET => …)`).
#[derive(Clone, Copy, Debug)]
pub enum Past {
    Snapshot(i64),
    Time(i64),
}

/// An own table's record `meta` as it was at `past` (I9f): the metadata its entry names now, whose snapshots are its history, read at the
/// snapshot `past` names through its format's options for its past (`TableFormat::past`: Iceberg's `snapshot_from_id`,
/// `snapshot_from_timestamp`), as `at_pointer` reads it at its current one. A moment it has no snapshot for is its format's refusal (22023).
pub fn as_of<'a>(lake: &'a Lake, name: &'a str, meta: &'a Arc<TableMeta>, past: Past, scope: &'a crate::rights::Scope) -> BoxFuture<'a, Result<Arc<TableMeta>>> {
    Box::pin(async move {
        let Some(spec) = meta.ext.as_ref() else {
            return Err(crate::codes::coded("40001", format!("{name} changed while the statement read it: run it again")));
        };
        let f = may(name, &spec.format, Ability::AsOf)?;
        let option = match past {
            Past::Snapshot(id) => ("snapshot_from_id", id.to_string()),
            Past::Time(us) => {
                let then = chrono::DateTime::from_timestamp_millis(us.div_euclid(1000)).ok_or_else(|| crate::codes::coded("22008", format!("{name} AT (…): no such time ({us} µs)")))?;
                ("snapshot_from_timestamp", then.format("%Y-%m-%d %H:%M:%S%.3f").to_string()) // (UTC, to the millisecond its snapshots are stamped by)
            }
        };
        if !f.past.contains(&option.0) {
            return Err(refused(name, f, Ability::AsOf));
        }
        let Some(pointer) = spec.urls.first() else { return Err(TableMeta::kept_elsewhere(name, &spec.format, "it names no metadata")) };
        read_pointer(lake, name, meta, pointer, Some(option), scope).await
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{BuiltIn, Registry};

    fn none<'a>(_: &'a Lake, _: &'a Spec, _: &'a crate::rights::Scope) -> BoxFuture<'a, Result<Resolved>> { Box::pin(async { anyhow::bail!("none") }) }

    #[test]
    fn a_format_is_named_once_and_reads() {
        static A: TableFormat = TableFormat { name: "a", abilities: &[Ability::Read], options: &[], past: &[], resolve: none, prime: None, splits: None, first: None, given: None, upkeep: None, hint: None, registered: None, write: None };
        static UPPER: TableFormat = TableFormat { name: "B", abilities: &[Ability::Read], options: &[], past: &[], resolve: none, prime: None, splits: None, first: None, given: None, upkeep: None, hint: None, registered: None, write: None };
        static BLIND: TableFormat = TableFormat { name: "c", abilities: &[Ability::Insert], options: &[], past: &[], resolve: none, prime: None, splits: None, first: None, given: None, upkeep: None, hint: None, registered: None, write: None };
        for (two, said) in [([&A, &A], "a: a table format's name"), ([&A, &UPPER], "B: a table format's name"), ([&A, &BLIND], "c: a table format reads")] {
            let built = std::panic::catch_unwind(|| {
                static TWO: std::sync::Mutex<Vec<&'static TableFormat>> = std::sync::Mutex::new(vec![]);
                *TWO.lock().unwrap() = two.to_vec();
                Registry::build(&[&BuiltIn { name: "x", requires: &[], register: |r| TWO.lock().unwrap().iter().for_each(|f| r.section_mut::<TableFormats>().add(*f)) }])
            });
            let e = built.err().and_then(|e| e.downcast_ref::<String>().cloned()).unwrap_or_default();
            assert!(e.contains(said), "{said}: {e}");
        }
    }

    #[test]
    #[cfg(feature = "lake")]
    fn the_builds_formats_and_a_refusal_says_what_one_takes() {
        assert!(is("iceberg") && is("delta") && !is("parquet") && !is("kafka"));
        let e = may("t", "iceberg", Ability::Update).err().map(|e| format!("{e:#}")).unwrap_or_default();
        assert!(e.contains("t: another engine's table (iceberg), of which Pondra takes reads, AT, INSERT, COPY … TO; UPDATE: not yet"), "{e}");
        assert!(may("t", "iceberg", Ability::Insert).is_ok());
    }

    /// A table read through `scan::read` is cut into splits of about the bytes asked (step 11.9): a Parquet file bigger
    /// than them into equal ranges end to end, a smaller one whole, and the lake's own files whole whatever their size.
    #[test]
    fn a_big_file_is_cut_into_ranges_end_to_end() {
        let file = |path: &str, bytes: u64| crate::data_file::DataFile { path: path.into(), bytes, rows: bytes / 10, ..Default::default() };
        let of = |files| {
            let mut m = TableMeta::default();
            m.files = files;
            m
        };
        let meta = of(vec![file("s3://b/big.parquet", 300 << 20), file("s3://b/small.parquet", 50 << 20)]);
        let got = splits(None, &meta, 100 << 20);
        let ranges: Vec<_> = got.iter().map(|s| (s.file.path.as_str(), s.range)).collect();
        let mb = |n: u64| n << 20;
        assert_eq!(ranges, [("s3://b/big.parquet", Some((0, mb(100)))), ("s3://b/big.parquet", Some((mb(100), mb(200)))), ("s3://b/big.parquet", Some((mb(200), mb(300)))), ("s3://b/small.parquet", None)]);
        assert_eq!(got.iter().map(Split::bytes).sum::<u64>(), mb(350), "every byte once");
        assert_eq!(splits(None, &meta, mb(1000)).iter().filter(|s| s.range.is_none()).count(), 2, "a target past the files: each whole");
        let odd = of(vec![file("s3://b/odd.parquet", 1001)]);
        let cut = splits(None, &odd, 333);
        assert_eq!((cut.len(), cut[0].range.map(|r| r.0), cut.last().and_then(|s| s.range).map(|r| r.1)), (4, Some(0), Some(1001)), "{cut:?}");
        assert!(cut.windows(2).all(|w| w[0].range.unwrap().1 == w[1].range.unwrap().0), "no gap, no overlap: {cut:?}");
        assert!(whole(&meta).iter().all(|s| s.range.is_none()) && whole(&meta).len() == 2, "the lake's own: whole");
    }

    /// An Iceberg file's splits cut on its row groups' starts (`by_offsets`): greedy, each range at least the target long;
    /// a file without offsets is cut as its format cuts it; a file no bigger than the target stays whole.
    #[test]
    fn iceberg_offsets_cut_on_row_group_starts() {
        let file = |path: &str, bytes: u64, offsets: Vec<u64>| crate::data_file::DataFile { path: path.into(), bytes, rows: 10, split_offsets: offsets, ..Default::default() };
        let of = |files| {
            let mut m = TableMeta::default();
            m.files = files;
            m
        };
        let ranges = |got: &[Split]| got.iter().map(|s| (s.file.path.clone(), s.range)).collect::<Vec<_>>();
        let meta = of(vec![file("s3://b/rg.parquet", 500, vec![4, 100, 200, 300, 400])]);
        let got = by_offsets(&meta, 150);
        assert_eq!(ranges(&got), [("s3://b/rg.parquet".to_string(), Some((0, 200))), ("s3://b/rg.parquet".to_string(), Some((200, 400))), ("s3://b/rg.parquet".to_string(), Some((400, 500)))], "{got:?}");
        let none = of(vec![file("s3://b/none.parquet", 300 << 20, vec![])]);
        assert_eq!(ranges(&by_offsets(&none, 100 << 20)), ranges(&splits(None, &none, 100 << 20)), "no offsets: the default");
        assert_eq!(by_offsets(&none, 100 << 20).len(), 3);
        let small = of(vec![file("s3://b/small.parquet", 50 << 20, vec![4, 1 << 20, 2 << 20])]);
        let got = by_offsets(&small, 100 << 20);
        assert_eq!(ranges(&got), [("s3://b/small.parquet".to_string(), None)], "smaller than the target: whole");
        let other = of(vec![crate::data_file::DataFile { format: "vortex".into(), ..file("s3://b/t.vortex", 300 << 20, vec![3, 100 << 20, 200 << 20]) }]);
        assert_eq!(ranges(&by_offsets(&other, 100 << 20)), [("s3://b/t.vortex".to_string(), None)], "a format that doesn't read by range: whole");
    }

    /// An Iceberg file's splits on its row groups' starts (`by_offsets`, from the footer's column chunks): cut into about a
    /// third of its bytes, each range read alone, every row is read once and each range holds whole row groups. (In this
    /// module, not `scan`: scan is a lower layer than this one, and `tools/layers.py` refuses the edge.)
    #[tokio::test]
    async fn a_files_offset_splits_read_each_row_group_once() -> Result<()> {
        use datafusion::arrow::array::{AsArray, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
        use std::sync::Arc;
        let dir = std::env::temp_dir().join(format!("pondra-offsets-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("t.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let props = datafusion::parquet::file::properties::WriterProperties::builder().set_max_row_group_row_count(Some(1000)).build();
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path)?, schema.clone(), Some(props))?;
        w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..10_000))])?)?;
        w.close()?;
        let bytes = std::fs::metadata(&path)?.len();
        // (each row group's first column chunk: its dictionary page, else its first data page)
        let footer = SerializedFileReader::new(std::fs::File::open(&path)?)?;
        let offsets: Vec<u64> = footer.metadata().row_groups().iter().map(|g| g.column(0).dictionary_page_offset().unwrap_or(g.column(0).data_page_offset()) as u64).collect();
        assert_eq!(offsets.len(), 10, "ten row groups: {offsets:?}");
        let file = crate::data_file::DataFile { path: format!("file://{}", path.display()), bytes, rows: 10_000, split_offsets: offsets, ..Default::default() };
        let mut meta = TableMeta::default();
        meta.files = vec![file.clone()];
        let got = by_offsets(&meta, bytes / 3);
        assert!(got.len() >= 2, "cut into several splits: {got:?}");
        let mut all = vec![];
        for s in &got {
            let ctx = datafusion::prelude::SessionContext::new();
            if let Some(r) = s.range {
                let by = [(file.path.clone(), vec![r])].into_iter().collect();
                ctx.state_ref().write().config_mut().set_extension(Arc::new(crate::scan::Ranges { by, read: Default::default() }));
            }
            let df = crate::scan::read(&ctx, &[&file], &schema, None).await?;
            let n = df.clone().count().await?;
            let ids: Vec<i64> = df.collect().await?.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
            assert_eq!(n, ids.len(), "{s:?}: its count is its own rows");
            assert_eq!(n % 1000, 0, "{s:?}: whole row groups");
            all.extend(ids);
        }
        all.sort_unstable();
        assert_eq!(all, (0..10_000).collect::<Vec<_>>(), "every row once across the splits");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A table's id in another format is worked out from its lake, name and making, so writing its first version again
    /// gives the same one; each format's is its own, a table made again gets another, and one from before `made` one of its
    /// lake and name alone, the same each time (a table served from its record keeps none).
    #[cfg(feature = "lake")]
    #[test]
    fn an_outside_id_is_the_same_for_the_same_table() {
        let id = |lake: &str, table: &str, made: Option<(u64, u64)>, format: &str| outside_id(lake, table, made, format);
        let one = id("s3://b/lake", "sales", Some((7, 1_700_000_000_000)), "iceberg");
        assert_eq!(one, id("s3://b/lake", "sales", Some((7, 1_700_000_000_000)), "iceberg"));
        assert!(uuid::Uuid::parse_str(&one).is_ok(), "{one}");
        for other in [id("s3://b/lake", "sales", Some((7, 1_700_000_000_000)), "delta"), id("s3://b/lake", "sales", Some((9, 1_700_000_000_001)), "iceberg"),
                      id("s3://b/other", "sales", Some((7, 1_700_000_000_000)), "iceberg"), id("s3://b/lake", "orders", Some((7, 1_700_000_000_000)), "iceberg")] {
            assert_ne!(one, other);
        }
        let old = id("s3://b/lake", "sales", None, "iceberg");
        assert_eq!(old, id("s3://b/lake", "sales", None, "iceberg"), "made before `made` was kept: its lake's and name's");
        assert!(uuid::Uuid::parse_str(&old).is_ok() && old != one && old != id("s3://b/lake", "sales", None, "delta"));
    }
}
