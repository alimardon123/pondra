//! Outside formats are views (designs/redesign/redesign.md §4, step 14b): each format other engines read a table in without
//! Pondra (Delta's `_delta_log`, Iceberg's `metadata/`) is one entry of this section, which the lake's publishing round
//! (`outside::publish_all`) asks for each table whose `publish` names it. An entry builds its objects from the table's record
//! at a version; the round puts them and records what it published in one commit. Later entries (a Postgres catalog, a
//! DuckLake) come the same way.
use crate::store::{json, table_key, DataFile, Lake, TableMeta};
use anyhow::Result;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use futures::future::BoxFuture;
use object_store::path::Path;

/// One outside format a table may be published in (`TableMeta::publish`'s word).
pub struct View {
    /// As `publish = '…'` names it, lower case.
    pub name: &'static str,
    /// The folder of the table's own folder that holds its objects (`_delta_log`, `metadata`): what goes when the table
    /// stops being published in it.
    pub folder: &'static str,
    /// The prefix of the catalog key that holds a table's published state in the format (`i/` Iceberg's; `x/` Delta's, read no more since 14e-3c and taken with the table): `state_key`.
    pub state: &'static str,
    /// Has the format a type for a column of this type (as the table's columns name theirs)?
    pub carries: fn(&str) -> bool,
    /// The table's version waits for something before it is published in this format (Iceberg: its struct files' field
    /// ids checked, `tier::unchecked`); it is published once that is done.
    pub waits: fn(&TableMeta) -> bool,
    /// The table's next version in the format, as of our version `at` (`Lake::visible`): its objects are put, and the
    /// catalog entry to commit returned (None: nothing changed since the last). `named`: an engine's own commit that names
    /// the version's id (ADR-028).
    pub publish: for<'a> fn(&'a Lake, &'a str, &'a TableMeta, Option<&'a Named<'a>>, u64) -> BoxFuture<'a, Result<Option<(String, Vec<u8>)>>>,
    /// The format's objects a table not published in it still has in use (Iceberg's served from the record, `d-…`), which
    /// the daily sweep keeps (`tier::sweep`); an error keeps all of them that day.
    pub in_use: for<'a> fn(&'a Lake, &'a str, &'a TableMeta) -> BoxFuture<'a, Result<Vec<String>>>,
    /// Forgets what this node keeps of the format's objects in a table's folder: they were deleted (a drop), or are to be read again (an undrop).
    pub forget: fn(&Lake, &str),
    /// `CREATE OR REPLACE TABLE`: the format's state carried on under the new table, and the objects it let go, which are
    /// deleted once the new version is written (`iceberg::reset`). None: nothing to carry over or let go: the format goes on from
    /// its objects as they are (Delta's log).
    pub reset: Option<fn(&Lake, &str, Option<&[u8]>, Option<&TableMeta>, &str) -> Result<Option<(Vec<u8>, Vec<String>)>>>,
}

/// A format whose objects are all its published versions': none in use otherwise (`View::in_use`).
pub fn none_in_use<'a>(_: &'a Lake, _: &'a str, _: &'a TableMeta) -> BoxFuture<'a, Result<Vec<String>>> { Box::pin(async { Ok(vec![]) }) }

/// Another engine's commit whose version is being published (ADR-028): its id in the format (Iceberg's snapshot id), and
/// its summary's own keys (`pondra.job`, say), so the engine finds it.
pub struct Named<'a> {
    pub table: &'a str,
    pub id: i64,
    pub summary: &'a serde_json::Map<String, serde_json::Value>,
}

/// What a lake keeps of its publishing (invariant 301): its rounds take turns (`one`), and each table's metadata as it was
/// last published, by its name (`seen`), so a table that hasn't changed since is skipped without loading its manifests.
/// Two lakes in one process publish apart: a table of one is never taken as seen by the other's.
pub struct Round {
    one: tokio::sync::Mutex<()>,
    seen: std::sync::Mutex<std::collections::HashMap<String, u64>>,
}

impl crate::lake_state::LakeState for Round {
    const NAME: &'static str = "published";
    const ABOUT: &'static str = "its tables' metadata as last published in the outside formats, and its publishing's turn";
    fn make() -> Self { Round { one: Default::default(), seen: Default::default() } }
}

/// Every table in every format it's published in at once (each is an object-store write or
/// two), then one catalog write that records what was published. One round at a time, each
/// starting from the last one's recorded state: a tiering round and a `CHECKPOINT` publishing at
/// once both wrote an Iceberg table's next version, and the second failed (real R2, round 21).
pub async fn publish_all(lake: &Lake) -> Result<()> { publish_named(lake, &[]).await }

/// `publish_all`, and the version of `named`'s table carries that engine's snapshot id (ADR-028). A published table whose changed rows
/// wait in its files (`TableMeta::torn`) is purged whole first, so the version published is whole; one that still is torn
/// after that, or whose purge fails, is left out and named among the failures, as one that fails to publish is.
pub async fn publish_named(lake: &Lake, named: &[crate::outside::Named<'_>]) -> Result<()> {
    let kept = lake.state::<Round>()?;
    let _one = kept.one.lock().await;
    lake.cat.wait_durable(lake.cat.committed()).await; // (replicated acks: publish only what's in the bucket)
    // A table whose metadata is as last published is skipped without loading its manifests (`Round::seen`).
    let print = |meta: &TableMeta| std::hash::BuildHasher::hash_one(&std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(), json(meta));
    // Only tables committed since the last call can have changed (`Catalog::written`), and a table that failed to publish
    // is put back for the next: every table is read at the first call and once a sweep (`tier::SWEEP`). A reader reads
    // them all: it commits nothing, so it keeps no list.
    let written = match lake.cat.is_writer() {
        true => lake.cat.written("publish", crate::tier::SWEEP),
        false => None,
    };
    let tables: Vec<(String, TableMeta)> = match &written {
        None => crate::store::TABLES.all(&lake.cat).await?,
        Some(names) => {
            let mut names: Vec<String> = names.iter().cloned().chain(named.iter().map(|n| n.table.to_string())).collect();
            (names.sort(), names.dedup());
            let mut tables = vec![];
            for name in names {
                let key = table_key(&name);
                match lake.cat.get::<TableMeta>(&key).await {
                    Ok(Some(meta)) => tables.push((name, meta)),
                    Ok(None) => {} // (dropped since)
                    Err(e) => {
                        lake.cat.missed("publish"); // (the next call reads every table)
                        return Err(e);
                    }
                }
            }
            tables
        }
    };
    // (a staged table of a CREATE OR REPLACE TABLE is published once it has taken the old table's place: `replace::replace`)
    let tables: Vec<_> = tables.into_iter().filter(|(name, _)| crate::sys::staged_for(name).is_none()).collect();
    let mut held: Vec<(String, String)> = vec![]; // (the table, why it waits)
    let (mut whole, mut purged) = (vec![], false);
    for (name, meta) in tables {
        if meta.torn.is_none() || meta.publish.is_empty() {
            whole.push((name, meta)); // (a table no format publishes stays as it is: a door that serves it asks, `App::whole`)
            continue;
        }
        purged = true;
        let read = match crate::tier::purge(lake, &name, &["here".to_string()], "here", u64::MAX, true).await {
            Ok(_) => lake.cat.get::<TableMeta>(&table_key(&name)).await,
            Err(e) => Err(e),
        };
        match read {
            Ok(None) => {} // (dropped since)
            Ok(Some(meta)) if meta.torn.is_none() => whole.push((name, meta)),
            Ok(Some(_)) => held.push((name.clone(), format!("{name}: its changed rows are still in its files"))),
            Err(e) => held.push((name.clone(), format!("{name}: {e:#}"))),
        }
    }
    let tables = whole;
    if purged {
        lake.cat.wait_durable(lake.cat.committed()).await; // (the purges' commits too)
    }
    // (the version of ours each table's new version stands for, the newest commit this node's reads include: read after
    // their entries, so every file they name was committed at or before it, and a version restored to it never loses a row
    // the copy showed, L1 12-02)
    let at = lake.visible();
    let changed: Vec<_> = tables.iter().filter(|(name, meta)| named.iter().any(|n| n.table == name.as_str()) || kept.seen.lock().unwrap().get(name) != Some(&print(meta))).collect();
    // Each table's formats publish at once (Delta's PUTs must not add to Iceberg's freshness every
    // round: `freshness.py --s3`), and the table's puts extend together only if all its formats
    // succeed. One table that fails (a bucket error, a schema it can't yet publish) is named and
    // left to the next round, and does not stop the other tables from publishing or being marked
    // seen. The good tables are committed, and the failures are returned, so a caller that must
    // publish (a DDL or a writer's commit) still sees them.
    let done = futures::future::join_all(changed.iter().map(|(name, meta)| async move {
        let table = name.as_str();
        // (each outside format's entry: one that waits for something, Iceberg for its struct files' field ids, publishes later)
        let views = meta.publish.iter().filter(|f| crate::outside::refused(meta, f).is_none()).filter_map(|f| crate::outside::named(f)).filter(|v| !(v.waits)(meta));
        let formats = futures::future::join_all(views.map(|v| (v.publish)(lake, table, meta, named.iter().find(|n| n.table == table), at)))
        .await;
        let mut puts = vec![];
        for r in formats {
            match r {
                Ok(state) => puts.extend(state),
                Err(e) => return ((*name).clone(), meta, Err(format!("{table}: {e:#}"))),
            }
        }
        ((*name).clone(), meta, Ok(puts))
    }))
    .await;
    let (mut puts, mut failed, mut seen, mut again): (Vec<(String, Vec<u8>)>, Vec<String>, Vec<(String, u64)>, Vec<String>) =
        (vec![], held.iter().map(|(_, e)| e.clone()).collect(), vec![], held.iter().map(|(n, _)| n.clone()).collect());
    for (name, meta, r) in done {
        match r {
            Ok(p) => { puts.extend(p); seen.push((name, print(meta))); }
            Err(e) => { failed.push(e); again.push(name); }
        }
    }
    if !puts.is_empty() {
        if let Err(e) = lake.cat.commit(puts, &[]).await { // (committed before the next round reads it)
            lake.cat.missed("publish"); // (none of them is seen: the next call reads every table)
            return Err(e);
        }
    }
    kept.seen.lock().unwrap().extend(seen); // (only the tables that published: a failed one retries next round)
    if written.is_some() {
        lake.cat.again("publish", again);
    }
    anyhow::ensure!(failed.is_empty(), "{}", failed.join("; "));
    Ok(())
}

/// What another engine should read as the table, if it reads right without Pondra: an append
/// table's sealed manifests (immutable, so what they hold is published once) and its inline
/// files; for a keyed table only a single generation of files (one per partition) with one row
/// per key and no delete markers (a compaction's output, or a first fold of a table without deletes) — between compactions the
/// last published version stays.
///
/// Published in these two parts, a commit costs what changed, not what the table holds: a table
/// of a million files publishes a new manifest's worth, not a million paths (ADR-012).
pub struct Parts {
    pub manifests: Vec<crate::manifest::Manifest>,
    pub inline: Vec<DataFile>,
}

pub async fn publishable(lake: &Lake, meta: &TableMeta) -> Result<Option<Parts>> {
    let deletes = meta.columns().any(|(c, _)| c == "_deleted");
    Ok(match meta.key.is_empty() {
        true => Some(Parts { manifests: crate::manifest::list(lake, meta).await?, inline: meta.files.clone() }),
        // (every generation, its older versions and markers positions: `tier::shadow`)
        false if (meta.shadows || meta.files.is_empty()) && meta.merge.is_empty() && meta.order.is_none() => Some(Parts { manifests: vec![], inline: meta.files.clone() }),
        // (one generation: a compaction's files, one per partition)
        false if meta.files.windows(2).all(|w| w[0].ord == w[1].ord) && !meta.files.is_empty() && meta.files.iter().all(|f| f.whole || !deletes) => Some(Parts { manifests: vec![], inline: meta.files.clone() }),
        false => None,
    })
}

/// A table's published copies, as a drop or a replace takes them out: their states (`keys`) go in the caller's commit and
/// their objects (`delete`) after it, so other engines read the copies until the commit, and no state is left naming
/// objects that are gone.
pub struct Copies {
    table: String,
    folder: String,
    formats: Vec<String>,
    states: Vec<String>,
}

impl Copies {
    /// Those of `formats` with objects of the table's in `folder`: each one whose state the catalog holds for `table`, and
    /// each of a table published from its record, which keeps none (`iceberg::told`). A staged table has none: its folder is
    /// its live table's.
    pub async fn of(lake: &Lake, table: &str, folder: &str, formats: &[String]) -> Result<Copies> {
        let (mut found, mut states) = (vec![], vec![]);
        for format in formats {
            let mut kept = false;
            if let Some(key) = named(format).map(|v| state_key(table, v)) {
                kept = lake.cat.get_raw(&key).await?.is_some();
                if kept { states.push(key); }
            }
            if kept || crate::sys::staged_for(table).is_none() {
                found.push(format.clone());
            }
        }
        Ok(Copies { table: table.to_string(), folder: folder.to_string(), formats: found, states })
    }

    /// Their catalog keys, for the caller's commit to delete.
    pub fn keys(&self) -> impl Iterator<Item = String> + '_ { self.states.iter().cloned() }

    /// Deletes their objects (each format's Delta log or Iceberg metadata), once the commit is in. A failure is logged: no
    /// state names them any more, so they are garbage.
    pub async fn delete(&self, lake: &Lake) {
        forget(lake, &self.folder);
        for format in &self.formats {
            let Some(view) = crate::outside::named(format) else { continue };
            let dir = format!("data/{}/{}", self.folder, view.folder);
            let listed: Result<Vec<_>, _> = futures::TryStreamExt::try_collect(lake.store.list(Some(&Path::from(dir)))).await;
            match listed {
                Ok(objects) => drop(futures::future::join_all(objects.iter().map(|o| lake.delete(o.location.as_ref()))).await),
                Err(e) => eprintln!("{}: deleting its {format} copy: {e:#}", self.table),
            }
        }
    }
}

/// Stop publishing a table in `format`: its state goes, then its objects, so no engine reads a stale copy.
pub async fn unpublish(lake: &Lake, table: &str, format: &str) -> Result<()> {
    let copies = Copies::of(lake, table, &crate::store::folder_of(lake, table).await?, &[format.to_string()]).await?;
    let keys: Vec<String> = copies.keys().collect();
    if !keys.is_empty() {
        lake.cat.commit(vec![], &keys).await?;
    }
    copies.delete(lake).await;
    Ok(())
}

/// The registry's outside formats.
#[derive(Default)]
pub struct Views(Vec<&'static View>);

impl crate::registry::Section for Views {
    const NAME: &'static str = "outside formats";

    /// A format's name is lower case and no other's, and so are its folder and its state prefix.
    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let (mut names, mut folders, mut states) = (std::collections::HashSet::new(), std::collections::HashSet::new(), std::collections::HashSet::new());
        for v in &self.0 {
            if v.name != v.name.to_ascii_lowercase() || !names.insert(v.name) {
                return Err(format!("{}: an outside format's name is lower case and no other format's", v.name));
            }
            if v.folder.is_empty() || !folders.insert(v.folder) {
                return Err(format!("{}: an outside format's folder ({:?}) is its own", v.name, v.folder));
            }
            if v.state.is_empty() || !states.insert(v.state) {
                return Err(format!("{}: an outside format's state prefix ({:?}) is its own", v.name, v.state)); // (two sharing one would delete each other's)
            }
        }
        Ok(())
    }
}

impl Views {
    pub fn add(&mut self, v: &'static View) { self.0.push(v) }
}

/// Every outside format, in the order they were registered.
pub fn all() -> Vec<&'static View> { crate::registry::get().find::<Views>().map(|v| v.0.clone()).unwrap_or_default() }

/// The outside format `publish = '…'` names, if one does.
pub fn named(name: &str) -> Option<&'static View> { all().into_iter().find(|v| v.name == name) }

/// The catalog key of a table's published state in `view` (`View::state`).
pub fn state_key(table: &str, view: &View) -> String { format!("{}{table}", view.state) }

/// Forgets what every outside format keeps of its objects in `folder` (`View::forget`), once they are gone or are to be read again.
pub fn forget(lake: &Lake, folder: &str) { all().into_iter().for_each(|v| (v.forget)(lake, folder)) }

/// The outside formats, as a refusal lists them: `delta, iceberg`.
pub fn names() -> String {
    let mut n: Vec<&str> = all().iter().map(|v| v.name).collect();
    n.sort_unstable();
    n.join(", ")
}

/// Why `meta` can't be published as `format`, if it can't. Asked wherever publishing is asked for
/// (`write::create_table`, `ALTER SHARE … ADD TABLE`) and refused there by name; the node's own
/// `--publish` leaves such a table out with a notice. A table refused is never published
/// (`outside::publish_named`): another engine would read rows that aren't the table's.
pub fn refused(meta: &TableMeta, format: &str) -> Option<String> {
    if let Some(kept) = meta.kept_by() {
        return Some(format!("its versions are kept by {kept}: other engines read its own metadata")); // (its files are none of ours to derive from: I9)
    }
    if !meta.file_format.is_empty() {
        return Some(format!("its files are written in {} (file_format), and other engines read a published table's as Parquet", meta.file_format));
    }
    if meta.finish.is_some() {
        return Some("its files hold partial rows, finished as they are read (an average, a variance, a HAVING)".into());
    }
    if meta.history.is_some() {
        return Some("a history view's __start_at and __end_at are worked out as it is read".into());
    }
    let Some(view) = named(format) else { return Some(format!("{format} isn't a format Pondra publishes ({})", names())) };
    let carried = view.carries;
    // (a part is named by the value as its type shows it, an INET's address, which neither format's partition values hold)
    let parted = meta.partition.as_deref().and_then(|p| crate::partition::Spec::parse(p).ok()).map_or(vec![], |s| s.columns().into_iter().map(str::to_string).collect());
    if let Some((_, name, held)) = meta.live().filter(|(s, _, _)| parted.iter().any(|p| p == s)).find_map(|(s, n, _)| Some((s, n, meta.held_of(s).filter(|h| crate::column_types::stored(h).is_some())?))) {
        return Some(format!("it is partitioned by {name}, an {}, whose parts {format} doesn't name yet", held.to_uppercase()));
    }
    let (s, name, t) = meta.live().filter(|(s, _, _)| !meta.marker(s)).find(|(_, _, t)| !carried(t))?;
    let t = meta.held_of(s).filter(|h| crate::column_types::stored(h).is_some()).map_or_else(|| t.to_string(), str::to_uppercase); // (a FILE, not its struct)
    Some(format!("{format} has no type for {name} ({t})"))
}

/// What a new table's maker is told when the node's `--publish` asks for a format `refused` says it
/// can't be published in (it is left out of that format).
pub fn left_out(name: &str, meta: &TableMeta) -> Option<String> {
    let no: Vec<(String, String)> = crate::store::default_publish().into_iter().filter_map(|f| refused(meta, &f).map(|why| (f, why))).collect();
    let (formats, mut whys): (Vec<String>, Vec<String>) = no.into_iter().unzip();
    whys.dedup(); // (a view's reason is the same for both)
    (!formats.is_empty()).then(|| format!("{name} isn't published as {}, though --publish asks for it: {}", formats.join(" or "), whys.join("; ")))
}

/// A stored type as its Parquet files hold it, whichever way it lies in memory: a text or bytes read as views, or with long
/// offsets, and a dictionary's values (a table made from a file takes the type its reader gives). What a format's own names
/// for types are asked of (`delta::schema_string`, `iceberg::fields`).
pub(crate) fn held_as(t: &str) -> std::borrow::Cow<'_, str> {
    match t {
        "LargeUtf8" | "Utf8View" => "Utf8".into(),
        "LargeBinary" | "BinaryView" => "Binary".into(),
        t if t.starts_with("Dictionary(") => match t.parse() {
            Ok(datafusion::arrow::datatypes::DataType::Dictionary(_, v)) => held_as(&v.to_string()).into_owned().into(),
            _ => t.into(),
        },
        t => t.into(),
    }
}

/// A Decimal128(p, s) column's precision and scale.
pub(crate) fn decimal(t: &str) -> Option<(u8, i8)> {
    let (p, s) = t.strip_prefix("Decimal128(")?.strip_suffix(')')?.split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

/// A table column as the open formats publish it: its place among the stored columns (Iceberg's
/// field id is that place + 1), its stored name (the key of Delta's statistics) and its type.
pub(crate) struct Column {
    pub i: usize,
    pub name: String,
    pub t: DataType,
}

/// A file's range in one column: its min and max (None when the text doesn't parse as the column's
/// type, so that bound is left out), and whether the file holds no NULL in the column.
pub(crate) struct Range {
    pub i: usize,
    pub name: String,
    pub lo: Option<ScalarValue>,
    pub hi: Option<ScalarValue>,
    pub no_nulls: bool,
}

/// The table's columns the formats publish, worked out once per publish. Each keeps its place
/// among ALL the stored columns, counted before the dropped and marker columns are skipped: after a
/// DROP COLUMN, a later column's Iceberg field id must not land on another column's.
/// A column whose type doesn't parse is left out: its files then publish no ranges for it, and the table is still published.
pub(crate) fn columns(meta: &TableMeta) -> Vec<Column> {
    let list = meta.column_list();
    let published = list.stored_order().filter(|c| !meta.marker(&c.stored));
    published.filter_map(|c| Some(Column { i: c.id as usize - 1, name: c.stored.clone(), t: crate::answer::dtype(&c.dtype).ok()? })).collect()
}

/// A file's ranges, for the columns `cols` has a range for in the file's statistics. Both open
/// formats publish these, so a file's bounds are the same in each.
pub(crate) fn file_ranges(cols: &[Column], f: &DataFile) -> Vec<Range> {
    cols.iter().filter_map(|c| {
        let (lo, hi) = crate::bounds::Ranged::range(f, &c.name, &c.t)?;
        Some(Range { i: c.i, name: c.name.clone(), lo: Some(lo), hi: Some(hi), no_nulls: f.nulls.as_ref().is_some_and(|n| !n.contains(&c.name)) })
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::Section;
    use serde_json::json;

    fn none<'a>(_: &'a Lake, _: &'a str, _: &'a TableMeta, _: Option<&'a Named<'a>>, _: u64) -> BoxFuture<'a, Result<Option<(String, Vec<u8>)>>> { Box::pin(async { Ok(None) }) }

    /// A column's type is Delta's and Iceberg's whichever way a file's reader or a frame laid it out in memory.
    #[test]
    fn a_type_is_published_as_its_files_hold_it() {
        let delta = |t: &str| crate::delta::schema_string(&[("x".into(), t.into())]).map(|s| serde_json::from_str::<serde_json::Value>(&s).unwrap()["fields"][0]["type"].clone());
        for (t, one) in [("BinaryView", "binary"), ("LargeBinary", "binary"), ("Utf8View", "string"), ("Dictionary(Int32, Utf8)", "string"), ("Dictionary(Int8, LargeBinary)", "binary"), ("Dictionary(Int32, Int64)", "long")] {
            assert_eq!(delta(t), Some(one.into()), "{t}");
            assert_eq!(crate::iceberg::primitive(t).as_deref(), Some(one), "{t}");
        }
        assert_eq!(delta("BinaryView[]").unwrap()["elementType"], "binary");
        assert_eq!((delta("Dictionary(Int32, UInt64)"), crate::iceberg::primitive("Dictionary(Int32, UInt64)")), (None, None));
    }

    /// Delta and Iceberg are the built-in outside formats; two entries of one name, a name not lower case, or two formats in
    /// one folder are refused as the registry is built.
    #[test]
    fn each_outside_format_is_one_entry_of_its_own() {
        assert_eq!(names(), "delta, iceberg");
        assert_eq!(named("iceberg").map(|v| v.folder), Some("metadata"));
        assert_eq!(named("delta").map(|v| v.folder), Some("_delta_log"));
        assert!(named("hudi").is_none());
        static A: View = View { name: "x", folder: "x_log", state: "a/", carries: |_| true, waits: |_| false, publish: none, in_use: none_in_use, forget: |_, _| {}, reset: None };
        static B: View = View { name: "x", folder: "y_log", state: "b/", carries: |_| true, waits: |_| false, publish: none, in_use: none_in_use, forget: |_, _| {}, reset: None };
        static C: View = View { name: "X", folder: "z_log", state: "c/", carries: |_| true, waits: |_| false, publish: none, in_use: none_in_use, forget: |_, _| {}, reset: None };
        static D: View = View { name: "y", folder: "x_log", state: "d/", carries: |_| true, waits: |_| false, publish: none, in_use: none_in_use, forget: |_, _| {}, reset: None };
        let r = crate::registry::Registry::default();
        for (pair, why) in [([&A, &B], "no other format's"), ([&A, &D], "is its own"), ([&C, &D], "lower case")] {
            let mut v = Views::default();
            pair.iter().for_each(|e| v.add(e));
            assert!(v.check(&r).unwrap_err().contains(why), "{why}");
        }
    }

    /// A table's copies in other formats go with it, though one published from its record keeps no state for them (its
    /// Iceberg metadata, `iceberg::told`); a staged table's folder is its live table's, so it takes none; a state there goes.
    #[tokio::test]
    async fn a_tables_copies_go_though_it_kept_no_state() {
        let lake = Lake::open(&format!("memory://copies-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        for f in ["v3.metadata.json", "version-hint.text", "d-snap-1.avro"] {
            lake.put(&format!("data/u/metadata/{f}"), b"{}".to_vec()).await.unwrap();
        }
        lake.put("data/u/_delta_log/00000000000000000000.json", b"{}".to_vec()).await.unwrap();
        let objects = async |dir: &str| futures::TryStreamExt::try_collect::<Vec<_>>(lake.store.list(Some(&Path::from(dir)))).await.unwrap().len();
        let formats = ["iceberg".to_string(), "delta".to_string()];
        let staged = Copies::of(&lake, "u$new-0123abcd", "u", &formats).await.unwrap();
        staged.delete(&lake).await;
        assert!(staged.keys().next().is_none() && objects("data/u/metadata").await == 3, "a staged table's: none");
        lake.cat.commit(vec![(state_key("u", named("delta").unwrap()), json(&json!({"version": 3})))], &[]).await.unwrap(); // (kept before 14e-3c)
        let copies = Copies::of(&lake, "u", "u", &formats).await.unwrap();
        assert_eq!(copies.keys().collect::<Vec<_>>(), ["x/u"], "the states it kept, for the caller's commit");
        copies.delete(&lake).await;
        assert_eq!((objects("data/u/metadata").await, objects("data/u/_delta_log").await), (0, 0), "both copies gone");
    }
}
