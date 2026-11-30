//! Other engines' table formats (step 5, the Iceberg review's I5 and I9; designs/redesign/redesign.md §6): each is an
//! entry that says what Pondra does with a table of it, so a door asks the entry and names no format. Iceberg's is the
//! `iceberg` extension's (`read_iceberg::FORMAT`), Delta's the `delta` extension's (`read_delta::FORMAT`). A table of
//! a catalog attached `(TYPE iceberg)` and a file table (`delta_scan('…')`) go through the same entry. What an entry
//! doesn't declare is refused naming the format and what it does take (`refused`).
use crate::store::{Lake, TableMeta};
use crate::table_record::Spec;
use anyhow::Result;
use futures::future::BoxFuture;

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
        let ranges = crate::file_formats::of(f).is_ok_and(|ff| ff.ranges());
        match if ranges && target > 0 { f.bytes.div_ceil(target) } else { 1 } {
            0 | 1 => out.push(Split { file: f.clone(), range: None }),
            n => out.extend((0..n).map(|i| Split { file: f.clone(), range: Some((i * f.bytes / n, (i + 1) * f.bytes / n)) })),
        }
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

/// The table format a spec's `format` names, if one does.
pub fn named(format: &str) -> Option<&'static TableFormat> {
    crate::registry::get().find::<TableFormats>()?.0.iter().copied().find(|f| f.name == format)
}

/// The table formats, as a refusal lists them: `delta, iceberg`.
pub fn names() -> String {
    let mut n: Vec<&str> = crate::registry::get().find::<TableFormats>().map(|t| t.0.iter().map(|f| f.name).collect()).unwrap_or_default();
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
    crate::codes::coded("0A000", format!("{table}: another engine's table ({}), of which Pondra takes {}; {}: not yet", f.name, takes.join(", "), a.said()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{BuiltIn, Registry};

    fn none<'a>(_: &'a Lake, _: &'a Spec, _: &'a crate::rights::Scope) -> BoxFuture<'a, Result<Resolved>> { Box::pin(async { anyhow::bail!("none") }) }

    #[test]
    fn a_format_is_named_once_and_reads() {
        static A: TableFormat = TableFormat { name: "a", abilities: &[Ability::Read], options: &[], past: &[], resolve: none, prime: None, splits: None };
        static UPPER: TableFormat = TableFormat { name: "B", abilities: &[Ability::Read], options: &[], past: &[], resolve: none, prime: None, splits: None };
        static BLIND: TableFormat = TableFormat { name: "c", abilities: &[Ability::Insert], options: &[], past: &[], resolve: none, prime: None, splits: None };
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
}
