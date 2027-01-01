//! A table's data file as the catalog records it, and what reading it needs: its partition values,
//! deletes and lineage. In the core because a page reads files too.
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Column -> (min, max), as text parsed with the column's type.
pub type Stats = BTreeMap<String, (String, String)>;

/// A value as text that casts back to it exactly (timestamps as ISO 8601), or None for a null,
/// a string too long to keep, or bytes that aren't text.
pub fn text(v: &ScalarValue) -> Option<String> {
    use datafusion::arrow::array::AsArray;
    if v.is_null() {
        return None;
    }
    let s = datafusion::arrow::compute::cast(&v.to_array().ok()?, &DataType::Utf8).ok()?;
    let s = s.as_string::<i32>().iter().next()??; // (bytes that aren't UTF-8 have no text: null)
    (s.len() <= 64).then(|| s.to_string())
}

/// A version of a file outside the lake.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Version {
    /// What tells it from the file's others: its listing's e-tag (`seen_files::version`).
    pub e_tag: String,
    /// What the store it is read through was opened with (`ext::Stores::opened`): who may list a file may not be one who may read it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub store: String,
}

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct DataFile {
    pub path: String,
    pub rows: u64,
    #[serde(default)]
    pub bytes: u64,
    /// Keyed tables: the last log segment this file covers. A row in a file with a higher `ord`
    /// is a newer version of its key, so several files can hold the same key (LSM-style) and
    /// tiering doesn't have to rewrite the whole table every time.
    #[serde(default)]
    pub ord: u64,
    /// A compaction output: the whole table, one row per key, no delete markers.
    #[serde(default)]
    pub whole: bool,
    /// Append tables: each column's min and max, so queries skip files without opening them.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub stats: crate::data_file::Stats,
    /// Each column of no fixed width (text, bytes, lists), its bytes as its footer says before compression: what its
    /// decoded size is taken to be where a scan is planned from the catalog (`scan::own`), as from a footer.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub sizes: std::collections::BTreeMap<String, u64>,
    /// The same, typed (`bounds.rs`): what a file written in a lake of format 8 keeps instead. Read with
    /// `bounds::Ranged`, which takes these, else `stats`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub bounds: crate::bounds::Bounds,
    /// Partitioned tables: the one partition value this file holds.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub part: String,
    /// The id of the table's spec `part` was split by (`TableMeta::spec_of`): 0, the table's first, for every file written
    /// before ALTER TABLE … SET (partition_by = …).
    #[serde(default, skip_serializing_if = "is_zero_spec")]
    pub spec: u32,
    /// Its rows carry their system columns (`sys.rs`); files written before round 19 don't.
    #[serde(default)]
    pub sys: bool,
    /// Append tables: the columns (of those with `stats`) that hold a NULL. None: not known (files
    /// written before round 15).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nulls: Option<Vec<String>>,
    /// A new file's distinct-value sketches (`sketch.rs`), on their way into its table's.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sketch: BTreeMap<String, String>,
    /// Another engine's table's file (`scan.rs`): its partition values and deletes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outside: Option<Box<crate::scan::Outside>>,
    /// A file recorded as another engine wrote it (ADR-029 §1): its rows' system columns, which it
    /// doesn't hold, from here (`lake_scan::adopted`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<Lineage>,
    /// The byte offsets its row groups start at: cut points for its splits (`table_formats::splits`, `spmd::cut`), and how many cores
    /// can share it (`morsels`). As another engine's catalog lists them (Iceberg's `split_offsets`), or those of a small file of ours
    /// with several (`manifest::split_offsets`). Empty when none is known.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub split_offsets: Vec<u64>,
    /// Rows deleted from it by position (ADR-029 §4), in Iceberg's position-delete files (paths in
    /// the lake) that name it: another engine's merge-on-read change, or Pondra's own changes
    /// (`tier::positions`). Reads skip them without decoding them (`lake_scan::lake_gone`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deletes: Vec<crate::scan::Delete>,
    /// How many of its rows those delete (a file mostly deleted is rewritten: `tier::maintain`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub deleted: u64,
    /// A keyed table's history file (`TableMeta::versions`): the time (ms) its last version leaves the past, the latest
    /// of its rows' `_dead_at` (they carry their `_ord` and `_dead_in` too). 0: one of the table's own files.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub until: u64,
    /// A file outside the lake: its listing's time (nanoseconds), which its reads open it with, so the footer
    /// cached at planning (by that time and its size) is the one each read finds. None: a lake file, which never
    /// changes under its name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified: Option<i64>,
    /// A file outside the lake that can't have changed unseen since it was listed: the version its columns are held in memory
    /// under (`hot::key`). None: nothing tells it from another.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<Box<Version>>,
    /// Its file format's name (`file_formats.rs`): none for Parquet, the default, so a file written before formats were
    /// kept per file reads as it did (`file_formats::of`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub format: String,
    /// The columns (stored names) whose word lists the file carries (`file_formats/words.rs`, read by `parquet::word_lists`):
    /// a `LIKE` reads only the rows that may match in them. None: the file is read whole.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub words: Vec<String>,
    /// The commit (the catalog's `c`) that put it in its table's record (`store::stamp`), so a version of the table is the
    /// files it then held (`TableMeta::files_at`). 0: put there before the lake was format 17 (`format::STAMPS`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub since: u64,
    /// A file the table let go (`TableMeta::replaced`): the commit that took it out. 0: one taken out before format 17.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub gone: u64,
    /// Each commit since the lake stamped that added to its `deletes` (they only grow while it keeps its path), oldest
    /// first: (the commit, how many `deletes` it had before, and its `deleted` before), so a version before that commit
    /// reads it without them (`stamps::as_of`). A commit of 0: `manifest::unseal`'s mark of what it had as it came back,
    /// which the write's stamp settles.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deletes_added: Vec<(u64, u32, u64)>,
}

fn is_zero(n: &u64) -> bool { *n == 0 }

fn is_zero_spec(n: &u32) -> bool { *n == 0 }

impl DataFile {
    /// The position-delete files that name it (paths in the lake).
    pub fn delete_files(&self) -> impl Iterator<Item = &String> {
        self.deletes.iter().filter_map(|d| match d {
            crate::scan::Delete::Positions { path, .. } => Some(path),
            _ => None,
        })
    }
}

/// Where a file's rows' system columns come from when it doesn't hold them: its first row's id
/// (the next rows' follow, by their place in the file), and the commit that recorded it (their
/// `_version`) and its time (`_created_at`, `_updated_at`). Iceberg v3's row lineage and Delta's
/// row tracking give a row its id the same way.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct Lineage {
    pub first: i64,
    pub version: u64,
    pub ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bytes that aren't text have none: read as an empty text, a file's greatest bytes left every filter on them nothing.
    #[test]
    fn a_bound_with_no_text_is_left_out() {
        for bytes in [vec![5], b"abc".to_vec(), vec![0x7f]] {
            let told = text(&ScalarValue::BinaryView(Some(bytes.clone()))).unwrap();
            assert_eq!(ScalarValue::try_from_string(told, &DataType::BinaryView).unwrap(), ScalarValue::BinaryView(Some(bytes)));
        }
        for v in [ScalarValue::BinaryView(Some(vec![0x80])), ScalarValue::Binary(Some(vec![0xff, 0])), ScalarValue::LargeBinary(Some(vec![b'a', 0xff])), ScalarValue::BinaryView(None)] {
            assert_eq!(text(&v), None, "{v}");
        }
        assert_eq!(text(&ScalarValue::Utf8(Some(String::new()))).as_deref(), Some(""));
        assert_eq!(text(&ScalarValue::Utf8(Some("a".repeat(65)))), None);
    }
}
