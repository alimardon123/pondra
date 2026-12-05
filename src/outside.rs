//! Outside formats are views (designs/redesign/redesign.md §4, step 14b): each format other engines read a table in without
//! Pondra (Delta's `_delta_log`, Iceberg's `metadata/`) is one entry of this section, which the lake's publishing round
//! (`delta::publish_all`) asks for each table whose `publish` names it. An entry builds its objects from the table's record
//! at a version; the round puts them and records what it published in one commit. Later entries (a Postgres catalog, a
//! DuckLake) come the same way.
use crate::store::{Lake, TableMeta};
use anyhow::Result;
use futures::future::BoxFuture;

/// One outside format a table may be published in (`TableMeta::publish`'s word).
pub struct View {
    /// As `publish = '…'` names it, lower case.
    pub name: &'static str,
    /// The folder of the table's own folder that holds its objects (`_delta_log`, `metadata`): what goes when the table
    /// stops being published in it.
    pub folder: &'static str,
    /// Has the format a type for a column of this type (as the table's columns name theirs)?
    pub carries: fn(&str) -> bool,
    /// The table's version waits for something before it is published in this format (Iceberg: its struct files' field
    /// ids checked, `tier::unchecked`); it is published once that is done.
    pub waits: fn(&TableMeta) -> bool,
    /// The table's next version in the format, as of our version `at` (`Lake::visible`): its objects are put, and the
    /// catalog entry to commit returned (None: nothing changed since the last). `named`: an engine's own commit that names
    /// the version's id (ADR-028).
    pub publish: for<'a> fn(&'a Lake, &'a str, &'a TableMeta, Option<&'a Named<'a>>, u64) -> BoxFuture<'a, Result<Option<(String, Vec<u8>)>>>,
}

/// Another engine's commit whose version is being published (ADR-028): its id in the format (Iceberg's snapshot id), and
/// its summary's own keys (`pondra.job`, say), so the engine finds it.
pub struct Named<'a> {
    pub table: &'a str,
    pub id: i64,
    pub summary: &'a serde_json::Map<String, serde_json::Value>,
}

/// The registry's outside formats.
#[derive(Default)]
pub struct Views(Vec<&'static View>);

impl crate::registry::Section for Views {
    const NAME: &'static str = "outside formats";

    /// A format's name is lower case and no other's, and so is its folder.
    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let (mut names, mut folders) = (std::collections::HashSet::new(), std::collections::HashSet::new());
        for v in &self.0 {
            if v.name != v.name.to_ascii_lowercase() || !names.insert(v.name) {
                return Err(format!("{}: an outside format's name is lower case and no other format's", v.name));
            }
            if v.folder.is_empty() || !folders.insert(v.folder) {
                return Err(format!("{}: an outside format's folder ({:?}) is its own", v.name, v.folder));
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

/// The outside formats, as a refusal lists them: `delta, iceberg`.
pub fn names() -> String {
    let mut n: Vec<&str> = all().iter().map(|v| v.name).collect();
    n.sort_unstable();
    n.join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::Section;

    fn none<'a>(_: &'a Lake, _: &'a str, _: &'a TableMeta, _: Option<&'a Named<'a>>, _: u64) -> BoxFuture<'a, Result<Option<(String, Vec<u8>)>>> { Box::pin(async { Ok(None) }) }

    /// Delta and Iceberg are the built-in outside formats; two entries of one name, a name not lower case, or two formats in
    /// one folder are refused as the registry is built.
    #[test]
    fn each_outside_format_is_one_entry_of_its_own() {
        assert_eq!(names(), "delta, iceberg");
        assert_eq!(named("iceberg").map(|v| v.folder), Some("metadata"));
        assert_eq!(named("delta").map(|v| v.folder), Some("_delta_log"));
        assert!(named("hudi").is_none());
        static A: View = View { name: "x", folder: "x_log", carries: |_| true, waits: |_| false, publish: none };
        static B: View = View { name: "x", folder: "y_log", carries: |_| true, waits: |_| false, publish: none };
        static C: View = View { name: "X", folder: "z_log", carries: |_| true, waits: |_| false, publish: none };
        static D: View = View { name: "y", folder: "x_log", carries: |_| true, waits: |_| false, publish: none };
        let r = crate::registry::Registry::default();
        for (pair, why) in [([&A, &B], "no other format's"), ([&A, &D], "is its own"), ([&C, &D], "lower case")] {
            let mut v = Views::default();
            pair.iter().for_each(|e| v.add(e));
            assert!(v.check(&r).unwrap_err().contains(why), "{why}");
        }
    }
}
