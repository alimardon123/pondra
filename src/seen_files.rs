//! What a table of files was found to be, kept while its files stay the same (ADR-221). Every statement lists the files it
//! names, and a listing says of each one its size, its time and its e-tag: where they are all as a statement before found
//! them, the columns, rows and ranges read from the files then are the table's still. Worked out anew for each statement, they
//! were a sixth of the time before the first row of a query over a few files, and all of a small one's over many.
use crate::data_file::DataFile;
use crate::ext_names::{Found, Table};
use crate::ledger::{ByteLru, Charged};
use datafusion::object_store::ObjectMeta;
use std::sync::{Arc, Mutex};

/// A file changed since less than this may change again and show the same time: a file system's clock goes by steps, and a
/// web server's by whole seconds (a FAT volume's by two, the coarsest).
const STILL_MS: i64 = 2_000;

/// The bytes kept at most, of all tables together.
const MOST: usize = 32 << 20;

/// What tells the file listed as `o` at `asked` (`wall_ms`) from its other versions: its e-tag. None where it has none or a weak one
/// (`W/…`: another version of about the same), or may have changed since with nothing to tell it by.
pub(crate) fn version(o: &ObjectMeta, asked: i64) -> Option<&str> {
    o.e_tag.as_deref().filter(|tag| !tag.starts_with("W/") && o.last_modified.timestamp_millis() <= asked - STILL_MS)
}

/// What the last statements' tables of files were found to be, by the table's name (`ext_names::name`: its paths, format and
/// options) and the stores it is read through (`ext::Stores::opened`), each with the listing it was found from. Charged to the lake.
pub struct Kept(Mutex<ByteLru<String, (Vec<ObjectMeta>, Arc<Table>)>>);

impl Kept {
    /// What `name` was found to be, where its files are listed now as they were then.
    pub(crate) fn of(&self, name: &str, found: &[Found]) -> Option<Table> {
        let kept = self.0.lock().unwrap().get(name).filter(|(then, _)| then.iter().eq(found.iter().map(|f| &f.object))).map(|(_, t)| t.clone());
        kept.map(|t| (*t).clone()) // (copied past the lock)
    }

    /// Keeps `table`, found from the files `listed` at `asked` (`wall_ms`), unless one of them may have changed since with nothing
    /// to tell it by, or it is past the bound: a folder of some thousands of files is found anew by each statement.
    pub(crate) fn put(&self, name: String, listed: Vec<ObjectMeta>, asked: i64, table: &Table) {
        let bytes = 2 * name.len() + 100 * table.0.len() + listed.iter().zip(&table.1).map(|(o, f)| size_of::<ObjectMeta>() + o.location.as_ref().len() + bytes(f)).sum::<usize>();
        if listed.is_empty() || bytes > MOST || listed.iter().any(|o| version(o, asked).is_none()) {
            return;
        }
        let value = (listed, Arc::new(table.clone()));
        let gone = self.0.lock().unwrap().put(name, value, bytes);
        drop(gone); // (copied and let go past the lock)
    }
}

/// What a file's entry holds, about: a few hundred bytes, and a hundred or two a column of it.
fn bytes(f: &DataFile) -> usize {
    let stats: usize = f.stats.values().map(|(a, b)| a.len() + b.len()).sum();
    let outside = f.outside.iter().map(|o| o.values.iter().map(|(k, v)| 48 + k.len() + v.as_ref().map_or(0, String::len)).sum::<usize>() + o.columns.iter().map(|c| 24 + c.len()).sum::<usize>());
    let texts = stats + outside.sum::<usize>();
    size_of::<DataFile>() + f.path.len() + f.part.len() + 8 * f.split_offsets.len() + texts + 160 * (f.stats.len() + f.sizes.len() + f.bounds.len())
}

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "seen_files";
    const ABOUT: &'static str = "what its statements found the files they name to be: columns, rows and ranges, by path";

    fn make() -> Self { Kept(Mutex::new(ByteLru::new(MOST))) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self) }
}

impl Charged for Kept {
    fn held(&self) -> usize { self.0.held() }
    fn give_back(&self, bytes: usize) -> usize { self.0.give_back(bytes) }
    fn gives_back(&self) -> bool { true }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lake_state::LakeState;
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::object_store::memory::InMemory;

    /// Kept for the same listing alone: a file's size, time or e-tag changed, one more or one less is another table, and so is
    /// one listed without an e-tag or changed a moment ago.
    #[test]
    fn a_table_is_kept_for_the_listing_it_was_found_from() {
        let object = |name: &str, size: u64, ago: i64, tag: Option<&str>| ObjectMeta {
            location: name.into(),
            size,
            last_modified: chrono::DateTime::from_timestamp_millis(crate::clock::wall_ms() as i64 - 1_000 * ago).unwrap(),
            e_tag: tag.map(str::to_string),
            version: None,
        };
        let found = |objects: &[ObjectMeta]| -> Vec<Found> {
            let url = ListingTableUrl::parse("mem://m/").unwrap();
            objects.iter().map(|o| Found { store: Arc::new(InMemory::new()), url: url.clone(), object: o.clone(), asked: 0 }).collect()
        };
        let table = |n: usize| -> Table { (vec![("a".into(), "BIGINT".into())], vec![DataFile::default(); n], crate::ext_spec::Spec { urls: vec!["mem://m/".into()], format: "parquet".into(), options: Default::default() }) };
        let (kept, a, b) = (Kept::make(), object("a", 1, 9, Some("x")), object("b", 1, 9, Some("y")));
        let now = crate::clock::wall_ms() as i64;
        kept.put("t".into(), vec![a.clone(), b.clone()], now, &table(2));
        assert_eq!(kept.of("t", &found(&[a.clone(), b.clone()])).map(|t| t.1.len()), Some(2));
        assert!(kept.held() > 0);
        let other = [ObjectMeta { size: 2, ..b.clone() }, ObjectMeta { e_tag: Some("z".into()), ..b.clone() }, ObjectMeta { e_tag: None, ..b.clone() }, object("b", 1, 8, Some("y")), object("c", 1, 9, Some("y"))];
        for o in other {
            assert!(kept.of("t", &found(&[a.clone(), o.clone()])).is_none(), "{o:?}");
        }
        for listing in [vec![], vec![a.clone()], vec![a.clone(), b.clone(), b.clone()]] {
            assert!(kept.of("t", &found(&listing)).is_none(), "{listing:?}");
        }
        assert!(kept.of("u", &found(&[a.clone(), b.clone()])).is_none(), "another name");
        // (listed a second after it was written, and read for eight: it may have changed meanwhile)
        for (name, unsure, asked) in [("untagged", object("a", 1, 9, None), now), ("weakly", object("a", 1, 9, Some("W/x")), now), ("new", object("a", 1, 0, Some("x")), now), ("slow", a.clone(), now - 8_000)] {
            kept.put(name.into(), vec![unsure.clone()], asked, &table(1));
            assert!(kept.of(name, &found(&[unsure])).is_none(), "{name}");
        }
        // (past the bound: nothing of it is kept, and what was stays)
        let wide = DataFile { path: "x".repeat(MOST), ..Default::default() };
        let (columns, _, spec) = table(1);
        kept.put("big".into(), vec![a.clone()], now, &(columns, vec![wide], spec));
        assert!(kept.of("big", &found(&[a.clone()])).is_none() && kept.of("t", &found(&[a, b])).is_some());
    }
}
