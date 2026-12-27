//! Pondra's catalog floor: the store and its log, tables' records, files and manifests, kinds, names and the key-value
//! catalog. Cut as its own crate at step 16 (`designs/redesign/redesign.md` §4); the floors lint is `tools/layers.py`.

// On a page, `tokio` is the stand-in in `web/tokio`, under its own name in Cargo.toml: this makes it `tokio` for every
// module, as the native build's dependency is.
#[cfg(target_arch = "wasm32")]
extern crate pondra_tokio_web as tokio;

// The base modules these files name, as `crate::<module>` paths resolve here: one line per gate, since a brace group
// can't carry a cfg per item.
use pondra_base::{answer, clock, codes, column, env, ext_spec, from_json, hashes, hll_registers, lake_state, ledger, lifecycle, lists, machine, memo, nested, node_state, reaches, registry, text, type_names};
#[cfg(test)] use pondra_base::settings; // (the tests' node settings: `store::tests`)
#[cfg(feature = "lake")] use pondra_base::{buckets, calls, fetch, metrics, net, pace, requests, scratch, spawns, store_wire};
use pondra_base::needs; // (a page has no folders: `store::folder`; a member's offers: `format`)

// The catalog's modules, each with the floor's gate it is built under.
pub mod column_types;
pub mod file_formats;
pub mod lake_files;
pub mod sketch;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a file's ranges, typed: a page reads files too)
pub mod bounds;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (another engine's files: a page reads them from step 4i-3)
pub mod data_file;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (another engine's files: a page reads them from step 4i-3)
pub mod scan;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (a column held in fewer bytes: `unread` and the hot columns hold it on a page too)
pub mod narrow;
// The processor's own instructions for the scans' shortest loops (ADR-151).
pub mod lanes;
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the parts of a table's record the rules read: every form has them)
pub mod table_record;
#[cfg(feature = "lake")] pub mod bridge;
#[cfg(feature = "lake")] pub mod replica;
#[cfg(feature = "lake")] pub mod records; // (the catalog's record scheme: every prefix, and whose it is)
#[cfg(feature = "lake")] pub mod cache;
#[cfg(feature = "lake")] pub mod hilbert;
#[cfg(feature = "lake")] pub mod partition;
#[cfg(feature = "lake")] pub mod format;
#[cfg(feature = "lake")] pub mod lake_scan;
#[cfg(feature = "lake")] pub mod lake_lock;
#[cfg(feature = "lake")] pub mod landing; // (a statement's commits on their way: what a cancel or a timeout waits for)
#[cfg(feature = "lake")] pub mod log;
#[cfg(feature = "lake")] pub mod packed_rows; // (a logged batch's numbers as distances: `log::encoded` packs them, `decode_part` makes them wide)
#[cfg(feature = "lake")] pub mod manifest;
#[cfg(feature = "lake")] pub mod memory_lake;
#[cfg(feature = "lake")] pub mod members;
#[cfg(feature = "lake")] pub mod kinds; // (the catalog's kinds table: what each kind of object is, as the registry lists it)
#[cfg(feature = "lake")] pub mod sequencer;
#[cfg(feature = "lake")] pub mod sent; // (the rows of an Arrow stream a program sends, read as it comes)
#[cfg(feature = "lake")] pub mod kv;
#[cfg(feature = "lake")] pub mod store;
#[cfg(feature = "lake")] pub mod stamps; // (a table's versions told file by file: step 14b-3)
#[cfg(feature = "lake")] pub mod frozen; // (a backup takes writes from its runs alone: ADR-070)
#[cfg(feature = "lake")] pub mod naming; // (what a lake and its objects may be called)
#[cfg(feature = "lake")] pub mod pins;
#[cfg(feature = "lake")] pub mod row_stamps;
#[cfg(feature = "lake")] pub mod terms;
#[cfg(feature = "lake")] pub mod unled;
#[cfg(feature = "lake")] pub mod connections;

/// The catalog's own unit tests link no program: their extensions are base's settings and dial, the catalog's kinds,
/// and DataFusion's reader of a lake in memory and a machine's folders as the hosts register them (`hosted.rs`).
#[cfg(all(test, feature = "lake"))]
mod built_in {
    use pondra_base::registry::{BuiltIn, Built};

    #[unsafe(no_mangle)]
    fn pondra_built_in() -> &'static Built {
        // (a static: a reference to a static isn't promoted out of a function's body)
        static BUILT: Built = Built {
            extensions: &[&pondra_base::settings::SETTINGS, &pondra_base::registry::NO_MEMBERS, &crate::kinds::CATALOG, &READER],
            unit_tests: true,
        };
        &BUILT
    }

    /// DataFusion's reader of a lake in memory (the catalog's own bridge) and a machine's folders (the platform's), as `hosted.rs`
    /// registers them.
    static READER: BuiltIn = BuiltIn {
        name: "catalog_tests",
        requires: &[],
        register: |r| {
            let b = r.section_mut::<pondra_base::buckets::Buckets>();
            b.reader = Some(|s| std::sync::Arc::new(crate::bridge::Bridge::lakes(s)) as std::sync::Arc<dyn object_store_df::ObjectStore>);
            b.folder = Some(pondra_platform::folders::folder); // (a machine's folders, as `hosted.rs` installs them)
            b.spill = Some(pondra_platform::folders::spill);
            b.file_url = Some(pondra_platform::folders::file_url);
        },
    };
}
