//! What opens a lake's bucket (redesign step 5, piece 8g): the platform's object stores, which only the hosts name (the
//! floors: a platform's implementation of a base trait is reached by hosts alone). A lake's store (`store::open_store`)
//! opens a lake in memory itself, and asks this section for the rest: a folder on this machine's disk, a cloud bucket, a
//! node's door (`pondra://`), a branch's base read with a share of its bucket's turns, and how DataFusion reads a lake in
//! memory; and a lake in memory its spill folder (`memory_lake`).
//! The hosts fill it (`hosted`); a form that fills a part in no way refuses it by name.
use anyhow::Result;
use std::collections::BTreeMap;
use std::sync::Arc;

/// An object store, as the catalog keeps one (`store::Store`).
pub type Store = Arc<dyn object_store::ObjectStore>;

/// What one blocking read of a spilled file takes (`Buckets::spill`'s store reads a piece at a time); and what a move copies
/// at a time, so a spilled file never comes into memory whole (it was spilled because memory was short).
pub const PIECE: u64 = 8 << 20;

/// A bucket a lake is in: `s3://bucket/prefix` is scheme `s3`, bucket `bucket`, root `s3://bucket`.
pub struct At<'a> {
    pub scheme: &'a str,
    pub bucket: &'a str,
    pub root: &'a str,
}

/// The platform's stores, by what a lake's URL says.
#[derive(Default)]
pub struct Buckets {
    /// A folder on this machine's disk (`/data/lake`), made if it isn't there (its user's alone): its path as the store
    /// names it, and its store. None where the platform has no folder (a page): a lake in a folder is refused by name.
    pub folder: Option<fn(&str) -> Result<(String, Store)>>,
    /// The store of the folder a lake in memory spills to past its budget (its `"memory"` space, `scratch::Scratch`). None
    /// where the platform has no folder (a page): a write past the budget is refused.
    pub spill: Option<fn(&std::path::Path) -> object_store::Result<Store>>,
    /// A path on this machine as a `file://` URL, if it is one (`scan::url_of`). None where the platform has no folder (a
    /// page, whose files are `mem://` and the web's): a path there is refused as not one.
    pub file_url: Option<fn(&str) -> Option<url::Url>>,
    /// A cloud bucket (s3, gs, az, abfss), with the environment's credentials or a secret's settings (`params`): the
    /// whole bucket, which the lake's store narrows to its prefix.
    pub open: Option<fn(&At, Option<&BTreeMap<String, String>>) -> Result<Store>>,
    /// The store a node serves through its door (`pondra://host:port`).
    pub served: Option<fn(&str) -> Store>,
    /// A branch's base in a bucket (ADR-047): its reads take a share of the bucket's turns, the base's own nodes first.
    pub share: Option<fn(&str)>,
    /// When the bucket at a root (`s3://bucket`) last answered this node with anything but a server error (ms; 0: never):
    /// `budget::answered`, which a leader's cut-off watch reads (`cluster.rs`).
    pub answered: Option<fn(&str) -> u64>,
    /// How DataFusion reads a store of ours (a lake in memory): its object store's version is its own.
    pub reader: Option<fn(Store) -> Arc<dyn object_store_df::ObjectStore>>,
    /// How a file on this machine that a query names is streamed (`streamed`). None where the platform has no folder (a page).
    pub streamed: Option<fn(object_store_df::GetResult) -> Pieces>,
}

/// What a store answered, as a stream of its bytes.
pub type Pieces = futures::stream::BoxStream<'static, object_store_df::Result<bytes::Bytes>>;

impl crate::registry::Section for Buckets {
    const NAME: &'static str = "buckets";
}

/// The section, as the hosts filled it (`hosted`, in every form).
pub fn get() -> &'static Buckets { crate::registry::get().section::<Buckets>() }

/// What a store answered as a stream of its bytes: the store's own stream, but a file on this machine a megabyte a call
/// (`folders::pieces`; the file's own reads 8 KB a call). For whatever reads more than a file's first rows.
pub fn streamed(got: object_store_df::GetResult) -> Pieces {
    match get().streamed {
        Some(streamed) => streamed(got),
        None => got.into_stream(),
    }
}
