//! The stores that files outside the lake are read and written through: those opened (`Stores`), and which of them one statement uses
//! (`Given`). DataFusion finds a store by its bucket alone, in the runtime that a lake's sessions share; but two callers may read one
//! bucket with different secrets, at once, and each must read with their own. So a statement is given its stores as its files are found
//! (`ext::register`), and its sessions look among those first. What opens one is `ext.rs`'s: the secrets, and whose they are.
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store_df::path::Path;
use object_store_df::{CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

/// The stores of files opened, each by its root and the word for what it was opened with (`ext::word`): a bucket's (`register`), a
/// connection's (`connected`). One
/// bucket may be open in several ways at once, for callers with different secrets; a secret or a connection that changes opens it anew.
/// A lake's are in `lake_state.rs`; a session's are those it opened with a TEMPORARY SECRET (`temp::Session`). Which of them a
/// statement reads through is the statement's (`Given`).
#[derive(Default)]
pub struct Stores(Mutex<HashMap<String, VecDeque<(String, Arc<dyn ObjectStore>)>>>);

impl crate::lake_state::LakeState for Stores {
    const NAME: &'static str = "file_stores";
    const ABOUT: &'static str = "the stores of files opened, by what each was opened with (its secret, or its connection), so it is opened again when that changes";
    fn make() -> Self { Stores::default() }
}

impl Stores {
    /// How many ways one root stays open: the ones used last.
    const WAYS: usize = 16;

    /// The store of `root` that goes by `word`, if it is kept.
    pub(crate) fn of(&self, root: &str, word: &str) -> Option<Arc<dyn ObjectStore>> {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let ways = all.get_mut(root)?;
        let found = ways.remove(ways.iter().position(|(w, _)| w == word)?)?;
        ways.push_back(found);
        ways.back().map(|(_, store)| store.clone())
    }

    /// How many ways `root` is open.
    #[cfg(test)]
    pub(crate) fn ways(&self, root: &str) -> usize { self.0.lock().unwrap_or_else(PoisonError::into_inner).get(root).map_or(0, VecDeque::len) }

    pub(crate) fn keep(&self, root: &str, word: String, store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let ways = all.entry(root.to_string()).or_default();
        ways.retain(|(w, _)| *w != word); // (two callers' at once: the last)
        if ways.len() == Self::WAYS {
            ways.pop_front();
        }
        ways.push_back((word, store.clone()));
        store
    }
}

/// The stores one statement reads files through: each root's, as `register` opened it for this statement's caller. Every session made in
/// the statement reads through them before its lake's (`Given::over`), so two callers who read one bucket at once each do with their own secret.
/// A root read with more than one secret (`SCOPE 's3://b/one'`, `SCOPE 's3://b/two'`) has each one's place beside its store.
#[derive(Default)]
pub(crate) struct Given(Mutex<HashMap<String, Arc<Places>>>);

impl Given {
    /// `store`, which goes by `word`, is what this statement reads `root`'s files under `covers` through.
    pub(crate) fn give(&self, root: &str, covers: Path, word: &str, store: Arc<dyn ObjectStore>) {
        let mut given = self.held();
        let mut places = given.get(root).map_or_else(Vec::new, |p| p.0.clone());
        places.retain(|p| p.covers != covers);
        places.push(Place { covers, word: word.into(), store });
        places.sort_by_key(|p| std::cmp::Reverse(p.covers.as_ref().len())); // (the longest scope first, as `ext::covering` picks)
        given.insert(root.to_string(), Arc::new(Places(places)));
    }

    /// The word of the store this statement reads `root`'s file `at` through.
    pub(crate) fn word(&self, root: &str, at: &Path) -> Option<String> { self.held().get(root).map(|places| places.of(at).word.clone()) }

    /// `rt`, a lake's, as this statement reads files: through the stores it was given. None when it was given none.
    pub(crate) fn over(self: Arc<Self>, rt: &RuntimeEnv) -> Option<Arc<RuntimeEnv>> {
        if self.held().is_empty() {
            return None;
        }
        let stores = Over { given: self, lakes: rt.object_store_registry.clone() };
        Some(Arc::new(RuntimeEnv { object_store_registry: Arc::new(stores), ..rt.clone() }))
    }

    fn held(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Places>>> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }
}

/// A statement's stores before its lake's (`Given::over`).
struct Over {
    given: Arc<Given>,
    lakes: Arc<dyn ObjectStoreRegistry>,
}

impl std::fmt::Debug for Over {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "a statement's stores over {:?}", self.lakes) }
}

impl ObjectStoreRegistry for Over {
    fn register_store(&self, url: &url::Url, store: Arc<dyn ObjectStore>) -> Option<Arc<dyn ObjectStore>> { self.lakes.register_store(url, store) }
    fn deregister_store(&self, url: &url::Url) -> datafusion::common::Result<Arc<dyn ObjectStore>> { self.lakes.deregister_store(url) }
    fn get_store(&self, url: &url::Url) -> datafusion::common::Result<Arc<dyn ObjectStore>> {
        let given = crate::ext::root(url.as_str()).and_then(|r| self.given.held().get(&r).cloned());
        match given {
            Some(places) if places.0.len() == 1 => Ok(places.0[0].store.clone()),
            Some(places) => Ok(places),
            None => self.lakes.get_store(url),
        }
    }
}

/// A root's files, each read and written through the store of the place it is in: the longest first, and the last for any other.
#[derive(Debug)]
struct Places(Vec<Place>);

/// What one secret opens of a root: the files under `covers`, by `store`, which goes by `word`.
#[derive(Clone, Debug)]
struct Place {
    covers: Path,
    word: String,
    store: Arc<dyn ObjectStore>,
}

impl Places {
    fn of(&self, at: &Path) -> &Place { self.0.iter().find(|p| at.prefix_matches(&p.covers)).unwrap_or(&self.0[self.0.len() - 1]) }
}

impl std::fmt::Display for Places {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{} places of one bucket", self.0.len()) }
}

#[async_trait::async_trait]
impl ObjectStore for Places {
    async fn put_opts(&self, at: &Path, payload: PutPayload, options: PutOptions) -> object_store_df::Result<PutResult> { self.of(at).store.put_opts(at, payload, options).await }
    async fn put_multipart_opts(&self, at: &Path, options: PutMultipartOptions) -> object_store_df::Result<Box<dyn MultipartUpload>> { self.of(at).store.put_multipart_opts(at, options).await }
    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store_df::Result<GetResult> { self.of(at).store.get_opts(at, options).await }
    async fn get_ranges(&self, at: &Path, ranges: &[std::ops::Range<u64>]) -> object_store_df::Result<Vec<bytes::Bytes>> { self.of(at).store.get_ranges(at, ranges).await }
    fn delete_stream(&self, all: BoxStream<'static, object_store_df::Result<Path>>) -> BoxStream<'static, object_store_df::Result<Path>> {
        let places = Places(self.0.clone());
        all.and_then(move |at| { let store = places.of(&at).store.clone(); async move { ObjectStoreExt::delete(&store, &at).await.map(|()| at) } }).boxed()
    }
    fn list(&self, under: Option<&Path>) -> BoxStream<'static, object_store_df::Result<ObjectMeta>> { self.of(under.unwrap_or(&Default::default())).store.list(under) }
    async fn list_with_delimiter(&self, under: Option<&Path>) -> object_store_df::Result<ListResult> { self.of(under.unwrap_or(&Default::default())).store.list_with_delimiter(under).await }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store_df::Result<()> { self.of(from).store.copy_opts(from, to, options).await }
}
