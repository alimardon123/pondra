//! Where another engine's files are reached from (ADR-026's readers, in the core): the store a URL is in, and a
//! session to read Parquet with. A node's are its lake's (its secrets, a catalog's delegated store: `ext::store`);
//! a page's are what its program gave it and the web.
use anyhow::{Context, Result};
use bytes::Bytes;
use datafusion::object_store::{path::Path, Error as StoreError, ObjectMeta, ObjectStore, ObjectStoreExt};
use datafusion::prelude::SessionContext;
use std::future::Future;
use std::sync::Arc;

pub trait Reach: Sync {
    /// The store `url` is in, and the object's path there.
    fn store(&self, url: &str) -> impl Future<Output = Result<(Arc<dyn ObjectStore>, Path)>> + Send;
    /// A session to read Parquet with (a checkpoint's actions).
    fn session(&self) -> SessionContext;
    /// May `urls` be read: files a table's own log names by their whole URL (a checkpoint's sidecars), which the table's
    /// own place doesn't cover. A node asks as it asks of a table's other files (`ext::check_urls`); a page reads only
    /// what its program gave it and the web, with no credentials of its own, so it asks nothing.
    fn named(&self, urls: &[&str]) -> impl Future<Output = Result<()>> + Send {
        let _ = urls;
        async { Ok(()) }
    }
    /// What a reader keeps of what it read here (a Delta table's replayed log: `read_delta::Logs`): a node's is its lake's
    /// state (`Lake::state`). None keeps nothing: each read reads it all again.
    fn state<P: crate::lake_state::LakeState>(&self) -> Option<Arc<P>> {
        None
    }
}

/// An object's bytes (a log's commit, a manifest), through its store. `Ok(None)`: no object there.
pub async fn found(reach: &impl Reach, url: &str) -> Result<Option<Bytes>> { Ok(found_as(reach, url).await?.map(|(_, bytes)| bytes)) }

/// `found`, with what its store says of the object as it was read.
pub async fn found_as(reach: &impl Reach, url: &str) -> Result<Option<(ObjectMeta, Bytes)>> {
    let (store, path) = reach.store(url).await?;
    match store.get(&path).await {
        Ok(got) => Ok(Some((got.meta.clone(), got.bytes().await.with_context(|| format!("reading {url}"))?))),
        // (a missing object is an answer, not a failure: the caller decides what its absence means)
        Err(StoreError::NotFound { .. }) => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading {url}")),
    }
}

/// An object's bytes; none there is an error that names `url`.
pub async fn get(reach: &impl Reach, url: &str) -> Result<Bytes> {
    found(reach, url).await?.with_context(|| format!("reading {url}: not found"))
}
