//! The catalog's key-value store, behind one trait: the catalog (`store.rs`) keeps its keys here and names no
//! other store. On a node it is SlateDB (`kv::slate`); on a page it is a log in the lake's own store (`kv::page`,
//! designs/page-same-core.md). A leader also writes the whole of it now and then as one object, its snapshot, which a
//! reader of one view opens from, with the changes the log made after it laid over (`kv::snapshot`).
use bytes::Bytes;
use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(not(target_arch = "wasm32"))]
pub mod slate;

#[cfg(any(target_arch = "wasm32", test))]
pub(crate) mod page;

#[cfg(not(target_arch = "wasm32"))]
pub mod snapshot;

pub mod remote;

/// A node's catalog's log: a file per flush of commits, and one per writer's open (its fence, which shuts out the writer before).
pub(crate) const WAL: &str = "catalog/wal";

/// The path of the log's file `id`: `catalog/wal/{id:020}.sst`.
pub(crate) fn wal_path(id: u64) -> object_store::path::Path { object_store::path::Path::from(format!("{WAL}/{id:020}.sst")) }

/// The attribute SlateDB names each of its puts by, the same at every try of it.
pub(crate) const PUT_NAME: object_store::Attribute = object_store::Attribute::Metadata(std::borrow::Cow::Borrowed("slatedbputid"));

/// The object at `at` when the put named `name` made it, None when another did. A try whose answer was lost may have made its file, and
/// the next is then refused as one that met another's: this tells them apart, as SlateDB does.
pub(crate) async fn put_as(store: &crate::store::Store, at: &object_store::path::Path, name: &str) -> object_store::Result<Option<object_store::ObjectMeta>> {
    let there = store.get_opts(at, object_store::GetOptions { head: true, ..Default::default() }).await?;
    Ok(there.attributes.get(&PUT_NAME).is_some_and(|n| n.as_ref() == name).then_some(there.meta))
}

/// The catalog's stores, by name: "slatedb" on a node (`kv::slate`), "log" on a page (`kv::page`). A lake's catalog opens
/// in `DEFAULT`'s. Another store is a file of `kv/` that implements `Kv`, and a line here: nothing else in the catalog
/// names a store (l1-wip/catalog-plan.md, piece 1b).
pub(crate) const STORES: &[Backend] = &[
    #[cfg(not(target_arch = "wasm32"))]
    slate::STORE,
    #[cfg(any(target_arch = "wasm32", test))]
    page::STORE,
];

/// A catalog store: how a lake's leader opens it (it takes writes and fences any writer before it), how a follower or a
/// reader opens it (it reads the bucket, `poll` apart at most), and the words its fenced writer's error says (an older
/// node's answer carries no others: `says_fenced`). `view`: its catalog as it stands, for a writer to go on from (`View`).
#[derive(Clone, Copy)]
pub(crate) struct Backend {
    pub name: &'static str,
    pub writer: fn(crate::store::Store, String, Option<std::path::PathBuf>, bool, Arc<crate::node_state::NodeState>) -> BoxFuture<'static, Result<Arc<dyn Kv>, Error>>,
    pub reader: fn(crate::store::Store, bool, bool, Option<std::path::PathBuf>, std::time::Duration) -> BoxFuture<'static, Result<Arc<dyn Kv>, Error>>,
    pub view: fn(crate::store::Store, Option<Listed>) -> BoxFuture<'static, Option<View>>,
    pub fenced: &'static str,
}

/// The catalog as a reader finds it, in a few requests, which a writer that takes the lake may go on from without opening
/// the store (`view`, `proven`, `leader`; a node's is `slate::log_writer`, ADR-094). A page has none.
pub type View = Box<dyn Viewed>;

/// What a `View` is to whoever leads: where it ends, and the catalog's store opened over it.
pub trait Viewed: Send {
    /// The number of the log's last file in it.
    fn last(&self) -> u64;
    /// The log's files after its newest snapshot: each is read again by every reader until a newer one is written.
    fn behind(&self) -> u64;
    /// The writer of the log's next file has the store's upkeep to do (`Kv::crowded`).
    fn due(&self) -> bool;
    /// Whoever opens it leads term `term`.
    fn led(&mut self, term: u64);
    /// Whoever opens it takes no term: `by` says when a file of its may go out (ADR-098).
    fn unled(&mut self, by: Arc<crate::unled::Unled>);
    /// The lake's members' list (`m`) is empty or absent: no other node is in it, so a node that starts late may lead it alone.
    fn alone(&self) -> bool;
    /// The store as a leader opens it, over this view of it.
    fn open(self: Box<Self>, store: crate::store::Store, lake: String, cache_dir: Option<std::path::PathBuf>, local: bool, node: Arc<crate::node_state::NodeState>) -> BoxFuture<'static, Result<Arc<dyn Kv>, Error>>;
}

/// Told once the snapshots and the log's files are listed (`view_then`).
pub(crate) type Listed = tokio::sync::oneshot::Sender<()>;

/// The catalog as it stands in `store`. None where that can't be had: whoever leads opens the store whole then.
pub async fn view(store: &crate::store::Store) -> Option<View> { (backend(DEFAULT).ok()?.view)(store.clone(), None).await }

/// `view`, with `then` begun once the snapshots and the log's files are listed, beside the reading of them: what `then` finds is newer
/// than every file in the view (ADR-098, point 1). None for either that can't be had.
pub async fn view_then<T>(store: &crate::store::Store, then: impl std::future::Future<Output = T>) -> (Option<View>, Option<T>) {
    let Ok(backend) = backend(DEFAULT) else { return (None, None) };
    let (listed, heard) = tokio::sync::oneshot::channel();
    let then = async {
        heard.await.ok()?;
        Some(then.await)
    };
    futures::join!((backend.view)(store.clone(), Some(listed)), then)
}

/// The view a new leader may go on from without opening the store (ADR-094, point 2): one that ends at `left` or after it, where the
/// leader before said its log ends, so no write of that term or of one before can come after it (`terms::log_left_at`, read
/// once our claim is in). A view read before that leader's last commit landed is read again, now that we lead. None: the
/// leader before didn't say (it was killed, or is of an older release), so it may still write, and the store is opened
/// whole, which shuts it out.
pub async fn proven(seen: Option<View>, left: Option<u64>, store: &crate::store::Store) -> Option<View> {
    let (seen, left) = (seen?, left?);
    // (files after `left` are of writers that took no term, each whole: ADR-098, point 7)
    if seen.last() >= left {
        return Some(seen);
    }
    view(store).await.filter(|v| v.last() >= left)
}

/// Claims term `before + 1` for `addr` (empty for a one-off writer), and reads the catalog as it stands beside the claim
/// (`view`: three reads in turn, no longer than the claim's own two writes), with where the leader before said its log
/// ends. The view comes with the term where the two agree, so the leader may go on from it without opening the store
/// (`proven`, ADR-094). None: someone else claimed the term first.
pub async fn claimed(store: &crate::store::Store, before: u64, addr: &str, node: crate::node_state::At<'_>) -> anyhow::Result<Option<(crate::terms::Term, Option<View>)>> {
    let (claim, seen) = futures::join!(crate::terms::claim_beside(store, before + 1, addr, node, crate::terms::log_left_at(store, before)), view(store));
    let Some((term, left)) = claim? else { return Ok(None) };
    let mut view = proven(seen, left, store).await;
    if let Some(view) = &mut view {
        view.led(term.n);
    }
    Ok(Some((term, view)))
}

/// The store a lake's catalog is kept in: the first `STORES` names ("slatedb" on a node, "log" on a page).
pub(crate) const DEFAULT: &str = STORES[0].name;

fn backend(name: &str) -> Result<Backend, Error> {
    STORES.iter().find(|b| b.name == name).copied().ok_or_else(|| Error::new(false, format!("no catalog store {name} in this build")))
}

/// The catalog's store as its leader opens it.
pub(crate) async fn writer(store: crate::store::Store, lake: &str, cache_dir: Option<std::path::PathBuf>, local: bool, node: Arc<crate::node_state::NodeState>) -> Result<Arc<dyn Kv>, Error> {
    (backend(DEFAULT)?.writer)(store, lake.to_string(), cache_dir, local, node).await
}

/// The catalog's store as a leader opens it: over the view it proved, where it has one, or whole (`writer`).
pub(crate) async fn leader(view: Option<View>, store: crate::store::Store, lake: &str, cache_dir: Option<std::path::PathBuf>, local: bool, node: Arc<crate::node_state::NodeState>) -> Result<Arc<dyn Kv>, Error> {
    match view {
        Some(view) => view.open(store, lake.to_string(), cache_dir, local, node).await,
        None => writer(store, lake, cache_dir, local, node).await,
    }
}

/// The catalog's store as a follower or a reader opens it. `folder`: the lake is a folder (or served from another machine's), where
/// a reader's look at the log costs nothing (`kv::slate::log_reader`).
pub(crate) async fn reader(store: crate::store::Store, streamed: bool, folder: bool, cache_dir: Option<std::path::PathBuf>, poll: std::time::Duration) -> Result<Arc<dyn Kv>, Error> {
    (backend(DEFAULT)?.reader)(store, streamed, folder, cache_dir, poll).await
}

/// Does `text` (an error's words, as a guest reads them in a node's answer) say a writer was fenced out: `FENCED`, or a
/// store's own words (an answer from a node before `FENCED`)?
pub fn says_fenced(text: &str) -> bool { text.contains(FENCED) || STORES.iter().any(|b| text.contains(b.fenced)) }

/// What a fenced writer's error says first, whichever store's (`Error`'s `Display`): the words a guest finds in an answer,
/// where no error's kind survives.
pub(crate) const FENCED: &str = "fenced out by a newer writer";

/// The catalog's ordered key-value store: SlateDB on a node (`kv::slate`), a page's log in the lake's store (`kv::page`).
/// What its block caches hold is what it says it holds (`ledger::Charged`: `/metrics`' `catalog_blocks`).
///
/// A follower sees the leader's commits on the leader's stream, and its store's reader polls the bucket beside it (for
/// what the stream missed, and to let go of what it held inline: `store::FOLLOWER_POLL`), asking only for what the leader
/// says changed (`published`, `heard`). Both are optional: a store that keeps their defaults works as it is, its
/// readers polling on their own; one that overrides them lets an idle follower ask nothing until the leader says
/// something changed. A store that can say when it changed itself (a database's notifications, as Postgres's LISTEN)
/// would answer through the same two methods.
#[async_trait::async_trait]
pub trait Kv: crate::ledger::Charged {
    /// A key's value. `remote`: only what the bucket holds (a writer's memtable left out, as `DurabilityLevel::Remote`; a
    /// store whose every write is in the bucket once it returns reads the same either way).
    async fn get(&self, key: &str, remote: bool) -> Result<Option<Bytes>, Error>;
    /// For a reader whose view leaves the store's log out (`reader`'s `streamed`): its view moves to what the bucket holds now, the log
    /// too, and answers from there until the store's own files say as much. What a node asks for when it can't wait for its leader to
    /// fold the log. Nothing for any other store, whose view has the log, or where the log can't be read so (`log_after`).
    async fn ahead(&self) -> Result<(), Error> { Ok(()) }
    /// From here the view moves on by itself, looking every `every`: true, and it does so from this call on (a task, or the
    /// store's own poll). False: it can't, and a reader asks for each look (`ahead`). The default: a store that moves only when asked.
    fn poll(&self, _every: std::time::Duration) -> bool { false }
    /// The keys in `range`, in order, with their values; `remote` as for `get`.
    async fn scan(&self, range: std::ops::Range<Vec<u8>>, remote: bool) -> Result<BTreeMap<String, Bytes>, Error>;
    /// The keys in `range` as `scan` reads them, for a read of most of the store at once (a node's catalog in memory as
    /// it starts, `Catalog::seed`, and the records kept with its entries, `Catalog::keep_records`): read in large pieces,
    /// several at a time, where `scan` reads a block a request.
    async fn scan_whole(&self, range: std::ops::Range<Vec<u8>>) -> Result<BTreeMap<String, Bytes>, Error> { self.scan(range, false).await }
    /// Does this store take writes (a leader's), or only read (a follower's view of the bucket)?
    fn is_writer(&self) -> bool;
    /// One atomic batch: the puts, then the deletes (a key both put and deleted ends deleted). The returned handle
    /// says when it is durable.
    async fn write(&self, puts: &[(String, Bytes)], deletes: &[String]) -> Result<Arc<dyn Written>, Error>;
    /// Writes what the memtable holds into the bucket. (A store whose every write is in the bucket once it returns, as a
    /// page's log is, folds what it has logged when that is due, or does nothing.)
    async fn checkpoint(&self) -> Result<(), Error>;
    /// What was written goes to the bucket now, not at the store's own pace: something waits for it there (a commit no follower's
    /// copy acknowledges, `Lake::commits`; `Catalog::wait_durable`). A store whose every write is there once it returns has nothing to do.
    fn hurry(&self) {}
    /// The files of a writer's log since its last `checkpoint`, whoever's: what the next to open it replays, one by one (0: a
    /// store whose log no one replays so).
    fn unfolded(&self) -> u64 { 0 }
    /// The log's files a writer put since its last snapshot: what makes a snapshot due (`Catalog::snapshot_due`). 0 for a store
    /// that is no log, or a folder on this machine, where a log is read as cheaply as a snapshot.
    fn unsnapshotted(&self) -> u64 { 0 }
    /// A one-off writer's catalog should be tidied (`compact`) before it lets go: SlateDB's once half the level-0 files a
    /// flush waits at are there (`Catalog::checkpoint_last`). A store without levels never is.
    fn crowded(&self) -> bool { false }
    /// A node follows this leader's commits (its stream was asked for), or will find in its own view what it can't follow without
    /// (new keys: `users::seal_keys`): that view reads the store's manifests only, so a
    /// writer by the log alone opens the store (`tend`, or as it stops). Nothing to do for the others.
    fn followed(&self) {}
    /// Leader, each second: what the store must do for itself. A writer by the log alone opens the store whole once its log
    /// is long or a node follows it (`log_writer`). Nothing to do for the others.
    async fn tend(&self) -> Result<(), Error> { Ok(()) }
    /// A writer that lives for one statement (`pondra sql`): its compactor starts now, and this waits, `cap` at
    /// most, until fewer than `below` level-0 files wait (none of its own runs long enough to start it alone). A store
    /// without levels has nothing to do.
    async fn compact(&self, _below: usize, _cap: std::time::Duration) -> Result<(), Error> { Ok(()) }
    /// Its garbage collector once, now: old WAL, manifests and compacted files that no reader needs. A store that deletes
    /// what it folded as it folds has nothing to do.
    async fn collect(&self) {}
    /// Leader, under the commit turn: the store as it stands, to write as the catalog's snapshot object for commit `c` under term
    /// `term` (`kv::snapshot`), which a reader of one view opens the lake from. Its log's files since are laid over it, so the
    /// object is the catalog at the log's last file then, whatever writes were in flight. What it returns, once the turn is let
    /// go, writes that object, and answers the commit it holds. None: a store without (a page's catalog is its log, read whole already).
    async fn snapshot(&self, _c: u64, _term: u64) -> Result<Option<BoxFuture<'static, Result<u64, Error>>>, Error> { Ok(None) }
    /// Whether what `snapshot` returned may still be running while the store closes, and after: it holds all it writes. False: it
    /// reads the store, and ends before the close.
    fn snapshot_apart(&self) -> bool { false }
    async fn close(&self) -> Result<(), Error>;
    /// A writer: the number of the last file it wrote to its log. Once `close` has returned well, nothing of it comes
    /// after that file (`terms::step_down` tells the next leader so). None: a store without a log of numbered files.
    fn log_end(&self) -> Option<u64> { None }
    /// A writer: the number of the newest form of the store it left in the bucket (SlateDB's newest manifest, its own
    /// or its compactor's), which only grows. The leader's stream tells it to its followers (`Frame::Published`), so their
    /// readers ask the bucket only when it moved (`heard`). None: a store with nothing to tell.
    fn published(&self) -> Option<tokio::sync::watch::Receiver<u64>> { None }
    /// A reader: the leader's stream says the newest form is `at` (`published`), and the reader asks the bucket for none
    /// newer than that; None when the stream is down, and it polls the bucket as before.
    fn heard(&self, _at: Option<u64>) {}
    /// A writer that takes no term (`unled`) gives its own: what a late start (ADR-105) and a one-off writer gate their files by.
    /// None for any other store. (Named as `Viewed::unled`'s, which is the view's, not the store's.)
    fn unled(&self) -> Option<Arc<crate::unled::Unled>> { None }
}

/// One batch's handle: `durable` resolves once the batch is in the bucket.
pub trait Written: Send + Sync {
    fn durable(&self) -> BoxFuture<'_, Result<(), Error>>;
}

/// A store's error. Its words are the source's: `source` is the store's own, and `Display` its words, after `FENCED`
/// when a newer writer fenced this one out, so every log line and every check that greps one still finds them. `closed`
/// is the store saying it was closed (fenced out, or closed under us): a writer that sees it restarts (`store::fatal`). `gone`
/// is a store whose tasks ended with their runtime, unclosed: its node is ending with it, and nothing starts it again.
#[derive(Debug)]
pub struct Error {
    closed: bool,
    fenced: bool,
    gone: bool,
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl Error {
    pub fn new(closed: bool, source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Error { closed, fenced: false, gone: false, source: source.into() }
    }

    /// A newer writer fenced this one out: it is closed, and says so in `FENCED`'s words.
    pub fn fenced(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Error { closed: true, fenced: true, gone: false, source: source.into() }
    }

    /// The runtime the store's tasks ran on ended under it, with no close.
    pub(crate) fn gone(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Error { closed: false, fenced: false, gone: true, source: source.into() }
    }

    /// Whether the bucket itself refused, and didn't say that the object isn't there: no rights, no network.
    pub(crate) fn refused(&self) -> bool {
        self.source.downcast_ref::<object_store::Error>().is_some_and(|e| !matches!(e, object_store::Error::NotFound { .. }))
    }

    /// `read`, where a state that isn't there, or isn't whole, is none: what is left as an error is the bucket's own refusal, which
    /// whoever looks elsewhere would only meet again.
    pub(crate) fn unless_refused<T>(read: Result<Option<T>, Error>) -> Result<Option<T>, Error> {
        match read {
            Err(e) if !e.refused() => Ok(None),
            read => read,
        }
    }

    /// Whether the store's runtime ended under it (`gone`).
    pub fn is_gone(&self) -> bool {
        self.gone
    }

    /// Whether the store was closed: fenced out by a newer writer, or closed under us.
    pub fn closed(&self) -> bool {
        self.closed
    }

    /// Whether a newer writer fenced this one out.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn is_fenced(&self) -> bool {
        self.fenced
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.fenced {
            write!(f, "{FENCED}: ")?;
        }
        std::fmt::Display::fmt(&*self.source, f)
    }
}

// (transparent: an error chain reads as the store's own would, one link for its words and one per source)
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.source()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each store is named once; a lake's catalog opens in one this build has; a fenced writer's error says `FENCED` and
    /// keeps its store's words, and a guest knows either in an answer's text.
    #[test]
    fn the_catalog_stores_are_named_once_and_say_when_a_writer_was_fenced() {
        let mut names: Vec<&str> = STORES.iter().map(|b| b.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), STORES.len(), "two stores of one name");
        assert!(backend(DEFAULT).is_ok() && backend("nope").is_err());
        let e = Error::fenced("detected newer DB client");
        assert!(e.closed() && e.is_fenced());
        assert_eq!(e.to_string(), format!("{FENCED}: detected newer DB client"));
        assert!(says_fenced(&e.to_string()) && says_fenced("a catalog commit failed: detected newer DB client"), "an older node's words too");
        assert!(!says_fenced("closed under us") && !Error::new(true, "closed").is_fenced());
        let page = Error::new(true, page::STORE.fenced);
        assert!(says_fenced(&page.to_string()));
    }
}
