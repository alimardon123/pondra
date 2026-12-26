//! A one-off writer's catalog (ADR-094): a guest that leads for one statement keeps its catalog without opening the
//! store whole, which is about 25 requests, most of them one after another. It reads the state as a reader does
//! (`view`: the newest snapshot and the log after it), and it commits by the log alone: each batch is a log file, which
//! SlateDB writes in a staged database whose own files stay in memory (`Staged`). It may only where the leader before said
//! that the log ends where the view does (`kv::proven`). The store is opened whole once the log has grown long, or a node follows
//! this leader, or a tidy asks for it (`LogWriter::grow`, `tend`), and from then on the whole store answers every call. Whoever writes next finds the log: a
//! writer that opens whole fences the log's next number, as it does any writer's.
use super::{self as slate, Put, Staging};
use crate::kv::snapshot::{self, Name};
use crate::kv::{self, Error, Kv, Written, FENCED};
use crate::ledger::Charged;
use crate::memory_lake::MOVING;
use crate::node_state::NodeState;
use crate::store::Store;
use crate::unled::{Began, Gate, Unled};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What a read finds when the state is let go and the store is not open: a bug of this file, not of the store.
const LET_GO: &str = "the catalog's state is let go, and its store is not open";

/// Every this many of the log's files, a writer on the log opens the whole store (`Kv::crowded`), which folds them in: so a whole open replays
/// a few hundred files at most, read ahead of it (`slate::WholeWal`), and no read lists many more (ADR-113).
pub(crate) const FOLD: u64 = 256;

/// Or once it wrote this many bytes of them: a server's log of big commits is held in memory until then, and replayed after a crash.
const FOLD_BYTES: u64 = 4 << 20;

/// The number of the first WAL file SlateDB writes in the staged database: after the seed (1) and the fence of its open (2).
/// `lake_file` maps it to the lake's first new log file.
const STAGED_FIRST: u64 = 3;

/// What a one-off writer knows of the catalog before it takes the lake (ADR-094, point 1): the state, the log's last file,
/// the bytes of its last commit (`seed`) and the snapshots listed. `view` reads one, `kv::proven` says whether it is the
/// catalog's end, and `open` opens the catalog over it.
struct Seen {
    all: BTreeMap<Vec<u8>, Bytes>,
    last: u64,
    seed: Bytes,
    names: Vec<Name>,
    began: Began,              // before its first request
    term: u64,                 // whoever opens it leads this term (`led`)
    unled: Option<Arc<Unled>>, // or none (`unled`)
}

/// The catalog as a reader of one view sees it: the newest snapshot, with the log after its mark laid over it (or the whole log
/// from its first file, with no snapshot: `snapshot::read`), and the bytes of the log's last commit. None when that can't be had
/// (a gap in the log or too much of it, no commit to seed the staged database with) or the lake has a torn move, which is refused
/// where the store is opened.
/// The caller opens the store whole then. `told` is sent to once both are listed (`kv::view_then`).
async fn view(store: &Store, told: Option<kv::Listed>) -> Option<Seen> {
    let began = Began::now();
    let read = snapshot::read(store, slate::log_files(store, told), |files, mark| {
        let store = store.clone();
        Box::pin(async move {
            // (no commit after the mark: the seed is the mark's own file)
            let go_on = files.go_on(mark);
            let at = async { if go_on { None } else { file_at(&store, mark).await } };
            let (log, at) = tokio::join!(slate::log_after(store.clone(), files, mark, true), at);
            Ok::<_, Error>(log?.map(|log| slate::Log { seed: log.seed.or(at), ..log }))
        })
    }, u64::MAX);
    let (read, unmoved) = tokio::join!(read, unmoved(store));
    let (names, _, all, log) = read.ok()?.filter(|_| unmoved)?;
    Some(Seen { all, last: log.last, seed: log.seed?, names, began, term: 0, unled: None })
}

/// The lake has no torn move's mark (`MOVING`): a move to it that didn't finish leaves one.
async fn unmoved(store: &Store) -> bool { matches!(store.head(&Path::from(MOVING)).await, Err(object_store::Error::NotFound { .. })) }

/// The bytes of WAL file `id`, if it is there and not empty (a writer's fence is empty).
async fn file_at(store: &Store, id: u64) -> Option<Bytes> {
    let bytes = store.get(&slate::wal_path(id)).await.ok()?.bytes().await.ok()?;
    (!bytes.is_empty()).then_some(bytes)
}

impl kv::Viewed for Seen {
    fn last(&self) -> u64 { self.last }

    fn behind(&self) -> u64 { self.last.saturating_sub(newest(&self.names)) }

    fn due(&self) -> bool { folds(self.last, self.last + 1) }

    fn led(&mut self, term: u64) { self.term = term }

    fn unled(&mut self, by: Arc<Unled>) { self.unled = Some(by) }

    fn alone(&self) -> bool {
        // (the members' list is JSON, as the catalog keeps every key: an unreadable one is none of a lone node's)
        self.all.get(b"m".as_slice()).is_none_or(|m| serde_json::from_slice::<Vec<String>>(m).is_ok_and(|members| members.is_empty()))
    }

    fn open(self: Box<Self>, store: Store, lake: String, cache_dir: Option<PathBuf>, local: bool, node: Arc<NodeState>) -> BoxFuture<'static, Result<Arc<dyn Kv>, Error>> {
        Box::pin(async move { open(*self, store, &lake, cache_dir, local, node).await })
    }
}

/// `view`, as the catalog's store gives it (`kv::view`).
pub(super) fn seen(store: Store, told: Option<kv::Listed>) -> BoxFuture<'static, Option<kv::View>> { Box::pin(async move { view(&store, told).await.map(|v| Box::new(v) as kv::View) }) }

/// The mark of the newest of the snapshots `names`: 0 for none.
fn newest(names: &[Name]) -> u64 { names.iter().map(|n| n.mark).max().unwrap_or(0) }

/// Does a log that grows from file `from` to file `to` pass a multiple of `FOLD` (`LogWriter::crowded`)?
fn folds(from: u64, to: u64) -> bool { from / FOLD != to / FOLD }

/// The catalog for a one-off writer over `view` (ADR-094, point 4), which `kv::proven` returned. Its staged database replays the view's seed as its first log file, so its sequence numbers follow the lake's.
async fn open(view: Seen, store: Store, lake: &str, cache_dir: Option<PathBuf>, local: bool, node: Arc<NodeState>) -> Result<Arc<dyn Kv>, Error> { Ok(open_log(view, store, lake, cache_dir, local, node).await? as Arc<dyn Kv>) }

/// `open`, as the concrete log writer (the tests look into its state).
async fn open_log(view: Seen, store: Store, lake: &str, cache_dir: Option<PathBuf>, local: bool, node: Arc<NodeState>) -> Result<Arc<LogWriter>, Error> {
    let Seen { all, last, seed, names, began, term, unled } = view;
    let memory = InMemory::new();
    memory.put(&slate::wal_path(1), seed.into()).await.map_err(|e| Error::new(false, e))?;
    let gate = unled.map_or_else(|| Gate::led(&store, &node, term, last + 1, began), Gate::Unled);
    let staged = Arc::new(Staged { memory, lake: store.clone(), put: Put::after(last), first: last + 1, gate, bytes: AtomicU64::new(0) });
    let snapshotted = newest(&names);
    let db = slate::staged(staged.clone(), lake, &node).await?;
    Ok(Arc::new(LogWriter {
        all: Mutex::new(Some(all)),
        db,
        staged,
        names: Arc::new(Mutex::new(names)),
        mark: last,
        snapshotted: Arc::new(AtomicU64::new(snapshotted)),
        published: Arc::new(tokio::sync::watch::Sender::new(0)),
        followed: AtomicBool::new(false),
        store,
        lake: lake.to_string(),
        cache_dir,
        local,
        node,
        whole: tokio::sync::OnceCell::new(),
        shut: AtomicBool::new(false),
        turn: tokio::sync::Mutex::new(()),
    }))
}

/// The object store a staged database writes to. Its files stay in memory, except log files: a log file with number
/// `STAGED_FIRST + k` is written to the lake as `first + k`, with the same options (so the lake's own create condition is
/// the fence), and `put` counts them. Everything else, lists too, stays in memory.
#[derive(Debug)]
struct Staged {
    memory: InMemory,
    lake: Store,
    put: Put,
    first: u64,
    gate: Gate, // when a log file may go out, and be believed
    bytes: AtomicU64, // the bytes of the log files it put (`FOLD_BYTES`)
}

/// The lake's log file a path of the staged database is, with its number there; None for anything that stays in memory.
fn lake_file(first: u64, at: &Path) -> Option<(Path, u64)> {
    let id = slate::wal_id(at)?;
    (id >= STAGED_FIRST).then(|| {
        let lake = id - STAGED_FIRST + first;
        (slate::wal_path(lake), lake)
    })
}

impl std::fmt::Display for Staged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "a one-off writer's staged catalog over {}", self.lake) }
}

#[async_trait::async_trait]
impl ObjectStore for Staged {
    async fn put_opts(&self, at: &Path, body: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        match lake_file(self.first, at) {
            Some((lake_at, id)) => {
                // (no claim is made any more, so the number may be another's by now: refused as one that is)
                if !self.gate.before_a_file(id).await.map_err(|e| object_store::Error::Generic { store: "catalog", source: e.into() })? {
                    return Err(object_store::Error::AlreadyExists { path: lake_at.to_string(), source: "this writer looked at the lake too long ago".into() });
                }
                self.put.trying(id);
                let (size, name) = (body.content_length() as u64, slate::put_name(&opts));
                let put = slate::put_log(&self.lake, &lake_at, body, opts).await;
                self.gate.after_a_file(id, name, &put).await;
                if put.is_err() {
                    self.put.refused(id); // (an answer lost: the file may be there all the same)
                }
                let put = put?;
                self.put.landed(id);
                self.bytes.fetch_add(size, Relaxed);
                Ok(put)
            }
            None => self.memory.put_opts(at, body, opts).await,
        }
    }

    async fn put_multipart_opts(&self, at: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        match lake_file(self.first, at) {
            // (SlateDB writes a log file whole, in one put)
            Some(_) => Err(object_store::Error::NotSupported { source: "a log file is written whole".into() }),
            None => self.memory.put_multipart_opts(at, opts).await,
        }
    }

    async fn get_opts(&self, at: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        match lake_file(self.first, at) {
            // (past its own files there are none, as its view ends the log: SlateDB looks for the log's end at six of them as it opens. Another writer's
            // file there refuses this one's put, which is what fences it)
            Some((_, id)) if !self.put.tried(id) => Err(object_store::Error::NotFound { path: at.to_string(), source: "past the log's end".into() }),
            Some((lake_at, _)) => {
                let mut got = self.lake.get_opts(&lake_at, opts).await?;
                got.meta.location = at.clone();
                Ok(got)
            }
            None => self.memory.get_opts(at, opts).await,
        }
    }

    fn delete_stream(&self, at: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> {
        let (memory, first) = (self.memory.clone(), self.first);
        at.then(move |located| {
            let memory = memory.clone();
            async move {
                let located = located?;
                // (a log file is never deleted from here: its delete goes nowhere, and the lake keeps it)
                if lake_file(first, &located).is_none() {
                    memory.delete(&located).await?;
                }
                Ok::<Path, object_store::Error>(located)
            }
        })
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> { self.memory.list(prefix) }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> { self.memory.list_with_offset(prefix, offset) }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> { self.memory.list_with_delimiter(prefix).await }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> object_store::Result<()> { self.memory.copy_opts(from, to, opts).await }
}

/// A one-off writer's catalog (`Kv`): its state, which each batch is applied to as it is written, and its staged database.
/// Once `grow` has opened the whole store, `whole` holds it, and every call is answered by it; the state is let go then.
struct LogWriter {
    all: Mutex<Option<BTreeMap<Vec<u8>, Bytes>>>, // the state; None once `whole` holds the store (`grow`)
    db: Staging,
    staged: Arc<Staged>,
    names: Arc<Mutex<Vec<Name>>>, // the snapshots there, by name, as this writer knows them (`snapshot`)
    mark: u64, // the view's last log file
    snapshotted: Arc<AtomicU64>, // the log's last file at the last snapshot written (at first, the newest there: `newest`)
    published: Arc<tokio::sync::watch::Sender<u64>>, // the newest manifest of the store; the whole store tells it too once it opens
    followed: AtomicBool, // a node follows this leader's commits (`followed`): the store opens at the next `tend`
    store: Store,
    lake: String,
    cache_dir: Option<PathBuf>,
    local: bool,
    node: Arc<NodeState>,
    whole: tokio::sync::OnceCell<Arc<dyn Kv>>,
    shut: AtomicBool, // `grow` closed the staged database: from then on only the whole store writes
    turn: tokio::sync::Mutex<()>, // held by each write, by `grow`, and by `close`: the store is changed by one at a time
}

impl LogWriter {
    /// A read that is `remote` first makes what was written durable: the staged WAL is flushed, which puts it in the lake
    /// (`Kv::get`). Under the turn, so `grow` doesn't close the staged database meanwhile. Nothing to do once the whole
    /// store is there.
    async fn settle(&self, remote: bool) -> Result<(), Error> {
        if remote {
            let _turn = self.turn.lock().await;
            self.settle_held().await?;
        }
        Ok(())
    }

    /// `settle`, by whoever holds the turn.
    async fn settle_held(&self) -> Result<(), Error> {
        match self.whole.get() {
            Some(_) => {}
            None if self.shut.load(Relaxed) => drop(self.grow_held().await?),
            None => self.db.flush().await?,
        }
        Ok(())
    }

    /// The whole store, once `grow` has opened it. A read finds no state only once the state is let go, which is after that.
    fn grown(&self) -> Result<&Arc<dyn Kv>, Error> { self.whole.get().ok_or_else(|| Error::new(false, LET_GO)) }

    /// The whole store, opened as a leader opens it (`kv::slate::Writer::open_telling`), once: what was written is flushed
    /// (whoever waits for it hears), the staged database closed, and the lake's own open replays the log this writer wrote.
    /// Its fence must be the log's next file: another writer's there means that this one was passed while it slept, and what
    /// its catalog holds in memory is not the lake's any more, so a commit made from it would take another's numbers. It is
    /// fenced out then: asked before the open too, which would shut that writer out. An error leaves none set, and is
    /// returned: the next call that needs the store tries again. The store is set before the state is let go, so a read that
    /// finds no state finds the store.
    async fn grow(&self) -> Result<&Arc<dyn Kv>, Error> {
        if let Some(whole) = self.whole.get() {
            return Ok(whole);
        }
        let _turn = self.turn.lock().await;
        self.grow_held().await
    }

    /// `grow`, for a caller that holds the turn.
    async fn grow_held(&self) -> Result<&Arc<dyn Kv>, Error> {
        let whole = self
            .whole
            .get_or_try_init(|| async {
                // (a flush that `hurry` started may still run while this closes the staged database: it finds the database
                // closed and its error is dropped. No write can be in it meanwhile, as every write holds the turn, and this
                // flush has what was written before.)
                if !self.shut.load(Relaxed) {
                    self.db.flush().await?;
                }
                // (a writer that lives claims its term before the store it opens whole writes its manifest: only a leader may)
                if !self.staged.gate.opens(self.staged.put.last() + 1).await.map_err(|e| Error::new(false, e))? {
                    return Err(Error::new(false, "this writer claims no term from here: the store can't be opened whole"));
                }
                if !self.shut.load(Relaxed) {
                    self.shut.store(true, Relaxed); // (closed or closing from here: a write that finds no store opens it)
                    self.db.close().await?;
                }
                let next = self.staged.put.last() + 1;
                let passed = || Error::fenced(FENCED);
                match self.store.head(&slate::wal_path(next)).await {
                    Err(object_store::Error::NotFound { .. }) => {}
                    Ok(_) => return Err(passed()),
                    Err(e) => return Err(Error::new(false, e)),
                }
                // (the store tells the same sender this writer gave out, so a receiver of `published` hears its manifests)
                let whole: Arc<dyn Kv> = Arc::new(slate::Writer::open_telling(self.store.clone(), &self.lake, self.cache_dir.clone(), self.local, self.node.clone(), self.published.clone()).await?);
                if whole.log_end() != Some(next) {
                    let _ = whole.close().await;
                    return Err(passed());
                }
                Ok(whole)
            })
            .await?;
        // (no await between the store's being set and the state's going: a read that still finds the state reads it as it was)
        *self.all.lock().unwrap() = None;
        Ok(whole)
    }
}

#[async_trait::async_trait]
impl Kv for LogWriter {
    // (a read locks the state first and answers from it if it is there, and asks the store only once it is let go: `grow`
    // sets the store before it lets the state go, so one of the two always has what a read asks for)
    async fn get(&self, key: &str, remote: bool) -> Result<Option<Bytes>, Error> {
        self.settle(remote).await?;
        let found = self.all.lock().unwrap().as_ref().map(|all| all.get(key.as_bytes()).cloned());
        match found {
            Some(value) => Ok(value),
            None => self.grown()?.get(key, remote).await,
        }
    }

    async fn scan(&self, range: std::ops::Range<Vec<u8>>, remote: bool) -> Result<BTreeMap<String, Bytes>, Error> {
        self.settle(remote).await?;
        let found = self.all.lock().unwrap().as_ref().map(|all| snapshot::scan_in(all, range.clone()));
        match found {
            Some(found) => Ok(found),
            None => self.grown()?.scan(range, remote).await,
        }
    }

    async fn scan_whole(&self, range: std::ops::Range<Vec<u8>>) -> Result<BTreeMap<String, Bytes>, Error> {
        // (the values are copied: the node keeps what this reads for its life, and a slice of a value would keep the whole
        // body of the snapshot it was cut from)
        let found: Option<BTreeMap<String, Bytes>> = self.all.lock().unwrap().as_ref().map(|all| snapshot::scan_in(all, range.clone()).into_iter().map(|(k, v)| (k, Bytes::copy_from_slice(&v))).collect());
        match found {
            Some(found) => Ok(found),
            None => self.grown()?.scan_whole(range).await,
        }
    }

    fn is_writer(&self) -> bool { true }

    fn unled(&self) -> Option<Arc<Unled>> { self.staged.gate.unled().cloned() }

    async fn write(&self, puts: &[(String, Bytes)], deletes: &[String]) -> Result<Arc<dyn Written>, Error> {
        let _turn = self.turn.lock().await;
        if self.shut.load(Relaxed) {
            return self.grow_held().await?.write(puts, deletes).await;
        }
        // (the batch goes to the staged database first; the state takes it once the database has it)
        let handle = self.db.write(puts, deletes).await?;
        {
            // (the state is let go only under the turn, once the store is set: it is here while this write holds the turn)
            let mut state = self.all.lock().unwrap();
            let all = state.as_mut().ok_or_else(|| Error::new(false, LET_GO))?;
            for (k, v) in puts {
                all.insert(k.as_bytes().to_vec(), v.clone());
            }
            for k in deletes {
                all.remove(k.as_bytes());
            }
        }
        let handle: Arc<dyn Written> = Arc::new(handle);
        Ok(handle)
    }

    async fn checkpoint(&self) -> Result<(), Error> {
        // (nothing to do: the log holds every commit, so there is nothing to write to the store)
        match self.whole.get() {
            Some(whole) => whole.checkpoint().await,
            None => Ok(()),
        }
    }

    /// What was written goes to the lake now: by the whole store once it is open, else by the staged database's WAL, which
    /// is written only when asked (`slate::staged`). Not once `grow_held` has closed the staged database (`shut`): the store
    /// that replaces it takes what is written.
    fn hurry(&self) {
        if let Some(whole) = self.whole.get() {
            return whole.hurry();
        }
        if !self.shut.load(Relaxed) {
            self.db.hurry(&self.node);
        }
    }

    fn unfolded(&self) -> u64 { self.whole.get().map_or(0, |whole| whole.unfolded()) }

    fn crowded(&self) -> bool {
        match self.whole.get() {
            Some(whole) => whole.crowded(),
            // (or a node follows, and no `tend` came before this one stops: its view reads the store, not the log)
            None => folds(self.mark, self.staged.put.last()) || self.staged.bytes.load(Relaxed) >= FOLD_BYTES || self.followed.load(Relaxed),
        }
    }

    fn followed(&self) { self.followed.store(true, Relaxed) }

    async fn tend(&self) -> Result<(), Error> {
        // (the store opens once the log is long, or a node follows: its manifest then holds the log, which a follower's view
        // reads, and the store's own writes take over from here)
        if self.whole.get().is_some() || !self.crowded() {
            return Ok(());
        }
        self.grow().await?.checkpoint().await
    }

    fn published(&self) -> Option<tokio::sync::watch::Receiver<u64>> { Some(self.published.subscribe()) }

    async fn compact(&self, below: usize, cap: Duration) -> Result<(), Error> { self.grow().await?.compact(below, cap).await }

    async fn collect(&self) {
        // (a store that can't be opened has nothing to collect: the next tidy asks again)
        if let Ok(whole) = self.grow().await {
            whole.collect().await;
        }
    }

    async fn snapshot(&self, c: u64, term: u64) -> Result<Option<BoxFuture<'static, Result<u64, Error>>>, Error> {
        if let Some(whole) = self.whole.get() {
            return whole.snapshot(c, term).await;
        }
        // (the turn is held from the flush to the copy: what was written is in the lake first, so a snapshot never holds a commit that
        // the log doesn't, and `grow` can't let the state go meanwhile)
        let _turn = self.turn.lock().await;
        self.settle_held().await?;
        if let Some(whole) = self.whole.get() {
            return whole.snapshot(c, term).await;
        }
        let mark = self.staged.put.last();
        if mark == self.snapshotted.load(Relaxed) {
            return Ok(None);
        }
        let all: BTreeMap<Vec<u8>, Bytes> = self.all.lock().unwrap().clone().ok_or_else(|| Error::new(false, LET_GO))?;
        let held = c.max(slate::commit_of(all.get(b"c".as_slice()).cloned())?);
        let (store, names, snapshotted) = (self.store.clone(), self.names.clone(), self.snapshotted.clone());
        Ok(Some(Box::pin(async move {
            // (the names change only once the object is written, to those that stay: `snapshot::write` lets the rest go)
            let known = names.lock().unwrap().clone();
            let name = Name { mark, c: held, term };
            snapshot::write(&store, name, all, Some(known.clone())).await?;
            *names.lock().unwrap() = snapshot::kept(known, name);
            snapshotted.store(mark, Relaxed);
            Ok::<u64, Error>(held)
        })))
    }

    fn unsnapshotted(&self) -> u64 {
        match self.whole.get() {
            Some(whole) => whole.unsnapshotted(),
            None if self.local => 0,
            None => self.staged.put.last().saturating_sub(self.snapshotted.load(Relaxed)),
        }
    }

    fn snapshot_apart(&self) -> bool { self.whole.get().is_none() } // (its state copied)

    async fn close(&self) -> Result<(), Error> {
        let _turn = self.turn.lock().await;
        match self.whole.get() {
            Some(whole) => whole.close().await,
            None => self.db.close().await,
        }
    }

    fn log_end(&self) -> Option<u64> { self.whole.get().map_or_else(|| self.staged.put.end(), |whole| whole.log_end()) }
}

impl Charged for LogWriter {
    fn held(&self) -> usize {
        // (the state first, as a read does: once it is let go the store holds it, and the store counts it)
        let state = self.all.lock().unwrap().as_ref().map(|all| all.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>());
        match state {
            Some(n) => n,
            None => self.whole.get().map_or(0, |whole| whole.held()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn view(store: &Store) -> Option<Seen> { super::view(store, None).await }
    use crate::terms;

    /// A lake whose catalog a leader wrote: `keys` committed, snapshotted at the log's last file, and closed.
    async fn leader(store: &Store, keys: &[(&str, &str)]) -> anyhow::Result<slate::Writer> {
        let w = slate::Writer::open(store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        w.write(&puts(keys), &[]).await?.durable().await?;
        if let Some(done) = w.snapshot(1, 1).await? {
            done.await?;
        }
        w.close().await?;
        Ok(w)
    }

    /// The numbers of the lake's log files, in order.
    async fn log(store: &Store) -> Vec<u64> {
        let mut ids: Vec<u64> = store.list(Some(&Path::from(slate::WAL))).map(|m| slate::wal_id(&m.unwrap().location).unwrap()).collect().await;
        ids.sort_unstable();
        ids
    }

    fn puts(pairs: &[(&str, &str)]) -> Vec<(String, Bytes)> { pairs.iter().map(|(k, v)| (k.to_string(), Bytes::from(v.to_string()))).collect() }

    fn model(pairs: &[(&str, &str)]) -> BTreeMap<Vec<u8>, Bytes> { pairs.iter().map(|(k, v)| (k.as_bytes().to_vec(), Bytes::from(v.to_string()))).collect() }

    /// A write's durability, asked as a commit's wait asks it: the bucket is told to take what is written first (`Kv::hurry`),
    /// since a staged database writes its WAL only when asked.
    async fn durable_now(kv: &dyn Kv, write: Arc<dyn Written>) -> Result<(), Error> {
        kv.hurry();
        write.durable().await
    }

    /// The whole of `kv`, as a scan of all of it reads it, is `want`.
    async fn assert_model(kv: &dyn Kv, want: &BTreeMap<Vec<u8>, Bytes>) -> anyhow::Result<()> {
        let got: BTreeMap<Vec<u8>, Bytes> = kv.scan_whole(b"".to_vec()..vec![0xff]).await?.into_iter().map(|(k, v)| (k.into_bytes(), v)).collect();
        assert_eq!(&got, want);
        Ok(())
    }

    /// A one-off writer writes a put, a change and a delete, each durable before the next, and its reads equal the model.
    /// Closed, it snapshots; a second one over the new view writes on; a whole writer then reads what they wrote, and a
    /// view of the store (the snapshot and the log after it) holds the same.
    #[tokio::test]
    async fn a_one_off_writer_commits_by_the_log_and_reads_what_a_model_holds() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        let end = leader(&store, &[("a", "1"), ("b", "2")]).await?.log_end().expect("a leader's log ends at a file");
        let v = view(&store).await.expect("a view of a leader's catalog");
        let kv = open(v, store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        let mut want = model(&[("a", "1"), ("b", "2")]);
        assert_model(&*kv, &want).await?;
        durable_now(&*kv, kv.write(&puts(&[("c", "3")]), &[]).await?).await?;
        want.insert(b"c".to_vec(), Bytes::from_static(b"3"));
        assert_model(&*kv, &want).await?;
        durable_now(&*kv, kv.write(&puts(&[("a", "9"), ("d", "4")]), &[]).await?).await?;
        want.insert(b"a".to_vec(), Bytes::from_static(b"9"));
        want.insert(b"d".to_vec(), Bytes::from_static(b"4"));
        assert_model(&*kv, &want).await?;
        durable_now(&*kv, kv.write(&[], &["b".to_string()]).await?).await?;
        want.remove(&b"b"[..]);
        assert_model(&*kv, &want).await?;
        assert_eq!(kv.get("a", true).await?, Some(Bytes::from_static(b"9")));
        assert_eq!(kv.get("b", false).await?, None);
        let done = kv.snapshot(2, 2).await?.expect("a snapshot, the writer wrote");
        done.await?;
        kv.close().await?;
        // (three writes, three files, each the log's next: neither the staged store's own fence nor a gap is in the lake's log)
        assert_eq!(log(&store).await, (1..=end + 3).collect::<Vec<_>>());
        assert_eq!(kv.log_end(), Some(end + 3));

        let v = view(&store).await.expect("a view after the snapshot");
        assert_eq!(v.all, want, "the snapshot and the log after it hold the model");
        let kv = open(v, store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        durable_now(&*kv, kv.write(&puts(&[("e", "5")]), &[]).await?).await?;
        want.insert(b"e".to_vec(), Bytes::from_static(b"5"));
        assert_model(&*kv, &want).await?;
        kv.close().await?;

        let whole = slate::Writer::open(store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        assert_model(&whole, &want).await?;
        whole.close().await?;
        let v = view(&store).await.expect("a view after the whole writer closed");
        assert_eq!(v.all, want, "a reader's view agrees with the whole store");
        Ok(())
    }

    /// A compaction opens the whole store, and what is written after it goes there, with the model intact.
    #[tokio::test]
    async fn a_compaction_changes_to_the_whole_store_and_later_writes_go_on() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "1")]).await?;
        let kv = open(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        let mut want = model(&[("a", "1")]);
        durable_now(&*kv, kv.write(&puts(&[("b", "2")]), &[]).await?).await?;
        want.insert(b"b".to_vec(), Bytes::from_static(b"2"));
        kv.compact(1000, Duration::from_millis(100)).await?;
        assert_model(&*kv, &want).await?;
        durable_now(&*kv, kv.write(&puts(&[("c", "3")]), &[]).await?).await?;
        want.insert(b"c".to_vec(), Bytes::from_static(b"3"));
        assert_model(&*kv, &want).await?;
        kv.close().await?;
        Ok(())
    }

    /// A file of the lake's log put after the view's last, behind the writer's back, fences its next write: the write is
    /// refused as a closed store (a newer writer's), not taken.
    #[tokio::test]
    async fn a_log_file_put_behind_the_writers_back_fences_its_next_write() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "1")]).await?;
        let v = view(&store).await.expect("a view");
        let next = v.last + 1;
        store.put(&slate::wal_path(next), PutPayload::from_static(b"a newer writer's")).await?;
        let kv = open(v, store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        let refused = tokio::time::timeout(Duration::from_secs(10), async { durable_now(&*kv, kv.write(&puts(&[("b", "2")]), &[]).await?).await }).await.expect("an answer, not a wait");
        let e = refused.expect_err("fenced out of the lake's next log file");
        assert!(e.closed(), "{e}");
        Ok(())
    }

    /// A newer writer's file takes the next number before two writes of one statement go out. Neither is in the lake, whichever way the
    /// staged database puts them in files: both are refused, and the lake has no file after the taken one.
    #[tokio::test]
    async fn two_commits_over_a_taken_number_leave_nothing() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "1")]).await?;
        let v = view(&store).await.expect("a view");
        let last = v.last;
        let kv = open(v, store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        store.put(&slate::wal_path(last + 1), PutPayload::from_static(b"a newer writer's")).await?;
        let first = kv.write(&puts(&[("b", "2")]), &[]).await?;
        let second = kv.write(&puts(&[("c", "3")]), &[]).await; // (refused at once where the first one's file went out meanwhile)
        let refused = tokio::time::timeout(Duration::from_secs(10), durable_now(&*kv, first)).await.expect("an answer, not a wait");
        let e = refused.expect_err("the statement's first commit is refused");
        assert!(e.closed(), "{e}");
        if let Ok(second) = second {
            let also = tokio::time::timeout(Duration::from_secs(10), durable_now(&*kv, second)).await.expect("an answer, not a wait");
            assert!(also.is_err(), "and its second");
        }
        let ids = log(&store).await;
        assert!(!ids.contains(&(last + 2)), "no file after the taken one: {ids:?}");
        assert_eq!(ids.last(), Some(&(last + 1)), "the newer writer's file is the last: {ids:?}");
        Ok(())
    }

    /// A writer that slept while another opened the store whole and wrote is fenced out when it would open it itself: what it
    /// holds is old, and the other goes on, its commits as they were.
    #[tokio::test]
    async fn a_writer_that_was_passed_opens_no_store() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "1")]).await?;
        let kv = open(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        let other = slate::Writer::open(store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        other.write(&puts(&[("b", "2")]), &[]).await?.durable().await?;
        let e = kv.compact(8, Duration::from_millis(100)).await.expect_err("it was passed");
        assert!(e.is_fenced(), "{e}");
        assert!(kv.write(&puts(&[("b", "mine")]), &[]).await.is_err(), "nor does it write on");
        other.write(&puts(&[("c", "3")]), &[]).await?.durable().await?;
        assert_model(&other, &model(&[("a", "1"), ("b", "2"), ("c", "3")])).await?;
        other.close().await?;
        Ok(())
    }

    /// A log file whose answer is lost may be there: the writer can't say where its log ends, until a later one is in.
    #[test]
    fn a_log_whose_last_answer_is_lost_has_no_end() {
        let put = Put::after(7);
        assert_eq!(put.end(), Some(7));
        put.trying(8);
        assert_eq!((put.last(), put.end()), (7, None));
        put.trying(9);
        put.landed(9);
        assert_eq!((put.last(), put.end()), (9, Some(9)));
        assert_eq!(Put::default().end(), None, "nothing written");
    }

    /// A view is gone on from only where the leader before said its log ends: not when it said nothing (killed, or an older
    /// release's empty file), nor when it says another file; a view read before its last commit is read again.
    #[tokio::test]
    async fn a_view_is_gone_on_from_only_where_the_leader_before_says_its_log_ends() -> anyhow::Result<()> {
        let (store, claims): (Store, _) = (Arc::new(InMemory::new()), NodeState::unhosted());
        let w = leader(&store, &[("a", "1")]).await?;
        let end = w.log_end().expect("a leader's log ends at a file");
        let read = || async { Some(kv::view(&store).await.expect("a view")) };
        assert_eq!(terms::log_left_at(&store, 4).await, None, "the leader of term 4 didn't say");
        assert!(kv::proven(read().await, None, &store).await.is_none());
        terms::step_down(&store, 4, &claims.claims, None).await;
        assert!(terms::stepped_down(&store, 4).await);
        assert_eq!(terms::log_left_at(&store, 4).await, None, "gone, with no word of its log");
        terms::step_down(&store, 5, &claims.claims, Some(end)).await;
        let left = terms::log_left_at(&store, 5).await;
        assert_eq!(left, Some(end));
        assert_eq!(kv::proven(read().await, left, &store).await.expect("it ends there").last(), end);
        assert!(kv::proven(read().await, Some(end + 1), &store).await.is_none(), "a commit we can't see");
        // (another writer's commit lands after our look)
        let (early, kv) = (read().await, open(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?);
        durable_now(&*kv, kv.write(&puts(&[("b", "2")]), &[]).await?).await?;
        kv.close().await?;
        assert_eq!(kv.log_end(), Some(end + 1), "its one file is the log's next");
        let again = kv::proven(early, kv.log_end(), &store).await.expect("read again");
        assert_eq!((Some(again.last()), view(&store).await.expect("a view").all), (kv.log_end(), model(&[("a", "1"), ("b", "2")])));
        Ok(())
    }

    /// A writer that leads a term and looked at the lake long ago sends its first file only while nobody led since: a leader since may
    /// have folded and deleted a one-off writer's file of that number, and the store then never looks for one there again.
    #[tokio::test]
    async fn a_first_file_long_after_the_look_goes_out_only_where_nobody_led_since() -> anyhow::Result<()> {
        for led_since in [false, true] {
            let store: Store = Arc::new(InMemory::new());
            leader(&store, &[("a", "1")]).await?;
            let seen = Seen { term: 1, began: Began::ago(Duration::from_secs(90)), ..view(&store).await.expect("a view") };
            let next = slate::wal_path(seen.last + 1);
            for term in 1..=1 + led_since as u64 {
                store.put(&Path::from(format!("cluster/term/{term:020}")), PutPayload::new()).await?;
            }
            let kv = open_log(seen, store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
            let wrote = async { durable_now(&*kv, kv.write(&puts(&[("b", "2")]), &[]).await?).await };
            let wrote = tokio::time::timeout(Duration::from_secs(20), wrote).await.expect("answered, or refused");
            assert_eq!((wrote.is_ok(), store.head(&next).await.is_ok()), (!led_since, !led_since), "led since: {led_since}");
        }
        Ok(())
    }

    /// A store whose listing of the snapshots takes a while longer, and says when it has answered.
    #[derive(Debug)]
    struct SlowNames(InMemory, Arc<AtomicBool>);

    impl std::fmt::Display for SlowNames {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "a store slow to list the snapshots") }
    }

    #[async_trait::async_trait]
    impl ObjectStore for SlowNames {
        async fn put_opts(&self, at: &Path, body: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> { self.0.put_opts(at, body, opts).await }
        async fn put_multipart_opts(&self, at: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> { self.0.put_multipart_opts(at, opts).await }
        async fn get_opts(&self, at: &Path, opts: GetOptions) -> object_store::Result<GetResult> { self.0.get_opts(at, opts).await }
        fn delete_stream(&self, at: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> { self.0.delete_stream(at) }
        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            let (found, said) = (self.0.list(prefix), self.1.clone());
            match prefix.is_some_and(|p| p.as_ref().starts_with("catalog/snapshot")) {
                true => futures::stream::once(async move {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    said.store(true, Relaxed);
                    found
                })
                .flatten()
                .boxed(),
                false => found,
            }
        }
        fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> { self.0.list_with_offset(prefix, offset) }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> { self.0.list_with_delimiter(prefix).await }
        async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> object_store::Result<()> { self.0.copy_opts(from, to, opts).await }
    }

    /// What is asked once a view's files are listed (is the next term still free?) is asked once the snapshots are listed too: one
    /// listed later than the log may hold what a leader wrote since, and the view would then end in that leader's log.
    #[tokio::test]
    async fn what_is_asked_after_the_look_is_asked_after_both_listings() -> anyhow::Result<()> {
        let listed = Arc::new(AtomicBool::new(false));
        let store: Store = Arc::new(SlowNames(InMemory::new(), listed.clone()));
        leader(&store, &[("a", "1")]).await?;
        listed.store(false, Relaxed);
        let (view, then) = kv::view_then(&store, async { listed.load(Relaxed) }).await;
        assert_eq!((view.is_some(), then), (true, Some(true)));
        Ok(())
    }

    /// A leader that was cut off without a word and comes back finds its next number taken by the empty file of the writer
    /// that opened the store whole after it, however long it slept: the collector never takes that file.
    #[tokio::test]
    async fn the_collector_keeps_every_fence() {
        for local in [false, true] {
            assert!(slate::collector(local).wal_fence_options.is_none());
        }
    }

    /// A followed log writer opens the store at the next `tend`, not before. Its manifest then holds what it wrote (a reader
    /// that skips the log reads it), and a receiver of `published` taken before the open hears the store's manifest.
    #[tokio::test]
    async fn a_followed_log_writer_opens_the_store_at_the_next_tend() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "1")]).await?;
        let kv = open_log(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        let mut published = kv.published().expect("a log writer tells its store's manifests");
        assert_eq!(*published.borrow(), 0, "no word yet: a follower polls the bucket");
        let mut want = model(&[("a", "1")]);
        kv.followed();
        durable_now(&*kv, kv.write(&puts(&[("b", "2")]), &[]).await?).await?;
        want.insert(b"b".to_vec(), Bytes::from_static(b"2"));
        assert!(kv.whole.get().is_none(), "not opened before the tend");
        // (a write during the tend lands once, whichever side of the open it is on)
        let beside = puts(&[("d", "4")]);
        let (tended, during) = tokio::join!(kv.tend(), kv.write(&beside, &[]));
        tended?;
        durable_now(&*kv, during?).await?;
        want.insert(b"d".to_vec(), Bytes::from_static(b"4"));
        assert!(kv.whole.get().is_some(), "a followed writer opens the store at the tend");
        published.changed().await?;
        assert!(*published.borrow_and_update() > 0, "the store's manifest, told to the receiver taken before");
        let r = slate::Reader::open(store.clone(), true, None, Duration::from_secs(1)).await?;
        assert_eq!(r.get("b", false).await?, Some(Bytes::from_static(b"2")), "the newest manifest holds what was written before the open");
        r.close().await?;
        durable_now(&*kv, kv.write(&puts(&[("c", "3")]), &[]).await?).await?;
        want.insert(b"c".to_vec(), Bytes::from_static(b"3"));
        assert_model(&*kv, &want).await?;
        kv.close().await?;
        let whole = slate::Writer::open(store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        assert_model(&whole, &want).await?;
        whole.close().await?;
        Ok(())
    }

    /// Such a view moves ahead to a log of more files than one statement's reader takes too: nodes killed over and over leave one
    /// with no snapshot, and a follower started beside its leader waited 10 s for the leader's flush (CI's `extensions`, 12-26).
    #[tokio::test]
    async fn a_view_that_skips_the_log_moves_ahead_to_a_long_one() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        let w = slate::Writer::open(store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        for c in 1..=slate::LOG_FILES + 10 {
            w.write(&puts(&[("c", &c.to_string())]), &[]).await?;
            w.db.flush_with_options(slatedb::config::FlushOptions { flush_type: slatedb::config::FlushType::Wal }).await?; // (a file each, now)
        }
        assert!(crate::kv::snapshot::opened(&store, false, None).await?.is_none(), "more than one statement's reader takes");
        let r = slate::Reader::open(store.clone(), true, None, Duration::from_secs(60)).await?;
        assert_eq!(r.get("c", false).await?, None, "the store's manifest doesn't have it");
        r.ahead().await?;
        assert_eq!(r.get("c", false).await?, Some(Bytes::from((slate::LOG_FILES + 10).to_string())), "the log's last commit");
        Ok(())
    }

    /// What a writer on the log wrote is not in a view that skips the log. Such a view moves ahead to it (`Kv::ahead`), answers every read from
    /// there, and goes on from the store once the store has as much. A writer that stops with a follower it never opened the store for opens it then.
    #[tokio::test]
    async fn a_view_that_skips_the_log_moves_ahead_to_it() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "1")]).await?;
        let kv = open_log(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        durable_now(&*kv, kv.write(&puts(&[("c", "7"), ("key", "made")]), &[]).await?).await?;
        kv.tend().await?;
        kv.checkpoint().await?;
        assert!(kv.whole.get().is_none(), "on the log alone");
        let r = slate::Reader::open(store.clone(), true, None, Duration::from_millis(20)).await?;
        assert_eq!(r.get("key", false).await?, None, "the store's manifest doesn't have it");
        r.ahead().await?;
        assert_eq!(r.get("key", false).await?, Some(Bytes::from_static(b"made")), "the log does");
        let all = kv.scan_whole(b"".to_vec()..vec![0xff]).await?;
        assert_eq!((r.scan_whole(b"".to_vec()..vec![0xff]).await?, r.scan(b"".to_vec()..vec![0xff], false).await?), (all.clone(), all), "every read is of one view");
        assert!(!kv.crowded(), "nothing to fold");
        kv.followed();
        assert!(kv.crowded(), "a follower's view reads the store: folded by the next `tend`, or as this writer stops");
        durable_now(&*kv, kv.write(&puts(&[("c", "8"), ("key", "again")]), &[]).await?).await?;
        assert_eq!(r.get("key", false).await?, Some(Bytes::from_static(b"made")), "the view stays where it moved to");
        kv.tend().await?;
        for _ in 0..200 {
            if r.ahead.lock().unwrap().is_none() {
                break;
            }
            let key = r.get("key", false).await?;
            assert!(key.as_deref() == Some(b"made") || key.as_deref() == Some(b"again"), "never back: {key:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!((r.get("key", false).await?, r.ahead.lock().unwrap().is_none()), (Some(Bytes::from_static(b"again")), true), "the store has it all now");
        r.close().await?;
        kv.close().await?;
        Ok(())
    }

    /// Reads and scans that run while the store opens find what is there: the state answers until it is let go, and the
    /// store after.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reads_that_race_the_store_s_opening_always_find_the_keys() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "1")]).await?;
        let kv = open_log(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        durable_now(&*kv, kv.write(&puts(&[("b", "2")]), &[]).await?).await?;
        kv.followed();
        let stop = Arc::new(AtomicBool::new(false));
        let reads = {
            let (kv, stop) = (kv.clone(), stop.clone());
            tokio::spawn(async move {
                let mut n = 0u64;
                while !stop.load(Relaxed) {
                    assert_eq!(kv.get("b", false).await.expect("a read"), Some(Bytes::from_static(b"2")), "a read while the store opens");
                    let all = kv.scan_whole(b"".to_vec()..vec![0xff]).await.expect("a scan");
                    assert!(all.contains_key("a") && all.contains_key("b"), "a scan while the store opens: {all:?}");
                    n += 1;
                    tokio::task::yield_now().await;
                }
                n
            })
        };
        kv.tend().await?;
        stop.store(true, Relaxed);
        assert!(reads.await? > 0, "the reads ran");
        assert!(kv.whole.get().is_some(), "the store is open");
        kv.close().await?;
        Ok(())
    }

    /// Snapshots in turn, with a write between each, keep the newest two and let the older go, with no listing: the bucket
    /// holds two of them, and the newest with the log after it holds the model. With no write since, none is written.
    #[tokio::test]
    async fn three_snapshots_in_turn_keep_the_newest_two() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "1")]).await?;
        let kv = open_log(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        let mut want = model(&[("a", "1")]);
        for (i, key) in ["b", "e", "d"].into_iter().enumerate() { // (not "c": the commit's own record, a number)
            durable_now(&*kv, kv.write(&puts(&[(key, "v")]), &[]).await?).await?;
            want.insert(key.as_bytes().to_vec(), Bytes::from_static(b"v"));
            let done = kv.snapshot(10 + i as u64, 1).await?.expect("a snapshot, for a write since the last");
            done.await?;
        }
        let dir = Path::from(snapshot::DIR);
        let kept: Vec<Path> = store.list(Some(&dir)).map(|m| m.unwrap().location).collect().await;
        assert_eq!(kept.len(), 2, "the newest two: {kept:?}");
        assert_eq!(view(&store).await.expect("a view").all, want, "the newest snapshot and the log after it hold the model");
        assert!(kv.snapshot(13, 1).await?.is_none(), "nothing written since the last snapshot");
        kv.close().await?;
        Ok(())
    }

    /// A log writer with a `tend` after each of `FOLD + 40` writes opens the store at the tend after the write that passes the
    /// first multiple of `FOLD` past its view's last file, and the model holds over all of them.
    #[tokio::test]
    async fn a_log_writer_opens_the_store_once_its_log_passes_its_fold() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "0")]).await?;
        let kv = open_log(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        let start = kv.mark;
        assert!(start < FOLD, "the leader's log is short: {start}");
        let at = (start / FOLD + 1) * FOLD;
        let mut want = model(&[("a", "0")]);
        let mut opened = None;
        for i in 0..FOLD + 40 {
            let key = format!("k{i:03}");
            durable_now(&*kv, kv.write(&puts(&[(key.as_str(), "v")]), &[]).await?).await?;
            want.insert(key.into_bytes(), Bytes::from_static(b"v"));
            let before = kv.whole.get().is_none();
            kv.tend().await?;
            if before && kv.whole.get().is_some() {
                opened = Some(kv.staged.put.last());
            }
        }
        assert_eq!(opened, Some(at), "the store opens at the tend after the write that passes the multiple");
        assert_model(&*kv, &want).await?;
        kv.close().await?;
        let whole = slate::Writer::open(store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        assert_model(&whole, &want).await?;
        whole.close().await?;
        Ok(())
    }

    /// A log writer's files add up to `FOLD_BYTES` too: five commits of a megabyte each, none of them compressible, and a `tend`
    /// after each. The store opens at the tend after the fourth, the first commit that takes the files it put to `FOLD_BYTES`.
    #[tokio::test]
    async fn a_log_writer_folds_by_its_bytes_too() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        leader(&store, &[("a", "0")]).await?;
        let kv = open_log(view(&store).await.expect("a view"), store.clone(), "memory://t", None, false, NodeState::unhosted()).await?;
        let mut want = model(&[("a", "0")]);
        let mut opened = None;
        for i in 0..5u64 {
            let value = slate::tests::noise(i, 1 << 20);
            want.insert(format!("big{i}").into_bytes(), value.clone());
            durable_now(&*kv, kv.write(&[(format!("big{i}"), value)], &[]).await?).await?;
            let before = kv.whole.get().is_none();
            kv.tend().await?;
            if before && kv.whole.get().is_some() {
                opened = Some(i);
            }
        }
        assert_eq!(opened, Some(3), "the store opens at the tend after the fourth commit");
        assert_model(&*kv, &want).await?;
        kv.close().await?;
        Ok(())
    }
}
