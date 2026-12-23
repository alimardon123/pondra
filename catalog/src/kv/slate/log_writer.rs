//! A one-off writer's catalog (ADR-094): a guest that leads for one statement keeps its catalog without opening the
//! store whole, which is about 25 requests, most of them one after another. It reads the state as a reader does
//! (`view`: the newest snapshot and the log after it), and it commits by the log alone: each batch is a log file, which
//! SlateDB writes in a staged database whose own files stay in memory (`Staged`). It may only where the leader before said
//! that the log ends where the view does (`kv::proven`). The store is opened whole once the log has grown long, or a tidy asks
//! for it (`LogWriter::grow`), and from then on the whole store answers every call. Whoever writes next finds the log: a
//! writer that opens whole fences the log's next number, as it does any writer's.
use super::{self as slate, Put, Staging};
use crate::kv::snapshot::{self, Name};
use crate::kv::{self, Error, Kv, Written, FENCED};
use crate::ledger::Charged;
use crate::memory_lake::MOVING;
use crate::node_state::NodeState;
use crate::store::Store;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Every this many of the log's files, a one-off writer opens the whole store (`Kv::crowded`): a replay of a few dozen files
/// at most, where the store's own open replays them all (ADR-094, point 6).
const FOLD: u64 = 32;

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
}

/// The catalog as a reader of one view sees it: the newest snapshot, with the log after its mark laid over it, and the
/// bytes of the log's last commit. None when that can't be had (no snapshot, a gap in the log or too much of it, no
/// commit to seed the staged database with) or the lake has a torn move, which is refused where the store is opened.
/// The caller opens the store whole then.
async fn view(store: &Store) -> Option<Seen> {
    let (read, unmoved) = tokio::join!(
        snapshot::read(store, |mark| {
            let store = store.clone();
            Box::pin(async move {
                // (the bytes of the mark's own file are asked for beside the snapshot's read: the seed when the log has no
                // commit after the mark)
                let (log, at) = tokio::join!(slate::log_after(store.clone(), mark), file_at(&store, mark));
                Ok::<_, Error>(log?.map(|log| slate::Log { seed: log.seed.or(at), ..log }))
            })
        }),
        unmoved(store)
    );
    let (names, _, all, log) = read.filter(|_| unmoved)?;
    Some(Seen { all, last: log.last, seed: log.seed?, names })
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

    fn open(self: Box<Self>, store: Store, lake: String, cache_dir: Option<PathBuf>, local: bool, node: Arc<NodeState>) -> BoxFuture<'static, Result<Arc<dyn Kv>, Error>> {
        Box::pin(async move { open(*self, store, &lake, cache_dir, local, node).await })
    }
}

/// `view`, as the catalog's store gives it (`kv::view`).
pub(super) fn seen(store: Store) -> BoxFuture<'static, Option<kv::View>> { Box::pin(async move { view(&store).await.map(|v| Box::new(v) as kv::View) }) }

/// The catalog for a one-off writer over `view` (ADR-094, point 4), which `kv::proven` returned. Its staged database replays the view's seed as its first log file, so its sequence numbers follow the lake's.
async fn open(view: Seen, store: Store, lake: &str, cache_dir: Option<PathBuf>, local: bool, node: Arc<NodeState>) -> Result<Arc<dyn Kv>, Error> {
    let Seen { all, last, seed, names } = view;
    let memory = InMemory::new();
    memory.put(&slate::wal_path(1), seed.into()).await.map_err(|e| Error::new(false, e))?;
    let staged = Arc::new(Staged { memory, lake: store.clone(), put: Put::after(last), first: last + 1 });
    let db = slate::staged(staged.clone(), lake, &node).await?;
    Ok(Arc::new(LogWriter {
        all: Mutex::new(all),
        db,
        staged,
        names,
        mark: last,
        store,
        lake: lake.to_string(),
        cache_dir,
        local,
        node,
        whole: tokio::sync::OnceCell::new(),
        turn: tokio::sync::Mutex::new(()),
    }) as Arc<dyn Kv>)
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
                self.put.trying(id);
                let put = self.lake.put_opts(&lake_at, body, opts).await?;
                self.put.landed(id);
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
/// Once `grow` has opened the whole store, `whole` holds it, and every call is answered by it.
struct LogWriter {
    all: Mutex<BTreeMap<Vec<u8>, Bytes>>,
    db: Staging,
    staged: Arc<Staged>,
    names: Vec<Name>,
    mark: u64, // the view's last log file
    store: Store,
    lake: String,
    cache_dir: Option<PathBuf>,
    local: bool,
    node: Arc<NodeState>,
    whole: tokio::sync::OnceCell<Arc<dyn Kv>>,
    turn: tokio::sync::Mutex<()>, // held by each write, by `grow`, and by `close`: the store is changed by one at a time
}

impl LogWriter {
    /// A read that is `remote` first makes what was written durable: the staged WAL is flushed, which puts it in the lake
    /// (`Kv::get`). Under the turn, so `grow` doesn't close the staged database meanwhile. Nothing to do once the whole
    /// store is there.
    async fn settle(&self, remote: bool) -> Result<(), Error> {
        if remote {
            let _turn = self.turn.lock().await;
            if self.whole.get().is_none() {
                self.db.flush().await?;
            }
        }
        Ok(())
    }

    /// The whole store, opened as a leader opens it (`kv::writer`), once: what was written is flushed (whoever waits for it
    /// hears), the staged database closed, and the lake's own open replays the log this writer wrote. Its fence must be the
    /// log's next file: another writer's there means that this one was passed while it slept, and what its catalog holds in
    /// memory is not the lake's any more, so a commit made from it would take another's numbers. It is fenced out then: asked
    /// before the open too, which would shut that writer out. An error leaves none set, and is returned.
    async fn grow(&self) -> Result<&Arc<dyn Kv>, Error> {
        if let Some(whole) = self.whole.get() {
            return Ok(whole);
        }
        let _turn = self.turn.lock().await;
        self.whole
            .get_or_try_init(|| async {
                self.db.flush().await?;
                self.db.close().await?;
                let next = self.staged.put.last() + 1;
                let passed = || Error::fenced(FENCED);
                match self.store.head(&slate::wal_path(next)).await {
                    Err(object_store::Error::NotFound { .. }) => {}
                    Ok(_) => return Err(passed()),
                    Err(e) => return Err(Error::new(false, e)),
                }
                let whole = kv::writer(self.store.clone(), &self.lake, self.cache_dir.clone(), self.local, self.node.clone()).await?;
                if whole.log_end() != Some(next) {
                    let _ = whole.close().await;
                    return Err(passed());
                }
                Ok(whole)
            })
            .await
    }
}

#[async_trait::async_trait]
impl Kv for LogWriter {
    async fn get(&self, key: &str, remote: bool) -> Result<Option<Bytes>, Error> {
        self.settle(remote).await?;
        match self.whole.get() {
            Some(whole) => whole.get(key, remote).await,
            None => {
                let value = self.all.lock().unwrap().get(key.as_bytes()).cloned();
                Ok(value)
            }
        }
    }

    async fn scan(&self, range: std::ops::Range<Vec<u8>>, remote: bool) -> Result<BTreeMap<String, Bytes>, Error> {
        self.settle(remote).await?;
        match self.whole.get() {
            Some(whole) => whole.scan(range, remote).await,
            None => {
                let found = snapshot::scan_in(&self.all.lock().unwrap(), range);
                Ok(found)
            }
        }
    }

    async fn scan_whole(&self, range: std::ops::Range<Vec<u8>>) -> Result<BTreeMap<String, Bytes>, Error> {
        match self.whole.get() {
            Some(whole) => whole.scan_whole(range).await,
            None => {
                let found = snapshot::scan_in(&self.all.lock().unwrap(), range);
                Ok(found)
            }
        }
    }

    fn is_writer(&self) -> bool { true }

    async fn write(&self, puts: &[(String, Bytes)], deletes: &[String]) -> Result<Arc<dyn Written>, Error> {
        let _turn = self.turn.lock().await;
        if let Some(whole) = self.whole.get() {
            return whole.write(puts, deletes).await;
        }
        // (the batch goes to the staged database first; the state takes it once the database has it)
        let handle = self.db.write(puts, deletes).await?;
        {
            let mut all = self.all.lock().unwrap();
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

    /// (Before the store is open the log's file goes out at once anyway, and there is nothing to fold it into.)
    fn hurry(&self) {
        if let Some(whole) = self.whole.get() {
            whole.hurry();
        }
    }

    fn unfolded(&self) -> u64 { self.whole.get().map_or(0, |whole| whole.unfolded()) }

    fn crowded(&self) -> bool {
        match self.whole.get() {
            Some(whole) => whole.crowded(),
            None => self.staged.put.last() / FOLD != self.mark / FOLD,
        }
    }

    async fn compact(&self, below: usize, cap: Duration) -> Result<(), Error> { self.grow().await?.compact(below, cap).await }

    async fn collect(&self) {
        // (a store that can't be opened has nothing to collect: the next tidy asks again)
        if let Ok(whole) = self.grow().await {
            whole.collect().await;
        }
    }

    async fn snapshot(&self, c: u64, term: u64) -> Result<Option<BoxFuture<'static, Result<(), Error>>>, Error> {
        if let Some(whole) = self.whole.get() {
            return whole.snapshot(c, term).await;
        }
        // (what was written is in the lake first: a snapshot never holds a commit that the log doesn't)
        self.settle(true).await?;
        let mark = self.staged.put.last();
        if mark == self.mark {
            return Ok(None);
        }
        let all: BTreeMap<Vec<u8>, Bytes> = self.all.lock().unwrap().clone();
        let (store, names) = (self.store.clone(), self.names.clone());
        Ok(Some(Box::pin(async move { snapshot::write(&store, Name { mark, c, term }, &all, Some(names)).await })))
    }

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
        match self.whole.get() {
            Some(whole) => whole.held(),
            None => self.all.lock().unwrap().iter().map(|(k, v)| k.len() + v.len()).sum(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
        kv.write(&puts(&[("c", "3")]), &[]).await?.durable().await?;
        want.insert(b"c".to_vec(), Bytes::from_static(b"3"));
        assert_model(&*kv, &want).await?;
        kv.write(&puts(&[("a", "9"), ("d", "4")]), &[]).await?.durable().await?;
        want.insert(b"a".to_vec(), Bytes::from_static(b"9"));
        want.insert(b"d".to_vec(), Bytes::from_static(b"4"));
        assert_model(&*kv, &want).await?;
        kv.write(&[], &["b".to_string()]).await?.durable().await?;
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
        kv.write(&puts(&[("e", "5")]), &[]).await?.durable().await?;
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
        kv.write(&puts(&[("b", "2")]), &[]).await?.durable().await?;
        want.insert(b"b".to_vec(), Bytes::from_static(b"2"));
        kv.compact(1000, Duration::from_millis(100)).await?;
        assert_model(&*kv, &want).await?;
        kv.write(&puts(&[("c", "3")]), &[]).await?.durable().await?;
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
        let refused = tokio::time::timeout(Duration::from_secs(10), async { kv.write(&puts(&[("b", "2")]), &[]).await?.durable().await }).await.expect("an answer, not a wait");
        let e = refused.expect_err("fenced out of the lake's next log file");
        assert!(e.closed(), "{e}");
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
        kv.write(&puts(&[("b", "2")]), &[]).await?.durable().await?;
        kv.close().await?;
        assert_eq!(kv.log_end(), Some(end + 1), "its one file is the log's next");
        let again = kv::proven(early, kv.log_end(), &store).await.expect("read again");
        assert_eq!((Some(again.last()), view(&store).await.expect("a view").all), (kv.log_end(), model(&[("a", "1"), ("b", "2")])));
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
}
