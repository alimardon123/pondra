//! A reader that follows the catalog's log (ADR-106): a `--reader` node, or a node with the lake attached. It holds the catalog
//! in memory, from the newest snapshot with the log after it, and moves on by the log alone. A look asks the bucket for the
//! log's next file (one request; when it is there, for the next 2, 4 … 16 at once), and once a listing is older than `FRESH`
//! (a missing file proves nothing past it: the collector may have taken one) the log is listed from the last file held. A
//! state the log can't go on from is read again (`again`). A reader of one statement keeps its one view (`snapshot::opened`),
//! and a streamed follower keeps SlateDB's reader (`Reader`).
use super::{self as slate};
use crate::kv::snapshot::{self, Snapshot};
use crate::kv::{Error, Kv, Written};
use crate::ledger::Charged;
use crate::store::Store;
use crate::unled::Began;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStoreExt};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

/// Past this long since the log was listed, a file that isn't there proves nothing: half the time a file stays in the bucket.
const FRESH: Duration = Duration::from_secs(slate::LOG_KEPT.as_secs() / 2);

/// Most files one look asks for at once.
const ASK_MOST: u64 = 16;

/// Most files a listing reads at once.
const READ_AT_ONCE: usize = 16;

/// The largest snapshot a reader holds: past it, it is read by SlateDB's reader as before.
const SNAPSHOT_MOST: u64 = 16 << 20;

/// The first wait before a state is read again, and the longest (`pause_for`).
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// A catalog that follows the log: its state is `at`, which a look or a listing moves on.
pub(super) struct LogReader {
    store: Store,
    folder: bool, // a folder's log is listed at every look: a listing costs nothing there
    cache_dir: Option<PathBuf>,
    at: RwLock<At>, // a write lock holds one batch at a time, and is never held across an await
    looking: tokio::sync::Mutex<Pause>, // one look at a time
    looks: OnceLock<tokio::task::AbortHandle>, // the task that looks every `poll`, which `close` stops
}

/// The state a reader holds: the catalog, the log's last file and its ETag, and when the log was last listed (begun before).
struct At {
    all: Snapshot,
    last: u64,
    tag: Option<String>,
    listed: Began,
}

/// A state that couldn't be read again: no look until `until`, and the wait after the next one.
#[derive(Default)]
struct Pause {
    until: Option<crate::clock::Instant>,
    next: Duration,
}

/// The catalog as a log-following reader holds it, looked at every `poll`. None where its state can't be had: no state
/// (`begin`). The caller opens the catalog some other way then.
pub(super) async fn open(store: Store, folder: bool, cache_dir: Option<PathBuf>, poll: Duration) -> Option<Arc<dyn Kv>> {
    let at = begin(&store, cache_dir.clone()).await.ok()??;
    let reader = Arc::new(LogReader { store, folder, cache_dir, at: RwLock::new(at), looking: tokio::sync::Mutex::new(Pause::default()), looks: OnceLock::new() });
    // (the task holds the reader weakly: it ends once the reader is dropped, and `close` stops it)
    let held = Arc::downgrade(&reader);
    let task = crate::spawns::untracked(async move {
        loop {
            tokio::time::sleep(poll).await;
            let Some(reader) = held.upgrade() else { return };
            let _ = reader.look().await; // (an error: the next look tries again)
        }
    });
    let _ = reader.looks.set(task.abort_handle());
    Some(reader as Arc<dyn Kv>)
}

/// The state a reader begins with: the newest snapshot with the log after its mark laid over it. Where there is none (or it is
/// over `SNAPSHOT_MOST`), the store's own files (`folded`) with the log after their mark. None when neither can be had.
async fn begin(store: &Store, cache_dir: Option<PathBuf>) -> Result<Option<At>, Error> {
    let listed = Began::now(); // (begun before any request: what the listing says is no older than this)
    let from_snapshot = snapshot::read(store, slate::log_files(store, None), |files, mark| slate::log_after(store.clone(), files, mark, false), SNAPSHOT_MOST).await;
    if let Some((_, _, all, log)) = from_snapshot {
        return Ok(Some(At { all: Snapshot::new(copied(all)), last: log.last, tag: log.tag, listed }));
    }
    let Some((all, mark)) = slate::folded(store, cache_dir).await? else { return Ok(None) };
    let Some(log) = slate::log_after(store.clone(), slate::log_files(store, None).await?, mark, false).await? else { return Ok(None) };
    let mut all = Snapshot::new(copied(all));
    all.lay(log.changes);
    Ok(Some(At { all, last: log.last, tag: log.tag, listed }))
}

/// The values copied, each its own: a value that is a slice of a whole log file, or of a snapshot's body, would keep all of it.
fn copied(all: BTreeMap<Vec<u8>, Bytes>) -> BTreeMap<Vec<u8>, Bytes> { all.into_iter().map(|(k, v)| (k, Bytes::copy_from_slice(&v))).collect() }

/// Two files' ETags are the same, or one of them is not known.
fn same_tag(a: &Option<String>, b: &Option<String>) -> bool { a.is_none() || b.is_none() || a == b }

/// Waits before a state is read again (`Pause`): `FIRST_WAIT`, then twice as long each time, up to `LONGEST_WAIT`. The log says
/// why, once, as the first wait begins.
fn pause_for(pause: &mut Pause, why: &str) {
    let first = pause.next.is_zero();
    if first {
        eprintln!("a reader of the catalog's log waits before it reads its state again: {why}");
    }
    pause.next = match first {
        true => FIRST_WAIT,
        false => (pause.next * 2).min(LONGEST_WAIT),
    };
    pause.until = Some(crate::clock::now() + pause.next);
}

impl LogReader {
    /// A look: the log's next files are asked for, or, once the log's listing is older than `FRESH` (or in a folder), the log is
    /// listed. One look at a time; none while a state that couldn't be read is waited for.
    async fn look(&self) -> Result<(), Error> {
        let mut pause = self.looking.lock().await;
        if pause.until.is_some_and(|until| crate::clock::now() < until) {
            return Ok(());
        }
        if self.folder || self.listed_age() >= FRESH {
            return self.list(&mut pause).await;
        }
        let mut ask: u64 = 1;
        loop {
            let last = self.at.read().unwrap().last;
            let want: Vec<Option<(Bytes, Option<String>)>> = futures::stream::iter(last + 1..=last + ask).map(|id| self.fetch(id)).buffered(ask as usize).try_collect().await?;
            let mut found = Vec::new();
            let mut missed = false;
            for (i, got) in want.into_iter().enumerate() {
                match got {
                    Some((bytes, tag)) => found.push((last + 1 + i as u64, bytes, tag)),
                    None => {
                        missed = true;
                        break;
                    }
                }
            }
            if !self.apply(found, None).await? {
                self.again(&mut pause, false).await;
                return Ok(());
            }
            if missed {
                // (not there: that proves the log has no next file only while its listing is fresh)
                return match self.listed_age() < FRESH {
                    true => Ok(()),
                    false => self.list(&mut pause).await,
                };
            }
            ask = (ask * 2).min(ASK_MOST);
        }
    }

    /// Lists the log from the last file held, and reads what came after it. The listing must start with that file, as the same
    /// file (its ETag), and run on by one number: else the state is read again (`again`, which replaces it only if the log was
    /// replaced, or the state is newer). `listed` moves to this listing's start once what it lists is held.
    async fn list(&self, pause: &mut Pause) -> Result<(), Error> {
        let now = Began::now();
        let (last, tag) = {
            let at = self.at.read().unwrap();
            (at.last, at.tag.clone())
        };
        let wal = Path::from(slate::WAL);
        let listing = match last {
            0 => self.store.list(Some(&wal)),
            _ => self.store.list_with_offset(Some(&wal), &slate::wal_path(last - 1)),
        };
        let listed: Vec<ObjectMeta> = listing.try_collect().await.map_err(|e| Error::new(false, e))?;
        let mut files: Vec<(u64, ObjectMeta)> = listed.into_iter().filter_map(|m| slate::wal_id(&m.location).map(|id| (id, m))).collect();
        files.sort_by_key(|(id, _)| *id);
        if files.is_empty() && last == 0 {
            self.apply(Vec::new(), Some(now)).await?; // (nothing was ever logged here: nothing is new)
            return Ok(());
        }
        let head = files.first().is_some_and(|(id, m)| match last {
            0 => *id == 1,
            _ => *id == last && same_tag(&m.e_tag, &tag),
        });
        let runs_on = files.windows(2).all(|w| w[1].0 == w[0].0 + 1);
        if !head || !runs_on {
            let replaced = files.is_empty() || files.first().is_some_and(|(id, m)| last > 0 && *id == last && !same_tag(&m.e_tag, &tag));
            self.again(pause, replaced).await;
            return Ok(());
        }
        // (the files after the one held, 16 at once; one gone since the listing sends the state to be read again)
        let skip = match last {
            0 => 0,
            _ => 1,
        };
        let ids: Vec<u64> = files.iter().skip(skip).map(|(id, _)| *id).collect();
        let want: Vec<Option<(Bytes, Option<String>)>> = futures::stream::iter(ids.iter().copied()).map(|id| self.fetch(id)).buffered(READ_AT_ONCE).try_collect().await?;
        let mut found = Vec::with_capacity(ids.len());
        for (id, got) in ids.into_iter().zip(want) {
            match got {
                Some((bytes, tag)) => found.push((id, bytes, tag)),
                None => {
                    self.again(pause, false).await;
                    return Ok(());
                }
            }
        }
        if !self.apply(found, Some(now)).await? {
            self.again(pause, false).await;
        }
        Ok(())
    }

    /// Lays the changes of `files` (each's number, bytes and ETag, in order) over the state, with `last` and `tag` moved to the
    /// last of them, and `listed` to `now` when given. False where they can't be laid (a merge: the state is read again). The
    /// changes are read before the lock is taken, and the batch is laid under one write lock, so a read sees all of it or none.
    async fn apply(&self, files: Vec<(u64, Bytes, Option<String>)>, now: Option<Began>) -> Result<bool, Error> {
        let pairs: Vec<(u64, Bytes)> = files.iter().map(|(id, bytes, _)| (*id, bytes.clone())).collect();
        let Some(changes) = slate::changes_in(&pairs).await? else { return Ok(false) };
        let mut at = self.at.write().unwrap();
        at.all.lay(changes);
        if let Some((id, _, tag)) = files.last() {
            at.last = *id;
            at.tag = tag.clone();
        }
        if let Some(now) = now {
            at.listed = now;
        }
        Ok(true)
    }

    /// The state is read again (`begin`), and replaces the one held when `replaced` (the log was made again in the same place),
    /// or when the new one is at the same file as the held one or after it. One that can't be had, or an older one, waits
    /// (`pause_for`); a state taken clears the wait.
    async fn again(&self, pause: &mut Pause, replaced: bool) {
        let held = self.at.read().unwrap().last;
        match begin(&self.store, self.cache_dir.clone()).await {
            Ok(Some(new)) if replaced || new.last >= held => {
                *self.at.write().unwrap() = new;
                *pause = Pause::default();
            }
            Ok(Some(_)) => pause_for(pause, "the state the bucket gives is older than the one held"),
            Ok(None) => pause_for(pause, "the bucket gives no state to read"),
            Err(e) => pause_for(pause, &e.to_string()),
        }
    }

    /// The file `id` of the log, with its ETag, or None when it isn't there.
    async fn fetch(&self, id: u64) -> Result<Option<(Bytes, Option<String>)>, Error> {
        match self.store.get(&slate::wal_path(id)).await {
            Ok(got) => {
                let tag = got.meta.e_tag.clone();
                Ok(Some((got.bytes().await.map_err(|e| Error::new(false, e))?, tag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(Error::new(false, e)),
        }
    }

    /// How old the log's last listing is (`Began::age`).
    fn listed_age(&self) -> Duration { self.at.read().unwrap().listed.age() }
}

#[async_trait::async_trait]
impl Kv for LogReader {
    async fn get(&self, key: &str, _remote: bool) -> Result<Option<Bytes>, Error> { Ok(self.at.read().unwrap().all.value(key)) }

    async fn ahead(&self) -> Result<(), Error> { self.look().await }

    async fn scan(&self, range: std::ops::Range<Vec<u8>>, _remote: bool) -> Result<BTreeMap<String, Bytes>, Error> { Ok(self.at.read().unwrap().all.scanned(range)) }

    fn is_writer(&self) -> bool { false }

    async fn write(&self, _puts: &[(String, Bytes)], _deletes: &[String]) -> Result<Arc<dyn Written>, Error> { Err(Error::new(false, "read-only node")) }

    async fn checkpoint(&self) -> Result<(), Error> { Err(Error::new(false, "read-only node")) }

    async fn close(&self) -> Result<(), Error> {
        if let Some(task) = self.looks.get() {
            task.abort();
        }
        Ok(())
    }
}

impl Charged for LogReader {
    fn held(&self) -> usize { self.at.read().unwrap().all.held() }
}
