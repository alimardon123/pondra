//! The catalog's snapshot object: every record a catalog holds at one commit, in one object beside the store's own files
//! (`catalog/snapshot/`), so a reader of one view (a `pondra sql` SELECT, with no node) opens a lake in a few requests, not
//! its store's whole open (SlateDB's: about 25, mostly one after another; l1-wip/catalog-plan.md, piece 2).
//!
//! A leader writes one while it runs (`Catalog::snapshot_due`): 3 s after the last try at the soonest, at once once 32 log files
//! came since, and a minute after the last at most. The store's snapshot is taken under the commit turn, and its flush puts
//! every commit it holds in the log, so the log's files after the turn's mark laid over it give the catalog at the mark: a
//! snapshot's name says that mark (the last log file it holds), its commit, and its leader's term (`Name`). A log file holds
//! whole values and deletes only, which is why laying them in order is exact. A reader lays over the snapshot what the store's
//! log changed after that mark (SlateDB's WAL, where every commit, and every writer's open, adds a file: `slate::log_after`).
//! The log alone says what came after, so no term is checked. With no snapshot, a reader begins from the whole log (ADR-111).
//! A gap in the log, or too much of it, sends the reader to open the store as before. Nothing in it is new: it is the
//! store's own records, as a read of the whole store gives them at that commit.

use super::slate::{self, log_reader, Files, Log};
use super::{Error, Kv};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::ObjectStoreExt;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::store::Store;
use crate::unled::Began;

/// Where they are kept: beside the store's own files.
pub const DIR: &str = "catalog/snapshot";

/// What one begins with: its kind and its layout's number. A reader that doesn't know it opens the store.
const MAGIC: &[u8] = b"pondra catalog snapshot 1\n";

/// How many a leader keeps: the newest two, so a reader that listed them just before a newer one came still reads the one
/// it saw.
const KEPT: usize = 2;

/// The store's log's changes after a snapshot's mark, in order: each key with its new value, or None when it was taken out.
pub type Changes = Vec<(Bytes, Option<Bytes>)>;

/// A snapshot's name: the store's log's last file when it was taken (its mark), its commit, and its leader's term. The
/// newest is the greatest: by mark first, since the log's order is what the changes after it are laid by, then commit, then
/// term.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Name {
    pub mark: u64,
    pub c: u64,
    pub term: u64,
}

impl Name {
    fn path(&self) -> Path { Path::from(format!("{DIR}/{:020}-{:020}-{:020}", self.c, self.term, self.mark)) }

    fn parse(at: &Path) -> Option<Name> {
        let mut parts = at.filename()?.split('-').map(|p| p.parse::<u64>().ok());
        let (c, term, mark) = (parts.next()??, parts.next()??, parts.next()??);
        parts.next().is_none().then_some(Name { c, term, mark })
    }
}

/// The snapshots there, by name, each with its size (anything else under `DIR` left out).
async fn listed(store: &Store) -> Result<Vec<(Name, u64)>, Error> {
    let metas: Vec<_> = store.list(Some(&Path::from(DIR))).try_collect().await.map_err(|e| Error::new(false, e))?;
    Ok(metas.iter().filter_map(|m| Name::parse(&m.location).map(|name| (name, m.size))).collect())
}

/// Writes `all` (the catalog at `name`'s commit) as `name`, and lets go of all but the newest `KEPT`. The state is encoded off the
/// runtime's threads: zstd over a whole catalog would hold one. `known`: the snapshots there, when the writer knows them (a
/// one-off writer listed them as it began, `log_writer`): the old ones go beside the write, in one round trip. None: they are
/// listed after it.
pub(crate) async fn write<K: AsRef<[u8]> + Send + 'static>(store: &Store, name: Name, all: BTreeMap<K, Bytes>, known: Option<Vec<Name>>) -> Result<(), Error> {
    let path = name.path();
    let body = tokio::task::spawn_blocking(move || encode(&all)).await.map_err(|e| Error::new(false, e))?.map_err(|e| Error::new(false, e))?;
    let put = async { store.put(&path, body.into()).await.map(drop).map_err(|e| Error::new(false, e)) };
    match known {
        Some(mut names) => {
            names.push(name);
            tokio::join!(put, let_go(store, names)).0
        }
        None => {
            put.await?;
            let_go(store, listed(store).await?.into_iter().map(|(name, _)| name).collect()).await;
            Ok(())
        }
    }
}

/// The names that stay once `name` is written over `names`: the newest `KEPT` of them with it (`let_go` deletes the rest).
pub(crate) fn kept(mut names: Vec<Name>, name: Name) -> Vec<Name> {
    names.push(name);
    names.sort_unstable();
    let at = names.len().saturating_sub(KEPT);
    names.split_off(at)
}

/// Deletes all of `names` but the newest `KEPT`.
async fn let_go(store: &Store, mut names: Vec<Name>) {
    names.sort_unstable();
    let old: Vec<object_store::Result<Path>> = names[..names.len().saturating_sub(KEPT)].iter().map(|n| Ok(n.path())).collect();
    // (one that won't go stays for the next: a reader never trusts an old one)
    let _ = store.delete_stream(futures::stream::iter(old).boxed()).collect::<Vec<_>>().await;
}

/// What `read` finds: the snapshot names as listed, the newest of them, its records and the log after it.
pub(super) type Read = (Vec<Name>, Name, BTreeMap<Vec<u8>, Bytes>, Log);

/// The newest snapshot with the store's log after its mark laid over it: its names as they were listed, the newest of
/// them, the records (`BTreeMap` by key), and the log (`after` of the log's files, listed beside the snapshots, and the newest's mark). With
/// no snapshot listed, the state starts empty at mark 0, when the log holds file 1 and at most `LOG_FILES` files (`from_nothing`).
/// None when one of them can't be had, or the newest is over `most` bytes (none is read then): the caller opens the store. An error
/// when the bucket itself refuses (a listing, or a read of the snapshot or the log: no rights, no network). Two round trips, three
/// requests and one a log file since.
pub(super) async fn read(store: &Store, files: impl std::future::Future<Output = Result<Files, Error>>, after: impl FnOnce(Files, u64) -> BoxFuture<'static, Result<Option<Log>, Error>>, most: u64)
    -> Result<Option<Read>, Error> {
    let (listed, files) = tokio::try_join!(listed(store), files)?;
    let Some((name, size)) = listed.iter().max_by_key(|(name, _)| *name).copied() else { return from_nothing(files, after).await };
    if size > most {
        return Ok(None);
    }
    let names = listed.into_iter().map(|(name, _)| name).collect();
    let (got, log) = tokio::join!(async { store.get(&name.path()).await?.bytes().await }, after(files, name.mark));
    let got = match got {
        Ok(got) => got,
        Err(object_store::Error::NotFound { .. }) => return Ok(None), // (a newer one took its place since the listing)
        Err(e) => return Err(Error::new(false, e)),
    };
    // (a log file that isn't there was taken since the listing: the log can't be laid over, as with a hole in it)
    let (Some(all), Some(mut log)) = (decode(&got), Error::unless_refused(log)?) else { return Ok(None) };
    let mut state = Snapshot::new(all);
    if state.lay(std::mem::take(&mut log.changes)).is_none() {
        return Ok(None);
    }
    Ok(Some((names, name, state.into_all(), log)))
}

/// The state of a log with no snapshot: empty at mark 0, with the whole log laid over it (`read`). Only when the log's listing
/// holds file 1 and at most `LOG_FILES` files: file 1 is the first writer's fence, which the collector never takes, so a log that
/// lost a file since shows as a hole (`log_after`), and the store's own files are read instead. A state with no commit is none.
async fn from_nothing(files: Files, after: impl FnOnce(Files, u64) -> BoxFuture<'static, Result<Option<Log>, Error>>) -> Result<Option<Read>, Error> {
    if !files.whole_from_first() {
        return Ok(None);
    }
    let Some(mut log) = after(files, 0).await? else { return Ok(None) };
    let mut state = Snapshot::new(BTreeMap::new());
    if state.lay(std::mem::take(&mut log.changes)).is_none() || state.value("c").is_none() {
        return Ok(None);
    }
    Ok(Some((Vec::new(), Name { mark: 0, c: 0, term: 0 }, state.into_all(), log)))
}

/// The catalog as the newest snapshot holds it, with the store's log after its mark laid over it (`read`), as a reader that
/// moves on by `ahead`, or by itself once it is polled (`log_reader::over`); None when `read` has none, and the caller opens the
/// store; an error when the bucket refuses, as the store's own reader would ask it again for ever. `listed` is the time before its first request: what the log's listing says is no older than that. Its values stay slices of the
/// snapshot's body, which lives as long as they do: for a statement's life that is less than a copy of each (`log_reader::copied`).
pub async fn opened(store: &Store, folder: bool, cache_dir: Option<std::path::PathBuf>) -> Result<Option<Arc<dyn Kv>>, Error> {
    let listed = Began::now();
    let found = read(store, slate::log_files(store, None), |files, mark| slate::log_after(store.clone(), files, mark, true), u64::MAX).await;
    Ok(Error::unless_refused(found)?.map(|(_, _, all, log)| log_reader::over(store.clone(), folder, cache_dir, all, log.last, log.tag, listed) as Arc<dyn Kv>))
}

fn encode<K: AsRef<[u8]>>(all: &BTreeMap<K, Bytes>) -> std::io::Result<Vec<u8>> {
    let mut body = Vec::with_capacity(all.iter().map(|(k, v)| 8 + k.as_ref().len() + v.len()).sum());
    for (k, v) in all {
        for piece in [k.as_ref(), &v[..]] {
            body.extend((piece.len() as u32).to_le_bytes());
            body.extend(piece);
        }
    }
    let mut out = MAGIC.to_vec();
    zstd::stream::copy_encode(&body[..], &mut out, 3)?;
    Ok(out)
}

pub(super) fn decode(bytes: &[u8]) -> Option<BTreeMap<Vec<u8>, Bytes>> {
    let body = Bytes::from(zstd::decode_all(bytes.strip_prefix(MAGIC)?).ok()?);
    let (mut all, mut at) = (BTreeMap::new(), 0);
    let piece = |at: &mut usize| {
        let n = u32::from_le_bytes(body.get(*at..*at + 4)?.try_into().ok()?) as usize;
        let piece = (body.len() >= *at + 4 + n).then(|| body.slice(*at + 4..*at + 4 + n))?;
        *at += 4 + n;
        Some(piece)
    };
    while at < body.len() {
        let (k, v) = (piece(&mut at)?, piece(&mut at)?);
        std::str::from_utf8(&k).ok()?;
        all.insert(k.to_vec(), v);
    }
    Some(all)
}

/// A catalog read from its snapshot: one view, never polled, as a reader of one statement reads (`Kv` for a reader).
pub(crate) struct Snapshot {
    all: BTreeMap<Vec<u8>, Bytes>,
    held: usize,
}

impl Snapshot {
    pub(super) fn new(all: BTreeMap<Vec<u8>, Bytes>) -> Self {
        let held = all.iter().map(|(k, v)| k.len() + v.len()).sum();
        Snapshot { all, held }
    }

    /// Lays `changes` over the state, in order: each key's new value, or its removal. The keys and values are copied: a small
    /// value that is a slice of a whole log file would keep all of it. None, with nothing laid, when a key is not text (a log
    /// file of this catalog never holds one).
    pub(super) fn lay(&mut self, changes: Changes) -> Option<()> {
        if changes.iter().any(|(k, _)| std::str::from_utf8(k).is_err()) {
            return None;
        }
        for (k, v) in changes {
            if let Some(old) = self.all.remove(&k[..]) {
                self.held -= k.len() + old.len();
            }
            if let Some(v) = v {
                self.held += k.len() + v.len();
                self.all.insert(k.to_vec(), Bytes::copy_from_slice(&v));
            }
        }
        Some(())
    }

    /// The state's records, by key: for a snapshot written of it (`write`).
    pub(super) fn into_all(self) -> BTreeMap<Vec<u8>, Bytes> { self.all }

    /// The value of `key`, as `Kv::get` gives it (synchronous: for a read under a lock, which can't wait).
    pub(super) fn value(&self, key: &str) -> Option<Bytes> { self.all.get(key.as_bytes()).cloned() }

    /// The keys in `range`, as `Kv::scan` gives them (synchronous, as `value`).
    pub(super) fn scanned(&self, range: std::ops::Range<Vec<u8>>) -> BTreeMap<String, Bytes> { scan_in(&self.all, range) }
}

// (keys went in as text: `decode` checked each)
fn text(k: &[u8]) -> String { String::from_utf8_lossy(k).into_owned() }

/// The keys in `range` of `all`, in order, with their values, as `Kv::scan` gives them: a snapshot's, and a one-off
/// writer's state, which is read the same way (`log_writer`).
pub(super) fn scan_in(all: &BTreeMap<Vec<u8>, Bytes>, range: std::ops::Range<Vec<u8>>) -> BTreeMap<String, Bytes> {
    if range.start >= range.end {
        return BTreeMap::new();
    }
    all.range(range).map(|(k, v)| (text(k), v.clone())).collect()
}

impl crate::ledger::Charged for Snapshot {
    fn held(&self) -> usize { self.held }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A snapshot reads back as written, its name with it; the newest is the greatest, by its mark first, then its commit,
    /// then its term; a snapshot of another layout, or cut short, reads as none.
    #[test]
    fn a_snapshot_reads_back_as_written() {
        let all: BTreeMap<String, Bytes> = [("", ""), ("c", "12"), ("t/a", "{}"), ("d/00000000000000000003", "\u{1}\u{2}"), ("z\u{e9}", "")].into_iter().map(|(k, v)| (k.to_string(), Bytes::from(v))).collect();
        let bytes = encode(&all).unwrap();
        let back = Snapshot::new(decode(&bytes).unwrap());
        assert_eq!(back.all.iter().map(|(k, v)| (text(k), v.clone())).collect::<BTreeMap<_, _>>(), all);
        assert!(decode(&bytes[..bytes.len() - 3]).is_none() && decode(&bytes[1..]).is_none(), "cut short, or of another layout");
        let name = Name { mark: 40, c: 12, term: 3 };
        assert_eq!(Name::parse(&name.path()), Some(name));
        assert!(Name::parse(&Path::from(format!("{DIR}/12-3"))).is_none() && Name::parse(&Path::from(format!("{DIR}/12-3-4-5"))).is_none());
        assert!(Name { mark: 41, c: 11, term: 9 } > name, "a later mark is newer, whatever its commit");
        assert!(Name { mark: 39, c: 13, term: 1 } < name, "an earlier mark is older, whatever its commit");
        assert!(Name { mark: 40, c: 12, term: 4 } > name, "the same mark and commit: the term decides");
    }

    /// A scan reads what the range holds, as the store would: from its start, up to and not including its end.
    #[tokio::test]
    async fn a_snapshot_scans_as_the_store_does() {
        let all: BTreeMap<String, Bytes> = ["a", "b/1", "b/2", "c"].into_iter().map(|k| (k.to_string(), Bytes::from(k))).collect();
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let s = slate::log_reader::over(store, false, None, decode(&encode(&all).unwrap()).unwrap(), 0, None, Began::now());
        let keys = |m: BTreeMap<String, Bytes>| m.into_keys().collect::<Vec<_>>();
        assert_eq!(keys(s.scan(b"b/".to_vec()..b"b0".to_vec(), false).await.unwrap()), ["b/1", "b/2"]);
        assert_eq!(keys(s.scan(b"".to_vec()..vec![0xff], false).await.unwrap()), ["a", "b/1", "b/2", "c"]);
        assert!(s.scan(b"c".to_vec()..b"a".to_vec(), false).await.unwrap().is_empty());
        assert_eq!(s.get("c", true).await.unwrap(), Some(Bytes::from("c")));
        assert!(s.write(&[], &[]).await.is_err());
    }

    /// A lake with no snapshot is read from its whole log: the same records as the store's own read, with the log's files after
    /// the fence laid over nothing. A file of the log gone (a hole), or a log that holds only the fence, is none: the store's
    /// own files are read then.
    #[tokio::test]
    async fn a_lake_with_no_snapshot_is_read_from_its_whole_log() -> anyhow::Result<()> {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let w = slate::Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?;
        let put = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), Bytes::from(v.to_string()))).collect::<Vec<_>>();
        w.write(&put(&[("a", "1"), ("c", "1")]), &[]).await?.durable().await?;
        w.write(&put(&[("b", "2")]), &["a".to_string()]).await?.durable().await?;
        w.close().await?;
        let whole = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.as_bytes().to_vec(), Bytes::from(v.to_string()))).collect::<BTreeMap<_, _>>();
        let got = read_log(&store).await?.expect("the whole log, from file 1");
        assert_eq!(got, whole(&[("b", "2"), ("c", "1")]), "the records of the log, with no snapshot");
        let reader = slate::Reader::open(store.clone(), false, None, std::time::Duration::from_secs(1)).await?;
        let own = reader.scan_whole(b"".to_vec()..vec![0xff]).await?;
        assert_eq!(got, own.into_iter().map(|(k, v)| (k.into_bytes(), v)).collect(), "what the store reads, as it reads it");
        reader.close().await?;
        // (file 2 is the first commit's: gone, the log has a hole)
        store.delete(&slate::wal_path(2)).await?;
        assert!(read_log(&store).await?.is_none(), "a hole in the log: none");
        // (a log of the fence alone: no commit, so none)
        let bare: Store = Arc::new(object_store::memory::InMemory::new());
        slate::Writer::open(bare.clone(), "memory://u", None, false, crate::node_state::NodeState::unhosted()).await?.close().await?;
        assert!(read_log(&bare).await?.is_none(), "a log with no commit: none");
        Ok(())
    }

    /// The state of `store`'s log from file 1 on, with no snapshot: what `read` gives, as the records of its state.
    async fn read_log(store: &Store) -> anyhow::Result<Option<BTreeMap<Vec<u8>, Bytes>>> {
        let got = read(store, slate::log_files(store, None), |files, mark| slate::log_after(store.clone(), files, mark, false), u64::MAX).await?;
        Ok(got.map(|(_, _, all, _)| all))
    }
}
