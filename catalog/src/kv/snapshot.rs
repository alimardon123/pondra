//! The catalog's snapshot object: every record a catalog holds at one commit, in one object beside the store's own files
//! (`catalog/snapshot/`), so a reader of one view (a `pondra sql` SELECT, with no node) opens a lake in a few requests, not
//! its store's whole open (SlateDB's: about 25, mostly one after another; l1-wip/catalog-plan.md, piece 2).
//!
//! A leader writes one only when nothing is in flight (`Catalog::snapshot`): at its clean stop, and a minute at most after
//! the last while its catalog changes. Its name says its commit, its leader's term, and where the store's log ended when it
//! was taken (`Name`). A reader lays over it what the store's log changed after that mark (SlateDB's WAL, where every commit,
//! and every writer's open, adds a file: `slate::log_after`). The log alone says what came after, so no term is checked.
//! A gap in the log, or too much of it, sends the reader to open the store as before. Nothing in it is new: it is the
//! store's own records, as a read of the whole store gives them at that commit.

use super::slate::{self, Files, Log};
use super::{Error, Kv, Written};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::ObjectStoreExt;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::store::Store;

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

/// Writes `all` (a read of the whole store at `name`'s commit) as `name`, and lets go of all but the newest `KEPT`. `known`:
/// the snapshots there, when the writer knows them (a one-off writer listed them as it began, `log_writer`): the old ones go
/// beside the write, in one round trip. None: they are listed after it.
pub(crate) async fn write<K: AsRef<[u8]>>(store: &Store, name: Name, all: &BTreeMap<K, Bytes>, known: Option<Vec<Name>>) -> Result<(), Error> {
    let (path, body) = (name.path(), encode(all).map_err(|e| Error::new(false, e))?);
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

/// The newest snapshot with the store's log after its mark laid over it: its names as they were listed, the newest of
/// them, the records (`BTreeMap` by key), and the log (`after` of the log's files, listed beside the snapshots, and the newest's mark). None when
/// one of them can't be had, or the newest is over `most` bytes (none is read then): the caller opens the store. An error when the bucket
/// itself refuses (a listing, or the snapshot's read: no rights, no network). Two round trips, three requests and one a log file since.
pub(super) async fn read(store: &Store, files: impl std::future::Future<Output = Result<Files, Error>>, after: impl FnOnce(Files, u64) -> BoxFuture<'static, Result<Option<Log>, Error>>, most: u64) -> Result<Option<(Vec<Name>, Name, BTreeMap<Vec<u8>, Bytes>, Log)>, Error> {
    let (listed, files) = tokio::try_join!(listed(store), files)?;
    let Some((name, size)) = listed.iter().max_by_key(|(name, _)| *name).copied().filter(|(_, size)| *size <= most) else { return Ok(None) };
    let names = listed.into_iter().map(|(name, _)| name).collect();
    let (got, log) = tokio::join!(async { store.get(&name.path()).await?.bytes().await }, after(files, name.mark));
    let got = match got {
        Ok(got) => got,
        Err(object_store::Error::NotFound { .. }) => return Ok(None), // (a newer one took its place since the listing)
        Err(e) => return Err(Error::new(false, e)),
    };
    // (a log file that can't be read was taken since the listing: the log can't be laid over, as with a hole in it)
    let (Some(mut all), Ok(Some(log))) = (decode(&got), log) else { return Ok(None) };
    for (k, v) in &log.changes {
        // (a key is text, as `decode` checks each one of the snapshot's)
        if std::str::from_utf8(k).is_err() {
            return Ok(None);
        }
        match v {
            Some(v) => all.insert(k.to_vec(), v.clone()),
            None => all.remove(&k[..]),
        };
    }
    Ok(Some((names, name, all, log)))
}

/// The catalog as the newest snapshot holds it, with the store's log after its mark laid over it (`read`); None when
/// `read` has none, and the caller opens the store.
pub async fn opened(store: &Store) -> Option<Arc<dyn Kv>> {
    let (_, _, all, _) = read(store, slate::log_files(store, None), |files, mark| slate::log_after(store.clone(), files, mark, true), u64::MAX).await.ok()??;
    Some(Arc::new(Snapshot::new(all)))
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

fn decode(bytes: &[u8]) -> Option<BTreeMap<Vec<u8>, Bytes>> {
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
    /// value that is a slice of a whole log file would keep all of it.
    pub(super) fn lay(&mut self, changes: Changes) {
        for (k, v) in changes {
            if let Some(old) = self.all.remove(&k[..]) {
                self.held -= k.len() + old.len();
            }
            if let Some(v) = v {
                self.held += k.len() + v.len();
                self.all.insert(k.to_vec(), Bytes::copy_from_slice(&v));
            }
        }
    }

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

#[async_trait::async_trait]
impl Kv for Snapshot {
    async fn get(&self, key: &str, _remote: bool) -> Result<Option<Bytes>, Error> { Ok(self.all.get(key.as_bytes()).cloned()) }

    async fn scan(&self, range: std::ops::Range<Vec<u8>>, _remote: bool) -> Result<BTreeMap<String, Bytes>, Error> { Ok(scan_in(&self.all, range)) }

    fn is_writer(&self) -> bool { false }

    async fn write(&self, _puts: &[(String, Bytes)], _deletes: &[String]) -> Result<Arc<dyn Written>, Error> { Err(Error::new(false, "read-only node")) }

    async fn checkpoint(&self) -> Result<(), Error> { Err(Error::new(false, "read-only node")) }

    async fn close(&self) -> Result<(), Error> { Ok(()) }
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
        let s = Snapshot::new(decode(&encode(&all).unwrap()).unwrap());
        let keys = |m: BTreeMap<String, Bytes>| m.into_keys().collect::<Vec<_>>();
        assert_eq!(keys(s.scan(b"b/".to_vec()..b"b0".to_vec(), false).await.unwrap()), ["b/1", "b/2"]);
        assert_eq!(keys(s.scan(b"".to_vec()..vec![0xff], false).await.unwrap()), ["a", "b/1", "b/2", "c"]);
        assert!(s.scan(b"c".to_vec()..b"a".to_vec(), false).await.unwrap().is_empty());
        assert_eq!(s.get("c", true).await.unwrap(), Some(Bytes::from("c")));
        assert!(s.write(&[], &[]).await.is_err());
    }
}
