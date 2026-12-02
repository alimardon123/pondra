//! The catalog's snapshot object: every record a catalog holds at one commit, in one object beside the store's own files
//! (`catalog/snapshot/`), so a reader of one view (a `pondra sql` SELECT, with no node) opens a lake in a few requests, not
//! its store's whole open (SlateDB's: about 25, mostly one after another; l1-wip/catalog-plan.md, piece 2).
//!
//! A leader writes one only when nothing is in flight (`Catalog::snapshot`): at its clean stop, and a minute at most after
//! the last while its catalog changes. Its name says its commit, its leader's term, and where the store's log ended when it
//! was taken (`Name`). A reader trusts it only when the bucket shows nothing newer: its term is the latest, and the store's
//! log holds nothing after its mark (SlateDB's WAL, where every commit, and every writer's open, adds a file). Whoever
//! wrote after it, whatever their release, the reader sees it there and opens the store as before. Nothing in it is new:
//! it is the store's own records, as a read of the whole store gives them at that commit.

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
pub(crate) const DIR: &str = "catalog/snapshot";

/// What one begins with: its kind and its layout's number. A reader that doesn't know it opens the store.
const MAGIC: &[u8] = b"pondra catalog snapshot 1\n";

/// How many a leader keeps: the newest two, so a reader that listed them just before a newer one came still reads the one
/// it saw.
const KEPT: usize = 2;

/// A snapshot's name: its commit, its leader's term, and the store's log's last file when it was taken (its mark). The
/// newest is the greatest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Name {
    pub c: u64,
    pub term: u64,
    pub mark: u64,
}

impl Name {
    fn path(&self) -> Path { Path::from(format!("{DIR}/{:020}-{:020}-{:020}", self.c, self.term, self.mark)) }

    fn parse(at: &Path) -> Option<Name> {
        let mut parts = at.filename()?.split('-').map(|p| p.parse::<u64>().ok());
        let (c, term, mark) = (parts.next()??, parts.next()??, parts.next()??);
        parts.next().is_none().then_some(Name { c, term, mark })
    }
}

/// The snapshots there, by name (anything else under `DIR` left out).
async fn listed(store: &Store) -> Result<Vec<Name>, Error> {
    let metas: Vec<_> = store.list(Some(&Path::from(DIR))).try_collect().await.map_err(|e| Error::new(false, e))?;
    Ok(metas.iter().filter_map(|m| Name::parse(&m.location)).collect())
}

/// Writes `all` (a read of the whole store at `name`'s commit) as `name`, then lets go of all but the newest `KEPT`.
pub(crate) async fn write(store: &Store, name: Name, all: &BTreeMap<String, Bytes>) -> Result<(), Error> {
    store.put(&name.path(), encode(all).map_err(|e| Error::new(false, e))?.into()).await.map_err(|e| Error::new(false, e))?;
    let mut names = listed(store).await?;
    names.sort_unstable();
    let old: Vec<object_store::Result<Path>> = names[..names.len().saturating_sub(KEPT)].iter().map(|n| Ok(n.path())).collect();
    // (one that won't go stays for the next: a reader never trusts an old one)
    let _ = store.delete_stream(futures::stream::iter(old).boxed()).collect::<Vec<_>>().await;
    Ok(())
}

/// The catalog as the newest snapshot holds it, if the bucket shows nothing newer: its term is the latest (`latest`, the
/// lake's newest term's number) and nothing was written to the store's log after its mark (`written_after`). None
/// otherwise, or when anything about it fails: the caller opens the store. About four requests, two after two.
pub(crate) async fn opened(store: &Store, latest: BoxFuture<'_, Option<u64>>, written_after: impl FnOnce(u64) -> BoxFuture<'static, Result<bool, Error>>) -> Option<Arc<dyn Kv>> {
    let (names, latest) = tokio::join!(listed(store), latest);
    let name = names.ok()?.into_iter().max()?;
    if latest != Some(name.term) {
        return None;
    }
    let (got, after) = tokio::join!(async { store.get(&name.path()).await?.bytes().await }, written_after(name.mark));
    if after.unwrap_or(true) {
        return None;
    }
    Some(Arc::new(Snapshot::new(decode(&got.ok()?)?)))
}

fn encode(all: &BTreeMap<String, Bytes>) -> std::io::Result<Vec<u8>> {
    let mut body = Vec::with_capacity(all.iter().map(|(k, v)| 8 + k.len() + v.len()).sum());
    for (k, v) in all {
        for piece in [k.as_bytes(), &v[..]] {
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
    fn new(all: BTreeMap<Vec<u8>, Bytes>) -> Self {
        let held = all.iter().map(|(k, v)| k.len() + v.len()).sum();
        Snapshot { all, held }
    }
}

// (keys went in as text: `decode` checked each)
fn text(k: &[u8]) -> String { String::from_utf8_lossy(k).into_owned() }

#[async_trait::async_trait]
impl Kv for Snapshot {
    async fn get(&self, key: &str, _remote: bool) -> Result<Option<Bytes>, Error> { Ok(self.all.get(key.as_bytes()).cloned()) }

    async fn scan(&self, range: std::ops::Range<Vec<u8>>, _remote: bool) -> Result<BTreeMap<String, Bytes>, Error> {
        if range.start >= range.end {
            return Ok(BTreeMap::new());
        }
        Ok(self.all.range(range).map(|(k, v)| (text(k), v.clone())).collect())
    }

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

    /// A snapshot reads back as written, its name with it; the newest is the greatest; a snapshot of another layout, or
    /// cut short, reads as none.
    #[test]
    fn a_snapshot_reads_back_as_written() {
        let all: BTreeMap<String, Bytes> = [("", ""), ("c", "12"), ("t/a", "{}"), ("d/00000000000000000003", "\u{1}\u{2}"), ("z\u{e9}", "")].into_iter().map(|(k, v)| (k.to_string(), Bytes::from(v))).collect();
        let bytes = encode(&all).unwrap();
        let back = Snapshot::new(decode(&bytes).unwrap());
        assert_eq!(back.all.iter().map(|(k, v)| (text(k), v.clone())).collect::<BTreeMap<_, _>>(), all);
        assert!(decode(&bytes[..bytes.len() - 3]).is_none() && decode(&bytes[1..]).is_none(), "cut short, or of another layout");
        let name = Name { c: 12, term: 3, mark: 40 };
        assert_eq!(Name::parse(&name.path()), Some(name));
        assert!(Name::parse(&Path::from(format!("{DIR}/12-3"))).is_none() && Name::parse(&Path::from(format!("{DIR}/12-3-4-5"))).is_none());
        assert!(Name { c: 12, term: 4, mark: 1 } > name && Name { c: 13, term: 1, mark: 1 } > Name { c: 12, term: 4, mark: 50 });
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
