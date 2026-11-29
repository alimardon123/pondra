//! Shuffle buckets that don't have to fit in memory.
//!
//! A step's output for another node is held in memory while it is small and written to this
//! node's scratch disk beyond that — Arrow IPC, one file per piece (`PONDRA_SHUFFLE_MEMORY_MB`). The next
//! step reads it back a piece at a time, here or over HTTP, so what a shuffle can move is bounded
//! by disk, not by memory. A piece is the unit everywhere: it is what is written and what crosses
//! the wire (length-prefixed, `Frames`); a partition of the next step reads a `chain` of them, in
//! node order, so the same query adds up the same rows the same way every time. Everything a job
//! wrote goes when the job does.
use crate::node_state::NodeState;
use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use futures::{StreamExt, TryStreamExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Rows held in memory before they go to disk (`PONDRA_SHUFFLE_MEMORY_MB`, 64 by default).
fn piece() -> usize {
    crate::env::value::<usize>("PONDRA_SHUFFLE_MEMORY_MB") << 20
}

/// Where node `here` keeps what it spills: `shuffle` in the process's own spill folder (`store::spill_folder`: this
/// user's alone, locked while the process lives, swept once it ends), one folder per job and node (`<job>-<node id>`).
/// The node's own id (`NodeState::id`) is in the path because two nodes in one process share that folder, and they
/// name their buckets the same way: without it they would write over each other's rows (invariant 30). Being the
/// process's, no other user can read the rows, and nothing sweeps a job while its process lives. Err when the process
/// has no spill folder.
pub fn dir(job: &str, here: &NodeState) -> std::io::Result<PathBuf> {
    std::sync::LazyLock::force(&SHUFFLES); // (on the spill disk's room list from the first shuffle that writes)
    Ok(shuffles()?.join(format!("{job}-{}", here.id)))
}

/// What a shuffle's pieces hold on the spill disk: every node's in this process (`ledger::room`).
struct Shuffles;

impl crate::ledger::Holds for Shuffles {
    fn held(&self) -> u64 { held() }
}

// (the process's shuffle folder is one, every node's under it: it is on the spill disk's room list once)
static SHUFFLES: std::sync::LazyLock<Arc<dyn crate::ledger::Holds>> = std::sync::LazyLock::new(|| {
    let shuffles: Arc<dyn crate::ledger::Holds> = Arc::new(Shuffles);
    crate::ledger::holds(&shuffles);
    shuffles
});

/// The `shuffle` folder itself, every node's here.
fn shuffles() -> std::io::Result<PathBuf> { Ok(crate::store::spill_folder()?.join("shuffle")) }

/// One node's rows for one other node, in pieces. Cloning one costs nothing (the pieces are
/// files, or batches behind an Arc), so a bucket can be read again if a step has to be retried;
/// the files go when the job does.
#[derive(Default, Clone)]
pub struct Spill {
    dir: PathBuf,
    name: String,
    schema: Option<SchemaRef>,
    rows: Vec<RecordBatch>, // the piece being filled
    bytes: usize,
    files: Vec<PathBuf>, // the pieces already written
    metrics: Arc<crate::metrics::Metrics>, // its job's node's, which count what it writes and takes in
}

impl Spill {
    /// A bucket that writes its pieces into `dir` as `{name}-{n}.arrow`, counted into `metrics` (its job's node's).
    pub fn new(dir: PathBuf, name: String, metrics: &Arc<crate::metrics::Metrics>) -> Spill {
        Spill { dir, name, metrics: metrics.clone(), ..Default::default() }
    }

    pub fn push(&mut self, batch: RecordBatch) -> Result<()> {
        let batch = crate::answer::compact(batch); // (a shuffle cuts every batch into a piece per node and partition: without it, each piece carries, writes and sends all of the batch's strings; TPC-H q21 wrote 2.5 GB a node, not a tenth of that)
        self.schema.get_or_insert_with(|| batch.schema());
        self.bytes += crate::answer::size(&batch);
        self.rows.push(batch);
        if self.bytes >= piece() {
            self.write()?;
        }
        Ok(())
    }

    /// Write what is in memory as the next piece.
    fn write(&mut self) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let bytes = crate::log::encode_ipc(&self.rows)?;
        crate::store::spill_fits(bytes.len() as u64)?; // (a piece asks for its room first: a full disk refuses it, 53100)
        std::fs::create_dir_all(&self.dir)?;
        let path = self.dir.join(format!("{}-{}.arrow", self.name, self.files.len()));
        std::fs::write(&path, bytes)?;
        crate::metrics::add(&self.metrics.spilled, self.bytes as u64);
        (self.rows, self.bytes) = (vec![], 0);
        self.files.push(path);
        Ok(())
    }

    /// Its pieces in the order they were made: the files, then what is still in memory.
    fn parts(self) -> Vec<Piece> {
        let rows = (!self.rows.is_empty()).then_some(Piece::Rows(self.rows));
        self.files.into_iter().map(Piece::File).chain(rows).collect()
    }

    /// The pieces as bytes, each with its length before it (what `GET /cluster/shuffle` sends and
    /// `receive` reads back). Files are read as they are sent, one at a time.
    pub fn framed(self) -> impl futures::Stream<Item = Result<Vec<u8>, std::io::Error>> {
        futures::stream::iter(self.parts()).then(|piece| async move {
            let bytes = match piece {
                Piece::File(path) => tokio::fs::read(path).await?,
                Piece::Rows(rows) => crate::log::encode_ipc(&rows).map_err(std::io::Error::other)?,
            };
            Ok(frame(&bytes))
        })
    }

    /// How many bytes it holds (what it wrote, plus what is still in memory).
    pub fn bytes(&self) -> u64 {
        self.files.iter().filter_map(|p| std::fs::metadata(p).ok()).map(|m| m.len()).sum::<u64>() + self.bytes as u64
    }

    /// The rows' schema, once something has been put in (None while it is empty).
    pub fn schema(&self) -> Option<SchemaRef> { self.schema.clone() }

    /// How many pieces it holds (what goes on the wire before them).
    pub fn count(&self) -> usize { self.files.len() + usize::from(!self.rows.is_empty()) }

    /// Everything another bucket holds, added to this one: what several threads filled in
    /// parallel becomes the one bucket a node fetches. Two small ones stay in memory.
    pub fn absorb(&mut self, mut other: Spill) -> Result<()> {
        if other.files.is_empty() {
            return other.rows.drain(..).try_for_each(|b| self.push(b));
        }
        self.write()?; // (ours first: a bucket's pieces keep the order they were made in)
        other.write()?;
        self.files.extend(other.files);
        self.schema = self.schema.take().or(other.schema);
        Ok(())
    }

    /// The next `n` pieces of a stream that carries several buckets one after another.
    pub async fn take(dir: PathBuf, name: String, frames: &mut Frames<impl futures::Stream<Item = Result<bytes::Bytes>> + Unpin>, n: usize, metrics: &Arc<crate::metrics::Metrics>) -> Result<Spill> {
        let mut spill = Spill::new(dir, name, metrics);
        for _ in 0..n {
            spill.keep(&frames.next().await?.context("the stream ended early")?)?;
        }
        Ok(spill)
    }

    /// Keep one piece, as it came: written to disk, or in memory if it is the only one and small.
    fn keep(&mut self, piece: &[u8]) -> Result<()> {
        if piece.is_empty() {
            return Ok(());
        }
        crate::metrics::add(&self.metrics.wire, piece.len() as u64);
        if self.files.is_empty() && piece.len() < self::piece() / 8 && self.rows.is_empty() {
            self.rows = crate::log::decode(piece)?;
            self.bytes = self.rows.iter().map(crate::answer::size).sum();
            self.schema = self.rows.first().map(|b| b.schema());
            return Ok(());
        }
        self.write()?; // (anything already in memory becomes a piece of its own)
        std::fs::create_dir_all(&self.dir)?;
        let path = self.dir.join(format!("{}-{}.arrow", self.name, self.files.len()));
        std::fs::write(&path, piece)?;
        self.files.push(path);
        Ok(())
    }
}

/// One piece with its length before it, as `framed` sends them.
pub fn frame(bytes: &[u8]) -> Vec<u8> {
    let mut out = (bytes.len() as u32).to_le_bytes().to_vec();
    out.extend(bytes);
    out
}

/// A stream of length-prefixed pieces, read one at a time — several buckets can follow each other
/// on one connection, each preceded by a frame saying how many pieces it has.
pub struct Frames<S> {
    body: S,
    buf: Vec<u8>,
}

impl<S: futures::Stream<Item = Result<bytes::Bytes>> + Unpin> Frames<S> {
    pub fn new(body: S) -> Frames<S> {
        Frames { body, buf: vec![] }
    }

    /// The next piece, or None where the stream ends.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            if self.buf.len() >= 4 {
                let n = u32::from_le_bytes(self.buf[..4].try_into()?) as usize;
                if self.buf.len() >= 4 + n {
                    let piece = self.buf[4..4 + n].to_vec();
                    self.buf.drain(..4 + n);
                    return Ok(Some(piece));
                }
            }
            match self.body.next().await {
                Some(chunk) => self.buf.extend_from_slice(&chunk?),
                None => {
                    anyhow::ensure!(self.buf.is_empty(), "a piece was cut short");
                    return Ok(None);
                }
            }
        }
    }

    /// The next piece read as a count.
    pub async fn count(&mut self) -> Result<usize> {
        let b = self.next().await?.context("the stream ended early")?;
        Ok(u32::from_le_bytes(b[..].try_into()?) as usize)
    }
}

/// One piece: a file, or rows small enough to have stayed in memory.
#[derive(Debug, Clone)]
enum Piece {
    File(PathBuf),
    Rows(Vec<RecordBatch>),
}

/// Buckets read one after another as one partition, in the order given. Every node lists what
/// it received in node order, so a query adds up the same rows in the same order each time it
/// runs — the same floating-point sum, not one a last digit away (which is all it takes for
/// `x = (SELECT max(x) …)` to find nothing).
pub fn chain(buckets: Vec<Spill>, schema: SchemaRef) -> Arc<dyn PartitionStream> {
    Arc::new(Chain { pieces: buckets.into_iter().flat_map(Spill::parts).collect(), schema })
}

#[derive(Debug)]
struct Chain {
    pieces: Vec<Piece>,
    schema: SchemaRef,
}

impl PartitionStream for Chain {
    fn schema(&self) -> &SchemaRef { &self.schema }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let read = |piece: Piece| async move {
            let rows = match piece {
                Piece::File(path) => crate::log::decode(&tokio::fs::read(path).await?)?,
                Piece::Rows(rows) => rows,
            };
            Ok::<_, anyhow::Error>(futures::stream::iter(rows.into_iter().map(Ok)))
        };
        let stream = futures::stream::iter(self.pieces.clone()).then(read).try_flatten();
        let stream = stream.map(|r: Result<RecordBatch, anyhow::Error>| r.map_err(|e| datafusion::error::DataFusionError::External(e.into())));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

/// Held while a job's spilled results are being sent: what it wrote goes when it is dropped,
/// whether the stream finished or the reader walked away.
pub struct Gone(pub String, pub Arc<NodeState>);

impl Drop for Gone {
    fn drop(&mut self) { clear(&self.0, &self.1) }
}

/// Everything a job spilled on node `here`.
pub fn clear(job: &str, here: &NodeState) {
    if let Ok(path) = dir(job, here) {
        let _ = std::fs::remove_dir_all(path);
    }
}

/// Bytes under this process's shuffle scratch, every node's here (what the process holds: `Shuffles`).
fn held() -> u64 { shuffles().map(|base| walk(&base)).unwrap_or(0) }

/// Bytes under node `here`'s shuffle scratch, its jobs' folders alone (for `/metrics`).
pub fn held_by(here: &NodeState) -> u64 {
    let Ok(entries) = shuffles().and_then(std::fs::read_dir) else { return 0 };
    let mine = format!("-{}", here.id);
    entries.flatten().filter(|e| e.file_name().to_string_lossy().ends_with(&mine)).map(|e| walk(&e.path())).sum()
}

/// Bytes under folder `p`, all the way down.
fn walk(p: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(p) else { return 0 };
    entries.flatten().map(|e| match e.path().is_dir() {
        true => walk(&e.path()),
        false => e.metadata().map(|m| m.len()).unwrap_or(0),
    }).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_jobs_folder_is_inside_the_process_spill_folder() {
        let folder = crate::store::spill_folder().expect("this process's spill folder");
        let node = NodeState::unhosted();
        let job = dir("j", &node).expect("a job's folder");
        assert_eq!(job.parent(), Some(folder.join("shuffle").as_path()), "{}", job.display());
        assert_eq!(job.file_name().unwrap().to_string_lossy(), format!("j-{}", node.id), "named by the job and the node's id");
    }

    #[cfg(unix)]
    #[test]
    fn the_folder_above_the_process_folder_is_this_users_alone() {
        use std::os::unix::fs::PermissionsExt;
        let folder = crate::store::spill_folder().expect("this process's spill folder");
        let user = folder.parent().expect("the user's folder, which holds the process's");
        assert_eq!(std::fs::metadata(user).unwrap().permissions().mode() & 0o777, 0o700);
    }

    /// A bucket counts on its job's node: what one node sends another counts as the receiver's wire bytes alone.
    #[tokio::test]
    async fn two_nodes_buckets_count_apart() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use std::sync::atomic::Ordering::Relaxed;
        let (one, other) = (NodeState::unhosted(), NodeState::unhosted());
        let job = format!("counted-{}", uuid::Uuid::new_v4().simple());
        let mut sent = Spill::new(dir(&job, &other).unwrap(), "sent".into(), &other.metrics);
        sent.push(RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef)]).unwrap()).unwrap();
        let pieces = sent.count();
        let body = sent.framed().map(|f| f.map(bytes::Bytes::from).map_err(anyhow::Error::from)).boxed();
        let got = Spill::take(dir(&job, &one).unwrap(), "got".into(), &mut Frames::new(body), pieces, &one.metrics).await.unwrap();
        assert_eq!(got.count(), 1);
        assert!(one.metrics.wire.load(Relaxed) > 0, "the receiver's");
        assert_eq!(other.metrics.wire.load(Relaxed), 0, "not the sender's");
        clear(&job, &one);
        clear(&job, &other);
    }

    /// Two nodes in one process run one job (a cluster's, in a test): each spills into a folder of its own, its disk
    /// gauge counts that folder alone, and clearing one's leaves the other's.
    #[test]
    fn two_nodes_jobs_keep_apart() {
        let (one, other) = (NodeState::unhosted(), NodeState::unhosted());
        let job = format!("apart-{}", uuid::Uuid::new_v4().simple());
        let (a, b) = (dir(&job, &one).unwrap(), dir(&job, &other).unwrap());
        assert_ne!(a, b, "a folder each");
        for (d, n) in [(&a, 10), (&b, 3)] {
            std::fs::create_dir_all(d).unwrap();
            std::fs::write(d.join("out-0.arrow"), vec![0u8; n]).unwrap();
        }
        assert_eq!((held_by(&one), held_by(&other)), (10, 3), "each its own folder's bytes");
        clear(&job, &other);
        assert!(!b.exists() && a.exists(), "the other's folder gone, this one's kept");
        assert_eq!((held_by(&one), held_by(&other)), (10, 0));
        clear(&job, &one);
        assert!(!a.exists());
    }
}
