//! Shuffle buckets that don't have to fit in memory.
//!
//! A step's output for another node is held in memory while it is small and written to this
//! node's scratch disk beyond that — Arrow IPC, one file per piece (`PONDRA_SHUFFLE_MEMORY_MB`). The next
//! step reads it back a piece at a time, here or over HTTP, so what a shuffle can move is bounded
//! by disk, not by memory. A piece is the unit everywhere: it is what is written and what crosses
//! the wire (length-prefixed, `Frames`); a partition of the next step reads a chain of them, in
//! node order, so the same query adds up the same rows the same way every time, each piece as soon
//! as it is in (`Fill`, `streamed`). Everything a job wrote goes when the job does.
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
    files: Vec<PathBuf>, // the pieces already written…
    wrote: u64, // …and what their rows took before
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
        let bytes = crate::log::encode_piece(&self.rows)?;
        crate::store::spill_fits(bytes.len() as u64)?; // (a piece asks for its room first: a full disk refuses it, 53100)
        std::fs::create_dir_all(&self.dir)?;
        let path = self.dir.join(format!("{}-{}.arrow", self.name, self.files.len()));
        std::fs::write(&path, bytes)?;
        crate::metrics::add(&self.metrics.spilled, self.bytes as u64);
        self.wrote += self.bytes as u64;
        (self.rows, self.bytes) = (vec![], 0);
        self.files.push(path);
        Ok(())
    }

    /// Its pieces in the order they were made: the files, then what is still in memory.
    fn parts(self) -> Vec<Piece> {
        let rows = (!self.rows.is_empty()).then_some(Piece::Rows(self.rows, self.bytes as u64));
        self.files.into_iter().map(Piece::File).chain(rows).collect()
    }

    /// The pieces as bytes, each with its length before it (what `GET /cluster/shuffle` sends and
    /// `receive` reads back). Files are read as they are sent, one at a time.
    pub fn framed(self) -> impl futures::Stream<Item = Result<Vec<u8>, std::io::Error>> {
        futures::stream::iter(self.parts()).then(|piece| async move {
            let bytes = match piece {
                Piece::File(path) => tokio::fs::read(path).await?,
                Piece::Rows(rows, _) => crate::log::encode_piece(&rows).map_err(std::io::Error::other)?,
            };
            Ok(frame(&bytes))
        })
    }

    /// How many bytes its rows take: those in memory, and those it wrote as they were before (a file is LZ4, and a partition
    /// that went to disk would look a third of one that didn't: `skew::adapt` weighs them against each other). A piece that
    /// came from another node counts as it came.
    pub fn bytes(&self) -> u64 { self.wrote + self.bytes as u64 }

    /// The bytes of rows it holds in memory (what giving back a kept bucket can write: `spmd::Kept`, step 11.6).
    pub fn in_memory(&self) -> usize { if self.rows.is_empty() { 0 } else { self.bytes } }

    /// Which rows it holds in memory, as an address: the same for each of a bucket's copies (a whole exchange's bucket is
    /// kept once for every member, `vec![..; n]`: one set of rows under n entries), so a bucket's rows count once. None
    /// when it holds none in memory.
    pub fn rows_id(&self) -> Option<usize> { self.rows.first()?.columns().first().map(|c| Arc::as_ptr(c) as *const () as usize) }

    /// Writes the rows it holds in memory to its disk, as its next piece (its pieces stay in order: the files, then
    /// these), and says how many bytes of memory that let go. `copies` are its clones kept beside it (the same rows,
    /// name and pieces: `rows_id`): the rows are written once, and each copy takes the written piece in place of them.
    /// None are written while anything else holds them too (a step or another member's take reading this bucket now):
    /// that would free nothing.
    pub fn put_down(&mut self, copies: &mut [&mut Spill]) -> Result<usize> {
        let holders = 1 + copies.len();
        let read_now = self.rows.iter().any(|b| b.columns().iter().any(|c| Arc::strong_count(c) > holders));
        let alike = copies.iter().all(|c| c.rows_id() == self.rows_id() && c.name == self.name && c.files == self.files);
        if self.rows.is_empty() || read_now || !alike {
            return Ok(0);
        }
        let bytes = self.bytes;
        self.write()?;
        let piece = self.files.last().cloned().expect("the piece just written");
        for c in copies {
            (c.rows, c.bytes, c.wrote) = (vec![], 0, self.wrote);
            c.files.push(piece.clone());
        }
        Ok(bytes)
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
        self.wrote += other.wrote;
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
        self.wrote += piece.len() as u64;
        Ok(())
    }
}

/// A run's buckets (a step's partition's: `spmd::scatter`, `drain`), the rows they hold in memory counted on the node's
/// memory as a spiller's (`held`): a bucket's rows go to its disk as a piece once they pass a piece's size
/// (`PONDRA_SHUFFLE_MEMORY_MB`), or, the biggest bucket first, as soon as the node's memory refuses more. So a step's
/// buckets hold no more than its share of the line, however many nodes and partitions they are cut for: without it each
/// held its 64 MB, and a GROUP BY's 48 buckets a node (3 nodes, 4 partitions, each of 4 runs) held 0.8 GB over a 0.25 GB
/// line (B1d), more with every core. Once the step is done its buckets are the ledger's, kept (`spmd::Kept`, 11.6).
pub struct Buckets {
    all: Vec<Spill>,
    held: datafusion::execution::memory_pool::MemoryReservation,
}

impl Buckets {
    /// `all`, counted on `pool` as `name`.
    pub fn new(all: Vec<Spill>, name: String, pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>) -> Buckets {
        Buckets { all, held: datafusion::execution::memory_pool::MemoryConsumer::new(name).with_can_spill(true).register(pool) }
    }

    /// `batch` into bucket `i`; while the memory refuses its rows, the biggest bucket's go to disk (`i`'s, with them, at the
    /// latest). Counted: what the buckets hold in memory, always (`Spill::in_memory`).
    pub fn push(&mut self, i: usize, batch: RecordBatch) -> Result<()> {
        let before = self.all[i].in_memory();
        self.all[i].push(batch)?;
        let after = self.all[i].in_memory();
        if after < before {
            self.held.shrink(before); // (a piece written: the new rows with it)
            return Ok(());
        }
        let more = after - before;
        while more > 0 && self.held.try_grow(more).is_err() {
            let big = (0..self.all.len()).max_by_key(|&j| self.all[j].in_memory()).expect("bucket i holds rows");
            let freed = self.all[big].in_memory();
            self.all[big].write()?;
            if big == i {
                self.held.shrink(freed - more); // (the new rows went with it, never counted)
                return Ok(());
            }
            self.held.shrink(freed);
        }
        Ok(())
    }

    /// The buckets, no longer counted here.
    pub fn into_inner(self) -> Vec<Spill> { self.all }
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

/// One piece: a file, or rows small enough to have stayed in memory, with the bytes its node counted it at
/// (`pondra_shuffle_received_bytes_total`: a piece's bytes as they came, or a bucket's own as `Spill::bytes` holds them).
#[derive(Debug, Clone)]
enum Piece {
    File(PathBuf),
    Rows(Vec<RecordBatch>, u64),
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
                Piece::Rows(rows, _) => rows,
            };
            Ok::<_, anyhow::Error>(futures::stream::iter(rows.into_iter().map(Ok)))
        };
        let stream = futures::stream::iter(self.pieces.clone()).then(read).try_flatten();
        let stream = stream.map(|r: Result<RecordBatch, anyhow::Error>| r.map_err(|e| datafusion::error::DataFusionError::External(e.into())));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

/// A bucket that fills while it is read (redesign step 11, piece 11.4a): the pieces a take has brought in so far, in the
/// order they came, then its end, or why it has none. A take fills it as the pieces arrive (`spmd::pieces`), and the
/// partition above reads each piece as soon as it is in (`counted`), so a step's operators start on a bucket's first
/// piece, not after every sender's last. A clone is the same bucket.
#[derive(Clone)]
pub struct Fill(tokio::sync::watch::Receiver<Filled>);

/// What a `Fill` holds so far.
#[derive(Default)]
struct Filled {
    pieces: Vec<Piece>,
    end: Option<std::result::Result<(), (&'static str, String)>>, // (its error's SQLSTATE and words: an error isn't Clone, and every reader of the bucket gets it)
}

impl Fill {
    /// A bucket already whole (this node's own, kept by the step that made it).
    pub fn whole(bucket: Spill) -> Fill {
        let (_, rx) = tokio::sync::watch::channel(Filled { pieces: bucket.parts(), end: Some(Ok(())) });
        Fill(rx)
    }

    /// Its pieces as they come in, in order; Err where its take failed, or ended without saying its bucket was whole.
    fn pieces(self, waits: Arc<Waits>, waited: datafusion::physical_plan::metrics::Time) -> impl futures::Stream<Item = Result<Piece>> {
        futures::stream::try_unfold((self.0, 0), move |(mut rx, i)| {
            let (waits, waited) = (waits.clone(), waited.clone());
            async move {
                loop {
                    let next = {
                        let held = rx.borrow_and_update();
                        match (held.pieces.get(i), &held.end) {
                            (Some(p), _) => Some(Some(p.clone())),
                            (None, Some(Ok(()))) => Some(None),
                            (None, Some(Err((code, said)))) => return Err(crate::codes::coded(code, said.clone())),
                            (None, None) => None,
                        }
                    };
                    match next {
                        Some(Some(p)) => return Ok(Some((p, (rx, i + 1)))),
                        Some(None) => return Ok(None),
                        None => {
                            waits.start();
                            let timer = waited.timer(); // (this bucket's own wait: `Counted`)
                            let changed = rx.changed().await;
                            (drop(timer), waits.stop());
                            // (its filler gone: what it sent last is still read, and a bucket it never ended is an error, never a short one)
                            if changed.is_err() && rx.borrow().pieces.len() <= i && rx.borrow().end.is_none() {
                                anyhow::bail!("a take ended before its bucket did");
                            }
                        }
                    }
                }
            }
        })
    }
}

/// What fills a `Fill`: a take's, which keeps each piece as it comes (on this node's disk, or in memory while it is
/// small) and says when the bucket is whole, or why it isn't.
pub struct Filler {
    tx: tokio::sync::watch::Sender<Filled>,
    dir: PathBuf,
    name: String,
    made: usize, // files written so far
    held: usize, // bytes it keeps in memory
    metrics: Arc<crate::metrics::Metrics>,
}

impl Filler {
    /// An empty bucket and what fills it, writing its pieces into `dir` as `{name}-{n}.arrow`, counted into `metrics`
    /// (its job's node's).
    pub fn new(dir: PathBuf, name: String, metrics: &Arc<crate::metrics::Metrics>) -> (Filler, Fill) {
        let (tx, rx) = tokio::sync::watch::channel(Filled::default());
        (Filler { tx, dir, name, made: 0, held: 0, metrics: metrics.clone() }, Fill(rx))
    }

    /// Keep one piece, as it came: in memory while what the bucket keeps there stays small (an eighth of a piece, as a
    /// bucket read whole keeps its one small piece: `Spill::keep`), else written to disk.
    pub fn keep(&mut self, piece: &[u8]) -> Result<()> {
        if piece.is_empty() {
            return Ok(());
        }
        crate::metrics::add(&self.metrics.wire, piece.len() as u64);
        crate::metrics::add(&self.metrics.received, piece.len() as u64);
        let kept = match self.held + piece.len() < self::piece() / 8 {
            true => {
                self.held += piece.len();
                Piece::Rows(crate::log::decode(piece)?, piece.len() as u64)
            }
            false => {
                // (into its job's folder, which its take made: one cleared since, its job over, fails the write)
                let path = self.dir.join(format!("{}-{}.arrow", self.name, self.made));
                std::fs::write(&path, piece)?;
                self.made += 1;
                Piece::File(path)
            }
        };
        self.tx.send_modify(|f| f.pieces.push(kept));
        Ok(())
    }

    /// The bucket is whole.
    pub fn end(self) { self.tx.send_modify(|f| f.end = Some(Ok(()))); }

    /// The bucket is `bucket`, whole: one this node made (a streamed job's own, once its step has kept it).
    pub fn adopt(self, bucket: Spill) {
        self.tx.send_modify(|f| {
            f.pieces.extend(bucket.parts());
            f.end = Some(Ok(()));
        });
    }

    /// The bucket won't be whole: `e` is what its readers get, its SQLSTATE kept.
    pub fn fail(self, e: &anyhow::Error) { self.tx.send_modify(|f| f.end = Some(Err((crate::codes::of(e), format!("{e:#}"))))); }

    /// Nobody reads the bucket any more (the step that took it ended, or was given up on).
    pub fn unread(&self) -> bool { self.tx.is_closed() }
}

/// How long a step's partitions waited for pieces still on their way: the time at least one of them waited, added to
/// its node's `wait_us` (`pondra_shuffle_wait_seconds_total`) as each wait ends.
pub struct Waits {
    waiting: std::sync::Mutex<(usize, Option<crate::clock::Instant>)>,
    metrics: Arc<crate::metrics::Metrics>,
}

impl Waits {
    pub fn new(metrics: &Arc<crate::metrics::Metrics>) -> Arc<Waits> { Arc::new(Waits { waiting: Default::default(), metrics: metrics.clone() }) }

    fn start(&self) {
        let mut w = self.waiting.lock().unwrap_or_else(|e| e.into_inner());
        w.0 += 1;
        w.1.get_or_insert_with(crate::clock::Instant::now);
    }

    fn stop(&self) {
        let mut w = self.waiting.lock().unwrap_or_else(|e| e.into_inner());
        w.0 -= 1;
        if w.0 == 0 {
            if let Some(since) = w.1.take() {
                crate::metrics::add(&self.metrics.wait_us, since.elapsed().as_micros() as u64);
            }
        }
    }
}

/// What an exchange counts of one sender's bucket as it reads it (`spmd::ExchangeExec`, step 11.2): its rows, its pieces'
/// bytes as its node counted them in (`Piece`), and the time it waited for a piece still on its way.
#[derive(Clone, Debug, Default)]
pub struct Counted {
    pub rows: datafusion::physical_plan::metrics::Count,
    pub bytes: datafusion::physical_plan::metrics::Count,
    pub waited: datafusion::physical_plan::metrics::Time,
    pub all: datafusion::physical_plan::metrics::Count, // (every sender's rows: the reader's `output_rows`)
}

/// Buckets read one after another as one partition, each as it fills, in the order given (node order, as `chain`'s),
/// each counting what it brings as it is read (`Counted`), every batch checked against `schema`: a member that planned
/// the query apart is an error, never rows of another shape.
pub fn counted(buckets: Vec<(Fill, Counted)>, schema: SchemaRef, waits: Arc<Waits>) -> Arc<dyn PartitionStream> {
    Arc::new(Streamed { buckets, schema, waits })
}

/// `counted`, counting into nothing (tests that read buckets alone).
#[cfg(test)]
pub fn streamed(buckets: Vec<Fill>, schema: SchemaRef, waits: Arc<Waits>) -> Arc<dyn PartitionStream> { counted(buckets.into_iter().map(|b| (b, Counted::default())).collect(), schema, waits) }

struct Streamed {
    buckets: Vec<(Fill, Counted)>,
    schema: SchemaRef,
    waits: Arc<Waits>,
}

impl std::fmt::Debug for Streamed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "Streamed({} buckets)", self.buckets.len()) }
}

impl PartitionStream for Streamed {
    fn schema(&self) -> &SchemaRef { &self.schema }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = self.schema.clone();
        let read = move |(piece, counted): (Piece, Counted)| {
            let schema = schema.clone();
            async move {
                let (rows, bytes) = match piece {
                    Piece::File(path) => {
                        let bytes = tokio::fs::read(path).await?;
                        (crate::log::decode(&bytes)?, bytes.len() as u64)
                    }
                    Piece::Rows(rows, bytes) => (rows, bytes),
                };
                if let Some(other) = rows.iter().map(|b| b.schema()).find(|s| s.fields() != schema.fields()) {
                    anyhow::bail!("nodes planned the query differently: {schema:?} / {other:?}");
                }
                let n = rows.iter().map(RecordBatch::num_rows).sum();
                (counted.bytes.add(bytes as usize), counted.rows.add(n), counted.all.add(n));
                Ok::<_, anyhow::Error>(futures::stream::iter(rows.into_iter().map(Ok)))
            }
        };
        let waits = self.waits.clone();
        let pieces = futures::stream::iter(self.buckets.clone()).flat_map(move |(b, c)| b.pieces(waits.clone(), c.waited.clone()).map(move |p| p.map(|p| (p, c.clone()))).boxed());
        let stream = pieces.and_then(read).try_flatten().map_err(crate::codes::for_datafusion);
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

    /// A run's buckets hold in memory only what the node's memory lets them (B1d): under a 1 MB line, 15 MB dealt over 12
    /// buckets (each far under a piece's 64 MB, so without it all of it stays in memory) go to disk as they fill, the
    /// biggest first, every row still there in its order; the memory is given back with the buckets.
    #[tokio::test]
    async fn buckets_hold_no_more_than_the_memory_lets_them() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use std::sync::atomic::Ordering::Relaxed;
        let node = NodeState::unhosted();
        let job = format!("held-{}", uuid::Uuid::new_v4().simple());
        let (line, n, rows) = (1usize << 20, 12, 8192i64);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(line));
        let mut buckets = Buckets::new((0..n).map(|i| Spill::new(dir(&job, &node).unwrap(), format!("b{i}"), &node.metrics)).collect(), "a test's".into(), &pool);
        let batch = |k: i64| RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from_iter_values(k * rows..(k + 1) * rows)) as ArrayRef)]).unwrap(); // (64 KB)
        let mut most = 0;
        for k in 0..240 {
            buckets.push(k % n, batch(k as i64)).unwrap();
            most = most.max(pool.reserved());
        }
        assert!(most > 0 && most <= line, "held at most the line: {most}");
        let all = buckets.into_inner();
        assert_eq!(pool.reserved(), 0, "given back with the buckets");
        assert!(all.iter().all(|b| b.files.len() > 1), "each bucket went to disk in pieces: {:?}", all.iter().map(|b| b.files.len()).collect::<Vec<_>>());
        assert!(node.metrics.spilled.load(Relaxed) > 0, "counted as spilled");
        let schema = batch(0).schema();
        for (i, bucket) in all.into_iter().enumerate() {
            let got: Vec<i64> = chain(vec![bucket], schema.clone()).execute(Arc::new(TaskContext::default())).try_collect::<Vec<_>>().await.unwrap().iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect();
            let want: Vec<i64> = (0..240).filter(|k| k % n == i).flat_map(|k| k as i64 * rows..(k as i64 + 1) * rows).collect();
            assert!(got == want, "bucket {i}: every row, in order ({} of {})", got.len(), want.len());
        }
        clear(&job, &node);
    }

    /// 12-22 hunt F1: a bucket of long strings holds no more than the memory lets it either: they came as views, each
    /// counted as its own 16 bytes, so 16 MB of them stayed in memory under a 1 MB line.
    #[tokio::test]
    async fn a_buckets_long_strings_count_as_what_they_hold() {
        use datafusion::arrow::array::{ArrayRef, StringViewArray};
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        let node = NodeState::unhosted();
        let job = format!("strings-{}", uuid::Uuid::new_v4().simple());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let mut buckets = Buckets::new(vec![Spill::new(dir(&job, &node).unwrap(), "b".into(), &node.metrics)], "a test's".into(), &pool);
        for k in 0..8 {
            let rows = StringViewArray::from_iter_values((0..200).map(|i| format!("{:02000}", k * 200 + i))); // (0.4 MB)
            buckets.push(0, RecordBatch::try_from_iter([("s", Arc::new(rows) as ArrayRef)]).unwrap()).unwrap();
        }
        let bucket = buckets.into_inner().pop().unwrap();
        assert!(bucket.files.len() >= 2 && bucket.in_memory() <= 1 << 20, "{} pieces on disk, {} bytes in memory", bucket.files.len(), bucket.in_memory());
        // (a partition's size is its rows', on disk or not: these zeros take a hundredth of it as files)
        assert!((3_200_000..3_300_000).contains(&bucket.bytes()), "{}", bucket.bytes());
        let mut both = Spill::new(dir(&job, &node).unwrap(), "both".into(), &node.metrics);
        both.absorb(bucket.clone()).unwrap();
        assert_eq!(both.bytes(), bucket.bytes());
        clear(&job, &node);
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

    /// A filling bucket is read as it fills (redesign step 11, piece 11.4a): its first piece before its last is in. A take
    /// that ended without saying its bucket was whole is an error, never a short bucket, and a failed take's SQLSTATE
    /// reaches every reader.
    #[tokio::test]
    async fn a_filling_bucket_is_read_as_it_fills_and_a_cut_one_is_an_error() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        let node = NodeState::unhosted();
        let job = format!("filling-{}", uuid::Uuid::new_v4().simple());
        let batch = |v: i64| RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![v])) as ArrayRef)]).unwrap();
        let (schema, piece) = (batch(0).schema(), |v| crate::log::encode_ipc(&[batch(v)]).unwrap());
        let (ctx, waits) = (Arc::new(TaskContext::default()), Waits::new(&node.metrics));
        let read = |fill: Fill| streamed(vec![fill], schema.clone(), waits.clone()).execute(ctx.clone());
        let five = std::time::Duration::from_secs(5);
        let v = |b: &RecordBatch| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);

        let (mut filler, fill) = Filler::new(dir(&job, &node).unwrap(), "whole".into(), &node.metrics);
        let mut rows = read(fill);
        filler.keep(&piece(1)).unwrap();
        let first = tokio::time::timeout(five, rows.next()).await.expect("the first piece, before the bucket is whole").unwrap().unwrap();
        assert_eq!(v(&first), 1);
        filler.keep(&piece(2)).unwrap();
        filler.end();
        let rest: Vec<RecordBatch> = tokio::time::timeout(five, rows.try_collect()).await.unwrap().unwrap();
        assert_eq!(rest.iter().map(v).collect::<Vec<_>>(), [2]);

        let (mut filler, fill) = Filler::new(dir(&job, &node).unwrap(), "cut".into(), &node.metrics);
        filler.keep(&piece(3)).unwrap();
        drop(filler); // (its take gone, the bucket never said whole)
        let cut = tokio::time::timeout(five, read(fill).try_collect::<Vec<_>>()).await.unwrap().expect_err("a cut bucket is an error, never a short one");
        assert!(cut.to_string().contains("a take ended before its bucket did"), "{cut}");

        let (filler, fill) = Filler::new(dir(&job, &node).unwrap(), "failed".into(), &node.metrics);
        filler.fail(&crate::codes::coded("53100", "the disk is full"));
        for _ in 0..2 {
            let e = tokio::time::timeout(five, read(fill.clone()).try_collect::<Vec<_>>()).await.unwrap().expect_err("every reader gets the take's error");
            assert_eq!(crate::codes::of(&anyhow::Error::from(e)), "53100");
        }
        clear(&job, &node);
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
