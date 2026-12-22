//! Where a shuffle's pieces wait between its steps (redesign step 11, piece 11.3), named by job, exchange, sender,
//! receiver and partition. A step puts what it made for each member (`Pieces::put`); each member's next step takes what
//! every sender made for it (`take`), each bucket read in as it comes and read by the step as it fills (`spill::Fill`,
//! piece 11.4a); the job's end lets them go (`gone`). A bucket is kept until the job ends, not
//! taken away, so a step that is tried again reads it again. Two ways, chosen by the coordinator for the whole job
//! (`Shuffle::in_store`, from its node's `NodeState::pieces_in_store`):
//! - `Members`, a node's: the member that made them keeps them (in memory, then on its disk: `spill.rs`), and the
//!   others take theirs from it over the dial (`GET /cluster/shuffle`, answered by `served`). A job's end, however it
//!   ends, has every member forget it (`spmd::let_go`); a job a member wasn't told of goes with the sweep (`spmd::gc`).
//! - `InStore`: each sender writes them to the lake's store, one object per exchange, sender and receiver
//!   (`.shuffle/<job>/<exchange>/<sender>-<receiver>`), and each receiver reads its own from there: no member asks
//!   another for pieces, and a sender's pieces outlast it. The coordinator deletes the job's objects when it ends. For a
//!   form whose members can't reach each other's disks; today only the sim's members use it, so every shuffle test can
//!   run both ways (`sim::Faults::keep_pieces_in_store`). Before a form makes it its default it needs a sweep of what a
//!   coordinator that died left behind, and an index of each object's partitions, so a skew split's read of one
//!   partition is one ranged read, not the whole object (`take`). The prefix starts with a dot, so whatever lists a
//!   lake's own content skips it by the rule a lake's `.versions` meets (`sync::hidden`).
use super::{Job, Shuffle, Source};
use crate::spill::{Fill, Filler, Spill};
use crate::node_state::NodeState;
use crate::store::{Lake, Store};
use anyhow::{ensure, Context, Result};
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use std::sync::Arc;

/// Where a shuffle's pieces wait (the module's doc).
pub(super) trait Pieces: Send + Sync {
    /// Sender `sh.me`'s buckets of exchange `sh.step`, kept for its receivers: `made[to]`, one per partition.
    fn put<'a>(&'a self, job: &'a Job, sh: &'a Shuffle, made: Vec<Vec<Spill>>) -> BoxFuture<'a, Result<()>>;

    /// What member `from` (where its pieces lie: `Shuffle::sources`) made of exchange `k` for member `to`: its `parts` partitions, or `part`
    /// alone, each a bucket that fills as its pieces come in onto this node, read in on a task of `here`'s, the node serving
    /// the step (`filled`): a step's takes are the request's that serves it, and a job adopted from the node it was made on,
    /// started beside it (ADR-077), outlives that node's halt. A sender with fewer partitions (an all-gather's one) leaves the
    /// rest empty.
    fn take(&self, job: &Arc<Job>, here: &Arc<NodeState>, sh: &Shuffle, from: &Source, k: usize, to: usize, part: Option<usize>, parts: usize) -> Result<Vec<Fill>>;

    /// The coordinator's job `id` has ended, its last step in or given up on: nobody takes its pieces any more.
    fn gone<'a>(&'a self, id: &'a str) -> BoxFuture<'a, ()>;
}

/// The way of a job whose coordinator chose `in_store` (`Shuffle::in_store`), on lake `lake`.
pub(super) fn of(lake: &Lake, in_store: bool) -> Arc<dyn Pieces> {
    match in_store {
        true => Arc::new(InStore(lake.store.clone())),
        false => Arc::new(Members),
    }
}

/// The name a received bucket's pieces take on this node's disk: by exchange, receiver, sender and partition, with a
/// second try's mark (`r`), so a first try still finishing here never writes over them.
fn named(sh: &Shuffle, k: usize, to: usize, from: &str, part: Option<usize>) -> String {
    let r = sh.tried();
    format!("in-{k}{r}-{to}-{}{}", from.replace(':', "_"), part.map(|q| format!("-p{q}")).unwrap_or_default())
}

/// A bucket's partitions, or just one of them.
pub(super) fn one(bucket: Vec<Spill>, part: Option<usize>) -> Vec<Spill> {
    match part {
        Some(q) => bucket.get(q).cloned().into_iter().collect(),
        None => bucket,
    }
}

/// This node's own buckets, whole already, as `take` gives them: `part`'s one, or `parts` of them, the missing ones
/// empty. More than `parts` is an error, as a member's reply with more is (`read_into`).
fn whole(job: &Job, bucket: Vec<Spill>, part: Option<usize>, parts: usize) -> Result<Vec<Fill>> {
    let n = if part.is_some() { 1 } else { parts };
    ensure!(bucket.len() <= n, "this member made {} partitions where the exchange has {n}: the members planned the query apart", bucket.len());
    crate::metrics::add(&job.node.metrics.received, bucket.iter().map(|s| s.bytes()).sum());
    let mut out: Vec<Fill> = bucket.into_iter().map(Fill::whole).collect();
    out.resize_with(n, || Fill::whole(Spill::default()));
    Ok(out)
}

/// The buckets of a take from `from` (a member's address, or its number): `parts` of them, or `part`'s one, filled on a
/// task of `here`'s, the node serving the step (`Pieces::take`), from the frames `body` brings (what `reply` framed), each as its pieces come; `pick` is the
/// one partition of those it brings to keep (a store's object holds them all; a member sends the one asked for). A
/// take that fails fails every bucket it hadn't ended, and one nobody reads any more (its step ended, or was given
/// up on) stops at its next piece. The pieces take names of their own on this node's disk (`named`).
#[allow(clippy::too_many_arguments)]
fn filled(job: &Job, here: &Arc<NodeState>, sh: &Shuffle, k: usize, to: usize, from: &str, part: Option<usize>, parts: usize, pick: Option<usize>, host: Option<String>, body: impl std::future::Future<Output = Result<futures::stream::BoxStream<'static, Result<bytes::Bytes>>>> + Send + 'static) -> Result<Vec<Fill>> {
    let (dir, name) = (crate::spill::dir(&job.id, &job.node)?, named(sh, k, to, from, part)); // (the job's key: a stand-in's apart)
    std::fs::create_dir_all(&dir)?; // (once, here: a piece written after the job's folder was cleared fails, and never brings it back)
    let n = if part.is_some() { 1 } else { parts };
    let (fillers, fills): (std::collections::VecDeque<Filler>, Vec<Fill>) = (0..n).map(|p| Filler::new(dir.clone(), format!("{name}-{p}"), &job.node.metrics)).unzip();
    let asks = here.clone(); // (the job's folder and counters are its own: `Job::node`)
    let _ = here.tasks.aside(crate::auth::caller(), async move { // (as the step that starts it: it reads no table, only the sender's pieces)
        let mut fillers = fillers;
        let read = async {
            let body = body.await?;
            read_into(body, &mut fillers, pick).await
        };
        // (from a member: given up if it stops answering, as a frozen one does, so its pieces are taken again from its
        // stand-in, 11.5d; from the store: nobody to ask)
        let read = match &host {
            Some(host) => super::while_answers(&asks, host, read).await,
            None => read.await,
        };
        if let Err(e) = read {
            fillers.into_iter().for_each(|f| f.fail(&e));
        }
    });
    Ok(fills)
}

/// What `reply` framed for a shuffle, read from `body` into `into`, in order: every partition (the sender's may be
/// fewer, and the rest end empty), or `only` the one, into its one bucket, the others' pieces read past. Each bucket is
/// ended as its last piece is in, and taken off `into`; what is left on it when this fails, its caller fails.
async fn read_into(body: futures::stream::BoxStream<'static, Result<bytes::Bytes>>, into: &mut std::collections::VecDeque<Filler>, only: Option<usize>) -> Result<()> {
    let mut frames = crate::spill::Frames::new(body);
    frames.next().await?.context("an empty reply")?; // (a shuffle's shape: none)
    let sent = frames.count().await?;
    ensure!(only.is_some() || sent <= into.len(), "a member sent {sent} partitions where the exchange has {}: the members planned the query apart", into.len());
    for p in 0..sent {
        let (pieces, mine) = (frames.count().await?, only.is_none_or(|q| q == p));
        for _ in 0..pieces {
            let piece = frames.next().await?.context("the stream ended early")?;
            if into.iter().all(Filler::unread) {
                return Ok(()); // (nobody reads them any more)
            }
            if mine {
                into.front_mut().context("more partitions than asked for")?.keep(&piece)?;
            }
        }
        if mine {
            into.pop_front().context("more partitions than asked for")?.end();
        }
    }
    while let Some(empty) = into.pop_front() {
        empty.end();
    }
    Ok(())
}

/// Kept by the members that made them, and taken from them over the dial.
struct Members;

/// Member `to`'s buckets of exchange `exchange`, as this member kept them. A step that ran here keeps one for every
/// member, so a missing one means that step never ran here: an error, never an empty bucket (which would answer as if
/// this member's share were empty).
pub(super) fn kept(job: &Job, exchange: usize, to: usize) -> Result<Vec<Spill>> {
    job.buckets.lock().unwrap().get(&(exchange, to)).cloned().with_context(|| format!("shuffle {}: step {exchange} hasn't run on this node", job.id))
}

/// `kept`, once step `exchange` has put them here (a streamed job's take can come first: redesign step 11, piece
/// 11.4b): an error if that step failed here, with its SQLSTATE, or the job was given up on here (`spmd::forget`). Its
/// caller bounds the wait (`spmd::WAITED`).
pub(super) async fn kept_when(job: &Job, exchange: usize, to: usize) -> Result<Vec<Spill>> {
    let mut steps = job.steps.subscribe();
    loop {
        let now = {
            let s = steps.borrow_and_update();
            match s.put.get(&exchange) {
                Some(Ok(())) => Some(Ok(())),
                Some(Err((code, said))) => Some(Err(crate::codes::coded(code, format!("shuffle {}: step {exchange} failed here: {said}", job.id)))),
                None if s.forgotten => Some(Err(anyhow::anyhow!("shuffle abandoned"))),
                None => None,
            }
        };
        match now {
            Some(put) => return put.and_then(|()| kept(job, exchange, to)),
            None => steps.changed().await?,
        }
    }
}

/// This node's own buckets of a streamed job's exchange `k` for member `to`, as `take` gives them, while the step that
/// makes them may still be on its way: whole once it has put them (`kept_when`), on a task of `here`'s (`Pieces::take`), or
/// failed as that step failed.
fn later(job: &Arc<Job>, here: &NodeState, k: usize, to: usize, part: Option<usize>, parts: usize) -> Result<Vec<Fill>> {
    let dir = crate::spill::dir(&job.id, &job.node)?;
    let n = if part.is_some() { 1 } else { parts };
    let (fillers, fills): (Vec<Filler>, Vec<Fill>) = (0..n).map(|p| Filler::new(dir.clone(), format!("own-{k}-{to}-{p}"), &job.node.metrics)).unzip();
    let (job, tasks) = (job.clone(), &here.tasks);
    let _ = tasks.aside(crate::auth::caller(), async move { // (as the step that starts it, as `filled`'s)
        let kept = tokio::time::timeout(super::WAITED, kept_when(&job, k, to)).await.unwrap_or_else(|_| Err(anyhow::anyhow!("shuffle {}: step {k} didn't put its pieces here in {} s", job.id, super::WAITED.as_secs())));
        let bucket = kept.map(|b| one(b, part)).and_then(|b| {
            ensure!(b.len() <= n, "this member made {} partitions where the exchange has {n}: the members planned the query apart", b.len());
            Ok(b)
        });
        match bucket {
            Ok(bucket) => {
                crate::metrics::add(&job.node.metrics.received, bucket.iter().map(|s| s.bytes()).sum());
                let mut bucket = bucket.into_iter();
                fillers.into_iter().for_each(|f| f.adopt(bucket.next().unwrap_or_default()));
            }
            Err(e) => fillers.into_iter().for_each(|f| f.fail(&e)),
        }
    });
    Ok(fills)
}

impl Pieces for Members {
    fn put<'a>(&'a self, job: &'a Job, sh: &'a Shuffle, made: Vec<Vec<Spill>>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut buckets = job.buckets.lock().unwrap();
            for (to, spill) in made.into_iter().enumerate() {
                buckets.insert((sh.step, to), spill);
            }
            Ok(())
        })
    }

    // (another member's is streamed onto this node's disk piece by piece, never held whole in memory)
    fn take(&self, job: &Arc<Job>, here: &Arc<NodeState>, sh: &Shuffle, from: &Source, k: usize, to: usize, part: Option<usize>, parts: usize) -> Result<Vec<Fill>> {
        // (its step may not have put them yet: `spmd::bucket`. One of an earlier run of steps has, before this step was sent: a
        // member without them started again since, and waiting for them held the query the whole `WAITED`. A stand-in puts them now)
        let waits = sh.streamed && (from.key != sh.id || job.at_once(sh.step, k));
        if from.member == sh.me && from.key == sh.key() {
            return match waits {
                true => later(job, here, k, to, part, parts),
                false => whole(job, one(kept(job, k, to)?, part), part, parts),
            };
        }
        let (asks, (node, key)) = (here.clone(), (from.host.clone(), from.key.clone())); // (member `from.member`'s part, or its stand-in's: `Shuffle::sources`)
        let only = part.map(|q| format!("&part={q}")).unwrap_or_default();
        let wait = if waits { "&wait=true" } else { "" };
        let path = format!("/cluster/shuffle?id={key}&exchange={k}&to={to}{only}{wait}");
        let label = format!("{node}{}", key.strip_prefix(sh.id.as_str()).unwrap_or_default()); // (a stand-in's part, apart from its host's own: `node~2`)
        filled(job, here, sh, k, to, &label, part, parts, None, Some(node.clone()), async move {
            let res = super::get(&asks, &node, path).await?;
            ensure!(res.ok(), "{node}: {}", res.text().await?);
            Ok(res.stream())
        })
    }

    fn gone<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async {}) // (each member's go with its job: its drop, or the sweep)
    }
}

/// In the lake's store: each sender writes its buckets there, and each receiver reads its own.
struct InStore(Store);

/// Where sender `from`'s buckets of exchange `k` for receiver `to` wait in the store. A second try of the step writes to
/// the same place (where `Members` names its files apart): that is safe because a step is the same work every time, and
/// a PUT or a finished multipart upload replaces the object whole, so a receiver reads one try's or the other's, never
/// a mix.
fn at(id: &str, k: usize, from: usize, to: usize) -> object_store::path::Path { object_store::path::Path::from(format!(".shuffle/{id}/{k}/{from}-{to}")) }

/// An object's part as it is written: past it, the object goes up in parts (`write`).
const PART: usize = 8 << 20;

/// The frames of `body` written to the store at `path`: in one PUT while they are small, in parts past `PART`.
async fn write(store: &Store, path: &object_store::path::Path, body: impl futures::Stream<Item = Result<Vec<u8>, std::io::Error>>) -> Result<()> {
    let mut body = std::pin::pin!(body);
    let mut head = vec![];
    while head.len() < PART {
        match body.next().await {
            Some(frame) => head.extend(frame?),
            None => {
                store.put(path, head.into()).await?;
                return Ok(());
            }
        }
    }
    let mut out = object_store::WriteMultipart::new_with_chunk_size(store.put_multipart(path).await?, PART);
    out.write(&head);
    let rest = async {
        while let Some(frame) = body.next().await {
            out.wait_for_capacity(1).await?;
            out.write(&frame?);
        }
        anyhow::Ok(())
    };
    match rest.await {
        Ok(()) => Ok(out.finish().await.map(|_| ())?),
        Err(e) => {
            let _ = out.abort().await;
            Err(e)
        }
    }
}

impl Pieces for InStore {
    fn put<'a>(&'a self, _: &'a Job, sh: &'a Shuffle, made: Vec<Vec<Spill>>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let writes = made.into_iter().enumerate().map(|(to, parts)| async move { write(&self.0, &at(&sh.id, sh.step, sh.me, to), super::reply("", parts, ())).await });
            futures::future::try_join_all(writes).await?;
            Ok(())
        })
    }

    // (a partition alone: the object holds them all, and the others' pieces are read past)
    fn take(&self, job: &Arc<Job>, here: &Arc<NodeState>, sh: &Shuffle, from: &Source, k: usize, to: usize, part: Option<usize>, parts: usize) -> Result<Vec<Fill>> {
        let (store, path, id, member) = (self.0.clone(), at(&sh.id, k, from.member, to), sh.id.clone(), from.member);
        filled(job, here, sh, k, to, &member.to_string(), part, parts, part, None, async move {
            let got = store.get(&path).await.with_context(|| format!("shuffle {id}: member {member}'s step {k} for member {to}"))?;
            Ok(got.into_stream().map_err(anyhow::Error::from).boxed())
        })
    }

    fn gone<'a>(&'a self, id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let prefix = object_store::path::Path::from(format!(".shuffle/{id}"));
            let listed = self.0.list(Some(&prefix)).map_ok(|m| m.location).boxed();
            let mut deleted = self.0.delete_stream(listed);
            while let Some(d) = deleted.next().await {
                if let Err(e) = d {
                    eprintln!("shuffle {id}: a piece in the store wasn't deleted: {e}");
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::record_batch::RecordBatch;

    /// A take reads what `reply` framed into its buckets as it comes (piece 11.4a): a sender's fewer partitions leave the
    /// rest empty, a partition asked for alone is read past the others', and a stream cut off fails every bucket not yet
    /// whole, so the step reading it fails and is tried again, never answering short.
    #[tokio::test]
    async fn a_take_fills_its_buckets_from_the_frames_and_fails_what_a_cut_leaves() {
        let node = crate::node_state::NodeState::unhosted();
        let job = format!("take-{}", uuid::Uuid::new_v4().simple());
        let dir = crate::spill::dir(&job, &node).unwrap();
        let batch = |v: i64| RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![v])) as ArrayRef)]).unwrap();
        let schema = batch(0).schema();
        let bucket = |vs: &[i64]| {
            let mut s = Spill::new(dir.clone(), format!("made-{}", uuid::Uuid::new_v4().simple()), &node.metrics);
            vs.iter().for_each(|v| s.push(batch(*v)).unwrap());
            s
        };
        let framed = |parts: Vec<Spill>| async move {
            let frames: Vec<Vec<u8>> = super::super::reply("", parts, ()).try_collect().await.unwrap();
            frames.concat()
        };
        let body = |bytes: Vec<u8>| futures::stream::iter([Ok(bytes::Bytes::from(bytes))]).boxed();
        let fillers = |n: usize| -> (std::collections::VecDeque<Filler>, Vec<Fill>) { (0..n).map(|p| Filler::new(dir.clone(), format!("got-{p}"), &node.metrics)).unzip() };
        let (ctx, waits) = (Arc::new(datafusion::execution::TaskContext::default()), crate::spill::Waits::new(&node.metrics));
        let rows = |fill: Fill| {
            let read = crate::spill::streamed(vec![fill], schema.clone(), waits.clone()).execute(ctx.clone());
            async move {
                let got: Result<Vec<RecordBatch>, _> = read.try_collect().await;
                got.map(|b| b.iter().map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)).collect::<Vec<_>>())
            }
        };

        // (two partitions sent where three are asked for: the third is empty)
        let (mut into, fills) = fillers(3);
        read_into(body(framed(vec![bucket(&[1, 2]), bucket(&[3])]).await), &mut into, None).await.unwrap();
        assert!(into.is_empty(), "every bucket ended");
        let mut got = vec![];
        for f in fills {
            got.push(rows(f).await.unwrap());
        }
        assert_eq!(got, [vec![1, 2], vec![3], vec![]]);

        // (the second partition alone)
        let (mut into, fills) = fillers(1);
        read_into(body(framed(vec![bucket(&[1]), bucket(&[4, 5])]).await), &mut into, Some(1)).await.unwrap();
        assert_eq!(rows(fills[0].clone()).await.unwrap(), [4, 5]);

        // (cut off in the third partition's piece: the first two are whole, the third fails)
        let whole = framed(vec![bucket(&[1]), bucket(&[2]), bucket(&[3])]).await;
        let (mut into, fills) = fillers(3);
        let cut = read_into(body(whole[..whole.len() - 40].to_vec()), &mut into, None).await.expect_err("a cut stream is an error");
        assert_eq!(into.len(), 1, "the buckets the cut left, for its caller to fail: {cut:#}");
        into.into_iter().for_each(|f| f.fail(&cut));
        assert_eq!((rows(fills[0].clone()).await.unwrap(), rows(fills[1].clone()).await.unwrap()), (vec![1], vec![2]));
        let e = rows(fills[2].clone()).await.expect_err("the cut bucket is an error, never a short one");
        assert!(e.to_string().contains("cut short"), "{e}");
        crate::spill::clear(&job, &node);
    }
}
