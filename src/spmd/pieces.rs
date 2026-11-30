//! Where a shuffle's pieces wait between its steps (redesign step 11, piece 11.3), named by job, exchange, sender,
//! receiver and partition. A step puts what it made for each member (`Pieces::put`); each member's next step takes what
//! every sender made for it (`take`); the job's end lets them go (`gone`). A bucket is kept until the job ends, not
//! taken away, so a step that is tried again reads it again. Two ways, chosen by the coordinator for the whole job
//! (`Shuffle::in_store`, from its node's `NodeState::pieces_in_store`):
//! - `Members`, a node's: the member that made them keeps them (in memory, then on its disk: `spill.rs`), and the
//!   others take theirs from it over the dial (`GET /cluster/shuffle`, answered by `served`). A job given up on is
//!   forgotten on every member (`spmd::abandon`); the others' jobs go with the sweep (`spmd::gc`).
//! - `InStore`: each sender writes them to the lake's store, one object per exchange, sender and receiver
//!   (`.shuffle/<job>/<exchange>/<sender>-<receiver>`), and each receiver reads its own from there: no member asks
//!   another for pieces, and a sender's pieces outlast it. The coordinator deletes the job's objects when it ends. For a
//!   form whose members can't reach each other's disks; today only the sim's members use it, so every shuffle test can
//!   run both ways (`sim::Faults::keep_pieces_in_store`). Before a form makes it its default it needs a sweep of what a
//!   coordinator that died left behind, and an index of each object's partitions, so a skew split's read of one
//!   partition is one ranged read, not the whole object (`take`). The prefix starts with a dot, so whatever lists a
//!   lake's own content skips it by the rule a lake's `.versions` meets (`sync::hidden`).
use super::{read_framed, Job, Shuffle};
use crate::spill::Spill;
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

    /// What member `from` (a number in `sh.nodes`) made of exchange `k` for member `to`: every partition, or `part`
    /// alone, read onto this node.
    fn take<'a>(&'a self, job: &'a Job, sh: &'a Shuffle, from: usize, k: usize, to: usize, part: Option<usize>) -> BoxFuture<'a, Result<Vec<Spill>>>;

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
    let r = if sh.again { "r" } else { "" };
    format!("in-{k}{r}-{to}-{}{}", from.replace(':', "_"), part.map(|q| format!("-p{q}")).unwrap_or_default())
}

/// A bucket's partitions, or just one of them.
pub(super) fn one(bucket: Vec<Spill>, part: Option<usize>) -> Vec<Spill> {
    match part {
        Some(q) => bucket.get(q).cloned().into_iter().collect(),
        None => bucket,
    }
}

/// Kept by the members that made them, and taken from them over the dial.
struct Members;

/// Member `to`'s buckets of exchange `exchange`, as this member kept them. A step that ran here keeps one for every
/// member, so a missing one means that step never ran here: an error, never an empty bucket (which would answer as if
/// this member's share were empty).
pub(super) fn kept(job: &Job, exchange: usize, to: usize) -> Result<Vec<Spill>> {
    job.buckets.lock().unwrap().get(&(exchange, to)).cloned().with_context(|| format!("shuffle {}: step {exchange} hasn't run on this node", job.id))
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
    fn take<'a>(&'a self, job: &'a Job, sh: &'a Shuffle, from: usize, k: usize, to: usize, part: Option<usize>) -> BoxFuture<'a, Result<Vec<Spill>>> {
        Box::pin(async move {
            if from == sh.me {
                return Ok(one(kept(job, k, to)?, part));
            }
            let (id, node) = (&sh.id, &sh.nodes[from]);
            let only = part.map(|q| format!("&part={q}")).unwrap_or_default();
            let res = crate::dial::call(&job.node, node, crate::dial::Call::get(format!("/cluster/shuffle?id={id}&exchange={k}&to={to}{only}"))).await?;
            ensure!(res.ok(), "{node}: {}", res.text().await?);
            Ok(read_framed(res.stream(), id, &named(sh, k, to, node, part), &job.node).await?.1)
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
            let writes = made.into_iter().enumerate().map(|(to, parts)| async move { write(&self.0, &at(&sh.id, sh.step, sh.me, to), super::reply("", parts, None)).await });
            futures::future::try_join_all(writes).await?;
            Ok(())
        })
    }

    fn take<'a>(&'a self, job: &'a Job, sh: &'a Shuffle, from: usize, k: usize, to: usize, part: Option<usize>) -> BoxFuture<'a, Result<Vec<Spill>>> {
        Box::pin(async move {
            let path = at(&sh.id, k, from, to);
            let got = self.0.get(&path).await.with_context(|| format!("shuffle {}: member {from}'s step {k} for member {to}", sh.id))?;
            let body = got.into_stream().map_err(anyhow::Error::from);
            // (a partition alone: the object holds them all, and the others are let go with the job's folder)
            Ok(one(read_framed(body, &sh.id, &named(sh, k, to, &from.to_string(), part), &job.node).await?.1, part))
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
