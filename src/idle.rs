//! `pondra serve --idle-exit SECS` (`designs/serverless-lake.md`): a node that ends itself once nobody has used it for
//! SECS and it has nothing left to do, so a platform that starts it on the next request (Cloud Run, Fly, Knative,
//! systemd's socket) bills only while there is work. It stops as on SIGTERM: drained (`drain.rs`), and a leader gives its
//! term back at once, so the next start leads straight away.
//!
//! What counts as use, each held as a [`Use`](crate::node_state::Use) while it lasts: an HTTP request until its answer has been sent (a live
//! query's or a watch's for as long as it streams, and a joined page's follow of the commit stream), but not the cluster's
//! own calls or the health checks (`node_state::still_taken`), which never end while a cluster runs; a Postgres, Kafka or
//! Flight connection while it is open; a run of a procedure or task. What is left to do, on the node that leads: rows in
//! the log not yet tiered, and what of the lake runs only while a node does (`waits`: a task or a view on a schedule, a
//! view fed by a topic; said once, and the node stays up); on a follower, under `--ack replicated`, the copies of the leader's commits it holds that
//! aren't in the bucket yet (`replica.rs`: a start-on-request platform's disk may not outlive the process).
//!
//! The server of a folder of lakes asks the same of each database's node before it stops it (`dbserver.rs`, invariant 678),
//! with one difference: a follower there stays for what the lake waits for too, so its feeds are shared out, and another
//! server's node takes over when the leader's machine goes.
use crate::node_state::NodeState;
use crate::replica::ReplicaLog;
use crate::store::Lake;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Weak};
use std::time::Duration;

/// What the node that serves holds, to see what it has left to do: its lake, whether it leads, and a follower's copies
/// of the leader's commits (`--ack replicated`). Weak, so a node stopped lets them go.
#[derive(Clone)]
pub struct Work {
    lake: Weak<Lake>,
    leads: bool,
    replica: Option<Weak<ReplicaLog>>,
}

impl Work {
    /// The work of the node whose App this is.
    pub fn of(app: &crate::app::App) -> Work { Work { lake: Arc::downgrade(&app.lake), leads: app.seq.is_some(), replica: app.replica.as_ref().map(Arc::downgrade) } }

    /// What it has left to do. A lake that is gone, or a catalog that didn't answer, is something: another look next time.
    pub(crate) async fn left(&self) -> Left {
        let Some(lake) = self.lake.upgrade() else { return Left::Rows };
        let held = match self.leads {
            true => lake.backlog.rows() > 0, // (tiered first)
            false => self.replica.as_ref().and_then(Weak::upgrade).is_some_and(|r| r.holds()), // (pruned once the leader's flush is in the bucket)
        };
        match held {
            true => Left::Rows,
            false => waits(&lake).await.map_or(Left::Rows, |w| w.map_or(Left::Nothing, Left::Waits)),
        }
    }
}

/// What a node has left to do (`Work::left`).
pub(crate) enum Left {
    Nothing,
    /// Rows of its own to put in the bucket: it may stop soon.
    Rows,
    /// What of its lake runs only while a node does, by name (`waits`): it stays up.
    Waits(String),
}

/// The first thing of `lake` that runs only while a node of it does, however quiet the lake is, by its kind and name: a task
/// on a schedule, a view fed by a topic, a view its maker put on the clock. Not a suspended one, nor what follows a commit:
/// with no node there is none.
pub(crate) async fn waits(lake: &Lake) -> anyhow::Result<Option<String>> {
    if let Some((name, _)) = crate::runs::tasks(lake).await?.iter().find(|(_, t)| !t.schedule.is_empty() && !t.suspended) {
        return Ok(Some(format!("task {name}")));
    }
    if let Some((name, _)) = crate::views::FEEDS.all(&lake.cat).await?.iter().find(|(_, f)| !f.suspended) {
        return Ok(Some(format!("materialized view {name}, fed by a topic")));
    }
    if crate::branch::is_clone(lake).await? {
        return Ok(None); // (a branch's views catch up when it is next used: a hundred branches don't each hold a node for them)
    }
    let view = crate::views::VIEWS.all(&lake.cat).await?.into_iter().find(|(_, v)| v.rerun.as_ref().is_some_and(on_the_clock));
    Ok(view.map(|(name, _)| format!("materialized view {name}, on a schedule")))
}

/// Does this view move by the clock, as its maker asked: at a cron schedule's ticks, or at a pace when its answer changes with
/// no commit here (`now()`, another lake's table)? One given no pace catches up when a node next runs.
fn on_the_clock(r: &crate::rerun::Rerun) -> bool {
    let timed = r.full.as_ref().is_some_and(|f| f.timed);
    !r.suspended && (r.moves.cron.is_some() || r.moves.is_empty() && r.lag_secs.is_some() && timed)
}

/// Resolves once the node has had no use for `secs` and has nothing left to do; never when `secs` is 0. Counted from the
/// call (the node's start) or the last use, whichever came later. The uses are the node's own (`node_state::Idle`).
pub async fn ended(secs: f64, node: Arc<NodeState>, work: Work) {
    if secs <= 0.0 {
        return std::future::pending().await;
    }
    let (since, quiet) = (node.idle.now(), (secs * 1000.0) as u64);
    let tick = Duration::from_secs_f64((secs / 4.0).clamp(0.05, 5.0));
    loop {
        tokio::time::sleep(tick).await;
        let last = node.idle.last().max(since);
        if node.idle.using() > 0 || node.idle.now().saturating_sub(last) < quiet {
            continue;
        }
        match work.left().await {
            Left::Rows => {}
            Left::Waits(what) if work.leads => {
                if !node.idle.said.swap(true, SeqCst) {
                    eprintln!("--idle-exit: this node stays up for {what}, which runs only while a node does: suspend it or drop it, or keep a node running");
                }
            }
            _ => return,
        }
    }
}
