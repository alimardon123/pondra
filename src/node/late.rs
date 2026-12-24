//! A node that leads late (ADR-105). One that finds its lake left whole starts at once and answers from its look
//! (`cluster::join`, `cluster::alone`). It claims its term when a request asks for it (`before`), when a statement that needs a
//! leader runs (`statement::sql`), when a second write comes, or after five seconds (`Unled::asked`). What a leader starts (its
//! loops, its inbox, its doors' accept loops) begins with the claim, as one block (`lead`), so a follower is never told a term
//! that this node then loses.
use crate::app::App;
use crate::cluster::Cluster;
use crate::node::Start;
use crate::node_state::NodeState;
use crate::replica::ReplicaLog;
use crate::store::Store;
use crate::unled::Unled;
use axum::extract::{Request, State};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use std::sync::Arc;
use std::time::Duration;

/// What a late node starts with (`run.rs`), and what its claim begins (`lead`).
pub(crate) struct Late {
    pub(crate) unled: Arc<Unled>,
    pub(crate) cluster: Arc<Cluster>,
    pub(crate) app: App,
    pub(crate) replica: Option<Arc<ReplicaLog>>,
    pub(crate) start: Start,
    pub(crate) addr: String,
    pub(crate) dir: String,
    pub(crate) store: Store,
    pub(crate) here: Arc<NodeState>,
}

/// The claim of a late node's term, and what a leader starts with it, as one block. It waits to be asked (five seconds at most),
/// then claims, and asks again after a second where the claim fails for a reason of the bucket's. Where the claim is lost to
/// another writer the node starts again (`Unled::lead`). Any failure of the block starts the node again, and the term it holds
/// is taken back by that start.
pub(crate) async fn lead(l: Late) {
    let Late { unled, cluster, app, replica, start, addr, dir, store, here } = l;
    unled.asked(Duration::from_secs(5)).await;
    let term = loop {
        match unled.lead().await {
            Ok(true) => match unled.claimed().await {
                Some(term) => break term,
                None => here.life.restart("the claim of a late start was not kept", &[]),
            },
            Ok(false) => return, // (the node is stopping: it claims no term from here)
            Err(e) => {
                eprintln!("leading {dir} late: {e:#} (once more)");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    };
    let begun = async {
        cluster.leads(term.clone()); // (from here `leader()` is the term led: the marks and the followers' term are it)
        cluster.clone().keep_alive(store.clone(), &dir, &here);
        if let Some(own) = replica.as_deref() {
            crate::replica::recover(&app.lake, &addr, term.n, Some(own)).await?;
        }
        app.lake.cat.begin().await?;
        app.lake.cat.keep_records().await?;
        unled.rule(); // (the requests that waited for the claim go on, and the doors take connections)
        if let Some(seq) = &app.seq {
            crate::inbox::serve(app.lake.clone(), seq.clone(), app.lock.clone(), cluster.rings()); // writers that can't reach us
        }
        crate::node::keep(&app, &start);
        here.life.say(&format!("pondra leader (term {}) serving {dir} on {addr}", term.n));
        anyhow::Ok(())
    };
    if let Err(e) = begun.await {
        here.life.restart(&format!("leading {dir} late failed: {e:#}"), &[]);
    }
}

/// The router of a late node (`run.rs`). A request that needs the lake led waits for the claim first: a write that isn't the
/// node's own file, or a call of the cluster's. Any other waits only for its look to be found current (`Unled::current`), while the
/// request is answered as it would be; a read of the lake that is current is answered at once. Once the lake is ruled nothing waits.
pub(crate) async fn before(State(app): State<App>, req: Request, next: Next) -> Response {
    let Some(unled) = app.lake.cat.late() else { return next.run(req).await };
    let path = req.uri().path();
    // (a connection's session ends, as every client's does when it closes: what it made had the lake led before, so there is nothing
    // to lead it for now, nor to look at)
    if *req.method() == Method::DELETE && path.strip_prefix("/sessions/").is_some_and(|id| !id.contains('/')) {
        return next.run(req).await;
    }
    let needs_leader = path.starts_with("/cluster/") || (*req.method() != Method::GET && !(path == "/sql" || path.starts_with("/append/") || path.starts_with("/insert/")));
    if needs_leader {
        return match unled.leads().await {
            Ok(()) => next.run(req).await,
            Err(e) => crate::server::E(e).into_response(),
        };
    }
    let before = unled.last_in();
    // (the answer and the look side by side: nothing is returned before both are done, and the time only the look was waited for is
    // counted, so that a read which is only a look away from current asks for the lake to be led)
    let ((answer, answered), (current, looked)) = futures::join!(
        async {
            let answer = next.run(req).await;
            (answer, crate::clock::Instant::now())
        },
        async {
            let current = unled.current().await;
            (current, crate::clock::Instant::now())
        },
    );
    unled.waited(looked.saturating_duration_since(answered).as_millis() as u64);
    match current {
        Ok(true) => answer,
        Ok(false) => {
            // (the lake was led since this node looked at it: it starts again in place, and the request is asked again, as a restart's is)
            let life = app.lake.node.life.clone();
            let _ = crate::spawns::untracked(async move {
                life.restart("the lake was led since this node looked at it", &[]);
            });
            crate::server::E(crate::codes::coded("57P03", "this node is starting again: ask again")).into_response()
        }
        // (a file of its own has landed since: nobody else's had its number, so what it read is current, and a write that is in is told so)
        Err(_) if unled.last_in() > before => answer,
        Err(e) => crate::server::E(e).into_response(),
    }
}
