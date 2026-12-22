//! The bucket inbox: how a machine that can reach the bucket but not the leader — another
//! network, another company — still writes, exactly-once and with the same capabilities. It
//! leaves its request in `inbox/<id>.<kind>` and touches `inbox/bell`. The leader looks at the
//! bell every second (one HEAD, a cheap request class on S3 and R2: `terms::listen`), marks its
//! term alive when it rang, records every request and leaves the answer in `inbox/<id>.out`. A
//! leader that doesn't mark itself in a few seconds is gone, and the writer leads (`terms::deaf`).
//! Answers nobody collected are deleted after an hour.
use crate::log::Sequencer;
use crate::store::{Lake, Store};
use crate::write::{handle, Request};
use anyhow::Result;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectStoreExt};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

/// Writer: leave a request and wait for the answer. None if no leader is alive any more (the
/// caller then leads itself; the request is withdrawn, and a retry of it would be a duplicate).
/// `wake`: nobody leads the lake at that place, so once the request is in, a process of its own
/// leads it for a moment and answers it (`Lifecycle::lead_elsewhere`, of the node that asks); one that couldn't fails the
/// write with why. `holder`: the term whose leader is to answer,
/// which is gone if it doesn't mark itself when the bell rings (`terms::Ear`).
pub async fn send(store: &Store, r: &Request, wake: Option<(&str, &crate::node_state::NodeState)>, holder: Option<&crate::terms::Term>, node: Option<crate::node_state::At<'_>>) -> Result<Option<Value>> {
    let (kind, body) = r.inbox()?;
    let id = uuid::Uuid::new_v4();
    let (req, out) = (Path::from(format!("inbox/{id}.{kind}")), Path::from(format!("inbox/{id}.out")));
    store.put(&req, body.into()).await?;
    let mut ear = crate::terms::Ear::ring(store, holder, &id.to_string(), node.map(|n| &*n.node.claims)).await;
    let woke = wake.map(|(dir, node)| {
        let (dir, life, reaches) = (dir.to_string(), node.life.clone(), node.reaches.clone());
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move { life.lead_elsewhere(&dir, &reaches).await })
    });
    for tick in 1.. {
        tokio::time::sleep(Duration::from_millis(500)).await;
        // (while the process woken for it runs, the lake is its own. Asked before the answer is looked for: a leader that let
        // go has left its answer by then.)
        let look = woke.as_ref().map_or(tick % 10 == 0, |w| w.is_finished());
        let free = look && matches!(crate::terms::holder(store, node).await?, crate::terms::Holder::Free(_));
        match store.get(&out).await {
            Ok(r) => {
                let answer: Value = serde_json::from_slice(&r.bytes().await?)?;
                let _ = store.delete(&out).await;
                if let Some(w) = woke {
                    // (it answers, then checkpoints and lets go: the caller's next step may need the
                    // lake free, as DROP DATABASE of a branch just unpinned does)
                    let _ = tokio::time::timeout(Duration::from_secs(60), w).await;
                }
                return read(&answer).map(Some);
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e.into()),
        }
        // (a leader elsewhere that didn't mark itself when we rang is gone: withdraw, and the caller leads)
        if let Some(e) = &ear {
            match e.gone(store).await {
                Some(true) => {
                    let _ = store.delete(&req).await;
                    return Ok(None);
                }
                Some(false) => ear = None, // (it heard: its answer may take as long as the request does)
                None => {}
            }
        }
        if free {
            let _ = store.delete(&req).await;
            if let Some(w) = woke {
                w.await??; // (it couldn't lead the lake: sent again, the write would wake another as far, and wait for ever)
            }
            return Ok(None);
        }
    }
    unreachable!()
}

/// Leader: answer the inbox whenever the bell rings (the leader hears it as it marks its term:
/// `rings`, `terms::listen`), every 30 s anyway, and once at start: requests may have waited
/// for a leader.
pub fn serve(lake: Arc<Lake>, seq: Arc<Sequencer>, lock: Arc<crate::lake_lock::LakeLock>, mut rings: tokio::sync::watch::Receiver<u64>) {
    let node = lake.node.clone();
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move { // (the node's own work, as a one-off writer's own statement was)
        loop {
            if let Err(e) = drain(&lake, &seq, &lock, false).await {
                eprintln!("inbox: {e:#}");
            }
            let _ = tokio::time::timeout(Duration::from_secs(30), async {
                if rings.changed().await.is_err() {
                    std::future::pending::<()>().await // (nobody hears the bell any more: every 30 s)
                }
            })
            .await;
        }
    });
}

/// The answer a leader leaves for a refused request: its words, and its SQLSTATE (`codes::of`), so the writer refuses its
/// statement with the leader's code, as a refusal over HTTP keeps it (`write::post_as`): a CHECK's 23514, a conflict's 40001
/// (which a client retries), not XX000.
fn refused(e: &anyhow::Error) -> Value { json!({"error": format!("{e:#}"), "code": crate::codes::of(e)}) }

/// What the writer makes of a leader's answer (`send`): its value, or its refusal under the leader's code (`codes::received`;
/// a leader older than this one leaves none, and XX000 says nothing).
fn read(answer: &Value) -> Result<Value> {
    let Some(e) = answer.get("error") else { return Ok(answer["ok"].clone()) };
    let words = format!("the leader: {}", e.as_str().unwrap_or_default());
    Err(match answer["code"].as_str().and_then(crate::codes::received) {
        Some(code) => crate::codes::coded(code, words),
        None => anyhow::anyhow!(words),
    })
}

/// Leader: record every request waiting in the inbox, and leave each its answer. `first_runs`: true only for the `pondra lead`
/// a statement started for a new place (`write::led`): a backup's first run or a restore is taken only there (`backup::sent`).
pub async fn drain(lake: &Lake, seq: &Sequencer, lock: &crate::lake_lock::LakeLock, first_runs: bool) -> Result<()> {
    let store = &lake.store;
    let items: Vec<_> = store.list(Some(&Path::from("inbox"))).try_collect().await?;
    let bucket_now = (lake.node.at(&lake.url).bucket_us() / 1000) as i64; // (the items' times are the bucket's, not this machine's clock's)
    for o in items {
        let name = o.location.filename().unwrap_or_default().to_string();
        let Some((id, kind)) = name.split_once('.') else { continue }; // (the bell)
        let age = bucket_now - o.last_modified.timestamp_millis();
        if kind == "out" {
            if age > 3_600_000 {
                let _ = store.delete(&o.location).await; // nobody came for it
            }
            continue;
        }
        let body = match store.get(&o.location).await {
            Ok(r) => r.bytes().await?,
            Err(_) => continue, // (withdrawn meanwhile)
        };
        let answer = match async {
            let req = Request::from_inbox(kind, body)?;
            if !first_runs {
                if let Request::Ddl(d, _) = &req {
                    crate::backup::sent(d)?;
                }
            }
            handle(lake, seq, lock, req).await
        }
        .await
        {
            Ok(v) => json!({"ok": v}),
            Err(e) => refused(&e),
        };
        store.put(&Path::from(format!("inbox/{id}.out")), serde_json::to_vec(&answer)?.into()).await?;
        store.delete(&o.location).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A process woken to lead the lake that can't says why, and the write fails with it, its request withdrawn. (Its error
    /// was dropped: the write woke one after another, every five seconds, and never ended.)
    #[tokio::test]
    async fn a_write_whose_woken_leader_fails_says_why() {
        let url = format!("memory://inbox-{}", uuid::Uuid::new_v4().simple());
        let (store, node) = (crate::memory_lake::store(&url), crate::node_state::NodeState::new(crate::lifecycle::unhosted()));
        let r = Request::Table("t".into(), "a bigint".into());
        let sent = send(&store, &r, Some((&url, &node)), None, None);
        let e = tokio::time::timeout(Duration::from_secs(20), sent).await.expect("the write ends").unwrap_err();
        assert!(format!("{e:#}").contains("leads no other lake"), "{e:#}");
        let left: Vec<_> = store.list(Some(&Path::from("inbox"))).try_collect().await.unwrap();
        assert!(left.iter().all(|o| !o.location.as_ref().ends_with(".table")), "withdrawn: {left:?}");
    }

    #[test]
    fn a_refusal_through_the_inbox_keeps_the_leaders_code() {
        // (a guest's write through the bucket was refused XX000 whatever the leader said: a CHECK, a conflict to retry)
        let check = crate::codes::coded("23514", "new row for relation \"t\" violates check constraint \"c\"");
        let back = read(&refused(&check)).unwrap_err();
        assert_eq!(crate::codes::of(&back), "23514");
        assert!(format!("{back:#}").starts_with("the leader: new row for relation"), "{back:#}");
        let conflict = crate::codes::coded("40001", "could not serialize access due to concurrent update");
        assert_eq!(crate::codes::of(&read(&refused(&conflict)).unwrap_err()), "40001");
        // (a leader older than this one leaves no code: the words are read as before)
        let old = read(&json!({"error": "no table t"})).unwrap_err();
        assert_eq!(format!("{old:#}"), "the leader: no table t");
        assert_eq!(read(&json!({"ok": {"rows": 1}})).unwrap(), json!({"rows": 1}));
    }
}
