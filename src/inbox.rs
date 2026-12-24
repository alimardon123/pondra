//! The bucket inbox: how a machine that can reach the bucket but not the leader — another
//! network, another company — still writes, exactly-once and with the same capabilities. It
//! leaves its request in `inbox/<id>.<kind>` and touches `inbox/bell`. The leader looks at the
//! bell every second (one HEAD, a cheap request class on S3 and R2: `terms::listen`), marks its
//! term alive when it rang, records every request and leaves the answer in `inbox/<id>.out`. A
//! leader that doesn't mark itself in a few seconds is gone, and the writer leads (`terms::deaf`).
//! Answers nobody collected are deleted after an hour.
use crate::log::{Refusal, Sequencer};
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
/// leads it for a moment and answers it (`Lifecycle::lead_elsewhere`, of the node that asks); one that failed is a
/// [`NotLed`]. `holder`: the term whose leader is to answer,
/// which is gone if it doesn't mark itself when the bell rings (`terms::Ear`). Once the request may be in the bucket a leader
/// may take it, whatever this machine sees after: a bucket that doesn't answer then is an answer lost (`log::Refusal`).
pub async fn send(store: &Store, r: &Request, wake: Option<(&str, &crate::node_state::NodeState)>, holder: Option<&crate::terms::Term>, node: Option<crate::node_state::At<'_>>) -> Result<Option<Value>> {
    let (kind, body) = r.inbox()?;
    let id = uuid::Uuid::new_v4();
    let (req, out) = (Path::from(format!("inbox/{id}.{kind}")), Path::from(format!("inbox/{id}.out")));
    let way = crate::landing::under_way()?; // (there, any leader may take it: whoever stops its statement waits for the answer)
    let lost = |e: anyhow::Error| Refusal { why: format!("its answer, through the bucket, was lost ({e:#})"), lost: true }.told(&r.producer());
    store.put(&req, body.into()).await.map_err(|e| match e {
        object_store::Error::Generic { .. } => lost(e.into()), // (a PUT that timed out may be in)
        e => e.into(),
    })?;
    let mut ear = crate::terms::Ear::ring(store, holder, &id.to_string(), node.map(|n| &*n.node.claims)).await;
    let mut woke = wake.map(|(dir, node)| {
        let (dir, life, reaches) = (dir.to_string(), node.life.clone(), node.reaches.clone());
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move { life.lead_elsewhere(&dir, &reaches).await })
    });
    let mut led = None; // (how the process woken for it ended)
    for tick in 1.. {
        // (its end is heard at once, and its answer is there by then: half a second is for a leader elsewhere, which says nothing)
        let ended = tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => false,
            r = async { woke.as_mut().expect("asked only where one was woken").await }, if woke.is_some() => {
                (woke, led) = (None, Some(r.map_err(Into::into).and_then(|r| r))); // (its task's own panic too)
                true
            }
        };
        // (while the process woken for it runs, the lake is its own. Asked before the answer is looked for: a leader that let
        // go has left its answer by then. Asked as it ends, then every five seconds, as with none woken: another may lead.)
        let look = ended || (woke.is_none() && tick % 10 == 0);
        let free = look && matches!(crate::terms::holder(store, node).await.map_err(lost)?, crate::terms::Holder::Free(_));
        match store.get(&out).await {
            Ok(r) => {
                let answer: Value = serde_json::from_slice(&r.bytes().await.map_err(|e| lost(e.into()))?)?;
                let _ = store.delete(&out).await;
                way.landed();
                if let Some(w) = woke {
                    // (it answers, then checkpoints and lets go: the caller's next step may need the
                    // lake free, as DROP DATABASE of a branch just unpinned does)
                    let _ = tokio::time::timeout(Duration::from_secs(60), w).await;
                }
                return read(&answer).map(Some);
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(lost(e.into())),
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
            if let Some(led) = led {
                led.map_err(|e: anyhow::Error| NotLed(format!("{e:#}")))?;
            }
            return Ok(None);
        }
    }
    unreachable!()
}

/// The process woken to lead the lake for a write (`send`) failed, with why, and left no answer. It may have recorded the
/// write first (killed once the commit was in), so `write::deliver` sends it once more under its own job, which lands once,
/// and a second failure is an answer lost.
#[derive(Debug)]
pub struct NotLed(pub String);

impl std::fmt::Display for NotLed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for NotLed {}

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
fn refused(e: &anyhow::Error) -> Value { json!({"error": format!("{e:#}"), "code": crate::codes::of(e), "about": crate::codes::about(e)}) }

/// What the writer makes of a leader's answer (`send`): its value, or its refusal under the leader's code (`codes::received`;
/// a leader older than this one leaves none, and XX000 says nothing).
fn read(answer: &Value) -> Result<Value> {
    let Some(e) = answer.get("error") else { return Ok(answer["ok"].clone()) };
    let words = format!("the leader: {}", e.as_str().unwrap_or_default());
    let e = match answer["code"].as_str().and_then(crate::codes::received) {
        Some(code) => crate::codes::coded(code, words),
        None => anyhow::anyhow!(words),
    };
    Err(match serde_json::from_value::<crate::codes::About>(answer["about"].clone()) {
        Ok(about) => about.on(e),
        Err(_) => e, // (null: it said none)
    })
}

/// Is nothing in the inbox but its bell? Answers nobody came for count too: whoever leads next clears them (`drain`).
pub(crate) async fn empty(store: &crate::store::Store) -> bool {
    store.list(Some(&Path::from("inbox"))).try_all(|o| std::future::ready(o.location == Path::from(crate::terms::BELL))).await.unwrap_or(false)
}

/// Leader: record every request waiting in the inbox, and leave each its answer. `first_runs`: true only for the `pondra lead`
/// a statement started for a new place (`write::led`): a backup's first run or a restore is taken only there (`backup::sent`).
pub async fn drain(lake: &Lake, seq: &Sequencer, lock: &crate::lake_lock::LakeLock, first_runs: bool) -> Result<()> {
    let store = &lake.store;
    let items: Vec<_> = store.list(Some(&Path::from("inbox"))).try_collect().await?;
    let bucket_now = lake.bucket_ms(); // (the items' times are the bucket's, not this machine's clock's)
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
                if let Request::Ddl(d, ..) = &req {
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

    /// A process woken to lead the lake that fails is woken once more, with the write under the same job; failing again, the
    /// write fails with why, as one whose answer was lost (it may have been recorded first), its request withdrawn. (Its
    /// error was dropped: the write woke one after another, every five seconds, and never ended.) Its end is heard as it ends,
    /// not half a second later: an UPDATE of an attached lake took most of its time so.
    #[tokio::test(start_paused = true)] // (paused time passes only while everything waits)
    async fn a_write_whose_woken_leader_fails_says_why() {
        use crate::lifecycle::{Lifecycle, Unhosted};
        struct Fails(std::sync::atomic::AtomicUsize);
        impl Lifecycle for Fails {
            fn stop(&self, why: String) { Unhosted.stop(why) }
            fn restart(&self, why: &str, carried: &[(&str, String)]) -> ! { Unhosted.restart(why, carried) }
            fn say(&self, line: &str) { Unhosted.say(line) }
            fn one_off(&self) -> bool { false }
            fn owns_process(&self) -> bool { true }
            fn program(&self) -> anyhow::Result<std::path::PathBuf> { Unhosted.program() }
            fn lead_elsewhere<'a>(&'a self, _: &'a str, _: &'a crate::reaches::Reaches) -> futures::future::BoxFuture<'a, Result<()>> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { anyhow::bail!("no room to lead it") })
            }
        }
        let url = format!("memory://inbox-{}", uuid::Uuid::new_v4().simple());
        let life = Arc::new(Fails(Default::default()));
        let (store, node) = (crate::memory_lake::store(&url), crate::node_state::NodeState::new(life.clone()));
        for (job, code) in [(crate::log::auto_job(), "40003"), ("nightly-7".to_string(), "08006")] {
            let r = Request::Ddl(crate::ddl::Ddl::DropSchema { name: "s".into(), if_exists: false, cascade: false }, Some(job), None);
            life.0.store(0, std::sync::atomic::Ordering::SeqCst);
            let (began, sent) = (tokio::time::Instant::now(), crate::write::send(&url, r, &node));
            let e = tokio::time::timeout(Duration::from_secs(20), sent).await.expect("the write ends").unwrap_err();
            assert_eq!((crate::codes::of(&e), life.0.load(std::sync::atomic::Ordering::SeqCst)), (code, 2), "{e:#}");
            assert!(format!("{e:#}").contains("no room to lead it"), "{e:#}");
            assert!(began.elapsed() < Duration::from_millis(500), "waited {:?} past the ends of what it woke", began.elapsed());
        }
        let left: Vec<_> = store.list(Some(&Path::from("inbox"))).try_collect().await.unwrap();
        assert!(left.iter().all(|o| !o.location.as_ref().ends_with(".ddl-once")), "withdrawn: {left:?}");
    }

    /// A write to another lake whose leader takes it and never answers ends once that leader's term is over: it may be in, so it
    /// isn't left in the inbox too, for the next leader to do again. (It waited for as long as the connection stood.)
    #[tokio::test(start_paused = true)]
    async fn a_write_whose_leader_goes_silent_ends_and_is_sent_once() {
        use crate::calls::{Call, Dial, Reply};
        use crate::node_state::{Given, NodeState};
        /// The leader of the lake at the URL: it lets its term go with the write in its hands, and says nothing.
        struct Silent(String, std::sync::atomic::AtomicUsize);
        impl Dial for Silent {
            fn url(&self, to: &str) -> String { to.into() }
            fn unreached(&self, _: &anyhow::Error) -> bool { false }
            fn unsent(&self, _: &anyhow::Error) -> bool { false }
            fn call<'a>(&'a self, node: &'a NodeState, _: &'a str, _: Call) -> futures::future::BoxFuture<'a, Result<Reply>> {
                self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async {
                    crate::terms::step_down(&crate::memory_lake::store(&self.0), 1, &node.claims, None).await;
                    std::future::pending().await
                })
            }
        }
        for (job, code) in [(crate::log::auto_job(), "40003"), ("nightly-7".to_string(), "08006")] {
            let url = format!("memory://silent-{}", uuid::Uuid::new_v4().simple());
            let leader = Arc::new(Silent(url.clone(), Default::default()));
            let given = Given { dial: Some(leader.clone()), ..Default::default() };
            let (store, node) = (crate::memory_lake::store(&url), NodeState::claiming(crate::lifecycle::unhosted(), crate::settings::Values::now(), Default::default(), &given));
            crate::terms::claim(&store, 1, "elsewhere:7000", node.at(&url)).await.unwrap().expect("the lake's first term");
            crate::terms::mark_alive(&store, 1).await.unwrap();
            let r = Request::Ddl(crate::ddl::Ddl::DropSchema { name: "s".into(), if_exists: false, cascade: false }, Some(job), None);
            let e = tokio::time::timeout(Duration::from_secs(60), crate::write::send(&url, r, &node)).await.expect("the write ends").unwrap_err();
            assert_eq!((crate::codes::of(&e), leader.1.load(std::sync::atomic::Ordering::SeqCst)), (code, 1), "{e:#}");
            assert!(format!("{e:#}").contains("elsewhere:7000"), "{e:#}");
            assert!(empty(&store).await, "nothing is left for the next leader to do again");
        }
    }

    #[test]
    fn a_refusal_through_the_inbox_keeps_the_leaders_code() {
        // (a guest's write through the bucket was refused XX000 whatever the leader said: a CHECK, a conflict to retry)
        let check = crate::codes::coded("23514", "new row for relation \"t\" violates check constraint \"c\"");
        let back = read(&refused(&check)).unwrap_err();
        assert_eq!(crate::codes::of(&back), "23514");
        assert!(format!("{back:#}").starts_with("the leader: new row for relation"), "{back:#}");
        let about = crate::codes::About::constraint("t", "c");
        let back = read(&refused(&about.clone().on(back))).unwrap_err();
        assert_eq!((crate::codes::of(&back), crate::codes::about(&back)), ("23514", Some(&about)), "and what it is about");
        let conflict = crate::codes::coded("40001", "could not serialize access due to concurrent update");
        assert_eq!(crate::codes::of(&read(&refused(&conflict)).unwrap_err()), "40001");
        // (a leader older than this one leaves no code: the words are read as before)
        let old = read(&json!({"error": "no table t"})).unwrap_err();
        assert_eq!(format!("{old:#}"), "the leader: no table t");
        assert_eq!(read(&json!({"ok": {"rows": 1}})).unwrap(), json!({"rows": 1}));
    }
}
