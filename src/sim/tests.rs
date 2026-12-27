//! The cluster's scenarios in the sim (redesign step 3, pieces 3e and 3f): each on paused time, over a few seeds
//! (`PONDRA_SIM_SEED` runs one alone). The harness's own copies (tools/harness.py) stay for what the sim can't be: real
//! processes, sockets and buckets.
use super::cluster::Cluster;
use super::faults::{Faults, Odds, Op};
use crate::terms::LEASE;
use std::time::Duration;

/// The seeds a scenario runs over: `PONDRA_SIM_SEED`'s alone, else `PONDRA_SIM_SEEDS` of them (2 by default) from
/// `PONDRA_SIM_FROM` (1 by default). CI runs 8 a pull request, and up to 2,000 a night from one the date names, one process
/// a seed (sim.yml, tools/sim_seeds.py); a failing seed is named in its failure, and `PONDRA_SIM_SEED` runs it again alone.
fn seeds() -> Vec<u64> {
    if let Some(one) = crate::env::parse::<u64>("PONDRA_SIM_SEED") {
        return vec![one];
    }
    let from = crate::env::parse::<u64>("PONDRA_SIM_FROM").unwrap_or(1);
    (from..from + crate::env::parse::<u64>("PONDRA_SIM_SEEDS").unwrap_or(2)).collect()
}

/// `ways` as `seed` tries them. A scenario that starts clusters anew for each of many ways (the moment a writer falls asleep,
/// the query a member dies in) deals them over `of` seeds in a row, a way in `of` each: between them they try every way, and
/// each takes the time of a few. A seed alone (`PONDRA_SIM_SEED`: one of a night's) is dealt its own, and a run of fewer than
/// `of` seeds tries every way in each, so a way that failed there fails again with `PONDRA_SIM_FROM` and `PONDRA_SIM_SEEDS=1`.
fn dealt<T>(seed: u64, of: usize, ways: impl IntoIterator<Item = T>) -> impl Iterator<Item = T> {
    assert!(of <= 8, "a pull request's 8 seeds try every way");
    let alone = crate::env::parse::<u64>("PONDRA_SIM_SEED").is_some();
    dealt_in(if alone { of } else { seeds().len() }, seed, of, ways)
}

/// `dealt`, in a run of `run` seeds.
fn dealt_in<T>(run: usize, seed: u64, of: usize, ways: impl IntoIterator<Item = T>) -> impl Iterator<Item = T> {
    let (first, each) = if run < of { (0, 1) } else { (seed as usize % of, of) };
    ways.into_iter().skip(first).step_by(each)
}

#[test]
fn seeds_in_a_row_try_every_way_between_them_and_a_short_run_in_each() {
    for of in 1..=8 {
        let mut tried: Vec<u32> = (3..3 + of as u64).flat_map(|seed| dealt_in(8, seed, of, 0..14)).collect();
        tried.sort();
        assert!(tried.iter().copied().eq(0..14), "each way once over {of} seeds: {tried:?}");
        assert!(dealt_in(of - 1, 3, of, 0..14).eq(0..14), "a run of {} seeds: every way in each", of - 1);
    }
}

/// The rows of `answer` (a `/sql` answer: a JSON array of objects).
fn rows(answer: &serde_json::Value) -> Vec<serde_json::Value> { answer.as_array().cloned().unwrap_or_default() }

/// How many rows member `m` sees in `table`, or none while it can't say.
async fn count(c: &Cluster, m: usize, table: &str) -> Option<i64> {
    let a = c.sql(m, &format!("SELECT count(*) AS n FROM {table}")).await.ok()?;
    rows(&a).first()?["n"].as_i64()
}

/// Three members, each started, and the leader hearing both: where most scenarios begin.
async fn three(seed: u64) -> Cluster { three_of(seed, false).await }

/// `three`, started by a program with a key when `owned`: they may write on their own disk.
async fn three_of(seed: u64, owned: bool) -> Cluster {
    let c = Cluster::new(seed, 3);
    if owned {
        c.owned();
    }
    up(c, seed).await
}

/// `c`'s three members, started and known to each other.
async fn up(c: Cluster, seed: u64) -> Cluster {
    for m in 0..3 {
        c.start(m).await.unwrap();
    }
    c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    c
}

/// Table `table` (`k`, `v`) on `c`'s `members`: `files` files of `rows` rows, a file each (something to deal out). The row `i` of
/// the whole (0 up) gives `exprs` (its two columns). Every member sees all of them.
async fn filled(c: &Cluster, seed: u64, table: &str, files: usize, rows: usize, exprs: &str, members: usize) {
    c.sql(0, &format!("CREATE TABLE {table} (k BIGINT, v BIGINT)")).await.unwrap();
    for f in 0..files {
        let (from, to) = (f * rows, f * rows + rows - 1);
        c.sql(0, &format!("INSERT INTO {table} SELECT {exprs} FROM generate_series({from}, {to}) AS s(i)")).await.unwrap();
        c.ask(0, "POST", "/tier", vec![]).await.unwrap();
    }
    for m in 0..members {
        c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(c, m, table).await == Some((files * rows) as i64) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// Table `t` on `c`'s three members: 4,000 rows in four files (a file each: something to deal out), every member
/// seeing them.
async fn dealt_t(c: &Cluster, seed: u64) { filled(c, seed, "t", 4, 1000, "i, i % 7", 3).await }

/// Tables `w` and `u` as well as `t` (`dealt_t`) on `c`'s three members. `w` has 5 files of 800 rows with `k` in file order over
/// the same 0 to 3,999 as `t`, so its files' bounds are not `t`'s: `t JOIN w USING (k)` slices both by ranges of `k`, cut at the
/// same keys (q9's shape). `u` has 9 files of 400 rows with `k` = `(i * 7919) % 3600`, so every file spans all keys: dealt by size.
/// Its `v` is `i % 7`, never `i`, or a query naming `v` would slice it by ranges of `v`.
async fn three_tables(c: &Cluster, seed: u64) {
    dealt_t(c, seed).await;
    filled(c, seed, "w", 5, 800, "i, i % 7", 3).await;
    filled(c, seed, "u", 9, 400, "(i * 7919) % 3600, i % 7", 3).await;
}

/// The answer to `sql` from member 0 by `path` (`/sql`, with its options), which must answer 200.
async fn answered(c: &Cluster, path: &str, sql: &str) -> serde_json::Value {
    let (status, body) = c.ask(0, "POST", path, sql.as_bytes().to_vec()).await.unwrap();
    assert_eq!(status, 200, "{path}: {}", String::from_utf8_lossy(&body));
    serde_json::from_slice(&body).unwrap()
}

/// The `column` of the query history row whose statement ends in `-- mark`, from member 0, or none while there is none.
async fn history(c: &Cluster, mark: &str, column: &str) -> Option<serde_json::Value> {
    let sql = format!("SELECT {column} FROM pondra.history WHERE statement LIKE '%-- {mark}' AND statement NOT LIKE '%pondra.history%' AND nodes IS NOT NULL");
    let a = c.sql(0, &sql).await.ok()?;
    rows(&a).first().map(|r| r[column].clone())
}

/// The value of member 0's metric `name` (a `/metrics` line) whose reason is `reason`.
async fn metric(c: &Cluster, name: &str, reason: &str) -> Option<f64> {
    let (_, metrics) = c.ask(0, "GET", "/metrics", vec![]).await.unwrap();
    let metrics = String::from_utf8_lossy(&metrics).to_string();
    metrics.lines().find(|l| l.starts_with(name) && l.contains(&format!("reason=\"{reason}\""))).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
}

/// Member 0's `pondra_shuffle_steps_rerun_total` for `reason` `lost`: the steps of a member gone that ran again.
async fn steps_rerun(c: &Cluster) -> Option<f64> { metric(c, "pondra_shuffle_steps_rerun_total", "lost").await }

/// Member 0's `pondra_shuffle_reruns_total` for `reason` `failed`: the shuffles run again whole.
async fn reruns(c: &Cluster) -> Option<f64> { metric(c, "pondra_shuffle_reruns_total", "failed").await }

/// The spans of a query's trace (`history`'s `trace`), parsed.
fn spans(trace: &serde_json::Value) -> Vec<serde_json::Value> { serde_json::from_str(trace.as_str().unwrap()).unwrap() }

/// The nodes that played member `role`'s step `step` again, as the trace says (`rerun` spans), each once.
fn reran_on(spans: &[serde_json::Value], role: u64, step: u64) -> std::collections::BTreeSet<String> {
    spans.iter().filter(|s| s["what"] == "rerun" && s["role"] == role && s["rerun"]["step"] == step).filter_map(|s| s["node"].as_str().map(str::to_string)).collect()
}

/// The steps of member `role`'s part that ran again, as the trace says (`rerun` spans), in order, each once.
fn reran_steps(spans: &[serde_json::Value], role: u64) -> Vec<u64> {
    let mut steps: Vec<u64> = spans.iter().filter(|s| s["what"] == "rerun" && s["role"] == role).filter_map(|s| s["rerun"]["step"].as_u64()).collect();
    steps.sort_unstable();
    steps.dedup();
    steps
}

/// Two members: the first leads, the second follows it, and a write sent to the follower is the leader's.
#[tokio::test(start_paused = true)]
async fn a_second_member_follows_and_its_writes_go_to_the_leader() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        assert_eq!(c.role(0).await.as_deref(), Some("leader"), "seed {seed}");
        c.sql(0, "CREATE TABLE t (k BIGINT, v TEXT)").await.unwrap();
        c.start(1).await.unwrap();
        assert_eq!(c.role(1).await.as_deref(), Some("follower"), "seed {seed}");
        c.sql(1, "INSERT INTO t VALUES (1, 'from m2'), (2, 'from m2')").await.unwrap();
        c.until("the leader has the follower's rows", Duration::from_secs(30), || async { count(&c, 0, "t").await == Some(2) }).await.unwrap();
        c.until("the follower reads them too", Duration::from_secs(30), || async { count(&c, 1, "t").await == Some(2) }).await.unwrap();
    }
}

/// A node catching up with its term's leader asks for that term's last commit (`/cluster/committed?term=`), and only the
/// node leading the term answers it. The node that claimed term 2 answers as the follower it was while its requests
/// finish, from a catalog without the commits its followers held that the bucket didn't have yet: a follower restarted
/// into term 2 caught up with that, and its reads went back 96 batches (L2's CI run 46757248474, the resilience check's
/// `cutoff`).
#[tokio::test(start_paused = true)]
async fn only_a_terms_leader_answers_its_last_commit_to_a_node_catching_up() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.start(1).await.unwrap();
        assert_eq!((c.role(0).await.as_deref(), c.role(1).await.as_deref()), (Some("leader"), Some("follower")), "seed {seed}");
        let asked = |m: usize, term: &str| {
            let c = &c;
            let path = format!("/cluster/committed{term}");
            async move { c.ask(m, "GET", &path, vec![]).await.unwrap().0 }
        };
        assert_eq!(asked(0, "?term=1").await, 200, "seed {seed}: term 1's leader answers");
        assert_eq!(asked(1, "?term=1").await, 503, "seed {seed}: a follower leads no term");
        assert_eq!(asked(0, "?term=2").await, 503, "seed {seed}: nobody leads term 2 yet");
        assert_eq!(asked(1, "").await, 200, "seed {seed}: asked for no term (a follower's read of its own writes), any node answers");
    }
}

/// The harness's `fence`: the leader freezes (its calls wait, as SIGSTOP makes them), the follower that heard it takes
/// over once the lease is out, and the old leader, thawed, has its write refused (fenced), rejoins as a follower, and
/// nothing is lost.
#[tokio::test(start_paused = true)]
async fn a_frozen_leader_is_fenced_and_rejoins_as_a_follower() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE events (producer TEXT, seq BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO events VALUES ('a', 1)").await.unwrap();
        c.start(1).await.unwrap();
        c.sql(1, "INSERT INTO events VALUES ('b', 1)").await.unwrap(); // (forwarded to the leader)
        c.until("the follower hears its leader", Duration::from_secs(10), || async { c.known(1).await == 2 }).await.unwrap();
        c.faults(0).freeze();
        let took = c.until("the follower takes over", Duration::from_secs(60), || async { c.role(1).await.as_deref() == Some("leader") }).await.unwrap();
        println!("seed {seed}: the follower took over after {:.1} s on the sim's clock", took.as_secs_f64()); // (the harness's `fence` says it too)
        assert!(took < LEASE + Duration::from_secs(5), "seed {seed}: the follower took {took:?} to take over, the lease being {LEASE:?}");
        c.sql(1, "INSERT INTO events VALUES ('b', 2)").await.unwrap();
        c.faults(0).thaw();
        let stale = c.sql(0, "INSERT INTO events VALUES ('a', 2)").await; // (the old leader still believes it leads)
        c.until("the old leader rejoins as a follower", Duration::from_secs(60), || async { c.role(0).await.as_deref() == Some("follower") }).await.unwrap();
        if stale.is_err() {
            c.sql(0, "INSERT INTO events VALUES ('a', 2)").await.unwrap(); // (refused: sent again, through the new leader)
        }
        let want = serde_json::json!([{"producer": "a", "n": 2}, {"producer": "b", "n": 2}]);
        let got = || async { c.sql(1, "SELECT producer, count(*) AS n FROM events GROUP BY producer ORDER BY producer").await.ok() };
        c.until("every row once", Duration::from_secs(30), || async { got().await.as_ref() == Some(&want) }).await.unwrap();
    }
}

/// An acknowledged change is committed once through a lead beside (invariant 497, ADR-077 part 2: design §6.4). Two
/// members ack as replicated, two copies: a write is acknowledged once member 1's replica log holds it, before the
/// bucket has it (member 0's bucket is an hour away). Then member 0 dies, or freezes. Member 1 claims the next term, and a
/// node started beside its old one leads it, handed the old node's replica log: it recovers the write from that log
/// alone (no other member holds it), and the row is there exactly once. The old node is kept retiring meanwhile (a
/// statement of a client's runs on it). The frozen member 0, thawed, still believes it leads and writes again: that
/// write is acknowledged only if the new leader commits it. Two guards hold that, either alone: the old node's mirror
/// ended before the new node read the log (`Cluster::beside`, invariant 497), and the log helps no older leader once a newer
/// one read it (`ReplicaLog::serve` raises its term, `hold` refuses an older one). With neither (12-20, by hand), member
/// 0's late write was acknowledged by the retiring node's mirror and lost.
#[tokio::test(start_paused = true)]
async fn an_acked_replica_change_is_committed_once_through_a_lead_beside() {
    for seed in seeds() {
        for frozen in [false, true] {
            committed_once_through_a_lead_beside(seed, frozen).await;
        }
    }
}

/// The scenario of `an_acked_replica_change_is_committed_once_through_a_lead_beside`: member 0 frozen and thawed, or killed.
async fn committed_once_through_a_lead_beside(seed: u64, frozen: bool) {
    let c = Cluster::new(seed, 2);
    c.set_setting("PONDRA_ACK", "replicated");
    c.set_setting("PONDRA_REPLICAS", "2");
    c.start(0).await.unwrap();
    c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
    c.start(1).await.unwrap();
    // (member 1 listed in the catalog ("m", `replica::members`), and so counted: its copy, not the bucket, acknowledges)
    let listed = || async { c.lake(0)?.cat.get::<Vec<String>>("m").await.ok()? };
    c.until("the leader counts member 1's copies", Duration::from_secs(30), || async { listed().await.is_some_and(|m| m == [c.name(1)]) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    tokio::time::sleep(Duration::from_secs(2)).await; // (the listing in the bucket, and counted from then on: `Catalog::set_members`)
    c.faults(0).far(Duration::from_secs(3600)); // (each bucket call of member 0's from now on waits an hour before it goes)
    let asked = crate::clock::Instant::now();
    c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    let took = asked.elapsed();
    assert!(took < Duration::from_secs(5), "seed {seed}: the write was acknowledged {took:?} after it was sent: by the bucket, not member 1's copy");
    // (member 1's replica folder holds the copy, in a file of term 1's: the folder the node beside it is handed)
    let folder = crate::replica::dir(&c.dir(1), c.name(1)).expect("member 1's replica folder");
    let term_1 = || std::fs::read_dir(&folder).map(|d| d.flatten().filter(|e| e.file_name().to_string_lossy().starts_with("0000000001-")).count()).unwrap_or(0);
    assert!(term_1() > 0, "seed {seed}: member 1's copy is in a term 1 file in {}", folder.display());
    let before = c.node(1).expect("member 1 runs");
    let held = before.drain.busy(); // (a client's statement on member 1's old node: it retires beside the new one, its mirror ended)
    if frozen {
        c.faults(0).freeze();
    } else {
        c.kill(0);
    }
    // (the window polled as `a_claimer_leads_beside_its_old_node` polls it: member 1's supervisor never `Restarting`)
    let (gone, mut restarting) = (crate::clock::Instant::now(), false);
    while !(c.node(1).is_some_and(|n| n.id != before.id) && c.role(1).await.as_deref() == Some("leader")) {
        restarting |= matches!(c.state(1), crate::node::State::Restarting(_));
        assert!(gone.elapsed() < Duration::from_secs(60), "seed {seed} (frozen {frozen}): no node beside member 1's led within 60 s\n{}", c.met());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!restarting, "seed {seed} (frozen {frozen}): member 1's supervisor went through Restarting to lead\n{}", c.met());
    let late = if frozen {
        // (its bucket still an hour away, member 0 can't see the newer term there, and still believes it leads: what may
        // acknowledge its write now is a copy, and the only one is in the log the node beside member 1's recovered)
        c.faults(0).thaw();
        let late = c.sql(0, "INSERT INTO t VALUES (2)").await;
        c.kill(0); // (its part played: an hour from its bucket, it would take that long to see the newer term)
        Some(late.is_ok())
    } else {
        None
    };
    drop(held);
    let counts = || async { c.sql(1, "SELECT k, count(*) AS n FROM t GROUP BY k ORDER BY k").await.ok().map(|a| rows(&a)) };
    let once = |k: i64| serde_json::json!({"k": k, "n": 1});
    let fits = |got: &[serde_json::Value]| match late {
        Some(true) => got == [once(1), once(2)],
        Some(false) => got == [once(1)] || got == [once(1), once(2)], // (a write refused may still have landed, once)
        None => got == [once(1)],
    };
    if let Err(e) = c.until("each acknowledged row once on the new leader", Duration::from_secs(60), || async { counts().await.is_some_and(|g| fits(&g)) }).await {
        panic!("seed {seed} (frozen {frozen}, the late write acknowledged {late:?}): {e}: {:?}\n{}", counts().await, c.met());
    }
    tokio::time::sleep(Duration::from_secs(10)).await;
    let got = counts().await.unwrap_or_default();
    assert!(fits(&got), "seed {seed} (frozen {frozen}): 10 s later, {got:?}");
    // (once the new leader committed them, its own copies from term 1 are gone, on disk too: `replica::recover` starts its
    // log at its term, so the next open loads none of them and the leader may idle)
    assert_eq!(term_1(), 0, "seed {seed} (frozen {frozen}): member 1's replica folder still holds term 1's copies");
    println!("seed {seed} (frozen {frozen}): acknowledged in {took:?} before the bucket had it; once on the node beside member 1's, the late write acknowledged {late:?}");
}

/// A leader's death drops no query a member is running (step 11, piece 11.11), and the member that runs it leads the next
/// term beside it (ADR-077 part 2). Member 1 coordinates a query spread over the three; member 2 is frozen for 12 s as its
/// first step has put its pieces, which holds the query past the takeover (a lease, 5 s), and the leader, member 0, is
/// killed then. A live member stands in for member 0's part (`spmd::stand_in`), and member 1 claims the next term (member 2
/// can't): a node of it leads the term beside the node running the query (`kept::retire`), and a write sent to member 1
/// commits through it before the query answers. The query answers as on one node, on the node that claimed, which halts
/// after it. (Before, member 1 restarted under the query, which dropped it on Google Cloud, 11-30; then its restart waited
/// for it, and no write committed until it had.)
#[tokio::test(start_paused = true)]
async fn a_leaders_death_drops_no_query_a_member_is_running() {
    const FROZEN: Duration = Duration::from_secs(12);
    for seed in seeds() {
        let c = three(seed).await;
        dealt_t(&c, seed).await;
        c.sql(0, "CREATE TABLE w (k BIGINT)").await.unwrap(); // (written while the query runs)
        let q = "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM t GROUP BY 1) GROUP BY 1 ORDER BY 1";
        // (member 1 coordinates: it spreads over the members it knows of, which its leader's answers tell it)
        c.until("member 1 knows all three", Duration::from_secs(30), || async { c.known(1).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let here = c.sql(1, q).await.unwrap();
        let before = c.node(1).expect("member 1 runs");
        c.faults(2).freeze_at("after_shuffle_put");
        let killed = std::cell::Cell::new(None::<crate::clock::Instant>);
        let thaw = async {
            let _ = c.until("member 2 freezes", Duration::from_secs(30), || async { c.faults(2).is_frozen() }).await;
            killed.set(Some(crate::clock::Instant::now()));
            c.kill(0); // (the query waits on member 2 meanwhile: member 0 dies mid-query)
            tokio::time::sleep(FROZEN).await;
            c.faults(2).thaw();
        };
        let ask = async {
            let began = crate::clock::Instant::now();
            let asked = c.ask(1, "POST", "/sql?spread=1", format!("{q} -- through a leader's death").into_bytes()).await;
            let beside = c.node(1).is_some_and(|n| n.id != before.id); // (a node of member 1 serves besides the one that answered)
            (asked, began.elapsed(), crate::clock::Instant::now(), before.drain.draining(), before.tasks.ended(), beside)
        };
        let write = async {
            while killed.get().is_none() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            c.until("member 1 leads", Duration::from_secs(60), || async { c.role(1).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            c.until("a write commits through member 1", Duration::from_secs(30), || async { c.sql(1, "INSERT INTO w VALUES (1)").await.is_ok() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            crate::clock::Instant::now()
        };
        let ((), (asked, took, answered, draining, halted, beside), committed) = tokio::join!(thaw, ask, write);
        let (status, spread) = asked.unwrap_or_else(|e| panic!("seed {seed}: no answer after {took:?}: {e}"));
        assert_eq!(status, 200, "seed {seed}: after {took:?}: {}", String::from_utf8_lossy(&spread));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}: the answer through the leader's death");
        assert!(draining && !halted, "seed {seed}: member 1's node that claimed was taking no new request, and running, when its query answered (after {took:?}; draining {draining}, halted {halted})");
        assert!(beside, "seed {seed}: a node of member 1 led beside the one running the query when it answered");
        let at = killed.get().expect("member 0 was killed");
        assert!(committed < answered, "seed {seed}: a write through the new leader committed {:?} after the kill, the query answered {:?} after it", committed.saturating_duration_since(at), answered.saturating_duration_since(at));
        c.until("the node that claimed halts after its query", Duration::from_secs(60), || async { before.tasks.ended() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(c.role(1).await.as_deref(), Some("leader"), "seed {seed}: member 1 leads");
        println!("seed {seed}: the leader killed mid-query; a write committed through member 1 {:?} after the kill, and the query answered as on one node {:?} after it", committed.saturating_duration_since(at), answered.saturating_duration_since(at));
    }
}

/// A leader's death cuts no long statement on a member, whichever member claims the next term
/// (`cluster::Cluster::before_following`, `kept::retire`): `a_follower_keeps_its_statement_through_a_leaders_death`, once
/// with the member running it made to claim. (A spread's parts on a member that restarts are run again by its coordinator:
/// `a_leaders_death_drops_no_query_a_member_is_running`.)
#[tokio::test(start_paused = true)]
async fn a_leaders_death_cuts_no_long_statement_on_a_member_that_follows() {
    for seed in seeds() {
        for (wait, beside) in [(true, false), (true, true), (false, false)] {
            a_follower_keeps_its_statement_through_a_leaders_death(seed, wait, beside).await;
        }
    }
}

/// The scenario of `a_leaders_death_cuts_no_long_statement_on_a_member_that_follows`. Member 1 runs a client's statement,
/// held here as a request's two marks (`Drain::busy`, counted in flight, and its reading of the lake from its start,
/// `readings.rs`), from before the leader, member 0, is killed; member 1 or 2 claims the next term. Member 2: a node of member 1
/// follows it beside the node running the statement: within 3 s the new leader lists member 1 and member 1 serves, while the
/// old node, 30 s on, has not halted, and it halts once the statement ends. Member 1: a node of it leads the term beside the
/// node running the statement, which halts once the statement ends. The new leader's materialized view counts each row once (member 1's job runner
/// started nothing while it waited). `wait` is the default setting; without it (`PONDRA_FOLLOW_DRAIN_SECS=0`) member 1's
/// node halts under its statement, as before. With `beside`, member 2 is frozen from the kill until member 1 leads, so
/// member 1 claims (left alone, the sim's idle member 2 claims first).
async fn a_follower_keeps_its_statement_through_a_leaders_death(seed: u64, wait: bool, beside: bool) {
    let c = Cluster::new(seed, 3);
    if !wait {
        c.set_setting("PONDRA_FOLLOW_DRAIN_SECS", "0");
    }
    for m in 0..3 {
        c.start(m).await.unwrap();
    }
    c.until("the leader hears all three", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    c.sql(0, "CREATE TABLE t (k BIGINT, v BIGINT)").await.unwrap();
    c.sql(0, "INSERT INTO t SELECT i, i % 7 FROM generate_series(0, 3999) AS s(i)").await.unwrap();
    c.sql(0, "CREATE MATERIALIZED VIEW tg AS SELECT k % 10 AS g, count(*) AS n FROM t GROUP BY 1").await.unwrap();
    let before = c.node(1).expect("member 1 runs");
    let held = (before.drain.busy(), c.reading(1).expect("member 1 serves")); // (a client's statement, running on member 1)
    tokio::time::sleep(Duration::from_secs(2)).await; // (running a while as the leader dies)
    c.kill(0);
    let killed = crate::clock::Instant::now();
    if beside {
        c.faults(2).freeze();
    }
    let claimers = if beside { 1..2 } else { 1..3 }; // (a frozen member's calls wait: it isn't asked)
    c.until("member 1 or 2 leads", Duration::from_secs(30), || async { leader_of(&c, claimers.clone()).await.is_some() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    let l = leader_of(&c, claimers).await.unwrap_or_else(|| panic!("seed {seed}: the member that led answers no more"));
    if beside {
        assert_eq!(l, 1, "seed {seed}: member 1 claims while member 2 is frozen");
        c.faults(2).thaw();
    }
    let halted = || before.tasks.ended();
    if wait {
        if l == 2 {
            c.until("member 1 follows term 2", Duration::from_secs(30), || async { before.drain.following() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            c.until("member 2 lists member 1 and member 1 serves", Duration::from_secs(3), || async {
                c.stats(2).await.and_then(|s| s["nodes"].as_array().cloned()).unwrap_or_default().iter().any(|n| n.as_str() == Some(c.name(1))) && c.sql(1, "SELECT count(*) AS n FROM t").await.is_ok()
            })
            .await
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            assert!(c.node(1).is_some_and(|n| n.id != before.id), "seed {seed}: member 1 follows term 2 on a node beside the one running its statement");
        }
        for s in 0..30 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(!halted(), "seed {seed}: member 1's node halted under its statement, {s} s into its wait ({:?} after the kill; member {l} leads)", killed.elapsed());
        }
        assert!(before.drain.draining(), "seed {seed}: member 1's node turns new requests away while its statement runs (member {l} leads)");
        drop(held);
    } else {
        c.until("member 1's node halted under its statement", Duration::from_secs(40), || async { halted() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        drop(held);
    }
    c.until("member 1's node halted, and member 1 serves again", Duration::from_secs(60), || async { halted() && c.role(1).await.is_some() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    c.until(&format!("member {l} lists member 1"), Duration::from_secs(30), || async {
        c.stats(l).await.and_then(|s| s["nodes"].as_array().cloned()).unwrap_or_default().iter().any(|n| n.as_str() == Some(c.name(1)))
    })
    .await
    .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    println!("seed {seed} (wait {wait}, beside {beside}): member {l} claimed; member 1's node that ran the statement had halted {:?} after the kill", killed.elapsed());
    c.sql(l, "INSERT INTO t SELECT i, i % 7 FROM generate_series(4000, 4999) AS s(i)").await.unwrap();
    let want = c.sql(l, "SELECT k % 10 AS g, count(*) AS n FROM t GROUP BY 1 ORDER BY 1").await.unwrap();
    let got = || async { c.sql(l, "SELECT g, n FROM tg ORDER BY g").await.ok() };
    c.until("the view counts each group once", Duration::from_secs(60), || async { got().await.as_ref() == Some(&want) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
}

/// A new leader deletes no file let go of before its members can have said what they read (`readings::unheard`, 12-12 audit
/// L4): the leader, member 0, is killed, and the member that leads next (its term came after a node's: `cluster::Cluster::
/// after_a_node`) truncates `t`, whose files nothing reads. Its retention rounds within `UNHEARD` of its start (a lease, a round
/// of reports, the slack) keep them, though the lake keeps no file past its grace (0 here); past it, they go.
#[tokio::test(start_paused = true)]
async fn a_new_leader_deletes_no_file_before_its_members_can_have_said_what_they_read() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.set_start(|s| (s.tier_secs, s.retain_secs) = (1.0, 0));
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears all three", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t SELECT i FROM generate_series(0, 999) AS s(i)").await.unwrap();
        c.ask(0, "POST", "/tier", vec![]).await.unwrap();
        let files = || async { c.bucket().paths("lake/data/t").await.into_iter().filter(|p| p.ends_with(".parquet")).collect::<Vec<_>>() };
        let before = files().await;
        assert!(!before.is_empty(), "seed {seed}: t has files");
        c.kill(0);
        let cluster = &c;
        let leads = move |m: usize| async move { cluster.role(m).await.as_deref() == Some("leader") };
        c.until("a member leads the next term", Duration::from_secs(60), || async { leads(1).await || leads(2).await }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let l = if leads(1).await { 1 } else { 2 };
        c.until("the new leader truncates t", Duration::from_secs(10), || async { c.sql(l, "TRUNCATE t").await.is_ok() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        tokio::time::sleep(Duration::from_secs(10)).await; // (past the 10 s between two retention rounds, `App::retain`)
        c.ask(l, "POST", "/tier", vec![]).await.unwrap();
        let kept = files().await;
        assert!(before.iter().all(|p| kept.contains(p)), "seed {seed}: a file t let go of went before its members could have said what they read: {before:?} {kept:?}");
        c.until("past it, they go", Duration::from_secs(60), || async {
            let _ = c.ask(l, "POST", "/tier", vec![]).await;
            let now = files().await;
            !before.iter().any(|p| now.contains(p))
        })
        .await
        .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// A leader's death cuts no spread part on a member that follows the new leader (`Drain::part`, `cluster::Cluster::before_following`),
/// whichever member claims the next term. Member 1 coordinates a query spread over the members that say its release, 0-2;
/// member 3 says another, so it runs no part. Member 2 is frozen between two of its steps (`after_shuffle_put`), its part
/// running, when the leader, member 0, is killed, and member 1 or 3 claims the next term (member 1 leads it beside the node
/// running the query: `kept::retire`). Member 2 follows it beside the node running the part, which is frozen again at its next
/// step, so the old node is still running the part when the query answers: the query answers as on one node, and no member
/// is given up (`streamed_failed` doesn't move). With `PONDRA_FOLLOW_DRAIN_SECS=0` member 2 restarts between its parts, as before:
/// the answer may be lost, and must be the plain run's if there is one.
#[tokio::test(start_paused = true)]
async fn a_leaders_death_cuts_no_spread_part_on_a_member_that_follows() {
    for seed in seeds() {
        for (wait, beside) in [(true, false), (true, true), (false, false)] {
            a_follower_keeps_its_parts_through_a_leaders_death(seed, wait, beside).await;
        }
    }
}

/// The scenario of `a_leaders_death_cuts_no_spread_part_on_a_member_that_follows`: `wait` (the default setting) asserts that member 2
/// was following when the query answered, and that no member was given up; without it (`PONDRA_FOLLOW_DRAIN_SECS=0`) member 2 restarts as before.
/// (Member 2's old node halts once its own part has answered, as soon as it is idle, so it may be gone when the query answers: the
/// query's later steps on member 2 are then run by its new node, and the answer is the same.)
/// With `beside`, member 3 is frozen from the kill until member 1 leads, so member 1, the query's coordinator, claims (left
/// alone, the sim's idle member 3 claims first).
async fn a_follower_keeps_its_parts_through_a_leaders_death(seed: u64, wait: bool, beside: bool) {
    const HOLD: Duration = Duration::from_secs(8); // (less than `spmd::GONE_AFTER`: member 2 is never given up)
    let q = "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM t GROUP BY 1) GROUP BY 1 ORDER BY 1";
    let c = Cluster::new(seed, 4);
    if !wait {
        c.set_setting("PONDRA_FOLLOW_DRAIN_SECS", "0");
    }
    for m in 0..3 {
        c.start(m).await.unwrap();
    }
    c.faults(3).say_release("other"); // (no query spreads over it)
    c.start(3).await.unwrap();
    c.until("the leader hears all four", Duration::from_secs(30), || async { c.known(0).await == 4 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    c.sql(0, "CREATE TABLE t (k BIGINT, v BIGINT)").await.unwrap();
    for i in 0..4 {
        c.sql(0, &format!("INSERT INTO t SELECT i, i % 7 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
        c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each: something to deal out)
    }
    for m in 1..4 {
        c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
    c.until("member 1 knows all four", Duration::from_secs(30), || async { c.known(1).await == 4 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    let here = c.sql(1, q).await.unwrap(); // (a plain run, before any freeze is armed)
    let (before, coordinator) = (c.node(2).expect("member 2 runs"), c.node(1).expect("member 1 runs"));
    c.faults(2).freeze_at("after_shuffle_put");
    let claimers = if beside { 1..2 } else { 1..4 }; // (members 2 and 3 frozen meanwhile: their calls wait, so they aren't asked)
    let killed = std::cell::Cell::new(None::<crate::clock::Instant>);
    let thaw = async {
        let _ = c.until("member 2 freezes", Duration::from_secs(30), || async { c.faults(2).is_frozen() }).await;
        killed.set(Some(crate::clock::Instant::now()));
        c.kill(0); // (the query waits on member 2's part meanwhile: member 0 dies mid-query)
        if beside {
            c.faults(3).freeze();
        }
        tokio::time::sleep(HOLD).await;
        c.faults(2).thaw();
        c.faults(2).freeze_at("after_shuffle_put"); // (its next step freezes it again, while it follows)
        let _ = c.until("member 2 freezes again", Duration::from_secs(30), || async { c.faults(2).is_frozen() }).await;
        tokio::time::sleep(HOLD).await;
        c.faults(2).thaw();
    };
    let ask = async {
        // (the coordinator's own count: a node of member 1 that leads beside it is another)
        let failed = || coordinator.metrics.streamed_failed.load(std::sync::atomic::Ordering::SeqCst);
        let failed_then = failed();
        let began = crate::clock::Instant::now();
        let asked = c.ask(1, "POST", "/sql?spread=1", format!("{q} -- through a leader's death").into_bytes()).await;
        let answered = crate::clock::Instant::now();
        let at_answer = (before.drain.following(), failed() == failed_then);
        (asked, began, answered, at_answer)
    };
    let watch = async {
        let (mut claimed, mut followed) = (None, None);
        for _ in 0..1200 { // (every 100 ms, 120 s at most)
            tokio::time::sleep(Duration::from_millis(100)).await;
            let Some(at) = killed.get() else { continue };
            if claimed.is_none() {
                claimed = leader_of(&c, claimers.clone().filter(|m| *m != 2)).await.map(|m| (m, at.elapsed()));
                if claimed.is_some() && beside {
                    c.faults(3).thaw();
                }
            }
            if followed.is_none() && before.drain.following() {
                followed = Some(at.elapsed());
            }
            if claimed.is_some() && followed.is_some() {
                break;
            }
        }
        (claimed, followed)
    };
    let ((), (asked, began, answered, (following, quiet)), (claimed, followed)) = tokio::join!(thaw, ask, watch);
    let at = killed.get().expect("member 0 was killed");
    println!("seed {seed} (wait {wait}, beside {beside}): (member, after the kill) {claimed:?} claimed, member 2 followed {followed:?} after it, the answer came {:?} after it", answered.saturating_duration_since(at));
    let l = match claimed {
        Some((m, _)) => m,
        None => panic!("seed {seed}: neither member 1 nor 3 led within 120 s of the kill\n{}", c.met()),
    };
    assert!(!beside || l == 1, "seed {seed}: member 1 claims while member 3 is frozen");
    match asked {
        Ok((200, spread)) => {
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}: the answer through the leader's death");
            if wait {
                assert!(following, "seed {seed}: member 2 was following when its query answered (member {l} leads)");
                assert!(quiet, "seed {seed}: a member was given up while the query ran (streamed_failed moved; member {l} leads)");
                assert_eq!(c.role(l).await.as_deref(), Some("leader"), "seed {seed}: member {l} leads");
            }
        }
        Ok((status, body)) => assert!(!wait, "seed {seed}: after {:?}: {status} {}", began.elapsed(), String::from_utf8_lossy(&body)),
        Err(e) => assert!(!wait, "seed {seed}: no answer after {:?}: {e}", began.elapsed()),
    }
    c.until("member 2's old node halted after the query", Duration::from_secs(60), || async { before.tasks.ended() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    c.until(&format!("member {l} lists member 2"), Duration::from_secs(30), || async {
        c.stats(l).await.and_then(|s| s["nodes"].as_array().cloned()).unwrap_or_default().iter().any(|n| n.as_str() == Some(c.name(2)))
    })
    .await
    .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
}

/// What the member that claims the next term runs as it claims (`takeover`).
#[derive(Clone, Copy, Debug)]
enum Doing {
    Nothing,
    Statement,
    Part,
}

/// A failover's two times on the sim's clock from the leader's kill: until the member that claims leads, and until a write
/// sent to it commits through it (the write outage). Two members, so member 1 claims, running `doing` from 2 s before the
/// kill until its write has committed: a node of it leads beside the node running it, which runs on until it ends, then
/// halts (`kept::retire`).
async fn takeover(seed: u64, doing: Doing) -> (Duration, Duration) {
    let c = Cluster::new(seed, 2);
    for m in 0..2 {
        c.start(m).await.unwrap();
    }
    c.until("the leader hears member 1", Duration::from_secs(30), || async { c.known(0).await == 2 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
    c.until("member 1 sees t", Duration::from_secs(30), || async { count(&c, 1, "t").await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    let node = c.node(1).expect("member 1 runs");
    let held: Vec<Box<dyn std::any::Any>> = match doing {
        Doing::Nothing => vec![],
        Doing::Statement => vec![Box::new(node.drain.busy()), Box::new(c.reading(1).expect("member 1 serves"))], // (a client's statement)
        Doing::Part => vec![Box::new(node.drain.part().expect("counted"))], // (a spread part of another member's query)
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    c.kill(0);
    let killed = crate::clock::Instant::now();
    c.until("member 1 leads", Duration::from_secs(60), || async { c.role(1).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed} ({doing:?}): {e}"));
    let led = killed.elapsed();
    c.until("a write commits through member 1", Duration::from_secs(30), || async { c.sql(1, "INSERT INTO t VALUES (1)").await.is_ok() }).await.unwrap_or_else(|e| panic!("seed {seed} ({doing:?}): {e}"));
    let committed = killed.elapsed();
    assert!(c.node(1).is_some_and(|n| n.id != node.id), "seed {seed} ({doing:?}): a node of member 1 leads beside the one that claimed");
    assert!(held.is_empty() || !node.tasks.ended(), "seed {seed} ({doing:?}): the node that claimed halted under what it ran");
    drop(held);
    c.until("the node that claimed halts", Duration::from_secs(60), || async { node.tasks.ended() }).await.unwrap_or_else(|e| panic!("seed {seed} ({doing:?}): {e}"));
    (led, committed)
}

/// A member running a statement or a spread part takes over as soon as an idle one (ADR-077 part 2): it leads the next term
/// beside the node that runs them, which cuts neither, so it never waits for another member to claim first. From the
/// leader's kill to the first write committed through the member that claims, on the sim's clock: 5.0 s for each, where
/// that wait made a statement's 8.0 s and a part's 6.0 s.
#[tokio::test(start_paused = true)]
async fn a_busy_member_takes_over_as_soon_as_an_idle_one() {
    for seed in seeds() {
        let idle = takeover(seed, Doing::Nothing).await;
        for doing in [Doing::Statement, Doing::Part] {
            let busy = takeover(seed, doing).await;
            println!("seed {seed}: the leader killed, member 1 led after {:?} and a write committed through it after {:?}, running {doing:?} ({:?} and {:?} idle)", busy.0, busy.1, idle.0, idle.1);
            assert!(busy.1 <= idle.1 + Duration::from_millis(500), "seed {seed}: running {doing:?}, member 1's first commit came {:?} after the kill, idle {:?}", busy.1, idle.1);
        }
    }
}

/// From when member 1 begins to follow a newer term, until the new leader lists it and until it serves a new request, while it
/// runs `doing` for `hold` from then (`a_follower_rejoins_beside_what_it_runs`). Member 2 claims (member 1 frozen meanwhile), or,
/// with `back`, the leader that was killed, started again at its own address.
async fn rejoin_gap(seed: u64, doing: Doing, hold: Duration, back: bool) -> (Duration, Duration) {
    let c = three(seed).await;
    c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
    c.until("member 1 sees t", Duration::from_secs(30), || async { count(&c, 1, "t").await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    let node = c.node(1).expect("member 1 runs");
    let held: Vec<Box<dyn std::any::Any>> = match doing {
        Doing::Nothing => vec![],
        Doing::Statement => vec![Box::new(node.drain.busy()), Box::new(c.reading(1).expect("member 1 serves"))],
        Doing::Part => vec![Box::new(node.drain.part().expect("counted"))],
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    c.kill(0);
    let l = if back { 0 } else { 2 };
    match back {
        true => c.start(0).await.unwrap(),
        false => c.faults(1).freeze(),
    }
    c.until("the next term is led", Duration::from_secs(60), || async { c.role(l).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    c.faults(1).thaw();
    c.until("member 1 follows term 2", Duration::from_secs(30), || async { node.drain.following() || node.tasks.ended() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    let from = crate::clock::Instant::now();
    let release = async {
        tokio::time::sleep(hold).await;
        assert!(held.is_empty() || !node.tasks.ended(), "seed {seed} ({doing:?}): member 1's node halted under what it ran");
        drop(held);
    };
    let watch = async {
        let (mut listed, mut serves) = (None, None);
        while listed.is_none() || serves.is_none() {
            if listed.is_none() && c.stats(l).await.and_then(|s| s["nodes"].as_array().cloned()).unwrap_or_default().iter().any(|n| n.as_str() == Some(c.name(1))) {
                listed = Some(from.elapsed());
            }
            if serves.is_none() && c.sql(1, "SELECT count(*) AS n FROM t").await.is_ok() {
                serves = Some(from.elapsed());
            }
            assert!(from.elapsed() < Duration::from_secs(400), "seed {seed} ({doing:?}): listed {listed:?}, serves {serves:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        (listed.unwrap(), serves.unwrap())
    };
    let ((), gap) = tokio::join!(release, watch);
    gap
}

/// A follower rejoins beside what it runs (`cluster::Cluster::before_following`, ADR-077 part 2): from when member 1 begins to
/// follow a newer term, until the new leader lists it and until it serves a new request, whatever it runs for 20 s from then.
/// Before, it restarted once its statement or part answered, so it was listed and served 1.5 s and 0.5 s idle, 21.6 s and 20.6 s
/// with a 20 s statement, and 26.6 s and 25.6 s with a 20 s spread part (seeds 1-8). Beside, the node that follows is listed
/// within 2.5 s and serves within 1.5 s, idle or not: asserted here for each. So it is when the new leader is the old one started
/// again at its own address, under which what it ran was cut before.
#[tokio::test(start_paused = true)]
async fn a_follower_rejoins_beside_what_it_runs() {
    for seed in seeds() {
        for doing in [Doing::Nothing, Doing::Statement, Doing::Part] {
            for back in [false, true] {
                let (listed, serves) = rejoin_gap(seed, doing, Duration::from_secs(20), back).await;
                println!("seed {seed} {doing:?} (the leader back at its address: {back}): listed {listed:?}, serves {serves:?} after it began to follow");
                assert!(listed <= Duration::from_millis(2500), "seed {seed} ({doing:?}, back {back}): listed {listed:?} after it began to follow");
                assert!(serves <= Duration::from_millis(1500), "seed {seed} ({doing:?}, back {back}): serves {serves:?} after it began to follow");
            }
        }
    }
}

/// A new leader deletes no file that a follower's old node still reads (`readings::unheard`, `cluster::Cluster::before_following`).
/// Member 1 follows term 2 beside its old node, and the new node is slow to start (`PONDRA_TEST_BESIDE_PAUSE_MS`, 15 s), so its
/// first beat comes late. The old node says what it reads from the first second, until it halts (`tell`), so the new leader
/// keeps the files of the statement it reads, past `UNHEARD`, until that statement ends. Its files go once it has ended.
#[tokio::test(start_paused = true)]
async fn a_new_leader_deletes_no_file_a_followers_old_node_still_reads() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.set_start(|s| (s.tier_secs, s.retain_secs) = (1.0, 0));
        c.set_setting("PONDRA_TEST_BESIDE_PAUSE_MS", "15000");
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears all three", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t SELECT i FROM generate_series(0, 999) AS s(i)").await.unwrap();
        c.ask(0, "POST", "/tier", vec![]).await.unwrap();
        let files = || async { c.bucket().paths("lake/data/t").await.into_iter().filter(|p| p.ends_with(".parquet")).collect::<Vec<_>>() };
        c.until("member 1 sees the rows", Duration::from_secs(30), || async { count(&c, 1, "t").await == Some(1000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let r = c.reading(1).expect("member 1 serves"); // (a statement reading t on member 1)
        let held = files().await;
        assert!(!held.is_empty(), "seed {seed}: t has files");
        let before = c.node(1).expect("member 1 runs");
        c.faults(1).freeze();
        c.kill(0);
        c.until("member 2 leads the next term", Duration::from_secs(60), || async { c.role(2).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        tokio::time::sleep(crate::readings::UNHEARD + Duration::from_secs(2)).await; // (the new leader's own window for unheard members is over)
        c.faults(1).thaw();
        c.until("member 1's old node follows", Duration::from_secs(30), || async { before.drain.following() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        tokio::time::sleep(Duration::from_secs(2)).await;
        c.until("member 2 truncates t", Duration::from_secs(10), || async { c.sql(2, "TRUNCATE t").await.is_ok() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        tokio::time::sleep(Duration::from_secs(10)).await; // (past the 10 s between two retention rounds, `App::retain`)
        c.ask(2, "POST", "/tier", vec![]).await.unwrap();
        assert!(c.node(1).is_some_and(|n| n.id == before.id), "seed {seed}: member 1's new node started before the check");
        let kept = files().await;
        assert!(held.iter().all(|p| kept.contains(p)), "seed {seed}: a file t let go of went while member 1's old node still read it: {held:?} {kept:?}");
        drop(r);
        c.until("past it, they go", Duration::from_secs(60), || async {
            let _ = c.ask(2, "POST", "/tier", vec![]).await;
            let now = files().await;
            !held.iter().any(|p| now.contains(p))
        })
        .await
        .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// What a follower's old node still writes, once its leader came back at its own address and leads the next term, is refused
/// before it runs, whichever way it goes there (`server::its_term`, invariant 524): the old node's reads stand where its
/// own term's stream ended, so a write built on them would be wrong. Each script here had written a row before, so its
/// client hears that it stands (40003, `script::stands`), not that it may send the whole script again (57P03).
#[tokio::test(start_paused = true)]
async fn what_an_old_node_runs_writes_nothing_into_the_next_term() {
    let last = [
        "INSERT INTO $t SELECT count(*), 1 FROM $t",
        "INSERT INTO $t SELECT i, 1 FROM generate_series(10, 10) AS s(i)",
        "UPDATE $t SET x = x + 1",
        "UPDATE $t SET x = x + 1 WHERE id = 1 RETURNING id",
        "DELETE FROM $t",
        "MERGE INTO $t USING (SELECT 3 AS id) s ON $t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (3, 0)",
        "CREATE TABLE $t_new AS SELECT count(*) AS n FROM $t",
    ];
    for seed in seeds() {
        let c = three(seed).await;
        for (i, _) in last.iter().enumerate() {
            c.sql(0, &format!("CREATE TABLE t{i} (id BIGINT{}, x BIGINT)", if i % 2 == 0 { "" } else { " PRIMARY KEY" })).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        c.until("member 1 sees them", Duration::from_secs(30), || async { count(&c, 1, &format!("t{}", last.len() - 1)).await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let old = c.node(1).expect("member 1 runs");
        let scripts = futures::future::join_all(last.iter().enumerate().map(|(i, sql)| {
            let (text, c) = (format!("INSERT INTO t{i} VALUES (1, 0); SELECT pg_sleep(20); {}", sql.replace("$t", &format!("t{i}"))), &c);
            async move {
                let (_, code, said) = c.ask_with(1, "POST", "/sql", &[], text.into_bytes()).await.unwrap_or_else(|e| panic!("seed {seed}: {sql}: {e}"));
                (code.unwrap_or_else(|| "ok".into()), String::from_utf8_lossy(&said).into_owned())
            }
        }));
        let back = async {
            for i in 0..last.len() {
                c.until("each script's first row is in", Duration::from_secs(10), || async { count(&c, 0, &format!("t{i}")).await == Some(1) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            }
            c.kill(0);
            c.start(0).await.unwrap();
            c.until("the leader leads the next term", Duration::from_secs(15), || async { c.role(0).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        };
        let (answers, ()) = tokio::join!(scripts, back);
        assert!(c.node(1).is_some_and(|n| n.id != old.id), "seed {seed}: a node of member 1 follows the next term beside the one that ran them");
        for (i, (sql, (code, said))) in last.iter().zip(answers).enumerate() {
            assert_eq!(code, "40003", "seed {seed}: {sql}: {said}");
            let rows = c.sql(0, &format!("SELECT id, x FROM t{i}")).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            assert_eq!(rows, serde_json::json!([{"id": 1, "x": 0}]), "seed {seed}: {sql}");
        }
        assert_eq!(c.sql(0, "SELECT count(*) AS n FROM information_schema.tables WHERE table_name LIKE '%new'").await.unwrap(), serde_json::json!([{"n": 0}]), "seed {seed}");
        c.until("member 1 writes in the next term", Duration::from_secs(30), || async { c.sql(1, "INSERT INTO t0 SELECT count(*), 1 FROM t0").await.is_ok() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(count(&c, 0, "t0").await, Some(2), "seed {seed}");
    }
}

/// A script that PREPAREs a write and EXECUTEs it, and whose node stops after the EXECUTE answered: its write is what the script
/// wrote, so its next statement is refused as one that stands (40003), not as one never run (57P03). The EXECUTE counts as a
/// write (`statement::writes`), where `is_write` alone saw a query in it.
#[tokio::test(start_paused = true)]
async fn a_prepared_write_that_ran_counts_as_written_in_its_script() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE t (id BIGINT, x BIGINT)").await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.until("member 1 sees it", Duration::from_secs(30), || async { count(&c, 1, "t").await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let old = c.node(1).expect("member 1 runs");
        let text = "PREPARE p AS INSERT INTO t VALUES ($1, $2); EXECUTE p(1, 0); SELECT pg_sleep(20); UPDATE t SET x = x + 1".to_string();
        let script = async { c.ask_with(1, "POST", "/sql", &[], text.into_bytes()).await.unwrap_or_else(|e| panic!("seed {seed}: {e}")) };
        let back = async {
            c.until("the EXECUTE's row is in", Duration::from_secs(10), || async { count(&c, 0, "t").await == Some(1) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            c.kill(0);
            c.start(0).await.unwrap();
            c.until("the leader leads the next term", Duration::from_secs(15), || async { c.role(0).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        };
        let ((_, code, said), ()) = tokio::join!(script, back);
        assert!(c.node(1).is_some_and(|n| n.id != old.id), "seed {seed}: a node of member 1 follows the next term beside the one that ran it");
        assert_eq!(code.as_deref(), Some("40003"), "seed {seed}: {}", String::from_utf8_lossy(&said));
        let rows = c.sql(0, "SELECT id, x FROM t").await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(rows, serde_json::json!([{"id": 1, "x": 0}]), "seed {seed}: the stopped script's UPDATE never ran");
    }
}

/// A CREATE TABLE … AS whose leader came back between the table and its rows: its rows are of the term before, and refused;
/// the table goes too, though its drop is an old node's (`Call::any_term`), so its client may send it again (57P03).
#[tokio::test(start_paused = true)]
async fn a_table_made_as_its_leader_restarts_goes_with_its_statement() {
    for seed in seeds() {
        let c = three(seed).await;
        let made = || async { c.sql(0, "SELECT count(*) AS n FROM information_schema.tables WHERE table_name = 'cut'").await.is_ok_and(|n| n == serde_json::json!([{"n": 1}])) };
        let make = c.ask_with(1, "POST", "/sql", &[], b"CREATE TABLE cut AS SELECT 1 AS id WHERE pg_sleep(20) IS NOT NULL".to_vec());
        let back = async {
            c.until("the table is there, its rows on their way", Duration::from_secs(10), made).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            c.kill(0);
            c.start(0).await.unwrap();
            c.until("the leader leads the next term", Duration::from_secs(15), || async { c.role(0).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            assert!(made().await, "seed {seed}: the next term has the table");
        };
        let (answer, ()) = tokio::join!(make, back);
        let (_, code, said) = answer.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(code.as_deref(), Some("57P03"), "seed {seed}: {}", String::from_utf8_lossy(&said));
        assert!(!made().await, "seed {seed}: the table went with it");
    }
}

/// A member told to stop while its old node still runs what it began before its leader came back answers that first, as it
/// answers what the node that serves runs (`kept::drained`): it was cut as the new node's own requests had answered.
#[tokio::test(start_paused = true)]
async fn a_stop_answers_what_the_node_before_still_runs() {
    for seed in seeds() {
        let c = three(seed).await;
        let old = c.node(1).expect("member 1 runs").id.clone();
        let long = async { (c.sql(1, "SELECT pg_sleep(20), 7 AS n").await, crate::clock::now()) };
        let stopped = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            c.kill(0);
            c.start(0).await.unwrap();
            c.until("a node beside follows the next term", Duration::from_secs(15), || async { c.node(1).is_some_and(|n| n.id != old) && c.role(1).await.as_deref() == Some("follower") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            c.stop(1);
            c.until("member 1 ends", Duration::from_secs(40), || async { !c.up(1) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            crate::clock::now()
        };
        let ((answer, answered), ended) = tokio::join!(long, stopped);
        assert_eq!(answer.unwrap_or_else(|e| panic!("seed {seed}: {e}"))[0]["n"], 7, "seed {seed}");
        assert!(answered <= ended, "seed {seed}: the member ended {:?} before it had answered", answered - ended); // (its process ends then, and the statement with it)
    }
}

/// A read-only member whose leader comes back at its own address follows the next term's commit stream too, whether or not
/// that leader answers yet as the node beside starts, and what it showed before stays shown.
#[tokio::test(start_paused = true)]
async fn a_reader_beside_its_old_self_follows_the_next_terms_stream() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.set_start(|s| s.reader = true);
        c.start(1).await.unwrap();
        c.set_start(|s| s.reader = false);
        c.sql(0, "CREATE TABLE t (id BIGINT)").await.unwrap();
        for n in 0..3 {
            c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
            c.until("the reader sees the row", Duration::from_secs(30), || async { count(&c, 1, "t").await == Some(n + 1) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            let old = c.node(1).expect("the reader runs").id.clone();
            // (the last time, the bucket says who leads before that leader answers the reader's next node)
            c.faults(1).set(super::faults::Op::Call, Odds { fail: if n == 2 { 1.0 } else { 0.0 }, ..Default::default() });
            c.kill(0);
            c.start(0).await.unwrap();
            c.until("the next node starts", Duration::from_secs(60), || async { c.node(1).is_some_and(|n| n.id != old) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            tokio::time::sleep(Duration::from_millis(200)).await; // (it has asked who leads, and whether that node answers)
            c.faults(1).calm();
            let beside = c.until("a node beside follows", Duration::from_secs(60), || async {
                let shown = count(&c, 1, "t").await;
                assert!(shown.is_none_or(|n1| n1 == n + 1), "seed {seed}: the reader went back to {shown:?}");
                c.node(1).is_some_and(|n| n.id != old) && shown.is_some()
            });
            beside.await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        tokio::time::sleep(Duration::from_secs(10)).await; // (it asks its leader for the stream again)
        // (each at once: a poll of the bucket, every 250 ms, brings one in five of them this soon)
        for n in 4..10 {
            c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(count(&c, 1, "t").await, Some(n), "seed {seed}: the stream brings it");
            tokio::time::sleep(Duration::from_millis(170)).await;
        }
    }
}

/// A run its node's old self still runs, beside the node that serves there now, isn't marked stopped (`runs::beside`), so
/// whoever waits for it hears its own end; one that a killed node left is, as before.
#[tokio::test(start_paused = true)]
async fn a_run_the_node_before_still_runs_isnt_marked_stopped() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE PROCEDURE slow() LANGUAGE sql AS $$ SELECT pg_sleep(28) $$").await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.until("member 1 has the procedure", Duration::from_secs(30), || async { c.sql(1, "SELECT 1 AS n FROM pondra.routines WHERE name = 'slow'").await.is_ok_and(|r| r.as_array().is_some_and(|r| r.len() == 1)) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let old = c.node(1).expect("member 1 runs").id.clone();
        let called = c.sql(1, "CALL slow()");
        let status = || async { c.sql(0, "SELECT status FROM pondra.runs WHERE routine = 'slow'").await.ok().and_then(|r| Some(r[0]["status"].as_str()?.to_string())) };
        let restarted = async {
            c.until("the run is logged", Duration::from_secs(10), || async { status().await.as_deref() == Some("running") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            c.kill(0);
            c.start(0).await.unwrap();
            c.until("a node beside follows the next term", Duration::from_secs(15), || async { c.node(1).is_some_and(|n| n.id != old) && c.role(1).await.as_deref() == Some("follower") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert_eq!(status().await.as_deref(), Some("running"), "seed {seed}");
        };
        let (answer, ()) = tokio::join!(called, restarted);
        answer.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.until("the run ends as itself", Duration::from_secs(30), || async { status().await.as_deref() == Some("ok") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// A write a follower sends its leader, whose answer is lost on its way back, is told as one that may have landed (40003),
/// never as one to send again (58030, which Postgres's clients take as passing), and it landed once: whichever way it goes
/// there (audit 12-22 H2). With a job its client named it is 08006, and sent again it lands once.
#[tokio::test(start_paused = true)]
async fn a_followers_write_whose_answer_is_lost_isnt_said_to_be_safe_to_send_again() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        for m in 0..2 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears its follower", Duration::from_secs(30), || async { c.known(0).await == 2 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.sql(0, "CREATE TABLE a (id BIGINT, x BIGINT)").await.unwrap();
        c.sql(0, "CREATE TABLE u (id BIGINT UNIQUE)").await.unwrap();
        c.sql(0, "INSERT INTO a VALUES (1, 0)").await.unwrap();
        c.until("the follower sees them", Duration::from_secs(30), || async { count(&c, 1, "a").await == Some(1) && count(&c, 1, "u").await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        for sql in ["BEGIN", "INSERT INTO a VALUES (2, 0)"] {
            assert_eq!(c.code_in(1, "follower-01", sql).await, "ok", "seed {seed}: {sql}");
        }
        let mut wrong = vec![];
        for (path, sql, landed) in [
            ("/cluster/txn", "COMMIT", "SELECT count(*) AS n FROM a WHERE id = 2"),
            ("/cluster/txn", "UPDATE a SET x = x + 1 WHERE id = 2 RETURNING id", "SELECT x AS n FROM a WHERE id = 2"),
            ("/cluster/change", "UPDATE a SET x = x + 1 WHERE id = 1", "SELECT x AS n FROM a WHERE id = 1"),
            ("/cluster/change", "MERGE INTO a USING (SELECT 3 AS id) s ON a.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (3, 0)", "SELECT count(*) AS n FROM a WHERE id = 3"),
            ("/cluster/files", "INSERT INTO a SELECT i, 0 FROM generate_series(10000, 19000) AS s(i)", "SELECT count(*) AS n FROM a WHERE id = 10000"),
            ("/cluster/change", "INSERT INTO u VALUES (1)", "SELECT count(*) AS n FROM u"),
            ("/cluster/ddl/once", "CREATE SCHEMA s", "SELECT count(*) AS n FROM information_schema.schemata WHERE schema_name = 's'"),
        ] {
            c.faults(1).lose_answer(path);
            let told = c.code_in(1, "follower-01", sql).await;
            let went = !c.faults(1).losing();
            let once = c.until("it landed", Duration::from_secs(30), || async { c.sql(1, landed).await.is_ok_and(|a| rows(&a)[0]["n"] == 1) }).await.is_ok();
            if (told.as_str(), went, once) != ("40003", true, true) {
                wrong.push(format!("{sql}: told {told}, went to {path}: {went}, landed once: {once}"));
            }
        }
        assert!(wrong.is_empty(), "seed {seed}: {wrong:#?}");
        for (path, sql, n) in [
            ("/cluster/change", "UPDATE a SET x = x + 1 WHERE id = 1", "SELECT x AS n FROM a WHERE id = 1"),
            ("/cluster/files", "INSERT INTO a SELECT i, 2 FROM generate_series(20000, 29000) AS s(i)", "SELECT count(*) + 1 AS n FROM a WHERE id = 20000"),
        ] {
            c.faults(1).lose_answer(path);
            let named = format!("/sql?job=nightly{path}");
            let (_, code, said) = c.ask_with(1, "POST", &named, &[], sql.as_bytes().to_vec()).await.unwrap();
            assert_eq!((code.as_deref(), c.faults(1).losing()), (Some("08006"), false), "seed {seed}: {sql}: {}", String::from_utf8_lossy(&said));
            assert_eq!(c.ask(1, "POST", &named, sql.as_bytes().to_vec()).await.unwrap().0, 200, "seed {seed}: {sql} again");
            c.until(&format!("{sql} landed once"), Duration::from_secs(30), || async { c.sql(1, n).await.is_ok_and(|a| rows(&a)[0]["n"] == 2) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        // (a loading door's rows for a table with a UNIQUE have a way of their own, under the producer their client named)
        c.faults(1).lose_answer("/cluster/checked");
        let feed = || c.ask_with(1, "POST", "/append/u?producer=feed&seq=1", &[], b"{\"id\": 7}".to_vec());
        let (_, code, said) = feed().await.unwrap();
        assert_eq!((code.as_deref(), c.faults(1).losing()), (Some("08006"), false), "seed {seed}: {}", String::from_utf8_lossy(&said));
        assert_eq!(feed().await.unwrap().0, 200, "seed {seed}: the rows again");
        c.until("they landed once", Duration::from_secs(30), || async { count(&c, 1, "u").await == Some(2) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// A caller gone at any moment of its statement (a timeout, a connection closed, a follower that died) loses no other writer's
/// rows, nor its own, sent again with its job (invariant 531). Its flush may still be on its way as the lake's lock it held is
/// let go: the next to take the lock read the table's entry as it was before that flush and wrote it over it, and the statement
/// sent again was told it had landed. A rename's, likewise, let appends to the old name go, into a table no longer there.
#[tokio::test(start_paused = true)]
async fn a_caller_gone_mid_commit_loses_nobodys_rows() {
    for seed in seeds() {
        let c = &Cluster::new(seed, 1);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (id BIGINT, n BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (0, 0)").await.unwrap();
        c.faults(0).far(TRIP);
        let mut landed = 1;
        for ms in dealt(seed, 5, (0..500).step_by(20)) {
            let gone = Duration::from_millis(ms);
            for (what, sql) in [("files", "INSERT INTO t SELECT i, 0 FROM generate_series(1, 1) AS s(i)"), ("change", "UPDATE t SET n = n + 1 WHERE id = 0")] {
                let ask = |job: &str| { let path = format!("/sql?job={what}-{job}-{ms}"); async move { c.ask(0, "POST", &path, sql.as_bytes().to_vec()).await } };
                let _ = tokio::time::timeout(gone, ask("gone")).await;
                for job in ["other", "gone"] {
                    let (status, said) = ask(job).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
                    assert_eq!(status, 200, "seed {seed}: {what}, gone after {ms} ms: {}", String::from_utf8_lossy(&said));
                }
            }
            landed += 2;
            let now = c.sql(0, "SELECT count(*) AS n, sum(n) AS changed FROM t").await.unwrap();
            assert_eq!((rows(&now)[0]["n"].as_i64(), rows(&now)[0]["changed"].as_i64()), (Some(landed), Some(landed - 1)), "seed {seed}: a caller gone after {ms} ms");
            let (from, to) = (format!("from_{ms}"), format!("to_{ms}"));
            c.sql(0, &format!("CREATE TABLE {from} (id BIGINT)")).await.unwrap();
            let _ = tokio::time::timeout(gone, c.sql(0, &format!("ALTER TABLE {from} RENAME TO {to}"))).await;
            let took = c.sql(0, &format!("INSERT INTO {from} VALUES (1)")).await.is_ok();
            let kept = count(c, 0, &from).await.unwrap_or(0) + count(c, 0, &to).await.unwrap_or(0);
            assert_eq!(kept, i64::from(took), "seed {seed}: a rename's caller gone after {ms} ms");
        }
    }
}

/// A statement that ends while no node leads is in the history once one does, whichever its node becomes: the one that
/// claims the term or one that follows it. Each starts a node beside itself and halts, and its history went to the leader
/// that was gone, then went with it (`history::hand`).
#[tokio::test(start_paused = true)]
async fn a_statement_between_two_leaders_is_in_the_history() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears all three", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.until("the others see it", Duration::from_secs(30), || async { count(&c, 1, "t").await == Some(0) && count(&c, 2, "t").await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.sql(0, "SELECT 'led'").await.unwrap();
        c.kill(0);
        for m in [1, 2] {
            c.sql(m, &format!("SELECT 'between leaders on {m}'")).await.unwrap_or_else(|e| panic!("seed {seed}: member {m} reads with no leader: {e}"));
        }
        assert!(c.role(1).await.as_deref() != Some("leader") && c.role(2).await.as_deref() != Some("leader"), "seed {seed}: no node leads yet");
        c.until("another leads", Duration::from_secs(60), || async { c.role(1).await.as_deref() == Some("leader") || c.role(2).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let kept = "SELECT count(*) AS n, count(DISTINCT statement) AS each FROM pondra.history WHERE statement LIKE 'SELECT ''between leaders%'";
        c.until("both statements are in the history, once each", Duration::from_secs(60), || async {
            c.sql(1, kept).await.is_ok_and(|a| a[0]["n"] == 2 && a[0]["each"] == 2)
        })
        .await
        .unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
    }
}

/// A new leader whose machine's clock is two minutes behind the last leader's (past SlateDB's 10 s of grace) still writes,
/// and keeps leading: its term claim read the bucket's clock in its own record's stamp, and its catalog ticks on that
/// (`terms::read_clock`). On its own clock, its catalog's first write was refused (a tick behind the catalog's last), and
/// so was the first after each restart.
#[tokio::test(start_paused = true)]
async fn a_new_leader_whose_clock_is_behind_the_last_ones_still_writes() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        c.faults(1).clock_off(-120_000);
        c.start(1).await.unwrap();
        c.until("the follower hears its leader", Duration::from_secs(10), || async { c.known(1).await == 2 }).await.unwrap();
        c.kill(0);
        c.until("the follower takes over", Duration::from_secs(90), || async { c.role(1).await.as_deref() == Some("leader") }).await.unwrap();
        let term = c.stats(1).await.map(|s| s["term"].clone());
        let wrote = c.sql(1, "INSERT INTO t VALUES (2)").await;
        assert!(wrote.is_ok(), "seed {seed}: the new leader's write: {wrote:?}\n{}", c.met());
        c.until("it reads both rows", Duration::from_secs(30), || async { count(&c, 1, "t").await == Some(2) }).await.unwrap();
        tokio::time::sleep(Duration::from_secs(30)).await; // (its catalog's flushes and upkeep tick too)
        assert_eq!(c.role(1).await.as_deref(), Some("leader"), "seed {seed}: it still leads\n{}", c.met());
        assert_eq!(c.stats(1).await.map(|s| s["term"].clone()), term, "seed {seed}: in the term it took: it never restarted\n{}", c.met());
        assert_eq!(count(&c, 1, "t").await, Some(2), "seed {seed}: both rows, once");
    }
}

/// A `pondra sql` writer and a starting member whose machines' clocks are two minutes ahead never take a live leader's
/// lake. On their own clocks its alive mark looked two minutes old, past its 30 s lease: the writer claimed the next term
/// and fenced the leader, and the member deposed it. They judge the mark on the bucket's time once they read it
/// (`terms::age`).
#[tokio::test(start_paused = true)]
async fn writers_whose_clocks_are_ahead_never_take_a_live_leaders_lake() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        let term = c.stats(0).await.map(|s| s["term"].clone());
        c.guest_faults(0).clock_off(120_000);
        let wrote = c.guest(0, "INSERT INTO t VALUES (1)", "ahead").await;
        assert!(wrote.is_ok(), "seed {seed}: the writer ahead: {wrote:?}\n{}", c.met());
        c.faults(1).clock_off(120_000);
        c.start(1).await.unwrap();
        c.until("the member ahead follows", Duration::from_secs(10), || async { c.known(1).await == 2 }).await.unwrap();
        c.sql(1, "INSERT INTO t VALUES (2)").await.unwrap();
        assert_eq!(c.role(0).await.as_deref(), Some("leader"), "seed {seed}: the leader still leads\n{}", c.met());
        assert_eq!(c.stats(0).await.map(|s| s["term"].clone()), term, "seed {seed}: in its term: nobody took it\n{}", c.met());
        c.until("it reads both rows", Duration::from_secs(30), || async { count(&c, 0, "t").await == Some(2) }).await.unwrap();
    }
}

/// A guest that follows its leader ends its statement without waiting for its own history line: the line goes to the leader as
/// `later` (`Kept::leaving`, `Node::stop`), so the leader's commit of it, which the far bucket makes slowly, is not waited for. The
/// line is in the history a second later, once. An INSERT still waits for its own rows, which are a commit of the leader's.
#[tokio::test(start_paused = true)]
async fn a_guests_own_lines_go_to_its_leader_and_it_ends_without_waiting_for_them() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (id BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        c.faults(0).far(TRIP);
        for (sql, mark) in [("SELECT count(*) AS n FROM t", "select"), ("INSERT INTO t VALUES (2)", "insert")] {
            let began = crate::clock::now();
            let answer = c.guest(1, &format!("{sql} -- {mark}"), mark).await;
            let took = began.elapsed();
            assert!(answer.is_ok(), "seed {seed}: {mark}: {answer:?}\n{}", c.met());
            // (its statement's own calls: 105 ms on the sim's clock; waiting for the leader's commit of its line would add the leader's puts)
            assert!(took < Duration::from_millis(130), "seed {seed}: {mark} ended after {took:?}, waiting on the leader's commit\n{}", c.met());
            tokio::time::sleep(Duration::from_secs(1)).await;
            let line = c.sql(0, &format!("SELECT statement FROM pondra.history WHERE statement LIKE '%-- {mark}'")).await.unwrap();
            assert_eq!(rows(&line).len(), 1, "seed {seed}: {mark}'s history line a second later, once\n{}", c.met());
        }
    }
}

/// `pondra sql` beside a leader that freezes ends. Frozen before the program came, the leader answers nothing: the write goes
/// through the bucket, to whoever leads next, and is in once. Frozen with the write in its hands, its answer never comes: once its
/// term is over the program says that the write may be in (40003), and doesn't send it again. (It sent the write to the frozen leader over
/// HTTP in both, and waited for ever, while another member led.)
#[tokio::test(start_paused = true)]
async fn a_program_beside_a_leader_that_freezes_ends() {
    for (seed, members) in seeds().into_iter().flat_map(|seed| [(seed, 1), (seed, 3)]) {
        for held in [false, true] {
            let c = Cluster::new(seed, members);
            for m in 0..members {
                c.start(m).await.unwrap();
            }
            c.sql(0, "CREATE TABLE t (id BIGINT, n BIGINT)").await.unwrap();
            c.sql(0, "INSERT INTO t VALUES (1, 0)").await.unwrap();
            c.until("the members hear their leader", Duration::from_secs(10), || async { c.known(members - 1).await == members }).await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
            if held { c.faults(0).freeze_at("after_commit") } else { c.faults(0).freeze() }
            let began = crate::clock::now();
            let ran = tokio::time::timeout(Duration::from_secs(120), c.guest(0, "UPDATE t SET n = n + 1 WHERE id = 1", &crate::log::auto_job())).await;
            let (ran, took) = (ran.unwrap_or_else(|_| panic!("seed {seed}, {members} members, held {held}: it never ended\n{}", c.met())), began.elapsed());
            println!("seed {seed}, {members} members, held {held}: {ran:?} after {took:?}");
            match (&ran, held) {
                (Ok(_), false) => {}
                (Err(e), true) => assert_eq!(crate::codes::of(e), "40003", "seed {seed}: {e:#}"),
                _ => panic!("seed {seed}, {members} members, held {held}: {ran:?}\n{}", c.met()),
            }
            c.faults(0).calm();
            let n = async || c.sql(members - 1, "SELECT n FROM t").await.ok().and_then(|a| rows(&a)[0]["n"].as_i64());
            c.until("a member answers", Duration::from_secs(120), || async { n().await.is_some() }).await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
            let n = n().await;
            assert!(n == Some(1) || held && n == Some(0), "seed {seed}, {members} members, held {held}: added once, or never where its answer was lost: {n:?}\n{}", c.met());
        }
    }
}

/// A write a follower sent on to a leader that freezes ends a few seconds after another leads: with the write in that one's hands
/// it may be in (40003), and with a block of its row ids it isn't (57P03). (Its client waited for as long as the node that
/// forwarded it drained, 300 s.)
#[tokio::test(start_paused = true)]
async fn a_write_through_a_follower_of_a_leader_that_freezes_ends() {
    for seed in seeds() {
        for sql in ["UPDATE t SET n = n + 1 WHERE id = 1", "INSERT INTO t VALUES (1, 1)"] {
            let c = Cluster::new(seed, 3);
            for m in 0..3 {
                c.start(m).await.unwrap();
            }
            c.sql(0, "CREATE TABLE t (id BIGINT, n BIGINT)").await.unwrap();
            c.sql(0, "INSERT INTO t VALUES (1, 0)").await.unwrap();
            c.until("the members hear their leader", Duration::from_secs(10), || async { c.known(2).await == 3 }).await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
            c.faults(0).freeze_at("after_commit");
            let code = c.code_in(2, "follower-02", sql).await; // ("no answer" past 30 s: `ASKED`)
            assert!(["40003", "57P03"].contains(&&*code), "seed {seed}: {sql}: {code}\n{}", c.met());
            c.faults(0).calm();
            let sum = async || c.sql(2, "SELECT sum(n) AS n FROM t").await.ok().and_then(|a| rows(&a)[0]["n"].as_i64());
            c.until("it answers again", Duration::from_secs(60), || async { sum().await.is_some() }).await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
            let n = sum().await;
            assert!(n == Some(0) || code == "40003" && n == Some(1), "seed {seed}: {sql}: {code}: in once, or never: {n:?}\n{}", c.met());
        }
    }
}

/// `pondra sql` without the token its cluster's nodes were started with is refused by its leader: its statement says so
/// (28P01, naming the token), not "still catching up" (57P03), after the statement's wait for its catalog (10 s), which a
/// follower that just started is refused through until it reads the nodes' key (`copy_into_from_two_members_…`). (A
/// TPC-H load on Google Cloud failed with 57P03, every statement, for 10 minutes, its cluster healthy: 11-30.)
#[tokio::test(start_paused = true)]
async fn a_guest_its_leader_refuses_says_why() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.set_start(|s| s.auth = std::sync::Arc::new(crate::auth::Auth::new(None, None, Some("sim-admin".into()))));
        c.start(0).await.unwrap();
        let admin = [("authorization".to_string(), "Bearer sim-admin".to_string())];
        let (status, _, said) = c.ask_with(0, "POST", "/sql", &admin, b"CREATE TABLE t (k BIGINT)".to_vec()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: the admin's CREATE: {}", String::from_utf8_lossy(&said));
        let began = crate::clock::Instant::now();
        let e = c.guest(0, "INSERT INTO t VALUES (1)", "no-token").await.expect_err("a guest without the token is refused");
        let (took, e) = (began.elapsed(), format!("{e:#}"));
        assert!(e.contains("refused this node") && e.contains("PONDRA_ADMIN_TOKEN"), "seed {seed}: it says why: {e}");
        assert_eq!(crate::codes::of(&anyhow::anyhow!("{e}")), "28P01", "seed {seed}: {e}");
        assert!(took < Duration::from_secs(20), "seed {seed}: its start and one statement's wait for its catalog (10 s): {took:?}");
    }
}

/// A delete made by a process with no node of its own (`pondra serve <folder>`'s DROP DATABASE … PURGE, and its sweep of
/// dropped databases), on a machine whose clock is a minute ahead of the bucket's, never deletes a lake a live leader
/// holds. On its own clock the leader's alive mark looked a minute old, past its 30 s lease, and every object of the led
/// lake was deleted under it. It judges the mark on the bucket's time, read for it (`terms::age`; 11-29 audit H2).
#[tokio::test(start_paused = true)]
async fn a_delete_on_a_machine_ahead_of_the_bucket_never_takes_a_live_leaders_lake() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.bucket().behind(60_000);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        let deleted = crate::ddl::delete_lake(&c.dir(0), None).await;
        let why = format!("{:#}", deleted.expect_err("a led lake is never deleted"));
        assert!(why.contains("another process leads the lake"), "seed {seed}: {why}\n{}", c.met());
        assert_eq!(c.role(0).await.as_deref(), Some("leader"), "seed {seed}: it still leads\n{}", c.met());
        assert_eq!(count(&c, 0, "t").await, Some(1), "seed {seed}: its rows are there\n{}", c.met());
    }
}

/// A node's reading of its lake's bucket's clock is that bucket's alone (`NodeState::at`): a claim it makes on another
/// lake, in a bucket whose clock is its machine's, leaves it be. One reading for the node was set to none by that claim,
/// and its own lake's catalog then ticked, and its leases were judged, a minute off its bucket's (11-29 audit M2).
#[tokio::test(start_paused = true)]
async fn a_claim_on_another_bucket_leaves_its_own_lakes_clock_reading() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.bucket().behind(60_000);
        c.start(0).await.unwrap();
        let (node, dir) = (c.node(0).expect("member 0 is up"), c.dir(0));
        let behind = |lake: &str| node.wall_us() as i64 - node.at(lake).bucket_us() as i64; // (µs; the two reads of the clock a moment apart)
        let own = |b: i64| (58_000_000..=61_000_000).contains(&b);
        assert!(own(behind(&dir)), "seed {seed}: its claim read its bucket's clock a minute behind: {} µs\n{}", behind(&dir), c.met());
        let other = format!("other{}", uuid::Uuid::new_v4().simple()); // (a bucket of its own, its clock the sim's)
        crate::sim::store::give(&other, crate::sim::store::bucket(), crate::sim::faults::Faults::new(seed));
        let other = format!("sim://{other}/lake");
        let store = crate::store::open_store(&other, None).unwrap().1;
        crate::terms::claim(&store, 1, "", node.at(&other)).await.unwrap().expect("the other lake's first term");
        assert!(behind(&other).abs() < 1_000, "seed {seed}: the other bucket's clock is its machine's: {} µs\n{}", behind(&other), c.met());
        assert!(own(behind(&dir)), "seed {seed}: its own lake's reading stays: {} µs\n{}", behind(&dir), c.met());
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        assert_eq!(count(&c, 0, "t").await, Some(1), "seed {seed}: its own lake still commits\n{}", c.met());
    }
}

/// A follower that never heard its leader (it may be outside the cluster's network) never deposes a live one: with the
/// leader frozen before the follower's first beat, it takes over only once the leader's alive mark is stale (30 s).
#[tokio::test(start_paused = true)]
async fn a_follower_that_never_heard_its_leader_waits_for_its_mark_to_go_stale() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.start(1).await.unwrap();
        c.faults(0).freeze(); // (before the follower's first beat, a second on)
        let took = c.until("the follower takes over", Duration::from_secs(60), || async { c.role(1).await.as_deref() == Some("leader") }).await.unwrap();
        assert!(took > Duration::from_secs(25), "seed {seed}: the follower took over after {took:?}, though it never heard its leader");
    }
}

/// The crash points the harness's `crash` stops its node at, and how often each time it passes one.
const POINTS: [(&str, f64); 3] = [("after_seg_put", 0.03), ("after_commit", 0.01), ("after_parquet_put", 0.2)];

/// Member 0 started again once it is down. A start its crash points keep ending (a tiering round redone before it
/// serves, any file of which may stop it again) is given one start without the tiering's point after 20, as the
/// harness's `crash` does; the next start has it again.
async fn back_up(c: &Cluster) {
    for _ in 0..20 {
        c.kill(0);
        if c.start(0).await.is_ok() {
            return;
        }
    }
    c.faults(0).stop_at("after_parquet_put", 0.0);
    c.kill(0);
    c.start(0).await.expect("a start without the tiering's crash point serves");
    c.faults(0).stop_at("after_parquet_put", 0.2);
}

/// `body` to `path` on member 0 until it is taken, starting the member again whenever it is down.
async fn set_up(c: &Cluster, path: &str, body: &str) {
    for _ in 0..20 {
        if matches!(c.ask(0, "POST", path, body.as_bytes().to_vec()).await, Ok((200..=299, _))) {
            return;
        }
        if !c.up(0) {
            back_up(c).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{path}: the member kept stopping\n{}", c.met());
}

/// An idempotent producer, as the harness's: each batch sent with its sequence number until it is taken.
async fn produce(c: &Cluster, name: &str, batches: u64, size: u64) {
    for seq in 1..=batches {
        let body: String = (0..size).map(|i| format!("{{\"producer\":\"{name}\",\"seq\":{seq},\"i\":{i},\"ts\":0.0}}\n")).collect();
        while !matches!(c.ask(0, "POST", &format!("/append/events?producer={name}&seq={seq}"), body.clone().into_bytes()).await, Ok((200..=299, _))) {
            tokio::time::sleep(Duration::from_millis(50)).await; // (down, or stopped at a point: the same batch again)
        }
    }
}

/// The harness's `crash`: one member stops at the commit's and the tiering's crash points, and is killed now and then,
/// while three idempotent producers write and a streaming task and two views follow; whenever it is down it is started
/// again. Then, started without them: every event is there once, and so is the task's output and each view's.
#[tokio::test(start_paused = true)]
async fn crashes_and_kills_lose_and_double_nothing() {
    let (producers, batches, size) = (3u64, 40u64, 10u64);
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.set_start(|s| (s.flush_ms, s.tier_secs, s.task_ms, s.retain_secs) = (50, 1.0, 200, 0));
        POINTS.iter().for_each(|(p, odds)| c.faults(0).stop_at(p, *odds));
        back_up(&c).await;
        set_up(&c, "/tables/events", r#"[["producer","Utf8"],["seq","Int64"],["i","Int64"],["ts","Float64"]]"#).await;
        set_up(&c, "/tasks/copy", r#"{"source":"events","target":"events_copy","sql":"SELECT producer, seq, i FROM events WHERE i % 2 = 0"}"#).await;
        set_up(&c, "/views/per_producer", "SELECT producer, count(*) AS n, sum(i) AS s FROM events GROUP BY producer").await;
        set_up(&c, "/views/thirds", "SELECT producer, seq, i FROM events WHERE i % 3 = 0").await;
        let done = std::sync::atomic::AtomicBool::new(false);
        let (mut roll, mut kills) = (seed, 0);
        let mut dice = move |n: u64| {
            roll = roll.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (roll >> 33) % n
        };
        let cluster = &c;
        let writes = async {
            futures::future::join_all((0..producers).map(|k| async move { produce(cluster, &format!("p{k}"), batches, size).await }))
            .await;
            done.store(true, std::sync::atomic::Ordering::Relaxed);
        };
        let chaos = async {
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                // (the harness's pace is 0.2 to 1.5 s, but its writes take real time: the sim's take the commits' alone)
                tokio::time::sleep(Duration::from_millis(100 + dice(400))).await;
                if dice(2) == 0 {
                    c.kill(0);
                    kills += 1;
                }
                if !c.up(0) {
                    back_up(&c).await;
                }
            }
        };
        futures::join!(writes, chaos);
        tokio::time::sleep(Duration::from_millis(1500)).await; // (the task catches up)
        let stops = c.faults(0).met().iter().filter(|m| m.starts_with("stopped at")).count();
        c.kill(0);
        c.faults(0).calm();
        c.set_start(|s| (s.tier_secs, s.task_ms) = (0.0, 100));
        c.start(0).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        c.ask(0, "POST", "/tier", vec![]).await.unwrap();
        let one = move |sql: String| async move { rows(&cluster.sql(0, &sql).await.unwrap()).first().cloned().unwrap_or_default() };
        let (want, per) = ((producers * batches * size) as i64, (batches * size) as i64);
        let sums = (batches * (0..size).sum::<u64>()) as i64;
        let thirds = (producers * batches * (0..size).step_by(3).count() as u64) as i64;
        let unique = "count(DISTINCT producer || ':' || seq || ':' || i) AS uniq";
        let events = one(format!("SELECT count(*) AS n, {unique} FROM events")).await;
        let copy = one(format!("SELECT count(*) AS n, {unique} FROM events_copy")).await;
        let third = one(format!("SELECT count(*) AS n, {unique} FROM thirds")).await;
        let views = one("SELECT count(*) AS k, min(n) AS lo, max(n) AS hi, min(s) AS slo, max(s) AS shi FROM per_producer".into()).await;
        println!("seed {seed}: killed {kills}, stopped at a point {stops}: events {events}, task output {copy}, views {views} {third}");
        let met = c.met();
        assert_eq!(events, serde_json::json!({"n": want, "uniq": want}), "seed {seed}: events\n{met}");
        assert_eq!(copy, serde_json::json!({"n": want / 2, "uniq": want / 2}), "seed {seed}: the task's output\n{met}");
        assert_eq!(views, serde_json::json!({"k": producers, "lo": per, "hi": per, "slo": sums, "shi": sums}), "seed {seed}: per_producer\n{met}");
        assert_eq!(third, serde_json::json!({"n": thirds, "uniq": thirds}), "seed {seed}: thirds\n{met}");
    }
}

/// The harness's `finals_on_three`: rows appended to three members (whichever answers: the same producer's batch is
/// applied once) while the leader is killed twice; a materialized view's final groups are each kept once, equal to the
/// ad hoc query, on every member.
#[tokio::test(start_paused = true)]
async fn finals_on_three_are_each_kept_once_through_two_leader_kills() {
    let iso = |s: i64| chrono::DateTime::from_timestamp(s, 0).unwrap().format("%Y-%m-%dT%H:%M:%S").to_string();
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.set_start(|s| s.tier_secs = 1.0);
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.sql(0, "CREATE TABLE clicks (visitor VARCHAR, ts TIMESTAMP, amount BIGINT)").await.unwrap();
        c.sql(0, "CREATE MATERIALIZED VIEW per_minute WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS minute, visitor, count(*) AS n, sum(amount) AS total FROM clicks GROUP BY 1, 2 EMIT FINAL").await.unwrap();
        let (base, mut seqs, mut killed) = (1_790_000_000 / 60 * 60, [0u64; 3], 0);
        let append = |rows: Vec<serde_json::Value>, k: usize, seq: u64| {
            let (c, body) = (&c, rows.iter().map(|r| format!("{r}\n")).collect::<String>());
            async move {
                for t in 0..200 {
                    let m = (k + t) % 3;
                    if c.up(m) && matches!(c.ask(m, "POST", &format!("/append/clicks?producer=p{}&seq={seq}", k % 3), body.clone().into_bytes()).await, Ok((200..=299, _))) {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                panic!("seed {seed}: an append was never taken\n{}", c.met());
            }
        };
        for k in 0..120usize {
            // (20 minutes of event time)
            let rows = (0..5).map(|j| serde_json::json!({"visitor": format!("v{}", (k + j) % 4), "ts": iso(base + k as i64 * 10 + j as i64), "amount": k * 10 + j})).collect();
            seqs[k % 3] += 1;
            append(rows, k, seqs[k % 3]).await;
            if k == 40 || k == 80 {
                let mut lead = None;
                for m in 0..3 {
                    if c.role(m).await.as_deref() == Some("leader") {
                        lead = Some(m);
                    }
                }
                let lead = lead.unwrap_or_else(|| panic!("seed {seed}: no member leads\n{}", c.met()));
                c.kill(lead);
                killed += 1;
                tokio::time::sleep(Duration::from_secs(6)).await;
                c.start(lead).await.unwrap();
            }
        }
        seqs[0] += 1;
        append(vec![serde_json::json!({"visitor": "v0", "ts": iso(base + 3600), "amount": 0})], 0, seqs[0]).await; // (the watermark past them all)
        let want = c.sql(0, &format!("SELECT date_bin(INTERVAL '1 minute', ts) AS minute, visitor, count(*) AS n, sum(amount) AS total FROM clicks WHERE ts < '{}' GROUP BY 1, 2 ORDER BY 1, 2", iso(base + 1200))).await.unwrap();
        assert_eq!(rows(&want).len(), 80, "seed {seed}: the ad hoc query's groups");
        for m in 0..3 {
            let got = || async { c.sql(m, "SELECT minute, visitor, n, total FROM per_minute ORDER BY 1, 2").await.ok() };
            c.until(&format!("member {m}'s final groups"), Duration::from_secs(60), || async { got().await.as_ref() == Some(&want) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let groups = c.sql(0, "SELECT count(*) AS g, count(DISTINCT (minute, visitor)) AS d FROM per_minute").await.unwrap();
        assert_eq!(rows(&groups).first(), Some(&serde_json::json!({"g": 80, "d": 80})), "seed {seed}: each group once");
        assert_eq!(killed, 2);
        println!("seed {seed}: 80 final groups once on each of three members, the leader killed twice");
    }
}

/// SurrealDB's R3: keyed writes from three members at once (a follower's go to the leader), while the leader is killed
/// once: no key is ever doubled, every key written is there, and each holds the value one of its writers wrote last
/// (a writer's own writes land in order), on every member.
#[tokio::test(start_paused = true)]
async fn keyed_writes_from_three_members_never_double_a_key() {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.sql(0, "CREATE TABLE kv (id BIGINT PRIMARY KEY, v BIGINT)").await.unwrap();
        let (cluster, rounds) = (&c, AtomicUsize::new(0));
        let rounds = &rounds;
        let writer = |m: usize| async move {
            let (mut roll, mut last) = (seed.wrapping_mul(31).wrapping_add(m as u64), BTreeMap::new());
            for round in 0..30u64 {
                let rows: BTreeMap<u64, u64> = (0..20)
                    .map(|j| {
                        roll = roll.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                        ((roll >> 33) % 100, m as u64 * 1_000_000 + round * 100 + j)
                    })
                    .collect();
                let values = rows.iter().map(|(k, v)| format!("({k}, {v})")).collect::<Vec<_>>().join(", ");
                let sql = format!("INSERT INTO kv VALUES {values} ON CONFLICT (id) DO UPDATE SET v = excluded.v");
                // (to its own member until taken: one a kill cut short is sent again, and sets the same values again)
                let mut tries = 0;
                while !cluster.up(m) || {
                    let r = cluster.sql(m, &sql).await;
                    tries += 1;
                    assert!(tries < 100, "seed {seed}: member {m}'s write was never taken: {r:?}\n{}", cluster.met());
                    r.is_err()
                } {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                last.extend(rows);
                rounds.fetch_add(1, Relaxed);
            }
            last
        };
        let chaos = async {
            while rounds.load(Relaxed) < 30 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let mut lead = None;
            for m in 0..3 {
                if c.role(m).await.as_deref() == Some("leader") {
                    lead = Some(m);
                }
            }
            let lead = lead.unwrap_or_else(|| panic!("seed {seed}: no member leads\n{}", c.met()));
            c.kill(lead);
            tokio::time::sleep(Duration::from_secs(6)).await;
            c.start(lead).await.unwrap();
        };
        let (lasts, ()) = futures::join!(futures::future::join_all((0..3).map(writer)), chaos);
        let keys: BTreeSet<u64> = lasts.iter().flat_map(|l| l.keys().copied()).collect();
        for m in 0..3 {
            let seen = || async {
                let got = rows(&c.sql(m, "SELECT id, v FROM kv ORDER BY id").await.ok()?);
                Some(got.iter().map(|r| (r["id"].as_u64().unwrap_or(u64::MAX), r["v"].as_u64().unwrap_or(u64::MAX))).collect::<Vec<_>>())
            };
            let right = |got: &[(u64, u64)]| got.iter().map(|(k, _)| *k).collect::<BTreeSet<_>>() == keys && got.len() == keys.len() && got.iter().all(|(k, v)| lasts.iter().any(|l| l.get(k) == Some(v)));
            c.until(&format!("member {m} holds each key once, at a last write"), Duration::from_secs(30), || async { seen().await.is_some_and(|g| right(&g)) })
                .await
                .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let groups = c.sql(0, "SELECT count(*) AS n, count(DISTINCT id) AS d FROM kv").await.unwrap();
        assert_eq!(rows(&groups).first(), Some(&serde_json::json!({"n": keys.len(), "d": keys.len()})), "seed {seed}: a key doubled");
        println!("seed {seed}: {} keys from three members, each once, the leader killed once", keys.len());
    }
}

/// The harness's `sequences`, its cluster part: `nextval` from nine clients on three members at once (a follower's go to
/// the leader), while the leader is killed once: every value handed out is handed out once (a value a kill cut off
/// before its answer is skipped, never given again).
#[tokio::test(start_paused = true)]
async fn nextval_on_three_members_hands_out_each_value_once_through_a_leader_kill() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.sql(1, "CREATE SEQUENCE s").await.unwrap();
        let (cluster, taken) = (&c, AtomicUsize::new(0));
        let taken = &taken;
        let client = |k: usize| async move {
            let (m, mut got) = (k % 3, vec![]);
            for _ in 0..40 {
                let mut tries = 0;
                let values = loop {
                    if cluster.up(m) {
                        match cluster.sql(m, "SELECT nextval('s') AS v FROM range(25)").await {
                            Ok(a) => break rows(&a).iter().map(|r| r["v"].as_i64().unwrap_or(-1)).collect::<Vec<_>>(),
                            Err(e) => {
                                tries += 1;
                                assert!(tries < 100, "seed {seed}: client {k}'s nextval never answered: {e}\n{}", cluster.met());
                            }
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                };
                got.extend(values);
                taken.fetch_add(1, Relaxed);
            }
            got
        };
        let chaos = async {
            while taken.load(Relaxed) < 120 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let mut lead = None;
            for m in 0..3 {
                if c.role(m).await.as_deref() == Some("leader") {
                    lead = Some(m);
                }
            }
            let lead = lead.unwrap_or_else(|| panic!("seed {seed}: no member leads\n{}", c.met()));
            c.kill(lead);
            tokio::time::sleep(Duration::from_secs(6)).await;
            c.start(lead).await.unwrap();
        };
        let (got, ()) = futures::join!(futures::future::join_all((0..9).map(client)), chaos);
        let all: Vec<i64> = got.into_iter().flatten().collect();
        let distinct: std::collections::BTreeSet<i64> = all.iter().copied().collect();
        assert_eq!(all.len(), 9000, "seed {seed}: values answered");
        assert_eq!(distinct.len(), all.len(), "seed {seed}: a value handed out twice\n{}", c.met());
        assert!(distinct.first().is_some_and(|v| *v >= 1), "seed {seed}: the least value {:?}", distinct.first());
        println!("seed {seed}: 9,000 values from nine clients on three members, each once (up to {}), the leader killed once", distinct.last().unwrap());
    }
}

/// Guests `0..guests` write at once, each `statements` statements of `size` rows `(g, s, i)` into `t`; a statement that
/// fails is run again with its job, as its user runs it again. How many runs again it took.
async fn guests_write(c: &Cluster, guests: usize, statements: usize, size: usize) -> usize {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    let again = &AtomicUsize::new(0);
    let guest = |g: usize| async move {
        for s in 0..statements {
            let values = (0..size).map(|i| format!("({g}, {s}, {i})")).collect::<Vec<_>>().join(", ");
            let (sql, job) = (format!("INSERT INTO t VALUES {values}"), format!("g{g}-s{s}"));
            let mut tries = 0;
            while let Err(e) = c.guest(g, &sql, &job).await {
                (tries, _) = (tries + 1, again.fetch_add(1, Relaxed));
                assert!(tries < 20, "seed {}: {job} never went: {e:#}\n{}", c.seed, c.met());
            }
        }
    };
    futures::future::join_all((0..guests).map(guest)).await;
    again.load(Relaxed)
}

/// Member `m` sees `all` rows in `t`, each once.
async fn each_once(c: &Cluster, m: usize, all: usize) {
    let a = c.sql(m, "SELECT count(*) AS n, count(DISTINCT g * 1000 + s * 10 + i) AS d FROM t").await.unwrap();
    let (n, d) = (rows(&a)[0]["n"].as_i64(), rows(&a)[0]["d"].as_i64());
    if (n, d) != (Some(all as i64), Some(all as i64)) {
        let each = c.sql(m, "SELECT g, s, count(*) AS n FROM t GROUP BY g, s ORDER BY g, s").await.unwrap();
        tokio::time::sleep(Duration::from_secs(30)).await;
        let later = c.sql(m, "SELECT count(*) AS n FROM t").await.unwrap();
        panic!("seed {}: rows {n:?}, distinct {d:?}, not {all}; 30 s later {later}\neach statement's: {each}\n{}", c.seed, c.met());
    }
}

/// The harness's `serverless`: six guests (`pondra sql`, with no node running) write at once into a lake nobody serves,
/// through a bucket whose calls are slow and now and then fail or lose their answer. Each takes the lake for the moment
/// or waits for whoever has it. Then a member starts on the lake: every row is there once.
#[tokio::test(start_paused = true)]
async fn guests_with_no_node_running_write_each_statement_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (g INT, s INT, i INT)", "made").await.unwrap();
        (0..6).for_each(|g| c.guest_faults(g).everywhere(Odds { fail: 0.02, lost: 0.02, slow: Duration::from_millis(50) }));
        let again = guests_write(&c, 6, 5, 10).await;
        c.start(0).await.unwrap();
        each_once(&c, 0, 300).await;
        println!("seed {seed}: 300 rows from 6 guests with no node running, each once ({again} statements run again)");
    }
}

/// A guest stopped at a crash point (its process killed after a segment is put, after its commit, or after a file is
/// tiered) runs again with its job, as `pondra sql` does: three guests with no node running, each statement once.
#[tokio::test(start_paused = true)]
async fn guests_stopped_at_crash_points_write_each_statement_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (g INT, s INT, i INT)", "made").await.unwrap();
        for g in 0..3 {
            POINTS.iter().for_each(|(point, _)| c.guest_faults(g).stop_at(point, 0.1));
        }
        let again = guests_write(&c, 3, 8, 10).await;
        let stopped = (0..3).flat_map(|g| c.guest_faults(g).met()).filter(|m| m.starts_with("stopped")).count();
        c.start(0).await.unwrap();
        each_once(&c, 0, 240).await;
        println!("seed {seed}: 240 rows from 3 guests stopped {stopped} times at crash points, each once ({again} statements run again)");
    }
}

/// A guest cut off from a live leader (it beats, but doesn't answer from here) writes through the bucket's inbox, where
/// the leader records it; a guest that reaches the leader writes through it. Three of each at once, through a bucket
/// that now and then fails a call or loses its answer: each statement once.
#[tokio::test(start_paused = true)]
async fn guests_cut_off_from_the_leader_write_through_its_inbox_each_statement_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (g INT, s INT, i INT)").await.unwrap();
        for g in 0..6 {
            c.guest_faults(g).everywhere(Odds { fail: 0.01, lost: 0.01, slow: Duration::from_millis(50) });
            if g < 3 {
                c.net.cut(&format!("g{g}"), c.name(0), true);
            }
        }
        let again = guests_write(&c, 6, 5, 10).await;
        each_once(&c, 0, 300).await;
        println!("seed {seed}: 300 rows from 6 guests, 3 through the leader's inbox, each once ({again} statements run again)");
    }
}

/// The 11-03 audit's M9: right after the leader moves a table's columns, an INSERT by position goes to a follower that
/// may not have seen the move yet (the third of three, whose calls are slow). The follower fills the rows itself and the
/// leader records them: they are refused and sent again, or land in the order the move made, never in the old one,
/// where `a` would silently take `b`'s value.
#[tokio::test(start_paused = true)]
async fn an_insert_by_position_right_after_a_column_move_keeps_the_new_order() {
    let rounds = 40i64;
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (a BIGINT, b BIGINT)").await.unwrap();
        c.start(1).await.unwrap();
        c.start(2).await.unwrap();
        c.until("the third member hears its leader", Duration::from_secs(10), || async { c.known(2).await == 3 }).await.unwrap();
        c.faults(2).everywhere(Odds { fail: 0.0, lost: 0.0, slow: Duration::from_millis(500) });
        let mut refused = 0;
        // (round k: an odd one puts b first, an even one a; then k goes in the first column, -k in the second)
        for k in 1..=rounds {
            let first = if k % 2 == 1 { "b" } else { "a" };
            c.sql(0, &format!("ALTER TABLE t ALTER COLUMN {first} FIRST")).await.unwrap();
            while let Err(e) = c.sql(2, &format!("INSERT INTO t VALUES ({k}, {})", -k)).await {
                refused += 1;
                assert!(refused < 1000, "seed {seed}: round {k}'s INSERT never went: {e:#}\n{}", c.met());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        let a = c.sql(0, "SELECT a, b FROM t").await.unwrap();
        let mut seen = std::collections::BTreeSet::new();
        for r in rows(&a) {
            let (x, y) = (r["a"].as_i64().unwrap_or(0), r["b"].as_i64().unwrap_or(0));
            let k = x.max(y);
            let (want_a, want_b) = if k % 2 == 1 { (-k, k) } else { (k, -k) };
            assert_eq!((x, y), (want_a, want_b), "seed {seed}: round {k}'s row is in the wrong order\n{}", c.met());
            assert!(seen.insert(k), "seed {seed}: round {k}'s row is there twice");
        }
        assert_eq!(seen.len() as i64, rounds, "seed {seed}: rows");
        println!("seed {seed}: {rounds} INSERTs by position right after a column move, each in the new order ({refused} refused first)");
    }
}

/// Rows sent to a follower for a table its leader made a moment ago, which nothing has told the follower of yet (what is sent to
/// it stands still until 100 ms after the rows are): it waits for what its leader has before it says there is no such table
/// (42P01). A name no node has is still refused.
#[tokio::test(start_paused = true)]
async fn rows_sent_to_a_follower_right_after_its_leader_made_the_table_go_in() {
    for seed in seeds() {
        let c = three(seed).await;
        for k in 0..5 {
            c.faults(2).hold(true);
            c.sql(0, &format!("CREATE TABLE t{k} (id BIGINT)")).await.unwrap();
            let told = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                c.faults(2).hold(false);
            };
            let path = format!("/append/t{k}");
            let (sent, ()) = tokio::join!(c.ask(2, "POST", &path, b"{\"id\": 1}".to_vec()), told);
            let (status, said) = sent.unwrap();
            assert_eq!(status, 200, "seed {seed}: t{k}: {}\n{}", String::from_utf8_lossy(&said), c.met());
        }
        let (status, said) = c.ask(2, "POST", "/append/none", b"{\"id\": 1}".to_vec()).await.unwrap();
        assert!(status == 404 && String::from_utf8_lossy(&said).contains("no table none"), "seed {seed}: {status} {}", String::from_utf8_lossy(&said));
    }
}

/// How many rows member `m` sees with `seq = k`, or none while it can't say.
async fn seen_with(c: &Cluster, m: usize, k: i64) -> Option<i64> {
    let a = c.sql(m, &format!("SELECT count(*) AS n FROM events WHERE seq = {k}")).await.ok()?;
    rows(&a).first()?["n"].as_i64()
}

/// Row `k` of producer `r`, inserted on member `m` until it is taken (sent again after 100 ms, as a leader changing asks).
async fn insert_round(c: &Cluster, m: usize, k: i64) {
    let mut tries = 0;
    while let Err(e) = c.sql(m, &format!("INSERT INTO events VALUES ('r', {k})")).await {
        tries += 1;
        assert!(tries < 50, "seed {}: row {k} on member {m} was never taken: {e}\n{}", c.seed, c.met());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A reader (a member that never leads, runs no tasks and takes no writes) sees each write within 10 s: twenty rows
/// written to the leader, then the leader is killed, and twenty more written to the new leader, each seen on the reader
/// as it lands. The reader then counts exactly the forty rows.
#[tokio::test(start_paused = true)]
async fn a_reader_sees_each_write_soon_also_after_a_failover() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE events (producer TEXT, seq BIGINT)").await.unwrap();
        c.start(1).await.unwrap();
        c.set_start(|s| s.reader = true);
        c.start(2).await.unwrap();
        c.set_start(|s| s.reader = false);
        assert_eq!(c.role(2).await.as_deref(), Some("reader"), "seed {seed}\n{}", c.met());
        let (mut before, mut after) = (Duration::ZERO, Duration::ZERO);
        for k in 1..=20 {
            insert_round(&c, 0, k).await;
            let waited = c.until(&format!("the reader sees row {k}"), Duration::from_secs(10), || async { seen_with(&c, 2, k).await == Some(1) }).await.unwrap();
            before = before.max(waited);
        }
        c.until("the second member hears its leader", Duration::from_secs(30), || async { c.known(1).await == 2 }).await.unwrap(); // (a reader beats to no one: the leader knows its two members)
        c.kill(0);
        let took = c.until("the second member leads", Duration::from_secs(30), || async { c.role(1).await.as_deref() == Some("leader") }).await.unwrap();
        for k in 21..=40 {
            insert_round(&c, 1, k).await;
            let waited = c.until(&format!("the reader sees row {k}"), Duration::from_secs(10), || async { seen_with(&c, 2, k).await == Some(1) }).await.unwrap();
            after = after.max(waited);
        }
        let n = count(&c, 2, "events").await;
        assert_eq!(n, Some(40), "seed {seed}: the reader's rows\n{}", c.met());
        println!(
            "seed {seed}: 40 rows, each seen on the reader within 10 s: the longest wait {} ms before the failover, {} ms after (the second member led {:.1} s after the kill)",
            before.as_millis(),
            after.as_millis(),
            took.as_secs_f64()
        );
    }
}

/// The harness's `loads`, its COPY part: two members load one folder's files at once, each file once. Then six more
/// files are copied with the first member due to be stopped after a commit, and each copy goes on until a leader has
/// it: whoever leads holds all 90 rows once, and the sum of the amounts is ten times the sum of the ids.
#[tokio::test(start_paused = true)]
async fn copy_into_from_two_members_and_through_a_kill_loads_each_file_once() {
    for seed in seeds() {
        let dir = std::env::temp_dir().join(format!("pondra-copy-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let write = |name: &str, first: i64| {
            let text: String = std::iter::once("id,amount\n".to_string()).chain((first..first + 5).map(|id| format!("{id},{}\n", id * 10))).collect();
            std::fs::write(dir.join(name), text).unwrap();
        };
        (0..12).for_each(|f| write(&format!("f{f:02}.csv"), f * 5));
        let copy = format!("COPY INTO t FROM '{}/*.csv' (FORMAT csv, HEADER true)", dir.display());
        let c = Cluster::new(seed, 2);
        c.owned(); // (a path on the members' own disk is their owner's to read, as the harness's `owner_key` reads it)
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (id BIGINT, amount BIGINT)").await.unwrap();
        c.start(1).await.unwrap();
        let (a, b) = futures::join!(c.sql(0, &copy), c.sql(1, &copy));
        assert!(a.is_ok() && b.is_ok(), "seed {seed}: the COPYs at once: {a:?} and {b:?}\n{}", c.met());
        (0..6).for_each(|g| write(&format!("g{g:02}.csv"), 60 + g * 5));
        c.faults(0).stop_at("after_commit", 0.5);
        let _ = c.sql(0, &copy).await; // (its answer is not waited for: it may be stopped first)
        let stopped = !c.up(0);
        if stopped {
            c.until("the second member leads", Duration::from_secs(30), || async { c.role(1).await.as_deref() == Some("leader") }).await.unwrap();
            let mut tries = 0;
            while let Err(e) = c.sql(1, &copy).await {
                tries += 1;
                assert!(tries < 20, "seed {seed}: the COPY to the second member was never taken: {e}\n{}", c.met());
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        } else {
            c.faults(0).stop_at("after_commit", 0.0); // (the copy again must be answered: its member is not to stop now)
            let again = c.sql(0, &copy).await;
            assert!(again.is_ok(), "seed {seed}: the COPY to the first member again: {again:?}\n{}", c.met());
        }
        let mut lead = None;
        for m in 0..2 {
            if c.role(m).await.as_deref() == Some("leader") {
                lead = Some(m);
            }
        }
        let lead = lead.unwrap_or_else(|| panic!("seed {seed}: no member leads\n{}", c.met()));
        let total = c.sql(lead, "SELECT count(*) AS n, count(DISTINCT id) AS d, sum(amount) AS s FROM t").await;
        std::fs::remove_dir_all(&dir).ok();
        let total = total.unwrap();
        assert_eq!(rows(&total).first(), Some(&serde_json::json!({"n": 90, "d": 90, "s": 40050})), "seed {seed}: the rows of t on member {lead}\n{}", c.met());
        println!(
            "seed {seed}: member 1 {} mid-way; 90 rows, 90 distinct, sum 40050, read on member {} (the leader)",
            if stopped { "was stopped" } else { "was not stopped" },
            lead + 1
        );
    }
}

/// Small files that read alike are loaded in one commit (ADR-159), on the leader and on a follower, with the rows, the records and the
/// answers of one load a file. A file that reads otherwise starts the next commit; one with a value its column refuses is named, those before
/// it are in, and it loads once it is mended.
#[tokio::test(start_paused = true)]
async fn small_files_are_loaded_in_one_commit_as_one_by_one() {
    let dir = std::env::temp_dir().join(format!("pondra-together-{}", uuid::Uuid::new_v4().simple()));
    let c = Cluster::new(1, 2);
    c.owned();
    c.start(0).await.unwrap();
    c.start(1).await.unwrap();
    let ask = async |m: usize, sql: &str| c.sql(m, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    let one = async |sql: &str| rows(&ask(0, sql).await).first().cloned().unwrap_or_default();
    let write = |rel: &str, text: &str| {
        let to = dir.join(rel);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::write(to, text).unwrap();
    };
    let columns = "(id BIGINT DEFAULT -1, day DATE, at TIMESTAMP, name VARCHAR, amount DECIMAL(10, 2), ok BOOLEAN, seen TIMESTAMPTZ DEFAULT now())";
    for i in 0..12 {
        let row = |k: i64| (i * 10 + k, format!("2024-01-{:02}", 1 + k), format!("2024-01-05 10:00:{:02}", i), format!("0{i}"), format!("{k}.5"), k % 2 == 0);
        let csv = |sep: &str| (0..i % 4).map(row).map(|(id, d, at, n, a, ok)| [id.to_string(), d, at, n, a, ok.to_string()].join(sep) + "\n").collect::<String>();
        write(&format!("csv/f{i:02}.csv"), &format!("id,day,at,name,amount,ok\n{}", csv(",")));
        write(&format!("bare/f{i:02}.csv"), &csv("|"));
        write(&format!("days/day=2024-02-{:02}/f.csv", 1 + i % 5), "id,name\n1,a\n2,b\n");
        write(&format!("lines/f{i:02}.csv"), &format!("name,id\nb,{i}\n{}", if i % 4 == 2 { "\"c\nd\",1\n" } else { "" }));
        // (every fourth without the key that has a DEFAULT; the fifth's times name their zone)
        let json = (0..3).map(row).map(|(id, d, at, n, a, ok)| {
            let id = if i % 4 == 3 { String::new() } else { format!("\"id\": {id}, ") };
            format!("{{{id}\"day\": \"{d}\", \"at\": \"{at}{}\", \"name\": \"{n}\", \"amount\": {a}, \"ok\": {ok}}}\n", if i == 4 { "+02" } else { "" })
        });
        write(&format!("json/f{i:02}.json"), &json.collect::<String>());
        std::fs::create_dir_all(dir.join("parquet")).unwrap();
        ask(0, &format!("COPY (SELECT CAST({i} AS {}) AS id, 'n{i}' AS name, DATE '2024-03-01' AS day) TO '{}/parquet/f{i:02}.parquet'", if i > 7 { "INT" } else { "BIGINT" }, dir.display())).await;
    }
    for (folder, from, options, commits) in [
        ("csv", "*.csv", "(FORMAT csv, HEADER true)", Some(1)),
        ("bare", "*.csv", "(FORMAT csv, HEADER false, DELIM '|')", None),
        ("days", "**/*.csv", "(FORMAT csv, HEADER true)", Some(1)),
        ("lines", "*.csv", "(FORMAT csv)", Some(1)),
        ("json", "*.json", "", Some(6)),
        ("parquet", "*.parquet", "", Some(2)),
    ] {
        for m in 0..2 {
            let t = format!("{folder}{m}");
            ask(0, &format!("CREATE TABLE {t} {columns}")).await;
            ask(0, &format!("CREATE TABLE {t}_apart {columns}")).await;
            c.until("the table is seen", Duration::from_secs(10), || async { count(&c, m, &format!("{t}_apart")).await == Some(0) }).await.unwrap();
            let loaded = ask(m, &format!("COPY INTO {t} FROM '{}/{folder}/{from}' {options}", dir.display())).await;
            let answers = loaded["loaded"].as_array().unwrap().clone();
            let mut apart = vec![];
            for f in &answers {
                let one = ask(m, &format!("COPY INTO {t}_apart FROM '{}' {options}", f["file"].as_str().unwrap())).await;
                apart.extend(one["loaded"].as_array().unwrap().clone());
            }
            assert_eq!(answers, apart, "{t}: each file's answer, in the listing's order");
            assert_eq!(answers.len(), if folder == "days" { 5 } else { 12 }, "{t}");
            let shown = "id, day, at, name, amount, ok";
            let differ = one(&format!("SELECT count(*) AS n FROM ((SELECT {shown} FROM {t} EXCEPT ALL SELECT {shown} FROM {t}_apart) UNION ALL (SELECT {shown} FROM {t}_apart EXCEPT ALL SELECT {shown} FROM {t}))")).await;
            assert_eq!(differ, serde_json::json!({"n": 0}), "{t}: the rows of one load a file");
            let seen = one(&format!("SELECT count(*) AS n, count(DISTINCT _version) AS v, count(DISTINCT _row_id) AS ids FROM {t}")).await;
            assert_eq!(seen["n"], loaded["rows"], "{t}: its rows, counted");
            assert_eq!(seen["ids"], loaded["rows"], "{t}: an id each");
            match commits {
                Some(v) => assert_eq!(seen["v"], v, "{t}: its commits"),
                None => assert!(seen["v"].as_i64().unwrap() < 6, "{t}: few commits, {seen}"),
            }
            let records = async |t: &str| rows(&ask(0, &format!("SELECT file, version, rows FROM pondra.loads WHERE name = '{t}' ORDER BY file")).await).to_vec();
            assert_eq!(records(&t).await, records(&format!("{t}_apart")).await, "{t}: a record for each file");
            let again = ask(m, &format!("COPY INTO {t} FROM '{}/{folder}/{from}' {options}", dir.display())).await;
            assert!(again["rows"] == 0 && (again["notice"].is_string() || folder == "bare"), "{t}: each once: {again}"); // (a file of no columns is named each time)
        }
    }
    // (a value refused: the file and its line, as one load a file says it; the files before it are in, and those after it aren't)
    write("csv/g0.csv", "id,day,at,name,amount,ok\n500,2024-01-01,2024-01-01 00:00:00,a,1,true\n");
    write("csv/g1.csv", "id,day,at,name,amount,ok\n501,2024-01-01,2024-01-01 00:00:00,a,1,true\nx,2024-01-01,2024-01-01 00:00:00,a,1,true\n");
    write("csv/g2.csv", "id,day,at,name,amount,ok\n502,2024-01-01,2024-01-01 00:00:00,a,1,true\n");
    let copy = format!("COPY INTO csv0 FROM '{}/csv/*.csv' (FORMAT csv, HEADER true)", dir.display());
    let refused = format!("{:#}", c.sql(0, &copy).await.expect_err("a text for a number"));
    assert!(refused.contains("g1.csv") && refused.contains("line 3"), "{refused}");
    assert_eq!(one("SELECT min(id) AS a, max(id) AS b FROM csv0 WHERE id >= 500").await, serde_json::json!({"a": 500, "b": 500}));
    write("csv/g1.csv", "id,day,at,name,amount,ok\n501,2024-01-01,2024-01-01 00:00:00,a,1,true\n");
    assert_eq!(ask(0, &copy).await["rows"], 2);
    assert_eq!(one("SELECT count(*) AS n, sum(id) AS s FROM csv0 WHERE id >= 500").await, serde_json::json!({"n": 3, "s": 1503}));
    // (what a table asks of each load is asked of each file's: a value for an identity that is always made, a parent among the rows of the
    // files before it, and a view's word of which load a row it left out came with)
    write("two/a.csv", "id,boss\n2,1\n");
    write("two/b.csv", "id,boss\n1,\n");
    for (t, made, code) in [
        ("always", "(id BIGINT GENERATED ALWAYS AS IDENTITY, boss BIGINT)", "428C9"),
        ("staff", "(id BIGINT, boss BIGINT, PRIMARY KEY (id) NOT ENFORCED, FOREIGN KEY (boss) REFERENCES staff (id) NOT ENFORCED ON VIOLATION FAIL)", "23503"),
    ] {
        ask(0, &format!("CREATE TABLE {t} {made}")).await;
        let e = c.sql(0, &format!("COPY INTO {t} FROM '{}/two/*.csv'", dir.display())).await.expect_err(t);
        assert_eq!(crate::codes::of(&e), code, "{t}: {e:#}");
        assert_eq!(one(&format!("SELECT count(*) AS n FROM {t}")).await, serde_json::json!({"n": 0}), "{t}");
    }
    ask(0, "CREATE TABLE seen (id BIGINT, boss BIGINT)").await;
    ask(0, "CREATE MATERIALIZED VIEW big (CONSTRAINT big CHECK (id > 5) ON VIOLATION DROP ROW) AS SELECT id, boss FROM seen").await;
    assert_eq!(ask(0, &format!("COPY INTO seen FROM '{}/two/*.csv'", dir.display())).await["rows"], 2);
    assert_eq!(one("SELECT count(DISTINCT run) AS n FROM pondra.rejects").await, serde_json::json!({"n": 2}), "a run for each file's row left out");
    // (a session's own table of the name isn't the lake's, whose files are recorded)
    in_session(&c, 0, "own-session", "CREATE TEMP TABLE seen (id BIGINT, boss BIGINT)").await;
    let refused = in_session(&c, 0, "own-session", &format!("COPY INTO seen FROM '{}/two/*.csv' (FORCE true)", dir.display())).await;
    assert_eq!(refused["code"], "0A000", "{refused}");
    std::fs::remove_dir_all(&dir).ok();
}

/// What member `m` answers `sql` with in session `session`: its JSON, or its status, SQLSTATE and words.
async fn in_session(c: &Cluster, m: usize, session: &str, sql: &str) -> serde_json::Value {
    match c.ask_with(m, "POST", "/sql", &[("x-pondra-session".to_string(), session.to_string())], sql.as_bytes().to_vec()).await {
        Ok((200..=299, _, body)) => serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
        Ok((status, code, body)) => serde_json::json!({"status": status, "code": code, "body": String::from_utf8_lossy(&body)}),
        Err(e) => serde_json::json!({"no answer": e.to_string()}),
    }
}

/// An INSERT into a table with an enforced UNIQUE is worked out whole at the leader, its serial key's numbers too, and the
/// session that sent it to a follower has them as its own (`seq::telling`): `lastval()` and `currval` say what it took, as
/// Postgres's do, not 55000 or another table's number. Another session has moved nothing.
#[tokio::test(start_paused = true)]
async fn a_followers_session_has_the_numbers_its_insert_took_at_the_leader() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE users (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, email TEXT UNIQUE)").await.unwrap();
        c.sql(0, "CREATE SEQUENCE other START WITH 70").await.unwrap();
        c.start(1).await.unwrap();
        assert_eq!(c.role(1).await.as_deref(), Some("follower"), "seed {seed}");
        let one = "the-session-that-writes";
        assert_eq!(in_session(&c, 1, one, "SELECT nextval('other') AS v").await, serde_json::json!([{"v": 70}]), "seed {seed}");
        for (sql, last) in [("INSERT INTO users (email) VALUES ('a')", 1), ("INSERT INTO users (email) VALUES ('b'), ('c')", 3)] {
            let said = in_session(&c, 1, one, sql).await;
            assert!(said["status"].is_null() && said["no answer"].is_null() && said["moved"].is_null(), "seed {seed}: {sql}: {said}");
            let now = in_session(&c, 1, one, "SELECT lastval() AS l, currval('users_id_seq') AS c, currval('other') AS o").await;
            assert_eq!(now, serde_json::json!([{"l": last, "c": last, "o": 70}]), "seed {seed}: {sql}");
        }
        assert_eq!(in_session(&c, 1, "the-session-beside-it", "SELECT lastval() AS l").await["code"], "55000", "seed {seed}");
    }
}

/// A session's advisory lock is the lake's over its nodes: a follower's try finds the lock a leader's session holds taken, and
/// free once it is let go of; a follower's lock waits for the leader's session and is granted as that lets go; a lock a follower
/// holds lasts past a lease (renewed, `temp::reap`); and the leader's session's `DISCARD ALL` lets go of its lock.
#[tokio::test(start_paused = true)]
async fn a_followers_advisory_locks_are_the_leaders_and_renewed() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.start(1).await.unwrap();
        assert_eq!(c.role(1).await.as_deref(), Some("follower"), "seed {seed}");
        let (at_leader, at_follower) = ("the-session-at-the-leader", "the-session-at-the-follower");
        let ok = |r: &serde_json::Value| r["status"].is_null() && r["code"].is_null() && r["no answer"].is_null();
        let answer = |r: &serde_json::Value, col: &str| r[0][col].clone();
        // (1a) the leader's session holds 7: the follower's try is false, and true once it is free
        assert!(ok(&in_session(&c, 0, at_leader, "SELECT pg_advisory_lock(7) AS l").await), "seed {seed}");
        assert_eq!(answer(&in_session(&c, 1, at_follower, "SELECT pg_try_advisory_lock(7) AS t").await, "t"), serde_json::json!(false), "seed {seed}: held at the leader");
        assert!(ok(&in_session(&c, 0, at_leader, "SELECT pg_advisory_unlock(7) AS u").await), "seed {seed}");
        assert_eq!(answer(&in_session(&c, 1, at_follower, "SELECT pg_try_advisory_lock(7) AS t").await, "t"), serde_json::json!(true), "seed {seed}: free");
        // (the leader's session's lock waits for the follower's, and is granted as the follower lets go)
        let (took, _) = tokio::join!(in_session(&c, 0, at_leader, "SELECT pg_advisory_lock(7) AS l"), async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            in_session(&c, 1, at_follower, "SELECT pg_advisory_unlock(7) AS u").await
        });
        assert!(ok(&took), "seed {seed}: the wait is granted: {took}");
        assert!(ok(&in_session(&c, 0, at_leader, "SELECT pg_advisory_unlock(7) AS u").await), "seed {seed}");
        // (the follower holds 7 past a lease: renewed while it is held)
        assert_eq!(answer(&in_session(&c, 1, at_follower, "SELECT pg_try_advisory_lock(7) AS t").await, "t"), serde_json::json!(true), "seed {seed}");
        tokio::time::sleep(crate::locks::lease() * 2).await;
        assert_eq!(answer(&in_session(&c, 0, at_leader, "SELECT pg_try_advisory_lock(7) AS t").await, "t"), serde_json::json!(false), "seed {seed}: still held after a lease");
        // (the follower's unlock frees it for the leader; the leader's DISCARD ALL lets go of it for the follower)
        assert!(ok(&in_session(&c, 1, at_follower, "SELECT pg_advisory_unlock(7) AS u").await), "seed {seed}");
        assert_eq!(answer(&in_session(&c, 0, at_leader, "SELECT pg_try_advisory_lock(7) AS t").await, "t"), serde_json::json!(true), "seed {seed}");
        assert!(ok(&in_session(&c, 0, at_leader, "DISCARD ALL").await), "seed {seed}");
        assert_eq!(answer(&in_session(&c, 1, at_follower, "SELECT pg_try_advisory_lock(7) AS t").await, "t"), serde_json::json!(true), "seed {seed}: the leader's session's lock came back");
    }
}

/// `currval` and `lastval()` said in a change a follower sends its leader are the asking session's (`seq::known`), as in Postgres:
/// an upsert of a child row has its parent's number, and an UPDATE the session's last. The change ran in a session of its own at
/// the leader, where `lastval()` in the upsert answered the child's own new number, 1, silently. Where the table takes a number
/// itself, a row's `lastval()` is the parent's before the serial key's column and the row's own after it (it was refused); one
/// outside the rows is refused by name where a row takes a number, and only there. In a session that moved nothing, each is
/// 55000, as everywhere.
#[tokio::test(start_paused = true)]
async fn a_followers_change_says_its_sessions_numbers() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        for sql in [
            "CREATE TABLE parent (id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 102) PRIMARY KEY, n TEXT)",
            "CREATE TABLE child (parent_id BIGINT, email TEXT UNIQUE, id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY)",
            "CREATE TABLE kin (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, root BIGINT, email TEXT UNIQUE)",
            "CREATE TABLE seen (k BIGINT, x BIGINT)",
            "INSERT INTO seen VALUES (1, 0)",
        ] {
            c.sql(0, sql).await.unwrap();
        }
        c.start(1).await.unwrap();
        assert_eq!(c.role(1).await.as_deref(), Some("follower"), "seed {seed}");
        c.until("the follower sees the rows", Duration::from_secs(30), || async { count(&c, 1, "seen").await == Some(1) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let x = || async { c.sql(0, "SELECT x FROM seen").await.unwrap() };
        for (session, sql, want) in [
            ("the-session-that-writes", "INSERT INTO parent (n) VALUES ('p')", "ok"),
            ("the-session-that-writes", "UPDATE seen SET x = lastval()", "ok"),
            ("the-session-that-writes", "INSERT INTO child (parent_id, email) VALUES (currval('child_id_seq'), 'x') ON CONFLICT DO NOTHING", "55000"),
            ("the-session-that-writes", "INSERT INTO child (parent_id, email) VALUES (lastval(), 'x') ON CONFLICT (email) DO UPDATE SET parent_id = lastval()", "0A000"),
            ("the-session-that-writes", "INSERT INTO child (id, parent_id, email) VALUES (50, lastval(), 'w') ON CONFLICT (email) DO UPDATE SET parent_id = lastval()", "ok"),
            ("the-session-that-writes", "INSERT INTO child (parent_id, email) VALUES (lastval(), 'x') ON CONFLICT DO NOTHING", "ok"),
            ("the-session-that-writes", "INSERT INTO kin (root, email) VALUES (currval('kin_id_seq'), 'k') ON CONFLICT DO NOTHING", "ok"),
            ("the-session-that-writes", "INSERT INTO child (parent_id, email) VALUES (currval('parent_id_seq'), 'y') ON CONFLICT DO NOTHING", "ok"),
            ("the-session-beside-it", "UPDATE seen SET x = lastval()", "55000"),
            ("the-session-beside-it", "UPDATE seen SET x = currval('parent_id_seq')", "55000"),
        ] {
            assert_eq!(c.code_in(1, session, sql).await, want, "seed {seed}: {session}: {sql}");
        }
        assert_eq!(x().await, serde_json::json!([{"x": 102}]), "seed {seed}");
        let children = c.sql(0, "SELECT parent_id, id FROM child ORDER BY id").await.unwrap();
        assert_eq!(children, serde_json::json!([{"parent_id": 102, "id": 1}, {"parent_id": 102, "id": 2}, {"parent_id": 102, "id": 50}]), "seed {seed}: the parent's number, and its own");
        assert_eq!(c.sql(0, "SELECT id, root FROM kin").await.unwrap(), serde_json::json!([{"id": 1, "root": 1}]), "seed {seed}: the row's own number, taken before its value");
        for (sql, now) in [("UPDATE seen SET x = lastval() - currval('parent_id_seq')", -100), ("UPDATE seen SET x = x - LASTVAL()", -102)] {
            assert_eq!(c.code_in(1, "the-session-that-writes", sql).await, "ok", "seed {seed}: {sql}");
            assert_eq!(x().await, serde_json::json!([{"x": now}]), "seed {seed}: {sql}: the child's number is the session's last now");
        }
    }
}

/// A `statement_timeout` that comes at any moment of a write, sent to its leader or to a member that follows it: 57014 is said
/// only of what was never written, and what is there said it went in. Working a write out, each bucket call and each call between
/// the members take their time, so the timeouts fall before the commits, in them and after them; a follower's change is worked
/// out by its leader, which its timeout stops there (`landing::post`).
#[tokio::test(start_paused = true)]
async fn a_write_its_timeout_stopped_was_never_written() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "CREATE TABLE u (k BIGINT, v BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO u SELECT i, 0 FROM generate_series(0, 89) AS s(i)").await.unwrap();
        c.start(1).await.unwrap();
        c.until("the follower reads the rows", Duration::from_secs(30), || async { count(&c, 1, "u").await == Some(90) }).await.unwrap();
        for m in 0..2 {
            c.faults(m).far(Duration::from_millis(15));
            c.faults(m).set(super::faults::Op::Call, Odds { slow: Duration::from_millis(40), ..Default::default() });
        }
        let mut said = vec![];
        for n in 0..90 {
            let (m, session) = (n % 2, format!("the-timed-session-{n:02}"));
            let (before, write) = match n % 3 {
                0 => ("SELECT 1".to_string(), format!("INSERT INTO t SELECT {n} + length(s) FROM (SELECT pg_sleep(0.1) AS s) AS slept")),
                1 => ("SELECT 1".to_string(), format!("UPDATE u SET v = v + 1 + length(pg_sleep(0.1)) WHERE k = {n}")),
                _ => (format!("BEGIN; INSERT INTO t VALUES ({n})"), "COMMIT".to_string()),
            };
            for sql in [before, format!("SET statement_timeout = '{}ms'", 1 + n * 37 % 300)] {
                assert_eq!(c.code_in(m, &session, &sql).await, "ok", "seed {seed}: {sql}\n{}", c.met());
            }
            said.push((n, c.code_in(m, &session, &write).await));
        }
        tokio::time::sleep(Duration::from_secs(10)).await; // (what a stopped write left on its way would be in by now)
        let there = c.sql(0, "SELECT k FROM t UNION ALL SELECT k FROM u WHERE v = 1").await.unwrap();
        let there: std::collections::BTreeSet<i64> = rows(&there).iter().map(|r| r["k"].as_i64().unwrap()).collect();
        for (n, code) in &said {
            let kind = ["INSERT", "UPDATE", "COMMIT"][n % 3];
            assert!(["ok", "57014"].contains(&code.as_str()), "seed {seed}: {kind} {n} said {code}\n{}", c.met());
            assert_eq!(there.contains(&(*n as i64)), code == "ok", "seed {seed}: {kind} {n} on member {} said {code}\n{}", n % 2 + 1, c.met());
        }
        let stopped = said.iter().filter(|(_, code)| code == "57014").count();
        assert!((1..said.len()).contains(&stopped), "seed {seed}: {stopped} of {} stopped: the timeouts fall on both sides", said.len());
    }
}

/// The harness's `waits` through a follower, on paused time: a row lock held from m2 makes a waiter on m3 time out
/// (55P03, then 25P02 until it ends), keeps through the holder's idle minutes (its follower renews it), and goes to a
/// waiter within a lease once the holder's follower is killed.
#[tokio::test(start_paused = true)]
async fn row_locks_through_a_follower_wait_time_out_and_go_with_a_killed_follower() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE held (id BIGINT, v BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO held VALUES (1, 10)").await.unwrap();
        c.start(1).await.unwrap();
        c.start(2).await.unwrap();
        c.until("every member knows the three", Duration::from_secs(30), || async { c.known(1).await == 3 && c.known(2).await == 3 }).await.unwrap();
        let upd = "UPDATE held SET v = v + 1 WHERE id = 1";
        for (m, session, sql, want) in [
            (1, "holder-01", "BEGIN", "ok"),
            (1, "holder-01", upd, "ok"),
            (2, "waiter-01", "SET lock_timeout = '200ms'", "ok"),
            (2, "waiter-01", "BEGIN", "ok"),
            (2, "waiter-01", upd, "55P03"),
            (2, "waiter-01", "SELECT 1", "25P02"),
            (2, "waiter-01", "ROLLBACK", "ok"),
        ] {
            let got = c.code_in(m, session, sql).await;
            assert_eq!(got, want, "seed {seed}: session {session} on member {} ran {sql:?}\n{}", m + 1, c.met());
        }
        tokio::time::sleep(Duration::from_secs(180)).await; // (the holder idles: its follower renews its lock)
        assert_eq!(c.code_in(0, "waiter-02", "SET lock_timeout = '1s'").await, "ok", "seed {seed}\n{}", c.met());
        assert_eq!(c.code_in(0, "waiter-02", "BEGIN").await, "ok", "seed {seed}\n{}", c.met());
        let idle = c.code_in(0, "waiter-02", upd).await;
        assert_eq!(idle, "55P03", "seed {seed}: the idle holder keeps its row, asked on member 1\n{}", c.met());
        assert_eq!(c.code_in(0, "waiter-02", "ROLLBACK").await, "ok", "seed {seed}\n{}", c.met());
        c.kill(1);
        let killed = crate::clock::now();
        // (the lock goes once its lease, 60 s, passes with no word from the holder's member; the test's ask waits 30 s at
        // most, as the harness's call does, so the waiter asks 40 s after the kill, and waits the rest)
        tokio::time::sleep(Duration::from_secs(40)).await;
        assert_eq!(c.code_in(2, "waiter-03", "SET lock_timeout = '120s'").await, "ok", "seed {seed}\n{}", c.met());
        assert_eq!(c.code_in(2, "waiter-03", "BEGIN").await, "ok", "seed {seed}\n{}", c.met());
        let got = c.code_in(2, "waiter-03", upd).await;
        let waited = killed.elapsed();
        assert_eq!(got, "ok", "seed {seed}: the waiter's UPDATE after the kill\n{}", c.met());
        assert!(waited < Duration::from_secs(90), "seed {seed}: the waiter got the row {waited:?} after the kill, a lease being 60 s\n{}", c.met());
        let inside = in_session(&c, 2, "waiter-03", "SELECT v FROM held WHERE id = 1").await;
        assert_eq!(rows(&inside), vec![serde_json::json!({"v": 11})], "seed {seed}: v as the waiter's transaction sees it: {inside}\n{}", c.met());
        let done = in_session(&c, 2, "waiter-03", "COMMIT").await;
        assert_eq!(done["transaction"], "commit", "seed {seed}: the waiter's COMMIT answered {done}\n{}", c.met());
        let v = c.sql(0, "SELECT v FROM held WHERE id = 1").await.unwrap();
        assert_eq!(rows(&v), vec![serde_json::json!({"v": 11})], "seed {seed}: v on member 1 after the waiter's COMMIT (10, and the waiter's 1; the killed holder's never lands)\n{}", c.met());
        println!(
            "seed {seed}: 55P03 and 25P02 through member 3, 55P03 through member 1 with the holder idle 180 s; the waiter got the row {:.1} s after the kill; v 11",
            waited.as_secs_f64()
        );
    }
}

/// The harness's `tasks` through a leader stop, on paused time, three members: a graph started from a follower runs to
/// its end although the member that leads may be stopped at a commit of its run, and the leader that is left has each
/// write once, and each run ok.
#[tokio::test(start_paused = true)]
async fn a_task_graph_through_a_leader_stop_writes_each_row_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.start(0).await.unwrap();
        c.start(1).await.unwrap();
        c.start(2).await.unwrap();
        c.until("every member knows the three", Duration::from_secs(30), || async { c.known(1).await == 3 && c.known(2).await == 3 }).await.unwrap();
        c.sql(0, "CREATE TABLE flog (task VARCHAR, v BIGINT)").await.unwrap();
        // (suspended: its own ticks fall on the clock's hours, and over many seeds the sim's clock passes one mid-graph,
        // a second run of the graph that wrote `fload`'s row again. `EXECUTE TASK froot` runs froot, and the tasks after it
        // that aren't suspended, all the same)
        c.sql(0, "CREATE TASK froot SCHEDULE '1 hour' AS SELECT 1").await.unwrap();
        c.sql(0, "ALTER TASK froot SUSPEND").await.unwrap();
        c.sql(0, "CREATE TASK fload AFTER froot AS BEGIN INSERT INTO flog VALUES ('fload', 1); RETURN 7; END").await.unwrap();
        c.sql(0, "CREATE TASK freport AFTER fload AS INSERT INTO flog VALUES ('freport', pondra.result('fload'))").await.unwrap();
        let started = c.sql(1, "EXECUTE TASK froot").await;
        assert!(started.is_ok(), "seed {seed}: EXECUTE TASK froot on member 2 was refused: {started:?}\n{}", c.met());
        c.faults(0).stop_at("after_commit", 0.5); // (each commit member 1 makes while the graph runs may stop it there)
        let found = std::cell::Cell::new(None);
        let ended = c.until("a member that is up leads and has freport ok", Duration::from_secs(120), || async {
            for m in 0..3 {
                if !c.up(m) || c.role(m).await.as_deref() != Some("leader") {
                    continue;
                }
                let answer = c.sql(m, "SELECT status FROM pondra.runs WHERE routine = 'freport'").await.unwrap_or(serde_json::Value::Null);
                if rows(&answer).first().is_some_and(|r| r["status"] == "ok") {
                    found.set(Some(m));
                    return true;
                }
            }
            false
        })
        .await;
        if let Err(e) = ended {
            for m in (0..3).filter(|m| c.up(*m)) {
                let (runs, flog) = (c.sql(m, "SELECT * FROM pondra.runs").await, c.sql(m, "SELECT * FROM flog").await);
                eprintln!("member {}, {:?}: runs {runs:?}; flog {flog:?}", m + 1, c.role(m).await);
            }
            panic!("seed {seed}: {e}\n{}", c.met());
        }
        let lead = found.get().unwrap_or_else(|| panic!("seed {seed}: no leader found\n{}", c.met()));
        let flog = c.sql(lead, "SELECT task, v FROM flog ORDER BY task").await.unwrap();
        let ran = || async { c.sql(lead, "SELECT id, status FROM pondra.runs WHERE routine IN ('froot', 'fload', 'freport') ORDER BY id").await.map(|r| rows(&r).iter().map(|r| format!("{} {}", r["id"], r["status"])).collect::<Vec<_>>()) };
        assert_eq!(flog, serde_json::json!([{"task": "fload", "v": 1}, {"task": "freport", "v": 7}]), "seed {seed}: flog on member {}, runs {:?}\n{}", lead + 1, ran().await, c.met());
        let runs = c.sql(lead, "SELECT routine, status FROM pondra.runs WHERE routine IN ('froot', 'fload', 'freport') ORDER BY routine").await.unwrap();
        let statuses = serde_json::Value::Array(rows(&runs).iter().map(|r| r["status"].clone()).collect());
        assert_eq!(statuses, serde_json::json!(["ok", "ok", "ok"]), "seed {seed}: the runs of the graph on member {}\n{}", lead + 1, c.met());
        println!("seed {seed}: member 1 {} stopped; member {} led at the end; flog {flog}; runs {statuses}", if c.up(0) { "was not" } else { "was" }, lead + 1);
    }
}

/// A round trip to a far bucket (`Faults::far`): 50 ms, as `tools/faulty_s3.py`'s `slow_ms` sets it to measure one.
const TRIP: Duration = Duration::from_millis(50);

/// How many bucket calls one after another `f` waited on: its time on the sim's clock in round trips of `TRIP`, rounded
/// up. Calls made side by side count once.
/// The calls themselves, each with when it went, are what `faults` (the far one's) shows from then on (`Faults::trips`).
async fn chain<T>(faults: &Faults, f: impl std::future::Future<Output = T>) -> (u128, Vec<String>, T) {
    let began = crate::clock::now();
    let out = f.await;
    (began.elapsed().as_millis().div_ceil(TRIP.as_millis()), faults.trips(began), out)
}

/// Review pick O1 (11-27, with `li1030/A4`): with the bucket 50 ms away, a cold `pondra sql` SELECT, a node's start on a
/// lake that's there, and the node's first and second SELECT each wait on only so many bucket calls one after another.
/// A change that makes one of these chains longer fails here: each call more is 30 to 100 ms more on R2.
#[tokio::test(start_paused = true)]
async fn a_cold_open_waits_on_few_bucket_calls_one_after_another() {
    // (the most each may wait on: the chains measured on 11-28, the cold SELECT's on 12-02, from the catalog's snapshot;
    // a change that shortens one lowers its cap here. A node that starts late, ADR-105, serves 15 calls sooner than one that
    // claims its term first, and its reads each wait for one look at the log until it leads)
    // (`PONDRA_SIM_TRIPS=1` shows each chain's calls, each with when it went)
    const CAPS: [(&str, u128); 4] = [("a cold pondra sql SELECT", 2), ("a node's start", 3), ("its first SELECT", 1), ("its second SELECT", 1)];
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(0, "INSERT INTO t VALUES (1), (2), (3)", "rows").await.unwrap();
        c.guest_faults(1).far(TRIP);
        c.faults(0).far(TRIP);
        let select = "SELECT count(*) AS n FROM t";
        let three = |a: &serde_json::Value| rows(a).first().and_then(|r| r["n"].as_i64()) == Some(3);
        let (guest, guest_calls, answer) = chain(&c.guest_faults(1), c.guest(1, select, "read")).await;
        let answer = answer.unwrap();
        assert!(three(&answer), "seed {seed}: the cold pondra sql SELECT answered {answer}\n{}", c.met());
        let (start, start_calls, started) = chain(c.faults(0), c.start(0)).await;
        started.unwrap();
        let (first, first_calls, a) = chain(c.faults(0), c.sql(0, select)).await;
        let (second, second_calls, b) = chain(c.faults(0), c.sql(0, select)).await;
        let (a, b) = (a.unwrap(), b.unwrap());
        assert!(three(&a) && three(&b), "seed {seed}: the node's SELECTs answered {a} and {b}\n{}", c.met());
        let chains = [(guest, guest_calls), (start, start_calls), (first, first_calls), (second, second_calls)];
        for ((what, cap), (n, calls)) in CAPS.iter().zip(&chains) {
            if crate::env::flag("PONDRA_SIM_TRIPS") {
                println!("seed {seed}: {what}: {n} bucket calls one after another, of these:\n{}", calls.join("\n"));
            }
            assert!(n <= cap, "seed {seed}: {what} waited on {n} bucket calls one after another, more than its {cap}; the calls, each with when it went:\n{}\n{}", calls.join("\n"), c.met());
        }
        println!("seed {seed}: bucket calls one after another, 50 ms each: a cold pondra sql SELECT {guest}, a node's start {start}, its first SELECT {first}, its second {second}");
    }
}

/// The catalog's snapshot (l1-wip/catalog-plan.md, piece 2): a `pondra sql` SELECT on a lake nobody serves opens its
/// catalog from the snapshot the last writer left at its stop, never reading the store's own files. Here a node leads after
/// it (its open adds a WAL file after the snapshot's mark), commits, and is killed before a snapshot of its own: the next
/// read lays that commit's log file over the snapshot and answers with its row, and reads no manifest of the store.
#[tokio::test(start_paused = true)]
async fn a_cold_read_opens_from_the_catalogs_snapshot_and_its_log_never_the_stores_manifests() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(0, "INSERT INTO t VALUES (1), (2), (3)", "rows").await.unwrap();
        c.guest_faults(1).far(TRIP); // (each call listed: `Faults::trips`)
        let n = |a: &serde_json::Value| rows(a).first().and_then(|r| r["n"].as_i64());
        let select = "SELECT count(*) AS n FROM t";
        let began = crate::clock::now();
        let read = c.guest(1, select, "read").await.unwrap();
        let calls = c.guest_faults(1).trips(began);
        let met = |calls: &[String]| format!("{}\n{}", calls.join("\n"), c.met());
        assert_eq!(n(&read), Some(3), "seed {seed}: {read}\n{}", met(&calls));
        assert!(calls.iter().any(|t| t.contains("Get lake/catalog/snapshot/")), "seed {seed}: the snapshot read\n{}", met(&calls));
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest") || t.contains("lake/catalog/compacted/")), "seed {seed}: the store's own files read\n{}", met(&calls));
        let from_snapshot = calls.len();
        // (a node leads, commits and is killed, well within the minute before its first snapshot)
        c.start(0).await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (4)").await.unwrap();
        c.kill(0);
        let began = crate::clock::now();
        let read = c.guest(1, select, "read again").await.unwrap();
        let calls = c.guest_faults(1).trips(began);
        assert_eq!(n(&read), Some(4), "seed {seed}: the read after a node's commit\n{}", met(&calls));
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest")), "seed {seed}: the store's manifests read after the snapshot\n{}", met(&calls));
        println!("seed {seed}: a cold read: {from_snapshot} bucket calls from the snapshot, {} with a killed node's log after it", calls.len());
    }
}

/// A guest beside a leader that wrote its snapshot reads the catalog from that snapshot and the leader's log, and follows the log from
/// there (`Catalog::follow`): its SELECT and its INSERT read no manifest and no compacted file of the store, and see every row committed
/// before they began, the INSERT's row once. Another client writes meanwhile.
#[tokio::test(start_paused = true)]
async fn a_guest_beside_a_leader_reads_its_snapshot_and_log_not_the_stores_files() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.start(0).await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1), (2), (3)").await.unwrap();
        tokio::time::sleep(Duration::from_secs(70)).await; // (the leader's snapshot of those commits)
        c.sql(0, "INSERT INTO t VALUES (4)").await.unwrap(); // (its log, after the snapshot)
        c.guest(2, "INSERT INTO t VALUES (5)", "another client").await.unwrap();
        c.guest_faults(1).far(TRIP); // (each call listed: `Faults::trips`)
        let met = |calls: &[String]| format!("{}\n{}", calls.join("\n"), c.met());
        let began = crate::clock::now();
        let read = c.guest(1, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        let calls = c.guest_faults(1).trips(began);
        assert_eq!(ids_of(&read), vec![1, 2, 3, 4, 5], "seed {seed}: a guest's SELECT beside the leader\n{}", met(&calls));
        assert!(calls.iter().any(|t| t.contains("Get lake/catalog/snapshot/")), "seed {seed}: the snapshot read\n{}", met(&calls));
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest") || t.contains("lake/catalog/compacted/")), "seed {seed}: the store's own files read by a SELECT\n{}", met(&calls));
        let began = crate::clock::now();
        c.guest(1, "INSERT INTO t VALUES (6)", "beside").await.unwrap();
        let calls = c.guest_faults(1).trips(began);
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest") || t.contains("lake/catalog/compacted/")), "seed {seed}: the store's own files read by an INSERT\n{}", met(&calls));
        let all = c.guest(2, "SELECT id FROM t ORDER BY id", "read all").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2, 3, 4, 5, 6], "seed {seed}: every row, the INSERT's once\n{}", c.met());
    }
}

/// A reader node that starts over a lake nobody leads answers its first count in at most 20 bucket requests; idle for 20 s it asks
/// at most 5 a second; and another program's one-off INSERT shows to it within 2 s (ADR-106).
#[tokio::test(start_paused = true)]
async fn a_reader_node_opens_a_lake_nobody_leads_in_few_requests() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(0, "INSERT INTO t VALUES (1), (2), (3)", "rows").await.unwrap();
        c.set_start(|s| s.reader = true);
        c.start(1).await.unwrap();
        c.set_start(|s| s.reader = false);
        c.faults(1).far(TRIP); // (each call listed: `Faults::trips`)
        let began = crate::clock::now();
        assert_eq!(count(&c, 1, "t").await, Some(3), "seed {seed}\n{}", c.met());
        let first = c.faults(1).trips(began);
        assert!(first.len() <= 20, "seed {seed}: the first answer took {} requests\n{}", first.len(), first.join("\n"));
        let began = crate::clock::now();
        tokio::time::sleep(Duration::from_secs(20)).await;
        let idle = c.faults(1).trips(began);
        assert!(idle.len() <= 100, "seed {seed}: {} requests in 20 s idle\n{}", idle.len(), idle.join("\n"));
        c.guest(0, "INSERT INTO t VALUES (4)", "four").await.unwrap();
        c.until("the reader sees row 4", Duration::from_secs(2), || async { count(&c, 1, "t").await == Some(4) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// A node with another lake attached, which nobody leads, asks that lake's bucket at most 5 times a second while it is idle, and reads
/// what another program writes there within 2 s (ADR-106).
#[tokio::test(start_paused = true)]
async fn an_attached_lake_asks_little_while_idle() {
    for seed in seeds() {
        let (c, other) = (Cluster::new(seed, 1), Cluster::new(seed + 1_000, 1));
        other.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        other.guest(0, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.start(0).await.unwrap();
        c.sql(0, &format!("ATTACH '{}' AS other", other.dir(0))).await.unwrap();
        assert_eq!(count(&c, 0, "other.t").await, Some(1), "seed {seed}\n{}", c.met());
        other.faults(0).far(TRIP); // (each call listed: `Faults::trips`)
        let began = crate::clock::now();
        tokio::time::sleep(Duration::from_secs(20)).await;
        let idle = other.faults(0).trips(began);
        assert!((20..=100).contains(&idle.len()), "seed {seed}: {} requests in 20 s idle\n{}", idle.len(), idle.join("\n"));
        other.guest(0, "INSERT INTO t VALUES (2)", "two").await.unwrap();
        c.until("the attached lake's new row", Duration::from_secs(2), || async { count(&c, 0, "other.t").await == Some(2) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// A table another program has just made in an attached lake is there for an INSERT at once, without a column list
/// (`write::is_there`) and with one (`write::whole_rows`): the node's view of that lake is up to a look behind it, so a table it
/// doesn't have is looked for in the lake's log before it is refused. (Asked of the two, not by an INSERT: nobody leads that lake
/// here, and the program that would for a moment is no part of the sim.)
#[tokio::test(start_paused = true)]
async fn an_insert_finds_a_table_just_made_in_an_attached_lake() {
    let admin = crate::auth::Principal::token(crate::auth::Role::Admin); // (as `Cluster::sql` asks)
    for seed in seeds() {
        let (c, other) = (Cluster::new(seed, 1), Cluster::new(seed + 1_000, 1));
        other.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.start(0).await.unwrap();
        c.sql(0, &format!("ATTACH '{}' AS other", other.dir(0))).await.unwrap();
        assert_eq!(count(&c, 0, "other.t").await, Some(0), "seed {seed}\n{}", c.met());
        let lake = c.lake(0).unwrap();
        let id = ["id".to_string()];
        let rows = |table: &'static str| crate::write::whole_rows(&lake, table, &id, "VALUES (1)", &admin.scope);
        other.guest(0, "CREATE TABLE plain (id BIGINT)", "plain").await.unwrap();
        assert!(crate::write::is_there(&lake, "other.plain").await.unwrap(), "seed {seed}\n{}", c.met());
        other.guest(0, "CREATE TABLE listed (id BIGINT)", "listed").await.unwrap();
        rows("other.listed").await.unwrap_or_else(|e| panic!("seed {seed}: {e:#}\n{}", c.met()));
        assert!(!crate::write::is_there(&lake, "other.nowhere").await.unwrap(), "seed {seed}");
        let e = rows("other.nowhere").await.expect_err("no such table");
        assert_eq!(format!("{e:#}"), "no table other.nowhere", "seed {seed}");
    }
}

/// The ids of the rows of `answer`, in its order (a `SELECT id FROM t ORDER BY id`).
fn ids_of(answer: &serde_json::Value) -> Vec<i64> { rows(answer).iter().filter_map(|r| r["id"].as_i64()).collect() }

/// A one-off write (a guest that writes) adds its file to the catalog's log and opens no store: the writes after the first
/// read no manifest and no compacted file (ADR-094). Over a lake left cleanly, that write claims no term and writes no `left`
/// mark: its one file is the only write it makes (ADR-098). A node then starts, reads every row, writes and stops, and a guest
/// writes again: every row is there.
#[tokio::test(start_paused = true)]
async fn a_one_off_write_adds_to_the_log_and_opens_no_store() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.guest(2, "INSERT INTO t VALUES (2)", "two").await.unwrap();
        c.guest_faults(3).far(TRIP); // (each call listed: `Faults::trips`)
        let began = crate::clock::now();
        c.guest(3, "INSERT INTO t VALUES (3)", "three").await.unwrap();
        let calls = c.guest_faults(3).trips(began);
        let met = |calls: &[String]| format!("{}\n{}", calls.join("\n"), c.met());
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest") || t.contains("lake/catalog/compacted/")), "seed {seed}: the store's own files read\n{}", met(&calls));
        assert!(writes_to(&calls, "cluster/term/").is_empty(), "seed {seed}: a term written for a write over a lake left cleanly\n{}", met(&calls));
        assert_eq!(writes_to(&calls, "lake/catalog/wal/").len(), 1, "seed {seed}: the log's files written\n{}", met(&calls));
        assert!(writes_to(&calls, "cluster/left/").is_empty(), "seed {seed}: a `left` mark written\n{}", met(&calls));
        assert!(calls.len() <= 11, "seed {seed}: {} bucket calls, more than 11\n{}", calls.len(), met(&calls));
        println!("seed {seed}: a one-off write: {} bucket calls, none on the store's manifests", calls.len());
        c.start(0).await.unwrap();
        let all = c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2, 3], "seed {seed}: a node's read\n{}", c.met());
        c.sql(0, "INSERT INTO t VALUES (4)").await.unwrap();
        // (beside a node that leads, a write goes to it, and reads no snapshot to lead with: they are listed beside the look for a
        // leader, a read only once there is none. The first one beside a lake's
        // first node reads the nodes' key there: `what_starts_beside_a_lakes_first_node_finds_its_key_at_once`)
        c.guest(4, "INSERT INTO t VALUES (5)", "first beside").await.unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        c.guest_faults(3).far(TRIP);
        let began = crate::clock::now();
        c.guest(3, "INSERT INTO t VALUES (6)", "beside").await.unwrap();
        let calls = c.guest_faults(3).trips(began);
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest") || t.contains("lake/catalog/compacted/")), "seed {seed}: a write beside a node read the store's own files\n{}", met(&calls));
        c.stop(0);
        c.until("member 0 ends", Duration::from_secs(40), || async { !c.up(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.guest(1, "INSERT INTO t VALUES (7)", "seven").await.unwrap();
        let all = c.guest(2, "SELECT id FROM t ORDER BY id", "read all").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2, 3, 4, 5, 6, 7], "seed {seed}: a guest's read after the node\n{}", c.met());
    }
}

/// What starts beside a lake's first node signs its calls with the nodes' key, which that node, on the catalog's log, has just made
/// and written there alone (`Catalog::from_view`, ADR-096), and sees what the log held before that node (`cluster::catch_up`). So a
/// guest's write, a guest's read and a second node are each served at once: not after the 10 s that a key is waited for, nor once the
/// node has opened its store.
#[tokio::test(start_paused = true)]
async fn what_starts_beside_a_lakes_first_node_finds_its_key_at_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.start(0).await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (2)").await.unwrap();
        let took = |began: crate::clock::Instant, what: &str| {
            let took = began.elapsed();
            println!("seed {seed}: {what} beside the lake's first node: {took:?}");
            assert!(took < Duration::from_millis(600), "seed {seed}: {what} beside the lake's first node took {took:?}\n{}", c.met());
        };
        let began = crate::clock::Instant::now();
        c.guest(2, "INSERT INTO t VALUES (3)", "beside").await.unwrap();
        took(began, "a write");
        let began = crate::clock::Instant::now();
        let read = c.guest(3, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        took(began, "a read");
        assert_eq!(ids_of(&read), vec![1, 2, 3], "seed {seed}\n{}", c.met());
        let began = crate::clock::Instant::now();
        c.start(1).await.unwrap();
        let read = c.sql(1, "SELECT id FROM t ORDER BY id").await.unwrap();
        took(began, "a second node's first read");
        assert_eq!(ids_of(&read), vec![1, 2, 3], "seed {seed}\n{}", c.met());
    }
}

/// A node that starts on a lake a one-off writer left cleanly starts on the catalog's log and not on the store: its first
/// answer, a read and a write, reads no manifest and no compacted file of the store (ADR-096). A guest then reads every row.
#[tokio::test(start_paused = true)]
async fn a_node_starts_on_the_log_of_a_lake_left_cleanly() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.guest(2, "INSERT INTO t VALUES (2)", "two").await.unwrap();
        c.faults(0).far(TRIP); // (each call listed: `Faults::trips`)
        let began = crate::clock::now();
        c.start(0).await.unwrap();
        let read = c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap();
        let to_answer = c.faults(0).trips(began).len();
        assert_eq!(ids_of(&read), vec![1, 2], "seed {seed}: a node's first read\n{}", c.met());
        c.sql(0, "INSERT INTO t VALUES (3)").await.unwrap();
        let calls = c.faults(0).trips(began);
        let met = |calls: &[String]| format!("{}\n{}", calls.join("\n"), c.met());
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest") || t.contains("lake/catalog/compacted/")), "seed {seed}: the store's own files read\n{}", met(&calls));
        println!("seed {seed}: a node's start: {to_answer} bucket calls to its first answer, {} to its write", calls.len());
        c.stop(0);
        c.until("member 0 ends", Duration::from_secs(40), || async { !c.up(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        // (stopped as its first rounds commit: its snapshot holds those too, so the next start replays no log)
        let bucket = c.bucket();
        let newest = |dir: &'static str| async move { bucket.paths(dir).await.into_iter().max().unwrap_or_default().trim_end_matches(".sst").rsplit(['/', '-']).next().unwrap_or_default().to_string() };
        assert_eq!(newest("lake/catalog/snapshot").await, newest("lake/catalog/wal").await, "seed {seed}: the snapshot of a node's stop ends where its log does\n{}", c.met());
        let all = c.guest(3, "SELECT id FROM t ORDER BY id", "read all").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2, 3], "seed {seed}: a guest's read after the node\n{}", c.met());
    }
}

/// A node that starts beside a node that leads on the log is a follower of it, and the leader opens its store whole for
/// the follower's stream (`Catalog::followed`, ADR-096). Every node reads every write, and when the leader is killed a
/// follower leads, with every row there.
#[tokio::test(start_paused = true)]
async fn a_node_that_is_followed_opens_the_store_and_its_followers_read_every_commit() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.start(0).await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (2)").await.unwrap();
        c.start(1).await.unwrap();
        c.start(2).await.unwrap();
        c.sql(1, "INSERT INTO t VALUES (3)").await.unwrap();
        c.sql(2, "INSERT INTO t VALUES (4)").await.unwrap();
        let want = vec![1, 2, 3, 4];
        for m in 0..3 {
            c.until(&format!("member {m} reads every row"), Duration::from_secs(30), || async { c.sql(m, "SELECT id FROM t ORDER BY id").await.ok().is_some_and(|a| ids_of(&a) == want) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
        }
        c.kill(0);
        c.until("a follower takes over", Duration::from_secs(60), || async { c.role(1).await.as_deref() == Some("leader") || c.role(2).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
        c.until("every row after the takeover", Duration::from_secs(30), || async { c.sql(1, "SELECT id FROM t ORDER BY id").await.ok().is_some_and(|a| ids_of(&a) == want) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
    }
}

/// A node that started on the log and was killed loses nothing: its commits are in the log, so a guest and the next node read
/// every row once, past a fold of the log (ADR-096).
#[tokio::test(start_paused = true)]
async fn a_node_that_started_light_and_was_killed_loses_nothing() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.start(0).await.unwrap();
        for block in 0..4 {
            // (each INSERT of a text is its own commit, so a file of the log: 276 files, past a fold of 256)
            let text: String = (block * 69 + 1..=block * 69 + 69).map(|i| format!("INSERT INTO t VALUES ({i}); ")).collect();
            c.sql(0, &text).await.unwrap_or_else(|e| panic!("seed {seed}: rows of block {block}: {e:#}"));
        }
        c.kill(0);
        let want: Vec<i64> = (1..=276).collect();
        let all = c.guest(1, "SELECT id FROM t ORDER BY id", "read after the kill").await.unwrap();
        assert_eq!(ids_of(&all), want, "seed {seed}: a guest's read after the kill\n{}", c.met());
        c.start(1).await.unwrap();
        let all = c.sql(1, "SELECT id FROM t ORDER BY id").await.unwrap();
        assert_eq!(ids_of(&all), want, "seed {seed}: a node's read after the kill\n{}", c.met());
    }
}

/// A leader that started on the log, frozen, is passed by a follower, and thawed: its later write is refused or lands once,
/// and every row is there once (ADR-096: the store's fence and the log's numbers hold as for a node that opened the store).
#[tokio::test(start_paused = true)]
async fn a_leader_frozen_after_its_light_start_is_passed_and_its_later_write_lands_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.start(0).await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (2)").await.unwrap();
        c.start(1).await.unwrap();
        c.until("the follower hears its leader", Duration::from_secs(10), || async { c.known(1).await == 2 }).await.unwrap();
        c.faults(0).freeze();
        c.until("the follower takes over", Duration::from_secs(60), || async { c.role(1).await.as_deref() == Some("leader") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.sql(1, "INSERT INTO t VALUES (3)").await.unwrap();
        c.faults(0).thaw();
        let stale = c.sql(0, "INSERT INTO t VALUES (4)").await; // (the old leader still believes it leads)
        c.until("the old leader rejoins as a follower", Duration::from_secs(60), || async { c.role(0).await.as_deref() == Some("follower") }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        if stale.is_err() {
            c.sql(0, "INSERT INTO t VALUES (4)").await.unwrap(); // (refused: sent again, through the new leader)
        }
        let want = vec![1, 2, 3, 4];
        c.until("every row once", Duration::from_secs(30), || async { c.sql(1, "SELECT id FROM t ORDER BY id").await.ok().is_some_and(|a| ids_of(&a) == want) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
    }
}

/// A node that committed and was killed left no `left` for its term, so the next one-off write can't prove the lake's state
/// and opens the store whole, leaving an empty log file (the store's fence). That write's stop wrote the snapshot, so the
/// write after it reads no manifest (ADR-094 points 1 and 2).
#[tokio::test(start_paused = true)]
async fn a_one_off_writer_after_a_killed_node_opens_the_store_whole() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.start(0).await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        c.kill(0);
        c.guest_faults(1).far(TRIP);
        c.guest_faults(2).far(TRIP);
        let met = |calls: &[String]| format!("{}\n{}", calls.join("\n"), c.met());
        let began = crate::clock::now();
        c.guest(1, "INSERT INTO t VALUES (2)", "after the kill").await.unwrap();
        let calls = c.guest_faults(1).trips(began);
        assert!(calls.iter().any(|t| t.contains("lake/catalog/manifest")), "seed {seed}: the store opened whole after the kill\n{}", met(&calls));
        let empty = c.bucket().sizes("lake/catalog/wal/").await.iter().filter(|e| e.1 == 0).count();
        assert!(empty >= 1, "seed {seed}: an empty log file, the store's fence\n{}", c.met());
        let began = crate::clock::now();
        c.guest(2, "INSERT INTO t VALUES (3)", "third").await.unwrap();
        let calls = c.guest_faults(2).trips(began);
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest")), "seed {seed}: the write after it read the store's manifests\n{}", met(&calls));
        let all = c.guest(3, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2, 3], "seed {seed}: the rows\n{}", c.met());
    }
}

/// The number of the newest object under `dir` (`lake/catalog/wal/<n>.sst`, `lake/catalog/manifest/<n>.manifest`): 0 for none.
async fn newest_under(c: &Cluster, dir: &str) -> u64 {
    c.bucket().paths(dir).await.iter().filter_map(|p| p.rsplit('/').next()?.split('.').next()?.parse::<u64>().ok()).max().unwrap_or(0)
}

/// One-off writers fold the log into the store now and then: none reads the store until the log has 255 files (many of them by texts of
/// INSERTs, each its own commit and file), the one whose file is the 256th (the log's `FOLD`) opens it, and the one after that reads none of its
/// manifests, though the collector took the older files: the log ends with a commit. Every row is there once.
#[tokio::test(start_paused = true)]
async fn one_off_writers_fold_the_log_now_and_then() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        for g in 1..=3 {
            c.guest_faults(g).far(TRIP); // (its calls listed: `Faults::trips`)
        }
        let began = crate::clock::now();
        let mut rows = 0i64;
        while newest_under(&c, "lake/catalog/wal/").await < 200 {
            let text: String = (0..20).map(|_| { rows += 1; format!("INSERT INTO t VALUES ({rows}); ") }).collect();
            c.guest(1, &text, &format!("twenty rows, up to {rows}")).await.unwrap_or_else(|e| panic!("seed {seed}: row {rows}: {e:#}"));
        }
        while newest_under(&c, "lake/catalog/wal/").await < 255 {
            rows += 1;
            c.guest(1, &format!("INSERT INTO t VALUES ({rows})"), &format!("row {rows}")).await.unwrap_or_else(|e| panic!("seed {seed}: row {rows}: {e:#}\n{}", c.met()));
        }
        let manifests_before = newest_under(&c, "lake/catalog/manifest/").await;
        let read_manifests: Vec<String> = (1..=3).flat_map(|g| c.guest_faults(g).trips(began)).filter(|t| t.contains("lake/catalog/manifest")).collect();
        assert!(read_manifests.is_empty(), "seed {seed}: a guest read the store before the fold\n{}", read_manifests.join("\n"));
        tokio::time::sleep(Duration::from_secs(90)).await; // (past the collector's minute)
        rows += 1;
        c.guest(2, &format!("INSERT INTO t VALUES ({rows})"), "the one that crosses the fold").await.unwrap_or_else(|e| panic!("seed {seed}: row {rows}: {e:#}\n{}", c.met()));
        let manifests = newest_under(&c, "lake/catalog/manifest/").await;
        assert!(manifests > manifests_before, "seed {seed}: the store opened whole: its newest manifest is {manifests}, {manifests_before} before\n{}", c.met());
        rows += 1;
        let began = crate::clock::now();
        c.guest(3, &format!("INSERT INTO t VALUES ({rows})"), "the one after it").await.unwrap_or_else(|e| panic!("seed {seed}: row {rows}: {e:#}\n{}", c.met()));
        let calls = c.guest_faults(3).trips(began);
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest")), "seed {seed}: the write after the fold read the store's manifests\n{}", calls.join("\n"));
        let want: Vec<i64> = (1..=rows).collect();
        let all = c.guest(1, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), want, "seed {seed}: a guest's read\n{}", c.met());
        c.start(0).await.unwrap();
        let all = c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap();
        assert_eq!(ids_of(&all), want, "seed {seed}: a node's read\n{}", c.met());
        println!("seed {seed}: {rows} one-off inserts: the newest manifest {manifests_before} -> {manifests}");
    }
}

/// A leader on the log that wrote its snapshot, and then opened the store since a node follows it, leaves a log that ends with a commit, not with the
/// store's empty fence, though no commit came since: the next one-off INSERT opens no store.
#[tokio::test(start_paused = true)]
async fn a_leader_that_opened_its_store_for_a_follower_leaves_a_commit_at_the_logs_end() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.start(0).await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        tokio::time::sleep(Duration::from_secs(70)).await; // (the snapshot of that commit)
        c.start(1).await.unwrap();
        c.until("the follower hears its leader", Duration::from_secs(30), || async { c.known(1).await == 2 }).await.unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await; // (the store opened)
        for m in [1, 0] {
            c.stop(m);
            c.until("it stopped", Duration::from_secs(60), || async { !c.up(m) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
        }
        let mut log = c.bucket().sizes("lake/catalog/wal/").await;
        log.sort();
        assert!(log.iter().filter(|e| e.1 == 0).count() >= 2, "seed {seed}: the store was opened again: {log:?}");
        assert!(log.last().unwrap().1 > 0, "seed {seed}: the log ends with a fence: {log:?}");
        c.guest_faults(1).far(TRIP);
        let began = crate::clock::now();
        c.guest(1, "INSERT INTO t VALUES (2)", "after them").await.unwrap();
        let calls = c.guest_faults(1).trips(began);
        assert!(!calls.iter().any(|t| t.contains("lake/catalog/manifest")), "seed {seed}: the write after them read the store's manifests\n{}", calls.join("\n"));
        let all = c.guest(0, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2], "seed {seed}: the rows\n{}", c.met());
    }
}

/// A one-off writer falls asleep once it leads, as it reads the catalog, has read it, or sends its first files, and others write
/// meanwhile. It never said it left, so the next one opens the store whole, whose empty file takes the number the sleeper
/// writes next: also once everything before is folded and collected, its commit is refused when it wakes, and its
/// statement runs again. A CHECKPOINT, which opens the store whole itself, is refused the same way. Each row is there once.
#[tokio::test(start_paused = true)]
async fn a_one_off_writer_that_slept_through_others_writes_its_row_once() {
    let cases = [("INSERT INTO t VALUES (1)", vec![1, 2, 3, 4]), ("CHECKPOINT", vec![2, 3, 4])];
    for (seed, (slept_in, rows), trips) in seeds().into_iter().flat_map(|s| cases.iter().flat_map(move |case| dealt(s, 5, 0..5).map(move |trips| (s, case.clone(), trips)))) {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        let sleeper = c.guest_faults(1);
        sleeper.far(TRIP); // (its calls listed: `Faults::trips`)
        let began = crate::clock::now();
        let others = async {
            c.until("the first leads", Duration::from_secs(20), || async { sleeper.trips(began).iter().any(|t| t.contains("cluster/left/")) }).await?;
            tokio::time::sleep(TRIP * trips).await; // (so much further on: each of its next steps in turn)
            sleeper.freeze();
            c.guest(2, "INSERT INTO t VALUES (2)", "two").await?;
            c.guest(3, "INSERT INTO t VALUES (3)", "three").await?;
            tokio::time::sleep(Duration::from_secs(90)).await; // (past the collector's minute)
            c.guest(2, "CHECKPOINT", "folded").await?;
            c.guest(3, "INSERT INTO t VALUES (4)", "four").await?;
            sleeper.thaw();
            anyhow::Ok(())
        };
        let (slept, others) = tokio::join!(c.guest(1, slept_in, "one"), others);
        others.unwrap_or_else(|e| panic!("seed {seed}, {trips} trips on: the others: {e:#}"));
        slept.unwrap_or_else(|e| panic!("seed {seed}, {trips} trips on: the sleeper: {e:#}"));
        let left: Vec<String> = c.bucket().sizes("lake/catalog/wal/").await.into_iter().map(|(at, size)| format!("{at} {size}")).collect();
        let all = c.guest(2, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), rows, "seed {seed}, {trips} trips on: {slept_in}: each row once\n{}\n{}", left.join("\n"), c.met());
        c.start(0).await.unwrap();
        assert_eq!(ids_of(&c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap()), rows, "seed {seed}: {slept_in}: a node's read\n{}", c.met());
    }
}

/// `sql` asked of member `m` as a client asks it, with one job for all its asks (so a write sent again runs once, as `guest`
/// sends its statements). A refusal with 57P03 (the node is starting again, or the lake was led since its look) and no answer
/// are asked again 100 ms later, for at most 30 s on the sim's clock. Its answer, as JSON. (`sql` shows no SQLSTATE: `ask_with` does.)
async fn asked(c: &Cluster, m: usize, sql: &str) -> serde_json::Value {
    let path = format!("/sql?job={}", uuid::Uuid::new_v4().simple());
    let end = crate::clock::now() + Duration::from_secs(30);
    loop {
        let why = match c.ask_with(m, "POST", &path, &[], sql.as_bytes().to_vec()).await {
            Ok((200..=299, _, body)) => return serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
            Ok((_, Some(code), _)) if code == "57P03" => code,
            Ok((status, code, body)) => panic!("seed {}: member {m} refused {sql} with {status} {code:?}: {}\n{}", c.seed, String::from_utf8_lossy(&body), c.met()),
            Err(e) => format!("{e:#}"),
        };
        if crate::clock::now() >= end {
            panic!("seed {}: member {m} gave no answer to {sql} in 30 s ({why})\n{}", c.seed, c.met());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The calls among `calls` (`Faults::trips` lines) that write: a put, a create or a delete.
fn writing(calls: &[String]) -> Vec<&String> {
    calls.iter().filter(|t| t.split_once("ms  ").is_some_and(|(_, call)| ["Put ", "Create ", "Delete "].iter().any(|kind| call.starts_with(kind)))).collect()
}

/// A program that opens a lake nobody leads, and reads it, takes no term (ADR-105): from its start on, each call it makes is a
/// Get, a Head or a List, and none is a Put, a Create or a Delete. Its read answers the row a guest wrote. A guest's later
/// write and read see both rows.
#[tokio::test(start_paused = true)]
async fn a_program_that_opens_a_lake_and_reads_takes_no_term() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.owned();
        c.faults(0).far(TRIP); // (each call listed: `Faults::trips`)
        let began = crate::clock::now();
        c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: the start: {e:#}\n{}", c.met()));
        let read = c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap_or_else(|e| panic!("seed {seed}: the read: {e:#}\n{}", c.met()));
        let to_answer = c.faults(0).trips(began).len();
        assert_eq!(ids_of(&read), vec![1], "seed {seed}: the read\n{}", c.met());
        tokio::time::sleep(Duration::from_secs(4).saturating_sub(began.elapsed())).await;
        // (as a client's connection closes: it says that its session is over)
        let ended = c.ask(0, "DELETE", "/sessions/one", vec![]).await.unwrap_or_else(|e| panic!("seed {seed}: the session's end: {e:#}\n{}", c.met()));
        assert_eq!(ended.0, 200, "seed {seed}: the session's end\n{}", c.met());
        c.stop(0);
        c.until("member 0 ends", Duration::from_secs(40), || async { !c.up(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let calls = c.faults(0).trips(began);
        let writes = writing(&calls);
        assert!(writes.is_empty(), "seed {seed}: writes from the start on: {writes:?}\n{}\n{}", calls.join("\n"), c.met());
        println!("seed {seed}: a program's start and read: {to_answer} bucket calls to the read's answer, {} in all", calls.len());
        c.guest(2, "INSERT INTO t VALUES (2)", "two").await.unwrap();
        let all = c.guest(3, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2], "seed {seed}: a guest's read\n{}", c.met());
    }
}

/// As `a_program_that_opens_a_lake_and_reads_takes_no_term`, and the program writes: its first write goes out as one file of the
/// log, with no term (ADR-105). Its second write claims the term: after it there is one write to `cluster/term/`. The program
/// then stops, and a guest reads every row.
#[tokio::test(start_paused = true)]
async fn a_program_that_writes_one_row_takes_no_term_and_leads_at_its_second() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.owned();
        c.faults(0).far(TRIP); // (each call listed: `Faults::trips`)
        let began = crate::clock::now();
        c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: the start: {e:#}\n{}", c.met()));
        assert_eq!(ids_of(&c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap()), vec![1], "seed {seed}: the read\n{}", c.met());
        // (nobody else writes, so nothing is asked again: a read beside the write takes the write's file for the node's own)
        let (wrote, read) = tokio::join!(c.sql(0, "INSERT INTO t VALUES (2)"), c.sql(0, "SELECT id FROM t WHERE id < 2"));
        wrote.unwrap_or_else(|e| panic!("seed {seed}: the first write: {e:#}\n{}", c.met()));
        assert_eq!(ids_of(&read.unwrap_or_else(|e| panic!("seed {seed}: the read beside it: {e:#}\n{}", c.met()))), vec![1], "seed {seed}\n{}", c.met());
        let calls = c.faults(0).trips(began);
        let met = |calls: &[String]| format!("{}\n{}", calls.join("\n"), c.met());
        assert!(writes_to(&calls, "cluster/term/").is_empty(), "seed {seed}: a term written at the first write\n{}", met(&calls));
        assert_eq!(writes_to(&calls, "lake/catalog/wal/").len(), 1, "seed {seed}: the log's files written at the first write\n{}", met(&calls));
        assert!(began.elapsed() < Duration::from_secs(4), "seed {seed}: the second write came at {:?}, after 4 s\n{}", began.elapsed(), c.met());
        c.sql(0, "INSERT INTO t VALUES (3)").await.unwrap_or_else(|e| panic!("seed {seed}: the second write: {e:#}\n{}", c.met()));
        let calls = c.faults(0).trips(began);
        assert_eq!(writes_to(&calls, "cluster/term/").len(), 1, "seed {seed}: the writes to cluster/term/ after the second write\n{}", met(&calls));
        assert_eq!(ids_of(&c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap()), vec![1, 2, 3], "seed {seed}: the read after the second write\n{}", c.met());
        c.stop(0);
        c.until("member 0 ends", Duration::from_secs(40), || async { !c.up(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let all = c.guest(2, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2, 3], "seed {seed}: a guest's read after the stop\n{}", c.met());
    }
}

/// As `a_program_that_writes_one_row_takes_no_term_and_leads_at_its_second`, and the bucket's answer to the first write's file is lost: the
/// file is there, and nobody has heard. It is the program's own all the same: the reads beside the write and after it are answered, the
/// write is told that it landed (never 57P03, on which a client sends it again: its row would be there twice), and the second write claims
/// the term.
#[tokio::test(start_paused = true)]
async fn a_program_whose_first_writes_answer_is_lost_knows_its_own_file() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.owned();
        c.faults(0).far(TRIP);
        c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: the start: {e:#}\n{}", c.met()));
        c.faults(0).lose_answer(".sst"); // (the log's next file)
        let done = std::cell::Cell::new(false);
        let write = async {
            let told = c.ask_with(0, "POST", "/sql", &[], b"INSERT INTO t VALUES (2)".to_vec()).await;
            done.set(true);
            told
        };
        let reads = async {
            while !done.get() {
                c.sql(0, "SELECT count(*) AS n FROM t").await.unwrap_or_else(|e| panic!("seed {seed}: a read beside the write: {e:#}\n{}", c.met()));
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let (told, ()) = tokio::join!(write, reads);
        let (status, code, said) = told.unwrap_or_else(|e| panic!("seed {seed}: the write: {e:#}\n{}", c.met()));
        assert_eq!((status, code), (200, None), "seed {seed}: the write: {}\n{}", String::from_utf8_lossy(&said), c.met());
        assert!(!c.faults(0).losing(), "seed {seed}: no answer was lost\n{}", c.met());
        assert_eq!(ids_of(&c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap()), vec![1, 2], "seed {seed}: the read after the write\n{}", c.met());
        c.sql(0, "INSERT INTO t VALUES (3)").await.unwrap_or_else(|e| panic!("seed {seed}: the second write: {e:#}\n{}", c.met()));
        assert_eq!(ids_of(&c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap()), vec![1, 2, 3], "seed {seed}: the read after the second write\n{}", c.met());
        c.stop(0);
        c.until("member 0 ends", Duration::from_secs(40), || async { !c.up(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(ids_of(&c.guest(2, "SELECT id FROM t ORDER BY id", "read").await.unwrap()), vec![1, 2, 3], "seed {seed}: a guest's read\n{}", c.met());
    }
}

/// As `a_program_whose_first_writes_answer_is_lost_knows_its_own_file`, and what fails is the look beside the write: the bucket refuses to say
/// what comes after the log's last file, then takes the write's. The write is in, so it is told so, and no error that a client sends it again on.
#[tokio::test(start_paused = true)]
async fn a_program_whose_look_fails_beside_a_write_that_lands_says_it_landed() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.owned();
        c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: the start: {e:#}\n{}", c.met()));
        assert_eq!(ids_of(&c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap()), vec![1], "seed {seed}: the first read\n{}", c.met());
        c.faults(0).set(Op::Get, Odds { fail: 1.0, ..Default::default() });
        let (status, code, said) = c.ask_with(0, "POST", "/sql", &[], b"INSERT INTO t VALUES (2)".to_vec()).await.unwrap();
        c.faults(0).calm();
        assert_eq!((status, code), (200, None), "seed {seed}: the write: {}\n{}", String::from_utf8_lossy(&said), c.met());
        assert_eq!(ids_of(&c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap()), vec![1, 2], "seed {seed}: the read after the write\n{}", c.met());
        // (a read has nothing of its own in the log to go by: it says that it can't look)
        c.faults(0).set(Op::Get, Odds { fail: 1.0, ..Default::default() });
        let (status, code, _) = c.ask_with(0, "POST", "/sql", &[], b"SELECT id FROM t".to_vec()).await.unwrap();
        c.faults(0).calm();
        assert!((status, code.as_deref()) == (503, Some("08006")) || status == 200, "seed {seed}: the read: {status} {code:?}\n{}", c.met());
    }
}

/// A node stopped while the bucket answers nothing, with a file of its log on the way and the claim of its late start waiting for that file,
/// ends all the same: each wait of a stop has its bound.
#[tokio::test(start_paused = true)]
async fn a_program_stopped_while_its_claim_waits_for_the_bucket_ends() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.owned();
        c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: the start: {e:#}\n{}", c.met()));
        c.faults(0).freeze();
        let write = async {
            let _ = c.ask_with(0, "POST", "/sql", &[], b"INSERT INTO t VALUES (1)".to_vec()).await;
        };
        let stop = async {
            tokio::time::sleep(Duration::from_secs(8)).await; // (it claims five seconds after its start)
            c.stop(0);
            c.until("member 0 ends", Duration::from_secs(120), || async { !c.up(0) }).await
        };
        tokio::select! {
            ended = stop => { ended.unwrap_or_else(|e| panic!("seed {seed}: {e}")); }
            () = async { write.await; std::future::pending().await } => {}
        }
    }
}

/// A program that opens a lake nobody leads leads five seconds after its start, with nothing asked of it: seven seconds on,
/// one write to `cluster/term/` is there (ADR-105). And a statement that needs a leader, sent first thing, is answered only once
/// the term is claimed: a `CREATE TABLE` in the first second is answered with that write already there.
#[tokio::test(start_paused = true)]
async fn a_program_leads_after_five_seconds_and_what_needs_a_leader_leads_first() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.owned();
        c.faults(0).far(TRIP); // (each call listed: `Faults::trips`)
        let began = crate::clock::now();
        c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: the start: {e:#}\n{}", c.met()));
        assert!(ids_of(&asked(&c, 0, "SELECT id FROM t ORDER BY id").await).is_empty(), "seed {seed}: the read\n{}", c.met());
        tokio::time::sleep(Duration::from_secs(7).saturating_sub(began.elapsed())).await;
        let calls = c.faults(0).trips(began);
        assert_eq!(writes_to(&calls, "cluster/term/").len(), 1, "seed {seed}: the writes to cluster/term/ seven seconds on\n{}\n{}", calls.join("\n"), c.met());

        let c2 = Cluster::new(seed, 1);
        c2.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c2.owned();
        c2.faults(0).far(TRIP);
        let began = crate::clock::now();
        c2.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: the second cluster's start: {e:#}\n{}", c2.met()));
        let sent = began.elapsed();
        asked(&c2, 0, "CREATE TABLE u (id BIGINT)").await;
        let calls = c2.faults(0).trips(began);
        assert!(!writes_to(&calls, "cluster/term/").is_empty(), "seed {seed}: CREATE TABLE answered with no write to cluster/term/ before it\n{}\n{}", calls.join("\n"), c2.met());
        println!("seed {seed}: CREATE TABLE sent {sent:?} after the start, answered {:?} after it", began.elapsed());
    }
}

/// A program that starts on a lake nobody leads, and reads what others wrote, reads all of their rows (ADR-105). A guest writes
/// while the program only has its look, and the program's read is asked again until it answers: each read has every row, once.
#[tokio::test(start_paused = true)]
async fn a_program_that_reads_after_others_wrote_reads_their_rows() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
        c.owned();
        c.faults(0).far(TRIP); // (each call listed: `Faults::trips`)
        c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: the start: {e:#}\n{}", c.met()));
        assert_eq!(ids_of(&asked(&c, 0, "SELECT id FROM t ORDER BY id").await), vec![1], "seed {seed}: the first read\n{}", c.met());
        c.guest(1, "INSERT INTO t VALUES (2)", "two").await.unwrap(); // (it takes no term: the lake is nobody's)
        assert_eq!(ids_of(&asked(&c, 0, "SELECT id FROM t ORDER BY id").await), vec![1, 2], "seed {seed}: the read after guest 1's row\n{}", c.met());
        c.guest(2, "INSERT INTO t VALUES (3)", "three").await.unwrap();
        assert_eq!(ids_of(&asked(&c, 0, "SELECT id FROM t ORDER BY id").await), vec![1, 2, 3], "seed {seed}: the read after guest 2's row\n{}", c.met());
        asked(&c, 0, "INSERT INTO t VALUES (4)").await;
        let all = c.guest(3, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2, 3, 4], "seed {seed}: a guest's read after the program's row\n{}", c.met());
    }
}

/// A program that sleeps as it starts on a lake left whole, then wakes, reads what others wrote and folded meanwhile (ADR-105).
/// It freezes after so many round trips past its first read of the `left` marks. While it sleeps, guest 2 writes and guest 3 does
/// 45 s later, when the program's look is too old to believe, or 100 s later, after a CHECKPOINT that lets the log's older files go.
/// The program's read and a guest's read both have the three rows, each once.
#[tokio::test(start_paused = true)]
async fn a_program_that_slept_reads_what_others_wrote_and_folded() {
    for seed in seeds() {
        for slept in [45u64, 100] {
            for trips in dealt(seed, 7, 0..7u32) {
                let c = Cluster::new(seed, 1);
                c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
                c.guest(1, "INSERT INTO t VALUES (1)", "one").await.unwrap();
                c.owned();
                let sleeper = c.faults(0);
                sleeper.far(TRIP); // (its calls listed: `Faults::trips`)
                let began = crate::clock::now();
                let sleeping = async {
                    c.until("member 0 reads the lake's left marks", Duration::from_secs(20), || async { sleeper.trips(began).iter().any(|t| t.contains("cluster/left/")) }).await?;
                    tokio::time::sleep(TRIP * trips).await; // (so much further on: each of its next steps in turn)
                    sleeper.freeze();
                    let done = async {
                        c.guest(2, "INSERT INTO t VALUES (2)", "two").await?;
                        tokio::time::sleep(Duration::from_secs(slept)).await;
                        if slept == 100 {
                            c.guest(3, "CHECKPOINT", "folded").await?; // (past the collector's minute: the file of row 2 is gone)
                        }
                        c.guest(3, "INSERT INTO t VALUES (3)", "three").await?;
                        anyhow::Ok(())
                    }
                    .await;
                    sleeper.thaw(); // (thawed whatever the others met, so that the start can end)
                    done
                };
                let (started, others) = tokio::join!(c.start(0), sleeping);
                others.unwrap_or_else(|e| panic!("seed {seed}, {slept} s, {trips} trips on: the others: {e:#}\n{}", c.met()));
                if let Err(why) = started {
                    // (the start failed: the lake was led meanwhile. Started again once, as a new process)
                    println!("seed {seed}, {slept} s, {trips} trips on: member 0 started again: {why:#}");
                    c.kill(0);
                    c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}, {slept} s, {trips} trips on: the start again: {e:#}\n{}", c.met()));
                }
                let member = asked(&c, 0, "SELECT id FROM t ORDER BY id").await;
                assert_eq!(ids_of(&member), vec![1, 2, 3], "seed {seed}, {slept} s, {trips} trips on: the program's read\n{}", c.met());
                let all = c.guest(4, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
                assert_eq!(ids_of(&all), vec![1, 2, 3], "seed {seed}, {slept} s, {trips} trips on: a guest's read\n{}", c.met());
            }
        }
    }
}

/// Three programs that start at once on a lake nobody leads, and then write at the same moment, twice: every row is in a read
/// on each of them exactly once, and exactly one of them leads (ADR-105).
#[tokio::test(start_paused = true)]
async fn three_nodes_that_start_at_once_over_a_lake_left_whole_each_write_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        let (a, b, d) = tokio::join!(c.start(0), c.start(1), c.start(2));
        for (m, started) in [a, b, d].into_iter().enumerate() {
            started.unwrap_or_else(|e| panic!("seed {seed}: member {m} start: {e:#}\n{}", c.met()));
        }
        for round in 0..2i64 {
            let [one, two, three] = [1, 2, 3].map(|n| format!("INSERT INTO t VALUES ({})", round * 3 + n));
            let _ = tokio::join!(asked(&c, 0, &one), asked(&c, 1, &two), asked(&c, 2, &three));
        }
        let want: Vec<i64> = (1..=6).collect();
        for m in 0..3 {
            c.until(&format!("member {m} reads every row"), Duration::from_secs(30), || async { c.sql(m, "SELECT id FROM t ORDER BY id").await.ok().is_some_and(|a| ids_of(&a) == want) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
            let all = asked(&c, m, "SELECT id FROM t ORDER BY id").await;
            assert_eq!(ids_of(&all), want, "seed {seed}: member {m}'s read, each row once\n{}", c.met());
        }
        c.until("exactly one leader", Duration::from_secs(30), || async {
            let mut leaders = 0;
            for m in 0..3 {
                leaders += usize::from(c.role(m).await.as_deref() == Some("leader"));
            }
            leaders == 1
        })
        .await
        .unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
    }
}

/// A program that ends while another program leads leaves that one's term alone (ADR-105): the ending program never claimed a
/// term, so it writes no `left` mark for the term the other holds, and the other still answers a write after it ends.
#[tokio::test(start_paused = true)]
async fn a_program_that_ends_while_another_leads_leaves_that_ones_term() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.owned();
        c.start(0).await.unwrap_or_else(|e| panic!("seed {seed}: member 0's start: {e:#}\n{}", c.met()));
        assert!(ids_of(&asked(&c, 0, "SELECT id FROM t ORDER BY id").await).is_empty(), "seed {seed}: member 0's read\n{}", c.met());
        c.start(1).await.unwrap_or_else(|e| panic!("seed {seed}: member 1's start: {e:#}\n{}", c.met()));
        asked(&c, 1, "CREATE TABLE u (id BIGINT)").await; // (member 1 leads: its claim is the lake's newest term)
        let term = c.bucket().paths("lake/cluster/term/").await.iter().filter_map(|p| number_of(p)).max().unwrap_or_else(|| panic!("seed {seed}: no term written\n{}", c.met()));
        c.stop(0);
        c.until("member 0 ends", Duration::from_secs(40), || async { !c.up(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let left = c.bucket().sizes("lake/cluster/left/").await;
        assert!(!left.iter().any(|(p, _)| number_of(p) == Some(term)), "seed {seed}: a `left` mark for member 1's term {term}: {left:?}\n{}", c.met());
        println!("seed {seed}: `left` marks after member 0 ends: {left:?}");
        asked(&c, 1, "INSERT INTO u VALUES (1)").await;
    }
}

/// A program that leads (it makes a table) falls asleep before its first file, while a one-off writer that looked at the lake before that
/// claim takes the log's next number. A node then leads: it folds that file into the store, and its collector deletes it, so the number is free
/// again. The sleeper's file, sent as it wakes, would be below all that anybody reads: its statement runs again instead. The table and the row are both there.
#[tokio::test(start_paused = true)]
async fn a_leader_that_slept_before_its_first_file_doesnt_take_a_deleted_files_number() {
    for (seed, trips) in seeds().into_iter().flat_map(|s| dealt(s, 6, 0..6u32).map(move |trips| (s, trips))) {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        let terms = || async { c.bucket().paths("lake/cluster/term/").await.len() };
        let (before, sleeper, early) = (terms().await, c.guest_faults(1), c.guest_faults(2));
        let last = c.bucket().paths("lake/catalog/wal/").await.iter().filter_map(|p| number_of(p)).max().unwrap();
        let next = format!("lake/catalog/wal/{:020}.sst", last + 1);
        let step = Duration::from_millis(200);
        sleeper.far(step);
        early.far(Duration::from_secs(1)); // (its calls listed, and each slow enough to stop it between two: `Faults::trips`)
        let began = crate::clock::now();
        let there = || async { c.bucket().paths("lake/catalog/wal/").await.contains(&next) };
        let others = async {
            c.until("the early one asks whether the next term is free", Duration::from_secs(20), || async { early.trips(began).iter().any(|t| t.contains("cluster/term/0")) }).await?;
            early.freeze(); // (it hears that it is, and its file waits)
            c.until("the sleeper claims", Duration::from_secs(20), || async { terms().await > before }).await?;
            tokio::time::sleep(step * trips).await; // (so much further on: each of its next steps in turn)
            sleeper.freeze();
            early.far(TRIP);
            early.thaw();
            c.until("the file with the log's next number", Duration::from_secs(5), there).await?;
            c.start(0).await?;
            tokio::time::sleep(Duration::from_secs(70)).await; // (past the collector's minute)
            c.sql(0, "CHECKPOINT").await?;
            c.until("that file folded and deleted", Duration::from_secs(300), || async { !there().await }).await?;
            sleeper.thaw();
            anyhow::Ok(())
        };
        let making = async {
            c.until("the early one frozen", Duration::from_secs(20), || async { early.is_frozen() }).await?;
            tokio::time::sleep(Duration::from_secs(2)).await; // (its last answer is in: the claim comes after that look)
            c.guest(1, "CREATE TABLE s (id BIGINT)", "slept").await
        };
        let (made, wrote, others) = tokio::join!(making, c.guest(2, "INSERT INTO t VALUES (1)", "one"), others);
        others.unwrap_or_else(|e| panic!("seed {seed}, {trips} trips on: the others: {e:#}\n{}", c.met()));
        made.unwrap_or_else(|e| panic!("seed {seed}, {trips} trips on: the sleeper: {e:#}\n{}", c.met()));
        wrote.unwrap_or_else(|e| panic!("seed {seed}, {trips} trips on: the early one: {e:#}\n{}", c.met()));
        for (sql, rows) in [("SELECT id FROM t ORDER BY id", vec![1]), ("SELECT id FROM s ORDER BY id", vec![])] {
            let all = c.sql(0, sql).await.unwrap_or_else(|e| panic!("seed {seed}, {trips} trips on: {sql}: {e:#}\n{}", c.met()));
            assert_eq!(ids_of(&all), rows, "seed {seed}, {trips} trips on: {sql}\n{}", c.met());
        }
    }
}

/// Two one-off writes at the same moment, and one while a node starts: each row is in the table exactly once.
#[tokio::test(start_paused = true)]
async fn one_off_writes_at_the_same_moment_each_land_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        let (a, b) = tokio::join!(c.guest(1, "INSERT INTO t VALUES (1)", "first"), c.guest(2, "INSERT INTO t VALUES (2)", "second"));
        a.unwrap();
        b.unwrap();
        let (started, wrote) = tokio::join!(c.start(0), c.guest(1, "INSERT INTO t VALUES (3)", "third"));
        started.unwrap();
        wrote.unwrap();
        let all = c.guest(2, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), vec![1, 2, 3], "seed {seed}: each row once\n{}", c.met());
    }
}

/// The calls among `calls` (`Faults::trips` lines) that write to a path holding `part`: a put or a create.
fn writes_to<'a>(calls: &'a [String], part: &str) -> Vec<&'a String> {
    calls.iter().filter(|t| t.split_once("ms  ").is_some_and(|(_, call)| (call.starts_with("Put ") || call.starts_with("Create ")) && call.contains(part))).collect()
}

/// The log number a catalog file is named by: `{number}.sst`, or a snapshot's `…-{number}`.
fn number_of(path: &str) -> Option<u64> { path.trim_end_matches(".sst").rsplit(['/', '-']).next()?.parse().ok() }

/// The first answer `sql` gives member `m`, once it gives one within 60 s on the sim's clock: a member that starts again
/// answers nothing until it serves.
async fn first_answer(c: &Cluster, m: usize, sql: &str) -> anyhow::Result<serde_json::Value> {
    let end = crate::clock::now() + Duration::from_secs(60);
    loop {
        match c.sql(m, sql).await {
            Ok(answer) => return Ok(answer),
            Err(e) if crate::clock::now() >= end => return Err(e),
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

/// `sql` run by guest `g` with job `job`, sent again with the same job when a send gives up after its five runs: at most ten sends.
async fn sent_until_it_lands(c: &Cluster, g: usize, sql: &str, job: &str) -> anyhow::Result<serde_json::Value> {
    let mut last = anyhow::anyhow!("not sent");
    for _ in 0..10 {
        match c.guest(g, sql, job).await {
            Ok(answer) => return Ok(answer),
            Err(e) => last = e,
        }
    }
    Err(last)
}

/// A node that starts while a one-off write runs, at each of fourteen moments in turn: its first read answers the row, and
/// the row is there once. Whichever moment the write lands at, the node's first answer has the row (ADR-098, point 5).
#[tokio::test(start_paused = true)]
async fn a_leader_that_starts_beside_a_one_off_write_answers_with_its_row() {
    for seed in seeds() {
        for step in dealt(seed, 7, 0..14u32) {
            let c = Cluster::new(seed, 1);
            c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
            c.faults(0).far(TRIP);
            let later = async {
                tokio::time::sleep(TRIP / 2 * step).await;
                c.guest(1, "INSERT INTO t VALUES (1)", "one").await
            };
            let (started, wrote) = tokio::join!(c.start(0), later);
            // (a start may answer that the node had to start again: its first read then waits until it serves)
            if let Err(why) = &started {
                println!("seed {seed}, step {step}: member 0 started again: {why:#}");
            }
            wrote.unwrap_or_else(|e| panic!("seed {seed}, step {step}: the insert: {e:#}\n{}", c.met()));
            let first = first_answer(&c, 0, "SELECT id FROM t ORDER BY id").await.unwrap_or_else(|e| panic!("seed {seed}, step {step}: the first read: {e:#}\n{}", c.met()));
            assert_eq!(ids_of(&first), vec![1], "seed {seed}, step {step}: the first read\n{}", c.met());
            c.sql(0, "INSERT INTO t VALUES (2)").await.unwrap();
            let all = c.guest(2, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
            assert_eq!(ids_of(&all), vec![1, 2], "seed {seed}, step {step}: a guest's read\n{}", c.met());
        }
    }
}

/// A one-off writer that sleeps alone, once it has read the lake's `left` mark, wakes to a lake where nobody else wrote, and
/// its row is there once. It sleeps for 45, 55 or 100 s, frozen after so many round trips past its first. A started member
/// and a guest then read exactly its row, and both write and read on (ADR-098).
#[tokio::test(start_paused = true)]
async fn a_one_off_writer_that_slept_alone_writes_its_row_once() {
    for seed in seeds() {
        for slept in [45u64, 55, 100] {
            for trips in dealt(seed, 7, 0..7u32) {
                let c = Cluster::new(seed, 1);
                c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
                let sleeper = c.guest_faults(1);
                sleeper.far(TRIP); // (its calls listed: `Faults::trips`)
                let began = crate::clock::now();
                let sleeping = async {
                    c.until("the writer reads the lake's left marks", Duration::from_secs(20), || async { sleeper.trips(began).iter().any(|t| t.contains("cluster/left/")) }).await?;
                    tokio::time::sleep(TRIP * trips).await; // (so much further on: each of its next steps in turn)
                    sleeper.freeze();
                    tokio::time::sleep(Duration::from_secs(slept)).await;
                    sleeper.thaw();
                    anyhow::Ok(())
                };
                let (wrote, sleeping) = tokio::join!(c.guest(1, "INSERT INTO t VALUES (1)", "one"), sleeping);
                sleeping.unwrap_or_else(|e| panic!("seed {seed}, {slept} s, {trips} trips on: the sleeper's naps: {e:#}"));
                wrote.unwrap_or_else(|e| panic!("seed {seed}, {slept} s, {trips} trips on: the writer: {e:#}\n{}", c.met()));
                let all = c.guest(2, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
                assert_eq!(ids_of(&all), vec![1], "seed {seed}, {slept} s, {trips} trips on: the row once\n{}", c.met());
                c.guest(2, "INSERT INTO t VALUES (2)", "two").await.unwrap();
                c.start(0).await.unwrap();
                let all = c.sql(0, "SELECT id FROM t ORDER BY id").await.unwrap();
                assert_eq!(ids_of(&all), vec![1, 2], "seed {seed}, {slept} s, {trips} trips on: a started member's read\n{}", c.met());
            }
        }
    }
}

/// Writers whose machines' clocks are a minute apart, one ahead and one behind, write beside each other and beside a clock that
/// is right: each insert takes under 5 s, each row is there for a guest's read, and a member started with its right clock
/// writes one more row soon after it serves. A writer reads the bucket's clock from an answer's date, so a writer behind
/// the last one is not refused after a wait of 10 s (ADR-098).
#[tokio::test(start_paused = true)]
async fn one_off_writers_whose_clocks_are_apart_write_beside_each_other() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        c.guest_faults(1).clock_off(60_000);
        c.guest_faults(2).clock_off(-60_000);
        for round in 0..2i64 {
            for g in 1..=3usize {
                let i = round * 3 + g as i64;
                let began = crate::clock::now();
                c.guest(g, &format!("INSERT INTO t VALUES ({i})"), &format!("row {i}")).await.unwrap_or_else(|e| panic!("seed {seed}: row {i} by guest {g}: {e:#}\n{}", c.met()));
                assert!(began.elapsed() < Duration::from_secs(5), "seed {seed}: row {i} by guest {g} took {:?}\n{}", began.elapsed(), c.met());
            }
        }
        let all = c.guest(3, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), (1..=6).collect::<Vec<i64>>(), "seed {seed}: a guest's read\n{}", c.met());
        c.start(0).await.unwrap();
        let began = crate::clock::now();
        c.sql(0, "INSERT INTO t VALUES (7)").await.unwrap_or_else(|e| panic!("seed {seed}: the started member's row: {e:#}\n{}", c.met()));
        assert!(began.elapsed() < Duration::from_secs(5), "seed {seed}: the started member's row took {:?}\n{}", began.elapsed(), c.met());
        let all = c.guest(3, "SELECT id FROM t ORDER BY id", "read again").await.unwrap();
        assert_eq!(ids_of(&all), (1..=7).collect::<Vec<i64>>(), "seed {seed}: a guest's read after the started member\n{}", c.met());
    }
}

/// Thirty one-off inserts, each awaited: after each, the newest snapshot of the catalog is at most ten log files behind the
/// newest log file, so a snapshot is left now and then and no reader replays a long log. Every row is there at the end.
#[tokio::test(start_paused = true)]
async fn one_off_writes_leave_a_snapshot_now_and_then() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        let bucket = c.bucket().clone();
        for i in 1..=30i64 {
            c.guest(1, &format!("INSERT INTO t VALUES ({i})"), &format!("row {i}")).await.unwrap_or_else(|e| panic!("seed {seed}: row {i}: {e:#}\n{}", c.met()));
            let log: Vec<u64> = bucket.paths("lake/catalog/wal").await.iter().filter_map(|p| number_of(p)).collect();
            let mark = bucket.paths("lake/catalog/snapshot").await.iter().filter_map(|p| number_of(p)).max().unwrap_or(0);
            let behind = log.iter().filter(|n| **n > mark).count();
            assert!(behind <= 10, "seed {seed}: after row {i}, the newest snapshot (log {mark}) is {behind} log files behind\n{}", c.met());
        }
        let all = c.guest(2, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), (1..=30).collect::<Vec<i64>>(), "seed {seed}: a guest's read\n{}", c.met());
    }
}

/// Eight one-off writers at the same moment, one row each: a writer whose five runs all give up is sent again with the same
/// job, so each row is there once at the end.
#[tokio::test(start_paused = true)]
async fn eight_one_off_writers_at_once_each_land_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.guest(0, "CREATE TABLE t (id BIGINT)", "made").await.unwrap();
        let sent = futures::future::join_all((1..=8usize).map(|g| {
            let c = &c;
            async move { sent_until_it_lands(c, g, &format!("INSERT INTO t VALUES ({g})"), &format!("row {g}")).await }
        }))
        .await;
        for (g, answer) in sent.into_iter().enumerate() {
            answer.unwrap_or_else(|e| panic!("seed {seed}: row {} by guest {}: {e:#}\n{}", g + 1, g + 1, c.met()));
        }
        let all = c.guest(9, "SELECT id FROM t ORDER BY id", "read").await.unwrap();
        assert_eq!(ids_of(&all), (1..=8).collect::<Vec<i64>>(), "seed {seed}: each row once\n{}", c.met());
    }
}

/// A statement sent again in its transaction while its first send still waits for a lock: the holder's member is killed,
/// a waiter's UPDATE through a follower gets no answer in 30 s and its client gives up, which ends it. It may have kept its
/// rows by then, so it fails the transaction (`txn::Busy`): the same UPDATE sent again is refused (25P02), COMMIT rolls back,
/// and the row keeps its value: no write lost or doubled.
#[tokio::test(start_paused = true)]
async fn a_statement_sent_again_in_its_transaction_fails_it_and_writes_nothing() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE held (id BIGINT, v BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO held VALUES (1, 10)").await.unwrap();
        c.start(1).await.unwrap();
        c.start(2).await.unwrap();
        c.until("every member knows the three", Duration::from_secs(30), || async { c.known(1).await == 3 && c.known(2).await == 3 }).await.unwrap();
        let upd = "UPDATE held SET v = v + 1 WHERE id = 1";
        for (m, session, sql) in [(1, "holder-01", "BEGIN"), (1, "holder-01", upd)] {
            assert_eq!(c.code_in(m, session, sql).await, "ok", "seed {seed}: session {session} ran {sql:?}\n{}", c.met());
        }
        c.kill(1);
        for sql in ["SET lock_timeout = '120s'", "BEGIN"] {
            assert_eq!(c.code_in(2, "waiter-03", sql).await, "ok", "seed {seed}: the waiter ran {sql:?}\n{}", c.met());
        }
        let first = c.code_in(2, "waiter-03", upd).await;
        assert_eq!(first, "no answer", "seed {seed}: the waiter's first UPDATE, while the lock's lease lasts\n{}", c.met());
        tokio::time::sleep(Duration::from_millis(150)).await;
        let again = in_session(&c, 2, "waiter-03", upd).await;
        assert_eq!(again["code"], "25P02", "seed {seed}: the UPDATE sent again answered {again}\n{}", c.met());
        let done = in_session(&c, 2, "waiter-03", "COMMIT").await;
        assert_eq!(done["transaction"], "rollback", "seed {seed}: the waiter's COMMIT answered {done}\n{}", c.met());
        let v = c.sql(0, "SELECT v FROM held WHERE id = 1").await.unwrap();
        assert_eq!(rows(&v), vec![serde_json::json!({"v": 10})], "seed {seed}: v on member 1 after the rollback\n{}", c.met());
        println!("seed {seed}: the UPDATE sent again after 30 s with no answer was refused 25P02, COMMIT rolled back, v 10");
    }
}

/// A killed member makes no bucket call from its kill on, as a killed process makes none. Its catalog's own tasks
/// (SlateDB's), which a kill doesn't end, went on polling the bucket and flushing to it, so a write its leader hadn't put
/// yet could still land after it died. Started again, it is a new process, and its calls go as before.
#[tokio::test(start_paused = true)]
async fn a_killed_member_makes_no_bucket_call_after_its_kill() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.start(1).await.unwrap();
        c.until("the leader knows the two", Duration::from_secs(30), || async { c.known(0).await == 2 }).await.unwrap();
        c.sql(0, "CREATE TABLE t (id BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        (0..2).for_each(|m| c.faults(m).far(Duration::from_millis(1))); // (from now on each call is listed: `Faults::trips`)
        let alive = crate::clock::now();
        tokio::time::sleep(Duration::from_secs(20)).await;
        let calls: Vec<usize> = (0..2).map(|m| c.faults(m).trips(alive).len()).collect();
        assert!(calls.iter().all(|&n| n > 0), "seed {seed}: up, each member calls the bucket: {calls:?} calls in 20 s\n{}", c.met());
        let killed = crate::clock::now();
        c.kill(0);
        c.kill(1);
        tokio::time::sleep(Duration::from_secs(60)).await;
        for m in 0..2 {
            let after = c.faults(m).trips(killed);
            assert!(after.is_empty(), "seed {seed}: member {} called the bucket after its kill:\n{}\n{}", m + 1, after.join("\n"), c.met());
        }
        let again = crate::clock::now();
        c.start(0).await.unwrap();
        let rows_back = c.until("member 1, started again, reads the row", Duration::from_secs(120), || async {
            c.sql(0, "SELECT id FROM t").await.is_ok_and(|a| rows(&a) == vec![serde_json::json!({"id": 1})])
        })
        .await;
        assert!(rows_back.is_ok(), "seed {seed}: member 1 started again: {rows_back:?}\n{}", c.met());
        let restarted = c.faults(0).trips(again).len();
        assert!(restarted > 0, "seed {seed}: member 1 started again calls the bucket\n{}", c.met());
        println!("seed {seed}: up, the members made {calls:?} bucket calls in 20 s; killed, none in 60 s; member 1 started again made {restarted} and read its row");
    }
}

/// A takeover under a steady load replays little of the catalog's log, and reads each of its files in one call. The
/// leader checkpoints its catalog a second after the last once 32 commits wait (`Catalog::checkpoint_due`), not only
/// every five seconds, so a new leader replays a second or two of commits' WAL files, not up to five; and it reads each
/// file whole (`kv::slate::WholeWal`), where SlateDB read it in five calls one after another. On the sim with the
/// bucket 50 ms away and about 20 commits a second, a takeover took 7.7 to 9.8 s (11-30), now 6.0 to 7.2 s.
#[tokio::test(start_paused = true)]
async fn a_takeover_under_a_steady_load_replays_little_of_the_catalogs_log() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        (0..2).for_each(|m| c.faults(m).far(Duration::from_millis(50))); // (each call is listed too: `Faults::trips`)
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE events (producer TEXT, seq BIGINT)").await.unwrap();
        c.start(1).await.unwrap();
        c.until("the follower hears its leader", Duration::from_secs(30), || async { c.known(1).await == 2 }).await.unwrap();
        // (a steady load: one small commit after another, then the kill in the middle of it)
        let (began, mut n) = (crate::clock::now(), 0);
        while began.elapsed() < Duration::from_millis(8_000 + seed % 5 * 700) {
            c.sql(0, &format!("INSERT INTO events VALUES ('a', {n})")).await.unwrap();
            n += 1;
        }
        let killed = crate::clock::now();
        let flushes = c.faults(0).trips(began).iter().filter(|t| t.contains("Put lake/catalog/compacted/")).count(); // (each a level-0 file)
        c.kill(0);
        let led = c.until("the follower leads", Duration::from_secs(120), || async { c.role(1).await.as_deref() == Some("leader") }).await;
        let trips = c.faults(1).trips(killed);
        let mut reads: std::collections::BTreeMap<&str, usize> = Default::default();
        for t in &trips {
            if let Some(wal) = t.split_once("Get lake/catalog/wal/").map(|(_, f)| f) {
                *reads.entry(wal).or_default() += 1;
            }
        }
        let most = reads.values().max().copied().unwrap_or(0);
        let met = || format!("{}\n{}", trips.join("\n"), c.met());
        assert!(led.is_ok(), "seed {seed}: the follower leads: {led:?}\n{}", met());
        let secs = killed.duration_since(began).as_secs_f64();
        assert!(flushes as f64 >= (secs / 3.5).floor(), "seed {seed}: the leader flushed its catalog {flushes} times in {secs:.1} s of {n} commits: a flush a few seconds at most under a load\n{}", met());
        assert!(most <= 2, "seed {seed}: a WAL file the new leader read {most} times: once in looking for the log's end, once in its replay, at most\n{}", met());
        println!("seed {seed}: {n} commits in {secs:.1} s, {flushes} catalog flushes; killed, the follower led {:.1} s on, reading {} WAL files in {} calls", led.unwrap().as_secs_f64(), reads.len(), reads.values().sum::<usize>());
    }
}

/// A steady load of small writes costs the bucket few writes besides its log's: the catalog is flushed by its log's files, which the
/// commits made during one PUT share, not by its commits (`Catalog::checkpoint_due`: each second before, from 32 commits a second),
/// and a round's few rows are folded into one file, not one a node (`tier::FOLD_EACH`).
#[tokio::test(start_paused = true)]
async fn a_steady_load_of_small_writes_costs_the_bucket_few_writes() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.set_setting("PONDRA_ACK", "auto"); // (`pondra serve`'s own: from three nodes on, copies acknowledge)
        c.set_setting("PONDRA_REPLICAS", "2");
        c.set_start(|s| s.tier_secs = 10.0);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE events (writer BIGINT, seq BIGINT)").await.unwrap();
        for m in 1..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader knows the three", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap();
        (0..3).for_each(|m| c.faults(m).far(Duration::from_millis(200))); // (from now on each call is listed: `Faults::trips`)
        tokio::time::sleep(Duration::from_secs(5)).await; // (the followers counted by then: their copies acknowledge, `Catalog::set_members`)
        let (began, load) = (crate::clock::now(), Duration::from_secs(40));
        let writer = |w: usize| {
            let c = &c;
            async move {
                let mut n = 0;
                while began.elapsed() < load {
                    c.sql(w % 3, &format!("INSERT INTO events VALUES ({w}, {n})")).await.unwrap();
                    n += 1;
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }
                n
            }
        };
        let commits: usize = futures::future::join_all((0..6).map(writer)).await.iter().sum();
        let trips: Vec<String> = (0..3).flat_map(|m| c.faults(m).trips(began)).collect();
        let puts = |what: &str| trips.iter().filter(|t| ["Put", "Create"].iter().any(|call| t.contains(&format!("{call} lake/{what}")))).count();
        let (log, flushes, files) = (puts("catalog/wal/"), puts("catalog/compacted/"), puts("data/events/"));
        println!("seed {seed}: {commits} commits in {load:?}: {log} log files, {flushes} catalog files, {files} of the table's");
        assert!(commits as u64 > 32 * load.as_secs(), "seed {seed}: {commits} commits: fewer than would have flushed the catalog each second");
        assert!((20..=60).contains(&log), "seed {seed}: {log} files of the catalog's log in {load:?}: about one a second\n{}", trips.join("\n"));
        assert!((1..=14).contains(&flushes), "seed {seed}: {flushes} catalog files in {load:?}: one in five seconds, and their merges\n{}", trips.join("\n"));
        assert!((1..=5).contains(&files), "seed {seed}: {files} files of the table in {load:?}: one a round\n{}", trips.join("\n"));
    }
}

/// What waits for the bucket has its log written at once, not at the log's next second (`Kv::hurry`): a write whose followers
/// died a moment ago, still counted, and one whose session asked for durable acks. Each a PUT away or two, 200 ms each: the one
/// under way, and its own.
#[tokio::test(start_paused = true)]
async fn a_write_that_waits_for_the_bucket_has_its_log_written_at_once() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.set_setting("PONDRA_ACK", "auto");
        c.set_setting("PONDRA_REPLICAS", "2");
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (id BIGINT)").await.unwrap();
        for m in 1..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader knows the three", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap();
        c.faults(0).far(Duration::from_millis(200));
        tokio::time::sleep(Duration::from_secs(5)).await; // (the followers counted by then, `Catalog::set_members`)
        let took = |sql: &'static str| {
            let c = &c;
            async move {
                let asked = crate::clock::now();
                c.sql(0, sql).await.unwrap();
                asked.elapsed()
            }
        };
        let held = took("INSERT INTO t VALUES (1)").await;
        assert!(held < Duration::from_millis(100), "seed {seed}: {held:?}: acknowledged by its followers' copies, before the bucket could");
        (1..3).for_each(|m| c.kill(m));
        for sql in ["INSERT INTO t VALUES (2)", "INSERT INTO t VALUES (3)", "INSERT INTO t VALUES (4)"] {
            let alone = took(sql).await;
            assert!((Duration::from_millis(200)..Duration::from_millis(600)).contains(&alone), "seed {seed}: {sql}: {alone:?} with no follower left to hold it");
        }
        assert_eq!(count(&c, 0, "t").await, Some(4), "seed {seed}");
    }
}

/// A REVOKE on the leader ends a stream its follower serves, with the commit that revokes (step 6 piece 4): the follower's
/// rights version moves as it applies the leader's frame, which wakes the stream (`rights::follow_until`). On the sim's
/// clock no poll's second passes; before, the stream asked once a second.
#[tokio::test(start_paused = true)]
async fn a_revoke_on_the_leader_ends_a_followers_stream_with_its_commit() {
    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    let signed = |user: &str| vec![("authorization".to_string(), format!("Basic {}", B64.encode(format!("{user}:{user}-password-1"))))];
    let (boss, ann) = (signed("boss"), signed("ann"));
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "CREATE USER boss PASSWORD 'boss-password-1' SUPERUSER").await.unwrap(); // (the lake signs its users in from now on)
        let run = |m: usize, sql: &str| c.ask_with(m, "POST", "/sql", &boss, sql.as_bytes().to_vec());
        for sql in ["CREATE USER ann PASSWORD 'ann-password-1'", "GRANT SELECT ON t TO ann"] {
            assert_eq!(run(0, sql).await.unwrap().0, 200, "seed {seed}: {sql}");
        }
        c.start(1).await.unwrap();
        let reads = || async { c.ask_with(1, "POST", "/sql", &ann, b"SELECT count(*) AS n FROM t".to_vec()).await.is_ok_and(|(s, ..)| s == 200) };
        c.until("the follower signs ann in, with her grant", Duration::from_secs(30), reads).await.unwrap();
        let watch = c.ask_with(1, "GET", "/watch/t", &ann, vec![]);
        let revoke = async {
            tokio::time::sleep(Duration::from_secs(2)).await; // (the stream is open)
            assert_eq!(run(0, "REVOKE SELECT ON t FROM ann").await.unwrap().0, 200, "seed {seed}");
            crate::clock::now()
        };
        let (watched, revoked) = futures::join!(watch, revoke);
        let after = crate::clock::now() - revoked;
        assert_eq!(watched.map(|(s, ..)| s).ok(), Some(200), "seed {seed}: the stream was served, then ended");
        assert!(after < Duration::from_millis(500), "seed {seed}: the follower's stream ended {after:?} after the REVOKE on the leader");
    }
}

/// Rows sent to a row door (`/append`, `/insert`) that break a constraint are refused in the words SQL's INSERT is
/// (`rights::Scope::told`): past the constraint's name only for one who may read what it says, whether the node that took the
/// rows found it (a CHECK) or its leader did (a UNIQUE), sent to the leader or to a follower.
#[tokio::test(start_paused = true)]
async fn a_row_doors_refusal_names_no_column_its_sender_may_not_read() {
    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    let signed = |user: &str| vec![("authorization".to_string(), format!("Basic {}", B64.encode(format!("{user}:{user}-password-1"))))];
    let (boss, ann) = (signed("boss"), signed("ann"));
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (a BIGINT, hush BIGINT, CONSTRAINT capped CHECK (hush < 900), CONSTRAINT once UNIQUE (hush))").await.unwrap();
        c.sql(0, "CREATE TABLE bulk (a BIGINT, hush BIGINT, CONSTRAINT capped CHECK (hush < 900))").await.unwrap();
        c.sql(0, "CREATE USER boss PASSWORD 'boss-password-1' SUPERUSER").await.unwrap(); // (the lake signs its users in from now on)
        for sql in ["CREATE USER ann PASSWORD 'ann-password-1'", "GRANT INSERT ON t TO ann", "GRANT INSERT ON bulk TO ann", "INSERT INTO t VALUES (1, 5)", "GRANT SELECT (a) ON t TO ann"] {
            assert_eq!(c.ask_with(0, "POST", "/sql", &boss, sql.as_bytes().to_vec()).await.unwrap().0, 200, "seed {seed}: {sql}");
        }
        c.start(1).await.unwrap();
        let reads = || async { c.ask_with(1, "POST", "/sql", &ann, b"SELECT a FROM t".to_vec()).await.is_ok_and(|(s, ..)| s == 200) };
        c.until("the follower signs ann in, with her grants", Duration::from_secs(30), reads).await.unwrap();
        for m in 0..2 {
            for (path, body, code, said) in [
                ("/append/t".to_string(), r#"{"a": 2, "hush": 999}"#, "23514", "\"capped\""),
                ("/append/t".to_string(), r#"{"a": 2, "hush": 5}"#, "23505", "\"once\""),
                (format!("/insert/bulk?job=j{m}"), "SELECT 2 AS a, 999 AS hush", "23514", "\"capped\""),
            ] {
                for (who, all) in [(&ann, false), (&boss, true)] {
                    let (_, its_code, words) = c.ask_with(m, "POST", &path, who, body.as_bytes().to_vec()).await.unwrap();
                    let words = String::from_utf8_lossy(&words).to_string();
                    assert!(its_code.as_deref() == Some(code) && words.contains(said) && words.contains("hush") == all, "seed {seed}: {path} {body} on {m}, whole: {all}: {its_code:?} {words}");
                }
            }
        }
    }
}

/// A rolling upgrade (step 11, plan versions): one member of three says another release. A query worth spreading
/// spreads over the two that say the same one, never the third, which would plan it apart; it is counted
/// (`pondra_spread_fewer_total{reason="release"}`), and answers as it does here alone.
#[tokio::test(start_paused = true)]
async fn a_query_spreads_only_over_the_members_that_run_its_release() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.faults(2).say_release("0.0.1-older");
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        dealt_t(&c, seed).await;
        let q = "SELECT v, count(*) AS n, sum(k) AS s FROM t GROUP BY v ORDER BY v";
        let here = c.sql(0, q).await.unwrap();
        let (status, spread) = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&spread));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}: the spread answer");
        let on = || async {
            let a = c.sql(0, "SELECT nodes FROM pondra.history WHERE statement LIKE '%GROUP BY v%' AND statement NOT LIKE '%pondra.history%' AND nodes IS NOT NULL").await.ok()?;
            rows(&a).first()?["nodes"].as_i64()
        };
        c.until("the spread query's history", Duration::from_secs(30), || async { on().await.is_some() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(on().await, Some(2), "seed {seed}: it spread over the two members of its release");
        let (_, metrics) = c.ask(0, "GET", "/metrics", vec![]).await.unwrap();
        let metrics = String::from_utf8_lossy(&metrics).to_string();
        let fewer = metrics.lines().find(|l| l.starts_with("pondra_spread_fewer_total") && l.contains("reason=\"release\"")).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok());
        assert_eq!(fewer, Some(1.0), "seed {seed}: the member left out is counted\n{metrics}");
        // (a follower knows the others' releases from its leader's answer: it spreads over the same two)
        let (status, spread) = c.ask(1, "POST", "/sql?spread=1", format!("{q} -- from a follower").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&spread));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}: the follower's spread answer");
        let from = || async {
            let a = c.sql(0, "SELECT nodes FROM pondra.history WHERE statement LIKE '%from a follower%' AND statement NOT LIKE '%pondra.history%' AND nodes IS NOT NULL").await.ok()?;
            rows(&a).first()?["nodes"].as_i64()
        };
        c.until("the follower's query's history", Duration::from_secs(30), || async { from().await.is_some() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(from().await, Some(2), "seed {seed}: the follower spread it over the two members of its release");
        println!("seed {seed}: spread over the 2 members of its release from the leader and a follower, the third left out and counted");
    }
}

/// How many members a member's `/stats` says offer Python (`offers`: each one's facts, by their words).
async fn offering(c: &Cluster, m: usize) -> Option<usize> {
    let stats = c.stats(m).await?;
    Some(stats["offers"].as_object()?.values().filter(|o| o.as_array().is_some_and(|o| o.iter().any(|w| w == "python"))).count())
}

/// `pondra_spread_queries_total` on member `m`'s `/metrics`: a statement that is refused before any work leaves it as it was.
async fn spread_queries(c: &Cluster, m: usize) -> Option<f64> {
    let (_, body) = c.ask(m, "GET", "/metrics", vec![]).await.ok()?;
    String::from_utf8_lossy(&body).lines().find(|l| l.starts_with("pondra_spread_queries_total ")).and_then(|l| l.rsplit(' ').next()?.parse().ok())
}

/// A statement that calls a Python function (`CREATE FUNCTION … LANGUAGE python`) spreads only over the members that offer
/// Python (`needs`, `spmd::Over::of`): member 1 says it (`say_reported`) and the others don't. Where its coordinator lacks
/// it, the statement is refused by name, 0A000, before any work, as where no member offers it; from member 1, it keeps
/// member 1 alone, which EXPLAIN says. A statement that calls no such function spreads over all three, as before. Placement is
/// checked by EXPLAIN: no Python runs in the sim.
#[tokio::test(start_paused = true)]
async fn a_statement_calling_a_python_function_spreads_only_over_the_members_that_offer_python() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.faults(1).say_reported(&[crate::needs::Need::Python]);
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        dealt_t(&c, seed).await;
        c.sql(0, "CREATE FUNCTION f(x bigint) RETURNS bigint LANGUAGE python AS 'return x'").await.unwrap();
        // (the leader and a follower each hear that one member offers Python, and no other one)
        for m in [0, 2] {
            c.until(&format!("member {m} hears what member 1 offers"), Duration::from_secs(30), || async { offering(&c, m).await == Some(1) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let q = "SELECT v, count(*) AS n, sum(f(k)) AS s FROM t GROUP BY v ORDER BY v";
        let placed = |answer: &[u8]| -> String {
            let answer: serde_json::Value = serde_json::from_slice(answer).unwrap_or_else(|e| panic!("seed {seed}: {e}: {}", String::from_utf8_lossy(answer)));
            rows(&answer).iter().find(|r| r["plan_type"] == "where").map(|r| r["plan"].as_str().unwrap_or_default().to_string()).unwrap_or_default()
        };
        // (a member without Python, the leader or a follower: refused by name, and nothing spread)
        for m in [0, 2] {
            let before = spread_queries(&c, m).await;
            let (status, code, body) = c.ask_with(m, "POST", "/sql?spread=1", &[], format!("{q} -- refused from {m}").into_bytes()).await.unwrap();
            let body = String::from_utf8_lossy(&body).to_string();
            assert_eq!(code.as_deref(), Some("0A000"), "seed {seed}: member {m} answered {status}: {body}");
            assert!(body.contains("the Python function f needs Python, which this node doesn't have: it was started without --python"), "seed {seed}: member {m}: {body}");
            assert_eq!(spread_queries(&c, m).await, before, "seed {seed}: member {m} spread nothing");
        }
        // (the member that offers it keeps itself alone: no other member offers what it needs, so it runs here)
        let (status, answer) = c.ask(1, "POST", "/sql?spread=1", format!("EXPLAIN {q}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        let place = placed(&answer);
        assert!(place.starts_with("here: no other live member offers what it needs"), "seed {seed}: {place}");
        // (a statement that calls no such function spreads over all three, as it did before)
        let plain = "SELECT v, count(*) AS n, sum(k) AS s FROM t GROUP BY v ORDER BY v";
        let (status, answer) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN {plain}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        let place = placed(&answer);
        assert!(place.starts_with("spread over 3 nodes"), "seed {seed}: {place}");
        // (a cluster where no member offers Python: refused by name, the one where none does)
        let none = Cluster::new(seed, 3);
        for m in 0..3 {
            none.start(m).await.unwrap();
        }
        none.until("the leader hears both its members", Duration::from_secs(30), || async { none.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        none.sql(0, "CREATE FUNCTION f(x bigint) RETURNS bigint LANGUAGE python AS 'return x'").await.unwrap();
        let (status, code, body) = none.ask_with(0, "POST", "/sql?spread=1", &[], format!("{q} -- none offers it").into_bytes()).await.unwrap();
        let body = String::from_utf8_lossy(&body).to_string();
        assert_eq!(code.as_deref(), Some("0A000"), "seed {seed}: answered {status}: {body}");
        assert!(body.contains("the Python function f needs Python, which none of this lake's live members has: start one with it (--python <python>, or --python auto)"), "seed {seed}: {body}");
        println!("seed {seed}: a Python function's statement kept to the member that offers Python, refused by name where none does");
    }
}

/// A plain EXPLAIN says where its query would run, and why, after DataFusion's two plans (E1): on a cluster, `where`, then
/// `guard` or `stage n` rows. Forced, it says it spreads over the three members, and its run does; `?spread=0` and a table too
/// small say they stay here, and their runs spread nothing (their history's `nodes` is NULL).
#[tokio::test(start_paused = true)]
async fn a_plain_explain_says_where_its_query_would_run_and_its_run_agrees() {
    for seed in seeds() {
        let c = three(seed).await;
        dealt_t(&c, seed).await;
        let q = "SELECT count(*) AS n, sum(k) AS s FROM t WHERE v < 5";
        let said = |answer: &[u8]| -> Vec<(String, String)> {
            let answer: serde_json::Value = serde_json::from_slice(answer).unwrap_or_else(|e| panic!("seed {seed}: {e}: {}", String::from_utf8_lossy(answer)));
            rows(&answer).iter().map(|r| (r["plan_type"].as_str().unwrap().to_string(), r["plan"].as_str().unwrap().to_string())).collect()
        };
        // (forced: where it would spread, the stages of a gather, and its run spreads over the three)
        let (status, answer) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN {q}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        let shown = said(&answer);
        let types: Vec<&str> = shown.iter().map(|r| r.0.as_str()).collect();
        assert_eq!(types[..2], ["logical_plan", "physical_plan"], "seed {seed}: {shown:#?}");
        let place = |name: &str| shown.iter().find(|r| r.0 == name).map(|r| r.1.clone()).unwrap_or_else(|| panic!("seed {seed}: no {name} row: {shown:#?}"));
        assert!(place("where").starts_with("spread over 3 nodes: ?spread=1"), "seed {seed}: {shown:#?}");
        let stage1 = place("stage 1");
        assert!(stage1.contains("each of 3 members") && stage1.contains("rows to: the coordinator (here)"), "seed {seed}: {stage1}");
        let (status, ran) = c.ask(0, "POST", "/sql?spread=1", format!("{q} -- e1 forced").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&ran));
        let on = || async {
            let a = c.sql(0, "SELECT nodes FROM pondra.history WHERE statement LIKE '%e1 forced%' AND statement NOT LIKE '%pondra.history%' AND nodes IS NOT NULL").await.ok()?;
            rows(&a).first()?["nodes"].as_i64()
        };
        c.until("the forced query's history", Duration::from_secs(30), || async { on().await.is_some() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(on().await, Some(3), "seed {seed}: its run spread over the three, as EXPLAIN said");
        // (`?spread=0`, and a table too small: each says where it stays, and its run spreads nothing)
        for (path, tag, stays) in [("/sql?spread=0", "e1 off", "here: ?spread=0"), ("/sql", "e1 small", "here: t is too small (")] {
            let (status, answer) = c.ask(0, "POST", path, format!("EXPLAIN {q}").into_bytes()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
            let shown = said(&answer);
            assert_eq!(shown.len(), 3, "seed {seed}: its where row only, after the two plans: {shown:#?}");
            assert!(shown[2].0 == "where" && shown[2].1.starts_with(stays), "seed {seed}: {shown:#?}");
            let (status, _) = c.ask(0, "POST", path, format!("{q} -- {tag}").into_bytes()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}");
            let run = || async {
                let a = c.sql(0, &format!("SELECT nodes FROM pondra.history WHERE statement LIKE '%{tag}%' AND statement NOT LIKE '%pondra.history%'")).await.ok()?;
                rows(&a).first().cloned()
            };
            c.until(&format!("{tag}: its history"), Duration::from_secs(30), || async { run().await.is_some() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            assert!(run().await.is_some_and(|r| r["nodes"].is_null()), "seed {seed}: {tag} spread nothing");
        }
    }
}

/// EXPLAIN ANALYZE of a spread join (step 11.2): it runs spread, as the join alone does, and answers the coordinator's
/// finish ("Plan with Metrics"), then what each member's part of each step ran, steps in order, members in order, each
/// exchange with its rows, bytes and wait per sender. The bytes every step read, summed over its senders and members,
/// are what the members counted in (`pondra_shuffle_received_bytes_total`), to its display's rounding.
#[tokio::test(start_paused = true)]
async fn explain_analyze_of_a_spread_join_shows_what_each_members_steps_ran() {
    for seed in seeds() {
        let c = three(seed).await;
        dealt_t(&c, seed).await;
        let received = || async {
            let mut sum = 0.0;
            for m in 0..3 {
                let (_, metrics) = c.ask(m, "GET", "/metrics", vec![]).await.unwrap();
                sum += String::from_utf8_lossy(&metrics).lines().find(|l| l.starts_with("pondra_shuffle_received_bytes_total")).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok()).unwrap_or(0.0);
            }
            sum
        };
        let before = received().await;
        let q = "SELECT a.v, count(*) AS n, sum(b.k) AS s FROM t a JOIN t b ON a.k = b.k + 1 GROUP BY a.v ORDER BY a.v";
        let (status, answer) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN ANALYZE {q}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        let read = received().await - before;
        let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
        let shown: Vec<(String, String)> = rows(&answer).iter().map(|r| (r["plan_type"].as_str().unwrap().to_string(), r["plan"].as_str().unwrap().to_string())).collect();
        assert_eq!(shown[0].0, "Plan with Metrics", "seed {seed}: the coordinator's finish first: {shown:#?}");
        let parts: Vec<(usize, usize)> = shown[1..].iter().map(|(t, _)| {
            let (step, member) = t.strip_prefix("step ").and_then(|t| t.split_once(", member ")).unwrap_or_else(|| panic!("seed {seed}: {t}"));
            (step.parse().unwrap(), member.parse().unwrap())
        }).collect();
        let steps = parts.iter().map(|(s, _)| s + 1).max().unwrap_or(0);
        assert!(steps >= 2, "seed {seed}: a join shuffles, then its finish: {parts:?}");
        assert_eq!(parts, (0..steps).flat_map(|s| (0..3).map(move |m| (s, m))).collect::<Vec<_>>(), "seed {seed}: every step of every member, in order");
        assert!(shown[1..].iter().any(|(_, plan)| plan.contains("ExchangeExec: exchange=0, hash, from=[0, 1, 2]")), "seed {seed}: {shown:#?}");
        // (a count as EXPLAIN ANALYZE shows it: `1234` or `12.34 K`)
        let counted = |v: &str| -> f64 {
            let v = v.trim();
            [(" K", 1e3), (" M", 1e6), (" B", 1e9)].iter().find_map(|(unit, by)| v.strip_suffix(unit).map(|n| n.parse::<f64>().unwrap() * by)).unwrap_or_else(|| v.parse().unwrap())
        };
        let bytes: f64 = shown[1..].iter().flat_map(|(_, plan)| plan.split("bytes_from_").skip(1).map(|m| counted(m.split_once('=').unwrap().1.split([',', ']']).next().unwrap()))).sum();
        assert!(read > 0.0 && (bytes - read).abs() <= read * 0.005, "seed {seed}: the steps read {bytes} bytes by their plans, the members counted {read}");
        println!("seed {seed}: EXPLAIN ANALYZE spread over 3 members, {steps} steps, {bytes} bytes read by their exchanges (the members counted {read})");
    }
}

/// A join within a shuffled job's step filters that step's scans by its build side's keys, as on one node (`StepFilters`):
/// the sales of four files, each a range of items, met by the few items of one file's range in the step that reads them,
/// read only that file — and answer as one node does. (Planned whole, a join's filter is off: it could reach a scan of an
/// earlier step; TPC-DS q37 at SF10, 12-01, read all of inventory on every member.)
#[tokio::test(start_paused = true)]
async fn a_join_in_a_spread_step_prunes_the_scans_below_it_as_on_one_node() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE sales (item BIGINT, store BIGINT, qty BIGINT)").await.unwrap();
        c.sql(0, "CREATE TABLE item (id BIGINT, color VARCHAR)").await.unwrap();
        for i in 0..4 {
            c.sql(0, &format!("INSERT INTO sales SELECT i, i % 13, i % 5 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each, a range of items each)
        }
        c.sql(0, "INSERT INTO item SELECT i, CASE WHEN i IN (17, 230, 911) THEN 'red' ELSE 'blue' END FROM generate_series(0, 3999) AS s(i)").await.unwrap();
        for m in 1..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "sales").await == Some(4000) && count(&c, m, "item").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let q = "SELECT s.store, count(*) AS n, sum(s.qty) AS q FROM sales s JOIN item i ON s.item = i.id WHERE i.color = 'red' GROUP BY s.store ORDER BY s.store";
        let one = c.ask(0, "POST", "/sql?spread=0", q.as_bytes().to_vec()).await.unwrap();
        let spread = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
        assert_eq!((one.0, spread.0), (200, 200), "seed {seed}: {}", String::from_utf8_lossy(&spread.1));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread.1).unwrap(), serde_json::from_slice::<serde_json::Value>(&one.1).unwrap(), "seed {seed}");
        let (status, answer) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN ANALYZE {q}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
        let steps: Vec<String> = rows(&answer).iter().filter(|r| r["plan_type"].as_str().is_some_and(|t| t.starts_with("step "))).map(|r| r["plan"].as_str().unwrap().to_string()).collect();
        assert!(steps.iter().any(|p| p.contains("ExchangeExec")), "seed {seed}: a shuffled job: {steps:#?}");
        let scans: Vec<&str> = steps.iter().flat_map(|p| p.lines()).filter(|l| l.contains("DataSourceExec") && l.contains("/sales/")).collect();
        assert!(!scans.is_empty() && scans.iter().all(|l| l.contains("DynamicFilter [")), "seed {seed}: the join's filter on every scan of sales: {scans:#?}");
        // (a count as EXPLAIN ANALYZE shows it: `1234` or `1.23 K`)
        let counted = |l: &str| -> f64 {
            let v = l.split("output_rows=").nth(1).and_then(|v| v.split([',', ']']).next()).unwrap_or_else(|| panic!("seed {seed}: no rows counted: {l}")).trim();
            [(" K", 1e3), (" M", 1e6)].iter().find_map(|(unit, by)| v.strip_suffix(unit).map(|n| n.parse::<f64>().unwrap() * by)).unwrap_or_else(|| v.parse().unwrap())
        };
        let read: f64 = scans.iter().map(|l| counted(l)).sum();
        assert!(read <= 1000.0, "seed {seed}: the file of the red items' range, not all four: {read} rows read");
        println!("seed {seed}: a join in a spread step filtered its scans of sales: {read} of 4000 rows read");
    }
}

/// A spread query's member keeps its job a while after its last step ran there (for a step run again or a stand-in), and
/// with it the plan its scans' loads wait on. Those loads go when the member's last step has run, not when the job is
/// forgotten 30 s to a minute later: run twice, the join leaves every member holding its share of the table's files hot
/// well before its sweep, as the coordinator does (on GCP, a query run again within the minute read its share from its
/// files on every member but the coordinator).
#[tokio::test(start_paused = true)]
async fn a_spread_querys_members_hold_their_share_hot_once_their_steps_ran() {
    for seed in seeds() {
        let c = three(seed).await;
        dealt_t(&c, seed).await;
        let hot = |m: usize| {
            let c = &c;
            async move {
                let (_, metrics) = c.ask(m, "GET", "/metrics", vec![]).await.unwrap();
                String::from_utf8_lossy(&metrics).lines().find(|l| l.starts_with("pondra_hot_bytes ")).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok()).unwrap_or(0.0)
            }
        };
        let q = "SELECT a.v, count(*) AS n, sum(b.k) AS s FROM t a JOIN t b ON a.k = b.k + 1 GROUP BY a.v ORDER BY a.v";
        for _ in 0..2 {
            let (status, answer) = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        }
        // (well inside the 30 s a job done is kept: only its last step having run lets the loads go)
        c.until("every member holds its share hot", Duration::from_secs(10), || async {
            let mut all = true;
            for m in 0..3 {
                all &= hot(m).await > 0.0;
            }
            all
        }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// A spread query's scalar subquery is planned with it and kept apart from its plan (`spmd::hoist`), and the loads its scans
/// start go with the plan's when the member's last step has run (`spmd::loads_go`): run twice, a subquery over a table the
/// rest of the query doesn't read leaves every member holding its share of that table hot too, well before the job is
/// forgotten (TPC-DS q14's `avg_sales` left its members reading every sales table from files, run after run).
#[tokio::test(start_paused = true)]
async fn a_spread_querys_subquery_leaves_its_share_hot_on_every_member_too() {
    for seed in seeds() {
        let c = three(seed).await;
        for t in ["t", "u"] {
            c.sql(0, &format!("CREATE TABLE {t} (k BIGINT, v BIGINT)")).await.unwrap();
            for i in 0..4 {
                c.sql(0, &format!("INSERT INTO {t} SELECT i, i % 7 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
                c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each: something to deal out)
            }
            for m in 1..3 {
                c.until(&format!("member {m} sees {t}'s rows"), Duration::from_secs(30), || async { count(&c, m, t).await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            }
        }
        let hot = |m: usize| {
            let c = &c;
            async move {
                let (_, metrics) = c.ask(m, "GET", "/metrics", vec![]).await.unwrap();
                String::from_utf8_lossy(&metrics).lines().find(|l| l.starts_with("pondra_hot_bytes ")).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok()).unwrap_or(0.0)
            }
        };
        let run = |q: &'static str| {
            let c = &c;
            async move {
                for i in 0..2 {
                    // (a comment of its own each time: a second run of the same text is a remembered answer, and plans nothing)
                    let (status, answer) = c.ask(0, "POST", "/sql?spread=1", format!("{q} -- {i}").into_bytes()).await.unwrap();
                    assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
                }
            }
        };
        // (the loads run on threads of their own, which the sim's clock doesn't wait for: ten of its seconds went by in the moment
        // that a busy machine left them none, 12-26)
        let real = |all: bool| {
            if !all {
                std::thread::sleep(Duration::from_millis(20));
            }
            all
        };
        // (t's shares hot first, by the query without its subquery: what each member holds of t alone)
        run("SELECT a.v, count(*) AS n FROM t a JOIN t b ON a.k = b.k + 1 GROUP BY a.v ORDER BY a.v").await;
        c.until("every member holds its share of t hot", Duration::from_secs(10), || async {
            let mut all = true;
            for m in 0..3 {
                all &= hot(m).await > 0.0;
            }
            real(all)
        }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let mut before = vec![];
        for m in 0..3 {
            before.push(hot(m).await);
        }
        // (in HAVING, as q14's: the subquery stays one, answered by the job's first steps on every node, `spmd::hoist`)
        run("SELECT a.v, count(*) AS n FROM t a JOIN t b ON a.k = b.k + 1 GROUP BY a.v HAVING sum(a.k) > (SELECT avg(k) FROM u) ORDER BY a.v").await;
        // (well inside the 30 s a job done is kept)
        c.until("every member holds its share of u hot too", Duration::from_secs(10), || async {
            let mut all = true;
            for m in 0..3 {
                all &= hot(m).await > before[m];
            }
            real(all)
        }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// A join within a shuffled job's step checks its keys before a costly filter on its probe side, as on one node (step 11.8c:
/// `KeysBelow::in_step` and `KeysUnused` around the step's pushdown, `spmd::filtered`): the sales filter of six conditions,
/// under the member's share of sales (`ShareExec`), gets a `KeysExec` under it in the step that reads sales and joins the
/// red items of a small table, and the answer is one node's. (Planned whole, a spread query puts none: a join's keys would
/// reach rows of an earlier step.)
#[tokio::test(start_paused = true)]
async fn a_join_in_a_spread_step_checks_its_keys_before_a_costly_filter_as_on_one_node() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE sales (item BIGINT, store BIGINT, qty BIGINT)").await.unwrap();
        c.sql(0, "CREATE TABLE item (id BIGINT, color VARCHAR)").await.unwrap();
        for i in 0..4 {
            c.sql(0, &format!("INSERT INTO sales SELECT i, i % 13, i % 5 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap();
        }
        // (a small table, the join's build side: sales, under its costly filter, is the probe)
        c.sql(0, "INSERT INTO item SELECT i, CASE WHEN i IN (17, 23, 31) THEN 'red' ELSE 'blue' END FROM generate_series(0, 39) AS s(i)").await.unwrap();
        for m in 1..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "sales").await == Some(4000) && count(&c, m, "item").await == Some(40) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let q = "SELECT s.store, count(*) AS n, sum(s.qty) AS q FROM sales s JOIN item i ON s.item = i.id WHERE i.color = 'red' \
                 AND s.qty <> 4 AND s.store <> 12 AND s.item % 7 <> 5 AND s.qty + s.store <> 100 AND s.store * 2 <> 30 AND s.qty * 3 <> 7 \
                 GROUP BY s.store ORDER BY s.store";
        let one = c.ask(0, "POST", "/sql?spread=0", q.as_bytes().to_vec()).await.unwrap();
        let spread = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
        assert_eq!((one.0, spread.0), (200, 200), "seed {seed}: {}", String::from_utf8_lossy(&spread.1));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread.1).unwrap(), serde_json::from_slice::<serde_json::Value>(&one.1).unwrap(), "seed {seed}");
        let (status, answer) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN ANALYZE {q}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
        let steps: Vec<String> = rows(&answer).iter().filter(|r| r["plan_type"].as_str().is_some_and(|t| t.starts_with("step "))).map(|r| r["plan"].as_str().unwrap().to_string()).collect();
        assert!(steps.iter().any(|p| p.contains("ExchangeExec")), "seed {seed}: a shuffled job: {steps:#?}");
        let keys: Vec<&str> = steps.iter().flat_map(|p| p.lines()).filter(|l| l.contains("KeysExec")).collect();
        assert!(!keys.is_empty() && keys.iter().all(|l| l.contains("DynamicFilter")), "seed {seed}: the join's keys checked under the sales filter: {steps:#?}");
    }
}

/// A shuffle's kept buckets are a cache on each member's memory line (step 11.6), the first to give back: asked for memory
/// while a spread join runs one step after another, a member writes kept buckets to its disk before any other cache gives
/// a byte, and the join answers as it does on one node, its steps reading what was written from that disk. Whether a look
/// lands between a step and its readers depends on how the members' tasks interleave, so the test asks again once the
/// join has answered: the members that took part keep their buckets until their sweep, unread, and those give back first
/// every time.
#[tokio::test(start_paused = true)]
async fn a_spread_join_gives_its_kept_buckets_back_first_and_answers_alike() {
    use crate::ledger::{ByteLru, Charged};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
    use std::sync::{Arc, Mutex};
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        for m in 0..3 {
            c.faults(m).step_shuffles(); // (one step after another: a step's buckets wait, kept, for the next)
            c.start(m).await.unwrap();
        }
        c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        dealt_t(&c, seed).await;
        let q = "SELECT a.v, count(*) AS n, sum(b.k) AS s FROM t a JOIN t b ON a.k = b.k + 1 GROUP BY a.v ORDER BY a.v";
        let here = c.sql(0, q).await.unwrap();
        // (on each member's line, a cache charged before any shuffle's, standing for its hot columns)
        let (lines, hot): (Vec<_>, Vec<_>) = (0..3).map(|m| {
            let line = c.node(m).and_then(|n| n.line.get().cloned()).expect("a member's line");
            let hot = Arc::new(Mutex::new(ByteLru::new(1 << 20)));
            let _ = hot.lock().unwrap().put(0usize, (), 1000);
            line.charge("hot", Arc::downgrade(&(hot.clone() as Arc<dyn Charged>)));
            (line, hot)
        }).unzip();
        (0..3).for_each(|m| c.faults(m).far(Duration::from_millis(5))); // (each bucket's trip takes a while: the steps wait for them)
        let (done, covered) = (AtomicBool::new(false), AtomicUsize::new(0));
        let ask = async {
            let out = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await;
            done.store(true, Relaxed);
            out
        };
        let shuffle = |m: usize| lines[m].held_by_name().into_iter().find(|(kind, _)| *kind == "shuffle").map_or(0, |(_, b)| b);
        let squeeze = async {
            while !done.load(Relaxed) {
                for m in 0..3 {
                    let (before, hot_before) = (shuffle(m), hot[m].held());
                    if before == 0 {
                        continue;
                    }
                    lines[m].give_back(1);
                    if shuffle(m) < before {
                        assert_eq!(hot[m].held(), hot_before, "seed {seed}: member {m}'s kept buckets covered the ask: its other caches are untouched");
                        covered.fetch_add(1, Relaxed);
                    }
                }
                // (a millisecond of the paused clock between two looks: a member's steps and its takes run meanwhile, and a
                // bucket's trip, `far`, ends. A yield instead never lets the clock move: tokio advances a paused clock only
                // when nothing is ready, and the yield is always ready, so a step waiting on a timer waited for ever: 20
                // minutes at full CPU in one container on 12-05, while CI ran it in seconds)
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let ((status, spread), ()) = futures::join!(async { ask.await.unwrap() }, squeeze);
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&spread));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}: the answer, its kept buckets written to disk meanwhile");
        let while_it_ran = covered.load(Relaxed);
        // (the coordinator let its job go with the answer; the others keep theirs for a step run again until their sweep,
        // nothing reading them once their steps and takes have let go: what they still hold in memory is written whole,
        // before a byte of anything else. A step's rows may still be held a moment after its last bytes reached the
        // coordinator, and a bucket read now keeps its rows (`Spill::put_down`), so the line gives the ask to its other
        // caches: a look at that moment failed on CI once (12-13, #1680). A tenth of a second of the paused clock lets
        // every task that holds them run to its end first: tokio advances it only once nothing else is ready. Nearly
        // always: one look after it still found a bucket read (12-17's night, seed 202612171570: one seed of the five
        // nights' 10,000, and not replayed). So a look that finds one read, and gives that part of the ask to the other
        // caches as it must, is made again a hundredth of a second later, the hot cache filled again, until one finds
        // them all unread; a second of the paused clock with a reader still holding them would be a leak, and fails)
        tokio::time::sleep(Duration::from_millis(100)).await;
        for m in 1..3 {
            for look in 1.. {
                let (kept, hot_before) = (shuffle(m), hot[m].held());
                if kept == 0 {
                    break; // (all of it written while the join ran, or at an earlier look)
                }
                let freed = lines[m].give_back(kept);
                if shuffle(m) == 0 {
                    assert_eq!((freed, hot[m].held()), (kept, hot_before), "seed {seed}: member {m}'s kept buckets, unread (look {look}), gave back all they held and its other caches nothing");
                    covered.fetch_add(1, Relaxed);
                    break;
                }
                assert!(look < 100, "seed {seed}: member {m}'s kept buckets still read a second after the join answered: {} of {kept} bytes kept", shuffle(m));
                let _ = hot[m].lock().unwrap().put(0usize, (), 1000);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        let mut written = 0.0;
        for m in 0..3 {
            let (_, metrics) = c.ask(m, "GET", "/metrics", vec![]).await.unwrap();
            written += String::from_utf8_lossy(&metrics).lines().find(|l| l.starts_with("pondra_shuffle_kept_written_bytes_total")).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok()).unwrap_or(0.0);
        }
        let covered = covered.load(Relaxed);
        assert!(covered > 0 && written > 0.0, "seed {seed}: kept buckets were asked back ({covered} times) and written ({written} bytes)");
        println!("seed {seed}: a spread join's kept buckets gave memory back {covered} times ({while_it_ran} while it ran), {written} bytes written, the other caches untouched; answers alike");
    }
}

/// A shuffle's pieces wait between its steps with the members that made them, which the others call for them, or in the
/// lake's store, where each member reads its own (step 11, piece 11.3: `spmd::pieces`). A spread join over three
/// members answers as it does on one either way; in the store every member wrote its pieces there, and each one is gone
/// once the query has answered.
#[tokio::test(start_paused = true)]
async fn a_spread_join_answers_alike_with_its_pieces_on_the_members_or_in_the_store() {
    for seed in seeds() {
        for in_store in [false, true] {
            let way = if in_store { "in the store" } else { "on the members" };
            let c = Cluster::new(seed, 3);
            for m in 0..3 {
                if in_store {
                    c.faults(m).keep_pieces_in_store();
                }
                c.start(m).await.unwrap();
            }
            c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
            c.sql(0, "CREATE TABLE t (k BIGINT, v BIGINT)").await.unwrap();
            for i in 0..4 {
                c.sql(0, &format!("INSERT INTO t SELECT i, i % 7 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
                c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each: something to deal out)
            }
            for m in 1..3 {
                c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
            }
            let q = "SELECT a.v, count(*) AS n, sum(b.k) AS s FROM t a JOIN t b ON a.k = b.k + 1 GROUP BY a.v ORDER BY a.v";
            let here = c.sql(0, q).await.unwrap();
            let asked = crate::clock::now();
            (0..3).for_each(|m| c.faults(m).far(Duration::from_millis(1))); // (from now on each bucket call is listed: `Faults::trips`)
            let (status, spread) = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}, {way}: {}", String::from_utf8_lossy(&spread));
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}, {way}: the spread answer");
            let calls: Vec<String> = (0..3).flat_map(|m| c.faults(m).trips(asked)).collect();
            let paths = |op: &str| calls.iter().filter_map(|t| t.split_once(&format!("{op} lake/.shuffle/")).map(|(_, p)| p.to_string())).collect::<std::collections::BTreeSet<_>>();
            let (written, deleted) = (paths("Put"), paths("Delete"));
            let on = || async {
                let a = c.sql(0, "SELECT nodes FROM pondra.history WHERE statement LIKE '%JOIN t b%' AND statement NOT LIKE '%pondra.history%' AND nodes IS NOT NULL").await.ok()?;
                rows(&a).first()?["nodes"].as_i64()
            };
            c.until("the spread query's history", Duration::from_secs(30), || async { on().await.is_some() }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
            assert_eq!(on().await, Some(3), "seed {seed}, {way}: it spread over the three members");
            match in_store {
                // (each member's for each member, by exchange: nine at least)
                true => assert!(written.len() >= 9 && deleted == written, "seed {seed}, {way}: {} pieces written, {} of them deleted:\n{}", written.len(), deleted.intersection(&written).count(), calls.join("\n")),
                false => assert!(written.is_empty(), "seed {seed}, {way}: no piece goes to the store: {written:?}"),
            }
            println!("seed {seed}: a spread join over 3 members answered as on one with its pieces {way} ({} objects written and deleted)", written.len());
        }
    }
}

/// A shuffle's steps run at once on every member, each step's takes waiting for the pieces of the step below (step 11,
/// piece 11.4b: `spmd::Shuffle::streamed`), or one after another (`Faults::step_shuffles`). Over three members, a query
/// of two exchanges and one with a scalar subquery answer as on one either way, and the coordinator's trace of their
/// steps says they overlapped only when they ran at once (member 2's calls are slow, so its step 0 ends late). Then a
/// member killed as its first step has kept its pieces: the query still answers as on one. At once or one after
/// another, a live member stood in for it (`spmd::stand_in`, step 11.5), and the run was never given up whole
/// (`pondra_shuffle_reruns_total`).
#[tokio::test(start_paused = true)]
async fn a_spread_query_answers_alike_with_its_steps_at_once_or_one_after_another_and_through_a_kill() {
    use super::faults::Op;
    for seed in seeds() {
        for stepped in [false, true] {
            let way = if stepped { "one step after another" } else { "all steps at once" };
            let c = Cluster::new(seed, 3);
            for m in 0..3 {
                if stepped {
                    c.faults(m).step_shuffles();
                }
                c.start(m).await.unwrap();
            }
            c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
            c.sql(0, "CREATE TABLE t (k BIGINT, v BIGINT)").await.unwrap();
            for i in 0..4 {
                c.sql(0, &format!("INSERT INTO t SELECT i, i % 7 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
                c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each: something to deal out)
            }
            for m in 1..3 {
                c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
            }
            let reruns = || async {
                let (_, metrics) = c.ask(0, "GET", "/metrics", vec![]).await.unwrap();
                let metrics = String::from_utf8_lossy(&metrics).to_string();
                let of = |r: &str| metrics.lines().find(|l| l.starts_with("pondra_shuffle_reruns_total") && l.contains(&format!("reason=\"{r}\""))).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok());
                (of("failed"), of("out_of_room"))
            };
            let steps_rerun = || async {
                let (_, metrics) = c.ask(0, "GET", "/metrics", vec![]).await.unwrap();
                let metrics = String::from_utf8_lossy(&metrics).to_string();
                let of = |r: &str| metrics.lines().find(|l| l.starts_with("pondra_shuffle_steps_rerun_total") && l.contains(&format!("reason=\"{r}\""))).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok());
                (of("lost"), of("failed"))
            };
            let history = |mark: String, column: &'static str| {
                let c = &c;
                async move {
                    let sql = format!("SELECT {column} FROM pondra.history WHERE statement LIKE '%-- {mark}' AND statement NOT LIKE '%pondra.history%' AND nodes IS NOT NULL");
                    let a = c.sql(0, &sql).await.ok()?;
                    rows(&a).first().map(|r| r[column].clone())
                }
            };
            let queries = [
                "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM t GROUP BY 1) GROUP BY 1 ORDER BY 1",
                "SELECT v, count(*) AS n, sum(k) AS s FROM t WHERE k > (SELECT avg(k) FROM t) GROUP BY v ORDER BY v",
            ];
            c.faults(2).set(Op::Call, Odds { fail: 0.0, lost: 0.0, slow: Duration::from_millis(200) }); // (its step 0 ends late)
            for (i, q) in queries.iter().enumerate() {
                let here = c.sql(0, q).await.unwrap();
                let (status, spread) = c.ask(0, "POST", "/sql?spread=1", format!("{q} -- q{i}").into_bytes()).await.unwrap();
                assert_eq!(status, 200, "seed {seed}, {way}: {}", String::from_utf8_lossy(&spread));
                assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}, {way}: query {i}'s spread answer");
                c.until("the spread query's history", Duration::from_secs(30), || async { history(format!("q{i}"), "trace").await.is_some_and(|t| t.is_string()) }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
                let trace = history(format!("q{i}"), "trace").await.unwrap();
                let spans: Vec<serde_json::Value> = serde_json::from_str(trace.as_str().unwrap()).unwrap();
                let of = |what: &str| spans.iter().filter(|s| s["what"] == what).map(|s| (s["at"].as_f64().unwrap(), s["at"].as_f64().unwrap() + s["ms"].as_f64().unwrap())).collect::<Vec<_>>();
                let (first, second) = (of("step 0"), of("step 1"));
                assert!(first.len() == 3 && second.len() == 3, "seed {seed}, {way}: query {i} shuffled over three members: {trace}");
                let began = second.iter().map(|s| s.0).fold(f64::INFINITY, f64::min);
                let ended = first.iter().map(|s| s.1).fold(f64::NEG_INFINITY, f64::max);
                assert_eq!(began + 0.001 < ended, !stepped, "seed {seed}, {way}: query {i}'s step 1 began at {began} ms, its step 0 ended at {ended} ms: {trace}");
                // What comes before its first step, on the coordinator: its slices, then its plan.
                let (slices, plan) = (of("the slices"), of("the plan"));
                let (Some(slices), Some(plan)) = (slices.last(), plan.last()) else { panic!("seed {seed}, {way}: query {i}'s slices and plan are in its trace: {trace}") };
                let first_began = first.iter().map(|s| s.0).fold(f64::INFINITY, f64::min);
                assert!(slices.1 <= plan.0 + 0.001 && plan.1 <= first_began + 0.001, "seed {seed}, {way}: query {i}'s slices, then its plan, then its first step: {trace}");
                // Asked again, it shuffles without the plan that looked for a gather first (`guard::shuffles`).
                let (status, again) = c.ask(0, "POST", "/sql?spread=1", format!("{q} -- q{i}again").into_bytes()).await.unwrap();
                assert_eq!(status, 200, "seed {seed}, {way}: {}", String::from_utf8_lossy(&again));
                assert_eq!(serde_json::from_slice::<serde_json::Value>(&again).unwrap(), here, "seed {seed}, {way}: query {i}'s spread answer, again");
                c.until("the query's history, again", Duration::from_secs(30), || async { history(format!("q{i}again"), "trace").await.is_some_and(|t| t.is_string()) }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
                let again = history(format!("q{i}again"), "trace").await.unwrap();
                let again = again.as_str().unwrap();
                assert!(again.contains("\"the plan\"") && !again.contains("a gather's plan"), "seed {seed}, {way}: query {i} again: {again}");
                println!("seed {seed}, {way}: query {i} answered as on one node; step 1 began at {began:.1} ms, step 0 ended at {ended:.1} ms");
            }
            assert_eq!(reruns().await, (Some(0.0), Some(0.0)), "seed {seed}, {way}: no shuffle was run again");
            // Member 2 killed as its first step has kept its pieces: the others may be taking them, or waiting for them.
            c.faults(2).stop_at("after_shuffle_put", 1.0);
            let q = queries[0];
            let here = c.sql(0, q).await.unwrap();
            let (status, spread) = c.ask(0, "POST", "/sql?spread=1", format!("{q} -- killed").into_bytes()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}, {way}: {}", String::from_utf8_lossy(&spread));
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}, {way}: the answer through the kill");
            assert!(!c.up(2), "seed {seed}, {way}: member 2 was killed at its point, and the query answered over the two left");
            let (failed, room) = reruns().await;
            assert_eq!((failed, room), (Some(0.0), Some(0.0)), "seed {seed}, {way}: never given up whole: a live member stood in for the one gone");
            assert_eq!(steps_rerun().await.0, Some(if stepped { 1.0 } else { 3.0 }), "seed {seed}, {way}: the gone member's steps that ran again on the member standing in for it: one after another, the step it died in; at once, all three, as they all ran when it died");
            println!("seed {seed}, {way}: a member killed mid-query, the query answered as on one node over the two left");
        }
    }
}

/// A member frozen mid-shuffle (SIGSTOP, a long pause, a network that drops without a reset) fails no call: a shuffle
/// over it waited as long as it was frozen (Google Cloud, 11-30). Now a member that answers no `/healthz` twice in a row
/// is given up for its steps and its pieces (`spmd::while_answers`, step 11.5d) and stood in for (11.5a/b): frozen as its
/// first step has put its pieces, the query answers as on one node long before it thaws, its part run again by a live one.
#[tokio::test(start_paused = true)]
async fn a_member_frozen_mid_shuffle_is_stood_in_for_before_it_thaws() {
    const FROZEN: Duration = Duration::from_secs(120);
    for seed in seeds() {
        let c = three(seed).await;
        dealt_t(&c, seed).await;
        let q = "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM t GROUP BY 1) GROUP BY 1 ORDER BY 1";
        let here = c.sql(0, q).await.unwrap();
        c.faults(2).freeze_at("after_shuffle_put");
        let thaw = async {
            let _ = c.until("member 2 freezes", Duration::from_secs(30), || async { c.faults(2).is_frozen() }).await;
            tokio::time::sleep(FROZEN).await;
            c.faults(2).thaw();
        };
        let ask = async {
            let began = crate::clock::Instant::now();
            let asked = c.ask(0, "POST", "/sql?spread=1", format!("{q} -- through a freeze").into_bytes()).await;
            (asked, began.elapsed(), c.faults(2).is_frozen())
        };
        let ((), (asked, took, still)) = tokio::join!(thaw, ask);
        let (status, spread) = asked.unwrap_or_else(|e| panic!("seed {seed}: no answer after {took:?}: {e}"));
        assert_eq!(status, 200, "seed {seed}: after {took:?}: {}", String::from_utf8_lossy(&spread));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}: the answer through the freeze");
        assert!(still, "seed {seed}: answered while member 2 was still frozen ({took:?} in)");
        let (_, metrics) = c.ask(0, "GET", "/metrics", vec![]).await.unwrap();
        let metrics = String::from_utf8_lossy(&metrics).to_string();
        let rerun: f64 = metrics.lines().filter(|l| l.starts_with("pondra_shuffle_steps_rerun_total")).filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok()).sum();
        assert!(rerun > 0.0, "seed {seed}: the frozen member's part ran again on a live one: {}", metrics.lines().filter(|l| l.contains("shuffle")).collect::<Vec<_>>().join("\n"));
        println!("seed {seed}: member 2 frozen mid-shuffle, the query answered as on one node after {took:?} ({rerun} steps run again)");
    }
}

/// A session's time zone goes with what it spreads (`spmd::Slice::zone`): every member plans its part in it, so a query, a
/// GROUP BY that shuffles and the rows an INSERT … SELECT's members write are one node's in that zone, from the leader and
/// from a follower, and what Postgres 16.15 answers (`lo` tells the zone's days from UTC's, which hold as many rows), a
/// column's own `tz::date`, `tz::text` and `date_trunc('day', tz)` too. The same texts with no session are UTC's still.
#[tokio::test(start_paused = true)]
async fn a_sessions_time_zone_goes_with_its_spread_queries_and_writes() {
    const DAY: &str = "SELECT count(*) AS n, min(k) AS lo, max(k) AS hi FROM e WHERE tz >= TIMESTAMPTZ '2024-01-02 00:00:00' AND tz < TIMESTAMPTZ '2024-01-03 00:00:00'";
    const DAYS: &str = "SELECT CAST(date_trunc('day', CAST(tz AS TIMESTAMP)) AS VARCHAR) AS day, count(*) AS n, min(k) AS lo FROM e GROUP BY 1";
    const COLUMNS: &str = "SELECT CAST(tz AS DATE) AS d, date_trunc('day', tz) AS day, count(*) AS n, min(CAST(tz AS VARCHAR)) AS lo FROM e GROUP BY 1, 2 ORDER BY 1, 2";
    let ordered = format!("{DAYS} ORDER BY 1");
    let days = |lo: [i64; 3], n: [i64; 3]| -> serde_json::Value { (0..3).map(|i| serde_json::json!({"day": format!("2024-01-0{} 00:00:00", i + 1), "n": n[i], "lo": lo[i]})).collect() };
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE e (k BIGINT, tz TIMESTAMPTZ)").await.unwrap();
        for i in 0..4 {
            c.sql(0, &format!("INSERT INTO e SELECT i, to_timestamp_seconds(1704067200 + i * 60) FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap();
        }
        c.sql(0, "CREATE TABLE by_day (day TEXT, n BIGINT, lo BIGINT)").await.unwrap();
        // (each member's lake at the format whose every node reads the zone)
        crate::format::set(&c.lake(0).unwrap(), crate::format::ZONES).await.unwrap();
        for m in 0..3 {
            let ready = || async { c.known(m).await == 3 && count(&c, m, "e").await == Some(4000) && crate::format::at_zones(&c.lake(m).unwrap().cat).await };
            c.until(&format!("member {m} sees the others, the rows and the format"), Duration::from_secs(30), ready).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        for m in 0..2 {
            let session = [("x-pondra-session".to_string(), format!("a-session-in-a-zone-{m}"))];
            let asked = |path: &'static str, sql: String, zoned: bool| {
                let headers: &[(String, String)] = if zoned { &session } else { &[] };
                let c = &c;
                async move {
                    let (status, _, body) = c.ask_with(m, "POST", path, headers, sql.clone().into_bytes()).await.unwrap_or_else(|e| panic!("seed {seed}: {sql}: {e}"));
                    assert!((200..300).contains(&status), "seed {seed}, member {m}: {sql}: {}", String::from_utf8_lossy(&body));
                    serde_json::from_slice::<serde_json::Value>(&body).unwrap_or(serde_json::Value::Null)
                }
            };
            asked("/sql", "SET TIME ZONE 'Asia/Karachi'".into(), true).await;
            for q in [DAY, ordered.as_str(), COLUMNS] {
                let plan = asked("/sql?spread=1", format!("EXPLAIN {q}"), true).await;
                let place = rows(&plan).iter().find(|r| r["plan_type"] == "where").map(|r| r["plan"].to_string()).unwrap_or_default();
                assert!(place.contains("spread over 3 nodes"), "seed {seed}, member {m}: {q}: {place}");
                let (spread, here) = (asked("/sql?spread=1", q.into(), true).await, asked("/sql?spread=0", q.into(), true).await);
                assert_eq!(spread, here, "seed {seed}, member {m}: {q}: as one node answers it in the zone");
            }
            assert_eq!(asked("/sql?spread=1", DAY.into(), true).await, serde_json::json!([{"n": 1440, "lo": 1140, "hi": 2579}]), "seed {seed}, member {m}: as Postgres");
            assert_eq!(asked("/sql?spread=1", DAY.into(), false).await, serde_json::json!([{"n": 1440, "lo": 1440, "hi": 2879}]), "seed {seed}, member {m}: UTC's, with no session");
            assert_eq!(asked("/sql?spread=1", ordered.clone(), true).await, days([0, 1140, 2580], [1140, 1440, 1420]), "seed {seed}, member {m}: as Postgres");
            let columns = serde_json::json!([
                {"d": "2024-01-01", "day": "2023-12-31T19:00:00Z", "n": 1140, "lo": "2024-01-01 05:00:00+05"},
                {"d": "2024-01-02", "day": "2024-01-01T19:00:00Z", "n": 1440, "lo": "2024-01-02 00:00:00+05"},
                {"d": "2024-01-03", "day": "2024-01-02T19:00:00Z", "n": 1420, "lo": "2024-01-03 00:00:00+05"},
            ]);
            assert_eq!(asked("/sql?spread=1", COLUMNS.into(), true).await, columns, "seed {seed}, member {m}: as Postgres");
            assert_eq!(asked("/sql?spread=1", ordered.clone(), false).await, days([0, 1440, 2880], [1440, 1440, 1120]), "seed {seed}, member {m}: UTC's, with no session");
        }
        // (an INSERT's share is each member's own work, written where it is made)
        let zoned = [("x-pondra-session".to_string(), "a-session-in-a-zone-0".to_string())];
        let shuffled = |metrics: &[u8]| String::from_utf8_lossy(metrics).lines().filter(|l| l.starts_with("pondra_shuffled_queries_total")).filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok()).sum::<f64>();
        let before = shuffled(&c.ask(0, "GET", "/metrics", vec![]).await.unwrap().1);
        let (status, _, said) = c.ask_with(0, "POST", "/sql?spread=1", &zoned, format!("INSERT INTO by_day {DAYS}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&said));
        let after = shuffled(&c.ask(0, "GET", "/metrics", vec![]).await.unwrap().1);
        assert!(after > before, "seed {seed}: the INSERT was shuffled ({before} then {after})");
        assert_eq!(c.sql(0, "SELECT day, n, lo FROM by_day ORDER BY day").await.unwrap(), days([0, 1140, 2580], [1140, 1440, 1420]), "seed {seed}: the zone's days, by every member");
        println!("seed {seed}: a session's zone went with its queries from two members and its shuffled INSERT");
    }
}

/// A change a follower sends its leader is planned in its session's time zone (`write::change_for`): a DELETE, an UPDATE, a
/// MERGE and an upsert of a session in Karachi leave the same rows from the follower as from the leader, and what Postgres
/// 16.15 leaves, a time written as text alone too. Planned in UTC, the follower's DELETE kept a row of the zone's day, and
/// each time it set was five hours late.
#[tokio::test(start_paused = true)]
async fn a_followers_changes_are_planned_in_its_sessions_time_zone() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        for m in 0..2 {
            c.start(m).await.unwrap();
        }
        for m in 0..2 {
            c.sql(0, &format!("CREATE TABLE e{m} (k BIGINT, tz TIMESTAMPTZ)")).await.unwrap();
            c.sql(0, &format!("CREATE TABLE u{m} (k BIGINT PRIMARY KEY, tz TIMESTAMPTZ)")).await.unwrap();
            c.sql(0, &format!("INSERT INTO e{m} VALUES (1, '2024-01-01 18:00:00Z'), (2, '2024-01-01 19:30:00Z'), (3, '2024-01-02 00:30:00Z'), (4, '2024-01-01 12:00:00Z')")).await.unwrap();
            c.sql(0, &format!("INSERT INTO u{m} VALUES (1, '2024-01-01 00:00:00Z')")).await.unwrap();
        }
        crate::format::set(&c.lake(0).unwrap(), crate::format::ZONES).await.unwrap(); // (whose every leader reads the zone)
        let ready = || async { c.known(0).await == 2 && count(&c, 1, "u1").await == Some(1) && crate::format::at_zones(&c.lake(1).unwrap().cat).await };
        c.until("the follower sees the rows and the format", Duration::from_secs(30), ready).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        for m in 0..2 {
            for sql in [
                "SET TIME ZONE 'Asia/Karachi'".to_string(),
                format!("DELETE FROM e{m} WHERE tz >= '2024-01-02 00:00:00'"),
                format!("UPDATE e{m} SET tz = '2024-03-01 00:00:00' WHERE k = 1"),
                format!("MERGE INTO e{m} USING (VALUES (4, '2024-05-01 00:00:00'), (6, '2024-06-01 00:00:00')) AS s (k, at) ON e{m}.k = s.k WHEN MATCHED THEN UPDATE SET tz = CAST(s.at AS TIMESTAMPTZ) WHEN NOT MATCHED THEN INSERT (k, tz) VALUES (s.k, CAST(s.at AS TIMESTAMPTZ))"),
                format!("INSERT INTO u{m} VALUES (1, '2024-07-01 00:00:00') ON CONFLICT (k) DO UPDATE SET tz = excluded.tz"),
                format!("INSERT INTO u{m} VALUES (2, TIMESTAMPTZ '2024-08-01 00:00:00') ON CONFLICT (k) DO UPDATE SET tz = excluded.tz"),
            ] {
                assert_eq!(c.code_in(m, &format!("a-session-in-a-zone-{m}"), &sql).await, "ok", "seed {seed}, member {m}: {sql}");
            }
            let held = |t: &str| format!("SELECT k, CAST(extract(epoch FROM tz) AS BIGINT) AS s FROM {t}{m} ORDER BY k");
            assert_eq!(c.sql(0, &held("e")).await.unwrap(), serde_json::json!([{"k": 1, "s": 1709233200}, {"k": 4, "s": 1714503600}, {"k": 6, "s": 1717182000}]), "seed {seed}, member {m}: as Postgres");
            assert_eq!(c.sql(0, &held("u")).await.unwrap(), serde_json::json!([{"k": 1, "s": 1719774000}, {"k": 2, "s": 1722452400}]), "seed {seed}, member {m}: as Postgres");
        }
    }
}

/// A change a follower sends its leader is planned with its session's settings that change what it writes (`set::sent`), not only
/// its time zone: where NULLs sort first, an UPDATE and an upsert from the follower take the row they take from the leader.
/// Planned by the leader's own, the follower's took the other, silently.
#[tokio::test(start_paused = true)]
async fn a_followers_changes_are_planned_with_its_sessions_settings() {
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        for m in 0..2 {
            c.start(m).await.unwrap();
        }
        c.sql(0, "CREATE TABLE g (k BIGINT, v BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO g VALUES (1, 5), (2, NULL)").await.unwrap();
        for m in 0..2 {
            c.sql(0, &format!("CREATE TABLE f{m} (k BIGINT, x BIGINT)")).await.unwrap();
            c.sql(0, &format!("CREATE TABLE u{m} (k BIGINT PRIMARY KEY, x BIGINT, email TEXT UNIQUE)")).await.unwrap();
            c.sql(0, &format!("INSERT INTO f{m} VALUES (1, 0)")).await.unwrap();
        }
        crate::format::set(&c.lake(0).unwrap(), crate::format::ZONES).await.unwrap(); // (whose every leader reads the settings)
        let ready = || async { c.known(0).await == 2 && count(&c, 1, "f1").await == Some(1) && crate::format::at_zones(&c.lake(1).unwrap().cat).await };
        c.until("the follower sees the rows and the format", Duration::from_secs(30), ready).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        for m in 0..2 {
            for sql in [
                "SET datafusion.sql_parser.default_null_ordering = 'nulls_min'".to_string(),
                format!("UPDATE f{m} SET x = (SELECT k FROM g ORDER BY v LIMIT 1)"),
                format!("INSERT INTO u{m} SELECT 1, k, 'a' FROM (SELECT k FROM g ORDER BY v LIMIT 1) AS s ON CONFLICT DO NOTHING"),
            ] {
                assert_eq!(c.code_in(m, &format!("a-session-with-settings-{m}"), &sql).await, "ok", "seed {seed}, member {m}: {sql}");
            }
            for t in ["f", "u"] {
                assert_eq!(c.sql(0, &format!("SELECT x FROM {t}{m}")).await.unwrap(), serde_json::json!([{"x": 2}]), "seed {seed}, member {m}: {t}, as the session's query answers");
            }
        }
    }
}

/// What a user's statement on a follower drops is kept as theirs, as on the leader (`pondra.dropped`'s `dropped_by`): a table, a
/// view, what a CREATE OR REPLACE set aside, what SET USING gave out, and a transaction's DROP made at once before DDL it doesn't
/// keep (`txn::made_at_once`). The follower tells its leader who asked (`write::DdlBody`); each said `admin` before, the nodes'
/// own sign-in. The nodes alone are believed: a caller of an open node's route names nobody else, and a user's never reaches it.
#[tokio::test(start_paused = true)]
async fn what_a_followers_statement_drops_is_kept_as_its_users() {
    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    let json = ("content-type".to_string(), "application/json".to_string());
    let boss = vec![("authorization".to_string(), format!("Basic {}", B64.encode("boss:boss-password-1")))];
    // (a DROP TABLE that says it is ann's, sent by hand)
    let as_anns = |table: &str| serde_json::to_vec(&("a-job-by-hand", crate::ddl::Ddl::DropTable { name: table.into(), if_exists: false, purge: false, made_by: None }, "ann")).unwrap();
    for seed in seeds() {
        let c = Cluster::new(seed, 2);
        c.start(0).await.unwrap();
        for t in ["by_hand", "not_theirs"] {
            c.sql(0, &format!("CREATE TABLE {t} (a INT)")).await.unwrap();
        }
        let (status, _, said) = c.ask_with(0, "POST", "/cluster/ddl/once", std::slice::from_ref(&json), as_anns("by_hand")).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: an open node takes it: {}", String::from_utf8_lossy(&said));
        c.sql(0, "CREATE USER boss PASSWORD 'boss-password-1' SUPERUSER").await.unwrap(); // (the lake signs its users in from now on)
        let run = |m: usize, sql: String| {
            let (c, boss) = (&c, &boss);
            async move {
                let (status, _, said) = c.ask_with(m, "POST", "/sql", boss, sql.clone().into_bytes()).await.unwrap();
                assert_eq!(status, 200, "seed {seed}, member {m}: {sql}: {}", String::from_utf8_lossy(&said));
            }
        };
        for m in 0..2 {
            for t in ["dropped", "replaced", "given", "at_once"] {
                run(0, format!("CREATE TABLE {t}{m} (a INT)")).await;
            }
            run(0, format!("CREATE VIEW seen{m} AS SELECT 1 AS one")).await;
        }
        crate::format::set(&c.lake(0).unwrap(), crate::format::AUTHORS).await.unwrap(); // (whose every leader reads who asked)
        c.start(1).await.unwrap();
        let ready = || async {
            let reads = c.ask_with(1, "POST", "/sql", &boss, b"SELECT one FROM seen1".to_vec()).await.is_ok_and(|(s, ..)| s == 200);
            reads && crate::format::at_authors(&c.lake(1).unwrap().cat).await
        };
        c.until("the follower signs boss in, with the tables and the format", Duration::from_secs(30), ready).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        for m in 0..2 {
            for sql in [
                format!("DROP TABLE dropped{m}"),
                format!("DROP VIEW seen{m}"),
                format!("CREATE OR REPLACE TABLE replaced{m} (b INT)"),
                format!("ALTER TABLE given{m} SET USING iceberg"),
                format!("BEGIN; DROP TABLE at_once{m}; CREATE VIEW v{m} AS SELECT 1 AS one; COMMIT"),
            ] {
                run(m, sql).await;
            }
        }
        let signed = [boss[0].clone(), json.clone()];
        let (status, ..) = c.ask_with(0, "POST", "/cluster/ddl/once", &signed, as_anns("not_theirs")).await.unwrap();
        assert_eq!(status, 403, "seed {seed}: a superuser's sign-in is no node's");
        let lake = c.lake(0).unwrap();
        let tables = crate::ddl::dropped(&lake).await.unwrap().into_iter().map(|(n, d)| (n, d.by));
        let mut kept: Vec<(String, String)> = crate::undrop::all(&lake).await.unwrap().into_iter().map(|(n, k)| (n, k.by)).chain(tables).collect();
        kept.sort();
        let theirs = (0..2).flat_map(|m| ["dropped", "seen", "replaced", "given", "at_once"].map(|n| (format!("{n}{m}"), "boss".to_string())));
        let mut want: Vec<(String, String)> = theirs.chain([("by_hand".to_string(), "admin".to_string())]).collect();
        want.sort();
        assert_eq!(kept, want, "seed {seed}: each its user's, from either member, and the one sent by hand nobody's but the caller's");
    }
}

/// An `INSERT … SELECT … GROUP BY` spread over three members (`/sql?spread=1`) is shuffled, and each member writes its
/// last step's rows into the table's folder itself (`spmd::shuffled_insert`, B1c): the leader records every member's files
/// in one commit, each row with an id of its own. A member stopped once its files are written, before it answers, is
/// stood in for: its files are never recorded, and the stand-in's are, so every group lands once. The table equals the
/// same INSERT on one node.
#[tokio::test(start_paused = true)]
async fn a_spread_insert_of_a_group_by_is_written_by_every_member_and_each_group_lands_once() {
    for seed in seeds() {
        for stopped in [false, true] {
            let c = three(seed).await;
            dealt_t(&c, seed).await;
            let q = "SELECT k % 500 AS g, count(*) AS n, sum(v) AS s FROM t GROUP BY 1";
            c.sql(0, "CREATE TABLE spread (g BIGINT, n BIGINT, s BIGINT)").await.unwrap();
            let (_, here) = c.ask(0, "POST", "/sql?spread=0", format!("SELECT * FROM ({q}) ORDER BY g").into_bytes()).await.unwrap();
            let here: serde_json::Value = serde_json::from_slice(&here).unwrap();
            let shuffled = |metrics: &str| metrics.lines().filter(|l| l.starts_with("pondra_shuffled_queries_total")).filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok()).sum::<f64>();
            let before = shuffled(&String::from_utf8_lossy(&c.ask(0, "GET", "/metrics", vec![]).await.unwrap().1));
            if stopped {
                c.faults(2).stop_at("after_shuffle_write", 1.0);
            }
            let (status, said) = c.ask(0, "POST", "/sql?spread=1", format!("INSERT INTO spread {q}").into_bytes()).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            assert_eq!(status, 200, "seed {seed}, stopped {stopped}: {}", String::from_utf8_lossy(&said));
            let after = shuffled(&String::from_utf8_lossy(&c.ask(0, "GET", "/metrics", vec![]).await.unwrap().1));
            assert!(after > before, "seed {seed}, stopped {stopped}: the INSERT was shuffled ({before} then {after}), not written on the leader alone\n{}", c.met());
            assert_eq!(c.up(2), !stopped, "seed {seed}: member 2 stopped once its files were written: {stopped}");
            let spread = c.sql(0, "SELECT g, n, s FROM spread ORDER BY g").await.unwrap();
            assert_eq!(spread, here, "seed {seed}, stopped {stopped}: every group once, as on one node");
            let ids = c.sql(0, "SELECT count(*) AS n, count(DISTINCT _row_id) AS ids FROM spread").await.unwrap();
            assert_eq!(ids, serde_json::json!([{"n": 500, "ids": 500}]), "seed {seed}, stopped {stopped}: each row an id of its own");
            if !stopped {
                // (a LIMIT brings the rows together on the coordinator: written from there, `spmd::writable`)
                c.sql(0, "CREATE TABLE top (g BIGINT, n BIGINT, s BIGINT)").await.unwrap();
                let (status, said) = c.ask(0, "POST", "/sql?spread=1", format!("INSERT INTO top SELECT * FROM ({q}) ORDER BY g LIMIT 10").into_bytes()).await.unwrap();
                assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&said));
                let top = c.sql(0, "SELECT g, n, s FROM top ORDER BY g").await.unwrap();
                assert_eq!(top, serde_json::Value::Array(here.as_array().unwrap()[..10].to_vec()), "seed {seed}: a LIMIT's ten rows");
            }
            println!("seed {seed}: a spread INSERT of 500 groups, written by every member{}", if stopped { ", member 2 stood in for after it wrote" } else { "" });
        }
    }
}

/// `q` answers over three members (`spread=1`) as on one node (`spread=0`), which answers some rows, and ran over them as the
/// test means it to: `counted` of member 0's counters says so (one that can't be spread runs on one node, and answers alike
/// whatever the members would).
async fn alike(c: &Cluster, seed: u64, q: &str, counted: fn(&crate::metrics::Metrics) -> &std::sync::atomic::AtomicU64) {
    let node = c.node(0).expect("member 0 is up");
    let count = || counted(&node.metrics).load(std::sync::atomic::Ordering::Relaxed);
    let (one, before) = (answered(c, "/sql?spread=0", q).await, count());
    let spread = answered(c, "/sql?spread=1", q).await;
    assert!(!rows(&one).is_empty(), "seed {seed}: {q} answers rows");
    assert_eq!(spread, one, "seed {seed}: {q}");
    assert!(count() > before, "seed {seed}: {q} ran as the test means it to");
}

/// 12-22 hunt D1: each group of a ROLLUP, a CUBE or GROUPING SETS once over a join whose tables are read by ranges of its key:
/// a set without the key (the total among them) has rows on every member, which answered it one partial row each. And the
/// copies EXCEPT ALL and INTERSECT ALL count over a join (D2).
#[tokio::test(start_paused = true)]
async fn a_spread_grouping_set_or_count_of_copies_is_one_nodes() {
    for seed in seeds() {
        let c = three(seed).await;
        three_tables(&c, seed).await;
        for q in [
            "SELECT total, count(*) AS groups, sum(n) AS n FROM (SELECT grouping(t.k) AS total, t.k, count(*) AS n FROM t JOIN w USING (k) GROUP BY ROLLUP (t.k)) g GROUP BY total ORDER BY total",
            "SELECT t.k, t.v, count(*) AS n FROM t JOIN w USING (k) WHERE t.k % 500 = 3 GROUP BY CUBE (t.k, t.v) ORDER BY 1, 2, 3",
            "SELECT t.k, t.v, sum(w.v) AS n FROM t JOIN w USING (k) WHERE t.k % 500 = 3 GROUP BY GROUPING SETS ((t.k), (t.v), ()) ORDER BY 1, 2, 3",
        ] {
            alike(&c, seed, q, |m| &m.ranged).await;
        }
        // (a row's copies, EXCEPT ALL's and INTERSECT ALL's, over a join: one of tables this small stays where it is, so what a
        // join shuffled by key may do with them is `tools/skew_check.py`'s)
        for op in ["EXCEPT ALL", "INTERSECT ALL"] {
            alike(&c, seed, &format!("SELECT v, count(*) AS n FROM (SELECT u.v FROM u LEFT JOIN t ON u.v = t.k {op} SELECT v FROM w WHERE k < 1400) e GROUP BY v ORDER BY v"), |m| &m.shuffled).await;
        }
    }
}

/// 12-22 hunt D5: every member's part of a statement has the coordinator's `now()`: an INSERT … SELECT, written by every member as
/// it reads or once it grouped, stored a time per member.
#[tokio::test(start_paused = true)]
async fn a_spread_statement_has_one_now() {
    for seed in seeds() {
        let c = three(seed).await;
        dealt_t(&c, seed).await;
        c.sql(0, "CREATE TABLE made (k BIGINT, at TIMESTAMPTZ)").await.unwrap();
        c.sql(0, "ALTER TABLE made ALTER COLUMN at SET DEFAULT now()").await.unwrap();
        for (i, q) in ["SELECT k, now() FROM t", "SELECT k % 500, now() FROM t GROUP BY 1", "(k) SELECT k FROM t", "(k) SELECT k % 500 FROM t GROUP BY 1"].into_iter().enumerate() {
            tokio::time::sleep(Duration::from_millis(1)).await; // (a statement takes no time here: each a `now()` of its own)
            answered(&c, "/sql?spread=1", &format!("INSERT INTO made {q}")).await;
            let times = c.sql(0, "SELECT count(DISTINCT at) AS n FROM made").await.unwrap();
            assert_eq!(rows(&times)[0]["n"], i + 1, "seed {seed}: {q}");
        }
    }
}

/// A folder of the cluster's bucket, beside its lake, for a test's COPY … TO (a folder of a machine's own disk is written by
/// the one node), and how many rows its CSV files hold, and of how many keys.
struct Folder(String);

impl Folder {
    fn new(c: &Cluster, name: &str) -> Folder { Folder(format!("{}/{name}", c.dir(0).trim_end_matches("/lake"))) }

    async fn holds(&self, c: &Cluster) -> (i64, i64) {
        let a = c.sql(0, &format!("SELECT count(*) AS n, count(DISTINCT k) AS keys FROM '{}/*.csv'", self.0)).await.unwrap();
        (rows(&a)[0]["n"].as_i64().unwrap(), rows(&a)[0]["keys"].as_i64().unwrap())
    }

    /// How many files it holds.
    async fn files(&self) -> usize {
        use futures::StreamExt;
        let store = crate::store::open_store(&self.0, None).unwrap().1;
        store.list(None).filter(|o| futures::future::ready(o.is_ok())).count().await
    }
}

/// 12-22 hunt D3: a session's COPY … TO a folder writes what the session reads, however many members there are: its temporary
/// table, not the lake's of that name, and each value as its settings have it. The members read the lake, by their own.
#[tokio::test(start_paused = true)]
async fn a_spread_copy_writes_what_its_session_reads() {
    for seed in seeds() {
        let c = three_of(seed, true).await;
        dealt_t(&c, seed).await;
        let session = [("x-pondra-session".to_string(), "session-1".to_string())];
        let run = async |sql: String| {
            let (status, _, body) = c.ask_with(0, "POST", "/sql?spread=1", &session, sql.clone().into_bytes()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}: {sql}: {}", String::from_utf8_lossy(&body));
        };
        run("SET TimeZone = 'Asia/Tokyo'".into()).await;
        let (zoned, temp) = (Folder::new(&c, "zoned"), Folder::new(&c, "temp"));
        run(format!("COPY (SELECT k, 'at ' || CAST(CAST(to_timestamp(k) AS TIMESTAMPTZ) AS VARCHAR) AS at FROM t) TO '{}/' (FORMAT csv, HEADER true)", zoned.0)).await;
        assert_eq!(zoned.holds(&c).await, (4000, 4000), "seed {seed}");
        let zones = c.sql(0, &format!("SELECT DISTINCT right(at, 3) AS zone FROM '{}/*.csv'", zoned.0)).await.unwrap();
        assert_eq!(zones, serde_json::json!([{"zone": "+09"}]), "seed {seed}");
        run("CREATE TEMP TABLE t AS SELECT 1 AS k, 1 AS v".into()).await;
        run(format!("COPY t TO '{}/' (FORMAT csv, HEADER true)", temp.0)).await;
        assert_eq!(temp.holds(&c).await, (1, 1), "seed {seed}");
    }
}

/// 12-22 hunt D4: two spread COPYs into one folder at once, a member's answer to one of them lost: that one takes away what it
/// wrote and writes it again, and no file of the other's. It took every file that wasn't there as it began.
#[tokio::test(start_paused = true)]
async fn a_spread_copy_that_starts_over_leaves_anothers_files() {
    for seed in seeds() {
        let c = three_of(seed, true).await;
        dealt_t(&c, seed).await;
        let folder = Folder::new(&c, "out");
        let copy = format!("COPY t TO '{}/' (FORMAT csv, HEADER true, APPEND true)", folder.0);
        c.faults(0).lose_answer("/cluster/copy");
        let (a, b) = futures::join!(answered(&c, "/sql?spread=1", &copy), answered(&c, "/sql?spread=1", &copy));
        assert!(!c.faults(0).losing(), "seed {seed}: a member's answer was lost: {a}, {b}");
        assert_eq!(folder.holds(&c).await, (8000, 4000), "seed {seed}: each row twice, once by each");
    }
}

/// A member that stops answering while it writes its share of a COPY … TO may write it still, once it is back: the statement
/// ends with 40003, whose client knows to look, and isn't written again from here, which left its rows there twice (D4).
#[tokio::test(start_paused = true)]
async fn a_spread_copy_ends_unsure_when_a_member_stops_answering() {
    for seed in seeds() {
        let c = three_of(seed, true).await;
        dealt_t(&c, seed).await;
        let folder = Folder::new(&c, "out");
        c.faults(2).freeze();
        let (_, code, body) = c.ask_with(0, "POST", "/sql?spread=1", &[], format!("COPY t TO '{}/' (FORMAT csv, HEADER true)", folder.0).into_bytes()).await.unwrap();
        let said = String::from_utf8_lossy(&body);
        assert_eq!(code.as_deref(), Some("40003"), "seed {seed}: {said}");
        c.faults(2).thaw();
        tokio::time::sleep(Duration::from_secs(20)).await; // (what it had under way lands, or went with its caller)
        if folder.files().await > 0 {
            let (rows, keys) = folder.holds(&c).await;
            assert_eq!(rows, keys, "seed {seed}: no row twice");
        }
    }
}

/// 12-22 hunt D8: what a member put on its disk for a spread query goes however the query ends: one that failed left it there
/// until the process ended, on the node that ran it and on the member whose share failed.
#[tokio::test(start_paused = true)]
async fn a_spread_query_that_fails_leaves_nothing_on_a_members_disk() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.set_setting("PONDRA_MEMORY_GB", "0.03"); // (a line of the nodes' own, held below)
        let c = up(c, seed).await;
        let list = |f: &dyn Fn(usize) -> String| (1..17).map(f).collect::<Vec<_>>().join(", ");
        c.sql(0, &format!("CREATE TABLE w (k BIGINT, {})", list(&|n| format!("c{n} BIGINT")))).await.unwrap();
        for f in 0..3 {
            // (a file for each member, read in three batches)
            c.sql(0, &format!("INSERT INTO w SELECT i, {} FROM generate_series({}, {}) AS s(i)", list(&|n| format!("i + {n}")), f * 20_000, f * 20_000 + 19_999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap();
        }
        for m in 0..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "w").await == Some(60_000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        // (each member's memory is held, so the rows a share hands on go to its disk as they come: `spill::Buckets`)
        let _held: Vec<_> = (0..3).map(|m| {
            let lake = c.lake(m).unwrap();
            let all = datafusion::execution::memory_pool::MemoryConsumer::new("the test's").register(&lake.session().runtime_env().memory_pool);
            all.grow(lake.ledger().unwrap().line());
            all
        }).collect();
        for bad in 0..3 {
            // (a gather: each member hands on the rows its LIMIT keeps. The last row of a file can't be read: the batches
            // before it are on its member's disk by then)
            let spilled = || (0..3).filter_map(|m| c.node(m)).map(|n| n.metrics.spilled.load(std::sync::atomic::Ordering::Relaxed)).sum::<u64>();
            let before = spilled();
            let q = format!("SELECT sum(k) AS k, {} FROM (SELECT * FROM w WHERE CAST(CASE WHEN k = {} THEN 'x' ELSE '1' END AS BIGINT) = 1 LIMIT 1000000) x", list(&|n| format!("sum(c{n}) AS c{n}")), bad * 20_000 + 19_999);
            let (status, body) = c.ask(0, "POST", "/sql?spread=1", q.into_bytes()).await.unwrap();
            assert_ne!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&body[..body.len().min(200)]));
            assert!(spilled() > before, "seed {seed}: file {bad}: a share's rows went to disk before it failed: {}", String::from_utf8_lossy(&body[..body.len().min(200)]));
            let left = || (0..3).map(|m| c.node(m).map_or(0, |n| crate::spill::held_by(&n))).collect::<Vec<u64>>();
            c.until("the members' disks are clear", Duration::from_secs(20), || async { left() == [0, 0, 0] }).await.unwrap_or_else(|e| panic!("seed {seed}: file {bad}: {:?}: {e}", left()));
        }
    }
}

/// 12-22 hunt D7: a member that stops between two runs of a shuffle's steps, and is back at its address before the second,
/// holds nothing of the first, and says so at once: the second's takes waited there ten minutes for steps nobody runs.
#[tokio::test(start_paused = true)]
async fn a_member_back_mid_shuffle_holds_no_query_up() {
    for seed in seeds() {
        let c = three(seed).await;
        dealt_t(&c, seed).await;
        // (a join's step runs once its two sides' have answered: it takes what an earlier run of steps put)
        let q = "SELECT a.v, count(*) AS n, sum(b.k) AS s FROM t a JOIN t b ON a.k = b.k + 1 GROUP BY a.v ORDER BY a.v";
        let one = answered(&c, "/sql?spread=0", q).await;
        c.faults(1).freeze_at("after_shuffle_step_1_put"); // (its answer waits, and the second run of steps with it)
        let back = async {
            c.until("member 1 has put its sides", Duration::from_secs(20), || async { c.faults(1).is_frozen() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            tokio::time::sleep(Duration::from_millis(500)).await; // (member 2's are put too, and it has answered)
            c.kill(2);
            c.start(2).await.unwrap();
            c.faults(1).thaw();
        };
        let (spread, ()) = futures::join!(answered(&c, "/sql?spread=1", q), back); // (no answer in 30 s fails it)
        assert_eq!(spread, one, "seed {seed}");
    }
}

/// A member gone mid-shuffle is stood in for by a live member, which plays its part from its slice of the tables and the
/// live members' kept pieces (`spmd::stand_in`, step 11.5). Only that part's steps run again, counted in
/// `pondra_shuffle_steps_rerun_total` and in the query's trace. With pieces in the store, the pieces of its earlier steps
/// are still there, so only the step it died in runs again.
#[tokio::test(start_paused = true)]
async fn a_member_gone_mid_shuffle_is_stood_in_for_and_only_its_part_runs_again() {
    for seed in seeds() {
        for (stepped, in_store) in [(true, false), (true, true), (false, false)] {
            let way = format!(
                "{}, pieces {}",
                if stepped { "one step after another" } else { "all steps at once" },
                if in_store { "in the store" } else { "on the members" }
            );
            let c = Cluster::new(seed, 3);
            for m in 0..3 {
                if stepped {
                    c.faults(m).step_shuffles();
                }
                if in_store {
                    c.faults(m).keep_pieces_in_store();
                }
                c.start(m).await.unwrap();
            }
            c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
            c.sql(0, "CREATE TABLE t (k BIGINT, v BIGINT)").await.unwrap();
            for i in 0..4 {
                c.sql(0, &format!("INSERT INTO t SELECT i, i % 7 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
                c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each: something to deal out)
            }
            for m in 1..3 {
                c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
            }
            let q = "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM t GROUP BY 1) GROUP BY 1 ORDER BY 1";
            let here = c.sql(0, q).await.unwrap();
            // Member 2 stops as it puts the pieces of its step 1 (its second step), so its step 0's pieces went with it unless they are in the store.
            c.faults(2).stop_at("after_shuffle_step_1_put", 1.0);
            let (status, spread) = c.ask(0, "POST", "/sql?spread=1", format!("{q} -- gone").into_bytes()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}, {way}: {}", String::from_utf8_lossy(&spread));
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread).unwrap(), here, "seed {seed}, {way}: the answer through the gone member");
            assert!(!c.up(2), "seed {seed}, {way}: member 2 was stopped at its point, and the query answered over the two left");
            // Stepped with pieces on the members, member 2's steps 0 and 1 run again; stepped with pieces in the store, only step 1;
            // all steps at once, all three of its steps, which all ran when it died, and its step-0 pieces went with it.
            let expected = match (stepped, in_store) {
                (true, false) => 2.0,
                (true, true) => 1.0,
                (false, _) => 3.0,
            };
            assert_eq!(steps_rerun(&c).await, Some(expected), "seed {seed}, {way}: the steps of the gone member that ran again on its stand-in");
            assert_eq!(reruns(&c).await, Some(0.0), "seed {seed}, {way}: the run was never given up whole");
            c.until("the spread query's history", Duration::from_secs(30), || async { history(&c, "gone", "trace").await.is_some_and(|t| t.is_string()) }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
            let trace = history(&c, "gone", "trace").await.unwrap();
            let spans = spans(&trace);
            let reran = reran_steps(&spans, 2);
            assert_eq!(reran, match (stepped, in_store) { (true, false) => vec![0, 1], (true, true) => vec![1], (false, _) => vec![0, 1, 2] }, "seed {seed}, {way}: the steps of member 2's part that ran again: {trace}");
            // Step 0 (table-only) is played in shares of the two live members with pieces on the members, so it names both; a step
            // that reads a shuffle names one node, as does every step with pieces in the store (no shares there).
            for &step in &reran {
                let nodes = reran_on(&spans, 2, step);
                let want = if step == 0 && !in_store { 2 } else { 1 };
                assert_eq!(nodes.len(), want, "seed {seed}, {way}: step {step} of member 2's part ran again on {nodes:?}");
            }
            println!("seed {seed}, {way}: member 2 gone mid-shuffle and stood in for by a live member; steps {reran:?} of its part ran again");
        }
    }
}

/// A member gone mid-shuffle while the live members play its scans in shares (step 11a, `Coordinator::stand_in`): for each query
/// below, all steps at once and one after another, member 2 stopped as it puts its first step's pieces, and on a fresh cluster as
/// it puts its second's (each query here has two exchanges or more, so both points are reached). The answer is the one a spread
/// query without a kill gives (`/sql?spread=0`), no shuffle runs again whole, and member 2's step 0 (table-only, so shared) runs
/// again on both live members that play its shares. The join's two tables are read by ranges (EXPLAIN ANALYZE), or the test is
/// worth nothing. Two virtual minutes after the first query, the live members hold no job: a share's job that nobody told to
/// forget would stay ten minutes (`Job::stale`).
#[tokio::test(start_paused = true)]
async fn a_lost_members_scans_are_shared_and_every_row_counts_once() {
    let queries = [
        ("groups over groups", "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM t GROUP BY 1) GROUP BY 1 ORDER BY 1"),
        ("groups over groups of u", "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM u GROUP BY 1) GROUP BY 1 ORDER BY 1"),
        ("a join of two ranged tables", "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM (SELECT t.k AS k, t.v + w.v AS v FROM t JOIN w USING (k)) GROUP BY 1) GROUP BY 1 ORDER BY 1"),
        ("a union", "SELECT g % 7 AS h, sum(n) AS n, sum(s) AS t FROM (SELECT k % 1000 AS g, count(*) AS n, sum(v) AS s FROM t GROUP BY 1 UNION ALL SELECT k % 1000 AS g, count(*) AS n, sum(v) AS s FROM u GROUP BY 1) GROUP BY 1 ORDER BY 1"),
        ("an answer every member needs", "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM t WHERE v > (SELECT avg(v) FROM t) GROUP BY 1) GROUP BY 1 ORDER BY 1"),
    ];
    let mut first = true;
    for seed in seeds() {
        for (name, q) in dealt(seed, 5, queries) {
            for stepped in [false, true] {
                for point in ["after_shuffle_put", "after_shuffle_step_1_put"] {
                    let way = format!("{name}, {}, member 2 stopped at {point}", if stepped { "one step after another" } else { "all steps at once" });
                    let c = Cluster::new(seed, 3);
                    for m in 0..3 {
                        if stepped {
                            c.faults(m).step_shuffles();
                        }
                        c.start(m).await.unwrap();
                    }
                    c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
                    three_tables(&c, seed).await;
                    let here = answered(&c, "/sql?spread=0", q).await;
                    if name.starts_with("a join") && !stepped && point == "after_shuffle_put" {
                        let plan = answered(&c, "/sql?spread=1", &format!("EXPLAIN ANALYZE {q}")).await.to_string();
                        assert!(plan.contains("table=t, range=") && plan.contains("table=w, range="), "seed {seed}, {way}: both tables of the join read by ranges: {plan}");
                    }
                    c.faults(2).stop_at(point, 1.0);
                    let spread = answered(&c, "/sql?spread=1", &format!("{q} -- gone")).await;
                    assert_eq!(spread, here, "seed {seed}, {way}: the answer through the gone member, as without one");
                    assert!(!c.up(2), "seed {seed}, {way}: member 2 was stopped at its point");
                    assert_eq!(reruns(&c).await, Some(0.0), "seed {seed}, {way}: the run was never given up whole");
                    c.until("the spread query's history", Duration::from_secs(30), || async { history(&c, "gone", "trace").await.is_some_and(|t| t.is_string()) }).await.unwrap_or_else(|e| panic!("seed {seed}, {way}: {e}"));
                    let trace = history(&c, "gone", "trace").await.unwrap();
                    let spans = spans(&trace);
                    let step0 = reran_on(&spans, 2, 0);
                    assert_eq!(step0, std::collections::BTreeSet::from([c.name(0).to_string(), c.name(1).to_string()]), "seed {seed}, {way}: step 0 of member 2's part ran again on the two members that play its shares: {trace}");
                    if std::mem::take(&mut first) {
                        tokio::time::sleep(Duration::from_secs(120)).await;
                        for m in 0..2 {
                            let held = crate::spmd::jobs_here(&c.lake(m).expect("a live member's lake"));
                            assert!(held.is_empty(), "seed {seed}, {way}: member {m} holds jobs two minutes on: {held:?}");
                        }
                    }
                }
            }
        }
    }
}

/// A ranking below a shuffle keeps one stand-in: its rows are kept by their order, which a dealing of the scans over several members
/// would change, so none of the lost member's steps is played in shares (`Job::shareable`). Every step of its part names one node.
#[tokio::test(start_paused = true)]
async fn a_ranking_below_a_shuffle_keeps_one_stand_in() {
    let q = "SELECT k, count(*) AS n FROM (SELECT k, row_number() OVER (PARTITION BY k % 10 ORDER BY v) AS r FROM u) WHERE r <= 3 GROUP BY k ORDER BY k";
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        filled(&c, seed, "u", 9, 400, "(i * 7919) % 3600, i % 7", 3).await;
        c.faults(2).stop_at("after_shuffle_step_1_put", 1.0);
        let got = answered(&c, "/sql?spread=1", &format!("{q} -- ranked")).await;
        let counted: i64 = rows(&got).iter().filter_map(|r| r["n"].as_i64()).sum();
        assert_eq!(counted, 30, "seed {seed}: 30 rows counted in all: {got}");
        assert!(!c.up(2), "seed {seed}: member 2 was stopped at its point");
        c.until("the ranked query's history", Duration::from_secs(30), || async { history(&c, "ranked", "trace").await.is_some_and(|t| t.is_string()) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let trace = history(&c, "ranked", "trace").await.unwrap();
        let spans = spans(&trace);
        let steps = reran_steps(&spans, 2);
        assert!(!steps.is_empty(), "seed {seed}: member 2's steps ran again: {trace}");
        for step in steps {
            assert_eq!(reran_on(&spans, 2, step).len(), 1, "seed {seed}: step {step} of member 2's part names one node: {trace}");
        }
    }
}

/// One of four members gone mid-shuffle, its scans shared by the three live ones: groups over groups of eight files gives the answer
/// a spread query without a kill gives, and its step 0 runs again on the three live members. In a run of its own, a second member is
/// gone at its second step's pieces as well: the answer is still the same (the run may be given up and run again).
#[tokio::test(start_paused = true)]
async fn one_of_four_lost_and_every_row_counts_once() {
    let q = "SELECT s % 7 AS g, count(*) AS n, sum(s) AS t FROM (SELECT k % 1000 AS k, sum(v) AS s FROM t GROUP BY 1) GROUP BY 1 ORDER BY 1";
    for seed in seeds() {
        let c = Cluster::new(seed, 4);
        for m in 0..4 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears its members", Duration::from_secs(30), || async { c.known(0).await == 4 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        filled(&c, seed, "t", 8, 500, "i, i % 7", 4).await;
        let here = answered(&c, "/sql?spread=0", q).await;
        c.faults(2).stop_at("after_shuffle_put", 1.0);
        let got = answered(&c, "/sql?spread=1", &format!("{q} -- one")).await;
        assert_eq!(got, here, "seed {seed}: one of four gone, the answer as without one");
        assert!(!c.up(2), "seed {seed}: member 2 was stopped at its point");
        c.until("the spread query's history", Duration::from_secs(30), || async { history(&c, "one", "trace").await.is_some_and(|t| t.is_string()) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let trace = history(&c, "one", "trace").await.unwrap();
        let step0 = reran_on(&spans(&trace), 2, 0);
        assert_eq!(step0, std::collections::BTreeSet::from([c.name(0).to_string(), c.name(1).to_string(), c.name(3).to_string()]), "seed {seed}: step 0 of member 2's part ran again on the three live members: {trace}");
        let c = Cluster::new(seed, 4);
        for m in 0..4 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears its members", Duration::from_secs(30), || async { c.known(0).await == 4 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        filled(&c, seed, "t", 8, 500, "i, i % 7", 4).await;
        let here = answered(&c, "/sql?spread=0", q).await;
        c.faults(2).stop_at("after_shuffle_put", 1.0);
        c.faults(1).stop_at("after_shuffle_step_1_put", 1.0);
        let got = answered(&c, "/sql?spread=1", &format!("{q} -- two")).await;
        assert_eq!(got, here, "seed {seed}: two of four gone, the answer still the same");
    }
}

/// A member gone from a shuffle with a volatile expression below an exchange (`uuid()`) isn't stood in for: a stand-in's
/// steps run again would draw its values anew and send its rows elsewhere than its first run did, while the live members
/// keep what they took of the first, so a row would be counted twice or not at all (12-01 audit M5). The shuffle is given
/// up and runs again whole without it, and counts every row once; no step of its part ran again on a stand-in.
#[tokio::test(start_paused = true)]
async fn a_member_gone_from_a_volatile_shuffle_is_not_stood_in_for() {
    for seed in seeds() {
        for stepped in [true, false] {
            let c = Cluster::new(seed, 3);
            for m in 0..3 {
                if stepped {
                    c.faults(m).step_shuffles();
                }
                c.start(m).await.unwrap();
            }
            c.until("the leader hears both its members", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            dealt_t(&c, seed).await;
            c.faults(2).stop_at("after_shuffle_put", 1.0);
            let q = "SELECT count(*) AS n FROM (SELECT DISTINCT uuid() AS u FROM t)";
            let (status, body) = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}, stepped {stepped}: {}", String::from_utf8_lossy(&body));
            assert_eq!(rows(&serde_json::from_slice(&body).unwrap())[0]["n"].as_i64(), Some(4000), "seed {seed}, stepped {stepped}: every row's uuid once");
            assert!(!c.up(2), "seed {seed}, stepped {stepped}: the query was shuffled: member 2 stopped at its put");
            let (_, metrics) = c.ask(0, "GET", "/metrics", vec![]).await.unwrap();
            let metrics = String::from_utf8_lossy(&metrics).to_string();
            let lost = metrics.lines().find(|l| l.starts_with("pondra_shuffle_steps_rerun_total") && l.contains("reason=\"lost\"")).and_then(|l| l.rsplit(' ').next()?.parse::<f64>().ok());
            assert_eq!(lost.unwrap_or(0.0), 0.0, "seed {seed}, stepped {stepped}: no step of member 2's part ran again on a stand-in");
        }
    }
}

/// A spread join builds the smaller of its sides by their rows, as the estimates give them: members that weighed a
/// table's whole compressed bytes (one node's scans of the files report none) built all 1500 customers here, not the 800
/// orders a filter leaves, and at TPC-H SF10 q13's 15 M orders, sent whole to each member, not its 1.5 M customers. Its
/// answer is one node's.
#[tokio::test(start_paused = true)]
async fn a_spread_join_builds_its_smaller_side_by_rows() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE orders (id BIGINT, cust BIGINT, qty BIGINT)").await.unwrap();
        c.sql(0, "CREATE TABLE customer (id BIGINT)").await.unwrap();
        for i in 0..4 {
            c.sql(0, &format!("INSERT INTO orders SELECT i, i % 1500, i % 5 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each)
        }
        c.sql(0, "INSERT INTO customer SELECT i FROM generate_series(0, 1499) AS s(i)").await.unwrap();
        c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file of its own)
        for m in 1..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "orders").await == Some(4000) && count(&c, m, "customer").await == Some(1500) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        // (q13's shape: every customer kept, with the orders a filter leaves, fewer rows than the customers)
        let q = "SELECT n, count(*) AS custs FROM (SELECT c.id, count(o.id) AS n FROM customer c LEFT JOIN orders o ON o.cust = c.id AND o.qty < 1 GROUP BY c.id) GROUP BY n ORDER BY n";
        let one = c.ask(0, "POST", "/sql?spread=0", q.as_bytes().to_vec()).await.unwrap();
        let spread = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
        assert_eq!((one.0, spread.0), (200, 200), "seed {seed}: {}", String::from_utf8_lossy(&spread.1));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread.1).unwrap(), serde_json::from_slice::<serde_json::Value>(&one.1).unwrap(), "seed {seed}");
        let (status, answer) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN ANALYZE {q}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
        let plans: Vec<String> = rows(&answer).iter().map(|r| r["plan"].as_str().unwrap_or_default().to_string()).collect();
        assert!(plans.iter().any(|p| p.contains("ExchangeExec")), "seed {seed}: a shuffled job");
        // (every row the join built, over all members)
        let built: f64 = plans.iter().flat_map(|p| p.lines()).filter(|l| l.contains("HashJoinExec")).filter_map(|l| {
            let n = l.split("build_input_rows=").nth(1)?.split([',', ']']).next()?.trim().to_string();
            Some(match n.strip_suffix(" K") { Some(k) => k.parse::<f64>().ok()? * 1000.0, None => n.parse().ok()? })
        }).sum();
        assert!(built > 0.0 && built <= 800.0, "seed {seed}: the members built {built} rows, more than the 800 orders the filter leaves: {plans:#?}");
    }
}

/// A CTE named twice, once by each side of a union whose sides are grouped and shuffled in steps of their own, runs once
/// on each member, as on one node (`reuse`): each member holds its share of it from the step that runs it to the step
/// that reads it again, and the sales are read once, not once a side. (TPC-DS q27 and q36 read `store_sales` three
/// times spread, once on one node.) The leader holds them in memory (`hot.rs`): one node holds the CTE there too.
#[tokio::test(start_paused = true)]
async fn a_cte_named_twice_runs_once_on_each_member_as_on_one_node() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE sales (item BIGINT, store BIGINT, qty BIGINT)").await.unwrap();
        c.sql(0, "CREATE TABLE item (id BIGINT, color VARCHAR)").await.unwrap();
        for i in 0..4 {
            c.sql(0, &format!("INSERT INTO sales SELECT i % 4000, i % 13, i % 5 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each)
        }
        c.sql(0, "INSERT INTO item SELECT i, CASE WHEN i % 3 = 0 THEN 'red' ELSE 'blue' END FROM generate_series(0, 3999) AS s(i)").await.unwrap();
        for m in 1..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "sales").await == Some(4000) && count(&c, m, "item").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let q = "WITH r AS (SELECT s.store, i.color FROM sales s JOIN item i ON s.item = i.id WHERE s.qty < 1 AND s.store < 2) \
                 SELECT store AS k, color, count(*) AS n FROM r GROUP BY store, color \
                 UNION ALL SELECT -1 AS k, color, sum(store) AS n FROM r GROUP BY color ORDER BY k, color, n";
        let one = c.ask(0, "POST", "/sql?spread=0", q.as_bytes().to_vec()).await.unwrap();
        let spread = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
        assert_eq!((one.0, spread.0), (200, 200), "seed {seed}: {}", String::from_utf8_lossy(&spread.1));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread.1).unwrap(), serde_json::from_slice::<serde_json::Value>(&one.1).unwrap(), "seed {seed}");
        // (the filters on the sales that ran, in every step and member of a spread EXPLAIN ANALYZE or in one node's, and the
        // rows they kept; a held copy's second use runs none. A member whose share is partly in memory and partly in its
        // files filters each part apart, so the rows, not the filters, show the sales read once)
        let read = |spread: u8| {
            let c = &c;
            async move {
                let (status, answer) = c.ask(0, "POST", &format!("/sql?spread={spread}"), format!("EXPLAIN ANALYZE {q}").into_bytes()).await.unwrap();
                assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
                let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
                let plans: Vec<String> = rows(&answer).iter().map(|r| r["plan"].as_str().unwrap_or_default().to_string()).collect();
                let filters: Vec<&str> = plans.iter().flat_map(|p| p.lines()).filter(|l| l.trim_start().starts_with("FilterExec: qty@") && l.contains("selectivity=")).collect();
                let kept: u64 = filters.iter().map(|l| l.split("output_rows=").nth(1).and_then(|r| r.split(|c: char| !c.is_ascii_digit()).next()?.parse::<u64>().ok()).expect("a filter's output_rows")).sum();
                (filters.len(), kept, plans.iter().any(|p| p.contains("ReuseExec")), plans.iter().filter(|p| p.contains("ExchangeExec")).count())
            }
        };
        // (the sales rows r keeps, once: a read of them twice, once a side, keeps each twice. Filters are not counted: a scan
        // whose files are partly in memory and partly not filters each part apart, on one node as on a member)
        let once = rows(&c.sql(0, "SELECT count(*) AS n FROM sales WHERE qty < 1 AND store < 2").await.unwrap())[0]["n"].as_u64().unwrap();
        let (here, kept_here, held_here, _) = read(0).await;
        let (spread, kept_spread, held_spread, exchanged) = read(1).await;
        assert!(held_here && kept_here == once, "seed {seed}: one node holds r once for both sides ({kept_here} sales rows kept by {here} filters, {once} once)");
        assert!(exchanged > 0, "seed {seed}: a shuffled job");
        assert!(held_spread, "seed {seed}: each member holds its share of r");
        assert!(kept_spread == once, "seed {seed}: the sales read once over the members ({kept_spread} rows kept by {spread} filters, {once} once)");
        println!("seed {seed}: a CTE named twice in a spread union kept {kept_spread} sales rows in {spread} filters over 3 members, one node {kept_here}");
    }
}

/// A union of groups shuffled by key beside their total, which every node could work out whole from the gathered partial
/// sums (a rollup, as TPC-DS q27 and q36 write by hand), is spread, and its total is worked out by the first member alone,
/// which keeps its row (`Exchange`, own and whole): the others leave it be. (Every member worked it out and two threw it
/// away: 12-07 audit L5.) The answer is one node's.
#[tokio::test(start_paused = true)]
async fn a_unions_total_every_node_has_whole_is_worked_out_by_the_first_member_alone() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE a (k BIGINT, v BIGINT)").await.unwrap();
        for i in 0..4 {
            c.sql(0, &format!("INSERT INTO a SELECT i, i % 7 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each)
        }
        for m in 1..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "a").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        // (a sum, not a count: a count of a table's rows may be answered from its files' statistics, with nothing to work out)
        let q = "SELECT k % 100 AS g, sum(v) AS n FROM a GROUP BY k % 100 UNION ALL SELECT NULL, sum(v) FROM a ORDER BY g NULLS FIRST";
        let one = c.ask(0, "POST", "/sql?spread=0", q.as_bytes().to_vec()).await.unwrap();
        let spread = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
        assert_eq!((one.0, spread.0), (200, 200), "seed {seed}: {}", String::from_utf8_lossy(&spread.1));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&spread.1).unwrap(), serde_json::from_slice::<serde_json::Value>(&one.1).unwrap(), "seed {seed}");
        let (status, answer) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN ANALYZE {q}").into_bytes()).await.unwrap();
        assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&answer));
        let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
        let parts: Vec<(String, String)> = rows(&answer).iter().map(|r| (r["plan_type"].as_str().unwrap_or_default().to_string(), r["plan"].as_str().unwrap_or_default().to_string())).collect();
        assert!(parts.iter().any(|(_, p)| p.contains("ExchangeExec")), "seed {seed}: a shuffled job: {parts:#?}");
        // (the members whose part worked out the total: its final sum over no groups, with the one row it makes)
        let total = |p: &str| p.lines().any(|l| l.contains("AggregateExec: mode=Final, gby=[]") && l.contains("output_rows=1,"));
        let by: Vec<&str> = parts.iter().filter(|(t, p)| t.starts_with("step ") && total(p)).map(|(t, _)| t.as_str()).collect();
        assert!(by.len() == 1 && by[0].ends_with("member 0"), "seed {seed}: the total worked out by the first member alone, not by {by:?}: {parts:#?}");
    }
}

/// A rank over all rows of a table grouped by a shuffle (TPC-DS q49's `rank() OVER (ORDER BY …)` of each channel's items)
/// spreads: every member is sent the grouped rows, ranks them alike, and the coordinator answers once, as one node does.
/// So do aggregates over all rows side by side (q28, q88, q90): every member ends with the same answer, the coordinator's
/// is the one. Both ran on one node (12-04: q49 0.56x on 3 nodes).
#[tokio::test(start_paused = true)]
async fn a_rank_over_all_rows_of_a_grouped_table_spreads_and_answers_once() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE t (k BIGINT, v BIGINT)").await.unwrap();
        for i in 0..4 {
            c.sql(0, &format!("INSERT INTO t SELECT i, i % 97 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each: something to deal out)
        }
        for m in 1..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let ranked = "SELECT 'a' AS channel, v, r FROM (SELECT v, rank() OVER (ORDER BY s DESC) AS r FROM (SELECT v, sum(k) AS s FROM t GROUP BY v) g) x WHERE r <= 5 \
                      UNION SELECT 'b', v, r FROM (SELECT v, rank() OVER (ORDER BY n DESC, v) AS r FROM (SELECT v, count(*) AS n FROM t WHERE k % 3 = 0 GROUP BY v) h) y WHERE r <= 5 \
                      ORDER BY channel, r, v";
        let side_by_side = "SELECT a.n, b.s FROM (SELECT count(*) AS n FROM t WHERE v < 30) a CROSS JOIN (SELECT sum(k) AS s FROM t WHERE v >= 30) b";
        for q in [ranked, side_by_side] {
            let one = c.ask(0, "POST", "/sql?spread=0", q.as_bytes().to_vec()).await.unwrap();
            let spread = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
            assert_eq!((one.0, spread.0), (200, 200), "seed {seed}: {}", String::from_utf8_lossy(&spread.1));
            let (one, spread): (serde_json::Value, serde_json::Value) = (serde_json::from_slice(&one.1).unwrap(), serde_json::from_slice(&spread.1).unwrap());
            assert_eq!(spread, one, "seed {seed}: {q}");
            assert!(!rows(&one).is_empty(), "seed {seed}: {q} answers rows");
            let (status, explained) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN ANALYZE {q}").into_bytes()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&explained));
            let explained: serde_json::Value = serde_json::from_slice(&explained).unwrap();
            let exchanged = rows(&explained).iter().filter(|r| r["plan"].as_str().is_some_and(|p| p.contains("ExchangeExec"))).count();
            assert!(exchanged > 0, "seed {seed}: {q} spread over the members\n{explained:#}");
        }
        println!("seed {seed}: a rank over all rows of a grouped table, and aggregates side by side, spread and answered once");
    }
}

/// A CTE named more than once and grouped by a shuffle is shuffled and grouped once on each member, and held there for
/// every use, as one node holds it (`spmd::holds`): TPC-DS q57's `v1` and q65's `sa` were held below their first shuffle,
/// so each use shuffled, grouped (and ranked) them again, and both ran no faster on 3 nodes than on one (12-05: 0.99x).
#[tokio::test(start_paused = true)]
async fn a_cte_named_twice_and_grouped_by_a_shuffle_is_shuffled_once() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE t (k BIGINT, v BIGINT)").await.unwrap();
        for i in 0..4 {
            c.sql(0, &format!("INSERT INTO t SELECT i, i % 97 FROM generate_series({}, {}) AS s(i)", i * 1000, i * 1000 + 999)).await.unwrap();
            c.ask(0, "POST", "/tier", vec![]).await.unwrap(); // (a file each: something to deal out)
        }
        for m in 1..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(4000) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        // (q65: grouped, then grouped again and joined to itself; q57: grouped and ranked, then joined to itself by rank)
        let regrouped = "WITH g AS (SELECT k % 500 AS a, v, sum(k) AS s FROM t GROUP BY k % 500, v) \
                         SELECT x.a, x.v, x.s FROM g x JOIN (SELECT v, avg(s) AS m FROM g GROUP BY v) y ON x.v = y.v WHERE x.s > 1.5 * y.m \
                         ORDER BY x.s DESC, x.a, x.v LIMIT 20";
        let ranked = "WITH v1 AS (SELECT v, k % 7 AS d, sum(k) AS s, rank() OVER (PARTITION BY v ORDER BY k % 7) AS rn FROM t GROUP BY v, k % 7) \
                      SELECT a.v, a.d, a.s, b.s AS before FROM v1 a JOIN v1 b ON a.v = b.v AND a.rn = b.rn + 1 \
                      ORDER BY a.s - b.s, a.v, a.d LIMIT 20";
        // (q65 as it is: the regrouped use joined to a whole table, `store`, first. `d` holds half the keys: its keys,
        // let into the copy, would drop rows from the use it isn't joined to)
        c.sql(0, "CREATE TABLE d AS SELECT v, 'd' || v AS name FROM generate_series(0, 48) AS s(v)").await.unwrap();
        let joined = "WITH g AS (SELECT k % 500 AS a, v, sum(k) AS s FROM t GROUP BY k % 500, v) \
                      SELECT d.name, x.a, x.s FROM d JOIN (SELECT v, avg(s) AS m FROM g GROUP BY v) y ON d.v = y.v JOIN g x ON x.v = y.v \
                      WHERE x.s > 1.5 * y.m ORDER BY x.s DESC, x.a, d.name LIMIT 20";
        let besides = "WITH g AS (SELECT k % 500 AS a, v, sum(k) AS s FROM t GROUP BY k % 500, v) \
                       SELECT 'joined' AS u, count(*) AS n, sum(g.s) AS s FROM d JOIN g ON d.v = g.v UNION ALL SELECT 'all', count(*), sum(s) FROM g ORDER BY u";
        // (the controls, q23's and q59's shapes: a filtered side may drop most of a use's rows before its shuffle, joined
        // to it or to a join above it, so it keeps its own)
        let filtered = besides.replace("ON d.v = g.v", "ON d.v = g.v WHERE d.name LIKE 'd1%'");
        let above = besides.replace("ON d.v = g.v", "ON d.v = g.v JOIN d f ON f.v = g.v WHERE f.name LIKE 'd1%'");
        for (q, across) in [(regrouped, true), (ranked, true), (joined, true), (besides, true), (filtered.as_str(), false), (above.as_str(), false)] {
            let one = c.ask(0, "POST", "/sql?spread=0", q.as_bytes().to_vec()).await.unwrap();
            let spread = c.ask(0, "POST", "/sql?spread=1", q.as_bytes().to_vec()).await.unwrap();
            assert_eq!((one.0, spread.0), (200, 200), "seed {seed}: {}", String::from_utf8_lossy(&spread.1));
            let (one, spread): (serde_json::Value, serde_json::Value) = (serde_json::from_slice(&one.1).unwrap(), serde_json::from_slice(&spread.1).unwrap());
            assert_eq!(spread, one, "seed {seed}: {q}");
            assert!(!rows(&one).is_empty(), "seed {seed}: {q} answers rows");
            if q == besides {
                // (every row of `t` in its own group: k % 500 and k % 97 tell each k below 48,500 apart)
                assert_eq!((rows(&one)[0]["n"].as_i64(), rows(&one)[0]["s"].as_i64()), (Some(4000), Some(7_998_000)), "seed {seed}: {one}");
            }
            let (status, explained) = c.ask(0, "POST", "/sql?spread=1", format!("EXPLAIN ANALYZE {q}").into_bytes()).await.unwrap();
            assert_eq!(status, 200, "seed {seed}: {}", String::from_utf8_lossy(&explained));
            let explained: serde_json::Value = serde_json::from_slice(&explained).unwrap();
            // (a copy held above an exchange: the lines below a ReuseExec, more indented, up to the next as indented)
            let held_across = rows(&explained).iter().filter_map(|r| r["plan"].as_str()).any(|plan| {
                let lines: Vec<&str> = plan.lines().collect();
                lines.iter().enumerate().filter(|(_, l)| l.trim_start().starts_with("ReuseExec")).any(|(i, l)| {
                    let indent = |l: &str| l.len() - l.trim_start().len();
                    lines[i + 1..].iter().take_while(|m| indent(m) > indent(l)).any(|m| m.contains("ExchangeExec"))
                })
            });
            assert_eq!(held_across, across, "seed {seed}: {q} holds its CTE across its shuffle\n{explained:#}");
        }
        println!("seed {seed}: a CTE named twice, grouped by a shuffle, shuffled once and held for both uses");
    }
}

/// A follower's reader asks the bucket for no manifest newer than the one the leader's stream says is the newest, and
/// reads SlateDB's GC boundary only once a newer one was published (`Kv::heard`). Idle, each follower read both every
/// second for nothing: 12-02, 4.5 of an idle 3-node lake's 8.7 requests a second. A manifest the leader writes still
/// reaches them at once: a CHECKPOINT's flush is read by each follower within a few seconds.
#[tokio::test(start_paused = true)]
async fn an_idle_followers_reader_asks_the_bucket_nothing_the_leaders_stream_answered() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE t (id BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1), (2)").await.unwrap();
        for m in 1..3 {
            c.until(&format!("member {m} sees the rows"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(2) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let reads = |m: usize| c.node(m).map_or(0, |n| n.metrics.object_reads.load(std::sync::atomic::Ordering::Relaxed));
        tokio::time::sleep(Duration::from_secs(5)).await;
        let before = [reads(1), reads(2)];
        tokio::time::sleep(Duration::from_secs(30)).await;
        let idle = [reads(1) - before[0], reads(2) - before[1]];
        // (6 each on 12-02, about one read in 5 s; polling the bucket every second, each read it 65 times)
        assert!(idle.iter().all(|&n| n <= 12), "seed {seed}: idle for 30 s, the followers read the bucket {idle:?} times");
        let before = [reads(1), reads(2)];
        c.sql(0, "INSERT INTO t VALUES (3)").await.unwrap();
        c.sql(0, "CHECKPOINT").await.unwrap(); // (the memtable flushed: a new manifest)
        for m in 1..3 {
            c.until(&format!("member {m} reads the flush's manifest"), Duration::from_secs(5), || async { reads(m) > before[m - 1] }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        println!("seed {seed}: idle for 30 s, the followers read the bucket {idle:?} times");
    }
}

/// A leader answers its catalog's idle polls from what it wrote and last read (`kv::slate`'s `Own`): its writer, compactor
/// and compactor's worker each poll the bucket every 5 or 10 s for the manifest or compactions file after the newest and
/// read the GC boundary beside it, 46 of a lone leader's 82 reads in 30 s idle (12-02). It asks the bucket again every
/// 30 s, and its writes still go: a CHECKPOINT after its idle flushes a new manifest.
#[tokio::test(start_paused = true)]
async fn an_idle_leader_answers_its_catalogs_polls_from_what_it_wrote() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE t (id BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1), (2)").await.unwrap();
        let reads = || c.node(0).map_or(0, |n| n.metrics.object_reads.load(std::sync::atomic::Ordering::Relaxed));
        tokio::time::sleep(Duration::from_secs(20)).await;
        let before = reads();
        tokio::time::sleep(Duration::from_secs(30)).await;
        let idle = reads() - before;
        // (40 on 12-02: the inbox's bell every second, the term's every 5 s, and the catalog's 4; 82 before)
        assert!(idle <= 48, "seed {seed}: idle for 30 s, the leader read the bucket {idle} times");
        c.sql(0, "INSERT INTO t VALUES (3)").await.unwrap();
        c.sql(0, "CHECKPOINT").await.unwrap();
        assert_eq!(count(&c, 0, "t").await, Some(3), "seed {seed}: its writes go on");
        println!("seed {seed}: idle for 30 s, the leader read the bucket {idle} times");
    }
}

/// I9d: a member stopped between an own Iceberg table's next metadata file and its pointer's move: started again, the table
/// reads as it was (the file it wrote is named by nothing); the INSERT sent again under its job lands once, and once more is
/// answered as the duplicate it is.
#[tokio::test(start_paused = true)]
async fn a_stop_between_an_own_tables_metadata_and_its_pointer_leaves_the_old_snapshot() {
    for seed in seeds() {
        let c = Cluster::new(seed, 1);
        c.start(0).await.unwrap();
        c.sql(0, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
        c.sql(0, "INSERT INTO ice VALUES (1)").await.unwrap();
        let insert = || c.ask(0, "POST", "/sql?job=ice-2", b"INSERT INTO ice VALUES (2)".to_vec());
        c.faults(0).stop_at("after_own_metadata_put", 1.0);
        let _ = insert().await; // (stopped before it answers)
        assert!(!c.up(0), "seed {seed}: the member stopped between its metadata and its pointer\n{}", c.met());
        c.faults(0).stop_at("after_own_metadata_put", 0.0);
        c.kill(0);
        c.start(0).await.unwrap();
        assert_eq!(count(&c, 0, "ice").await, Some(1), "seed {seed}: the old snapshot\n{}", c.met());
        for _ in 0..2 {
            let (status, body) = insert().await.unwrap();
            assert!((200..300).contains(&status), "seed {seed}: {status} {}", String::from_utf8_lossy(&body));
        }
        assert_eq!(count(&c, 0, "ice").await, Some(2), "seed {seed}: the INSERT sent again landed once\n{}", c.met());
    }
}

/// A member that claims the next term leads it beside its old node, in place (ADR-077 part 2): its supervisor never goes
/// through `Restarting`, a new node of it leads, its old node drains and halts once idle, and a write through the new leader
/// commits.
#[tokio::test(start_paused = true)]
async fn a_claimer_leads_beside_its_old_node() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        for m in 1..3 {
            c.until(&format!("member {m} sees the row"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(1) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let before: Vec<std::sync::Arc<crate::node_state::NodeState>> = (1..3).map(|m| c.node(m).expect("member runs")).collect();
        let old = |m: usize| before[m - 1].clone();
        c.kill(0);
        let killed = crate::clock::Instant::now();
        let mut restarting = [false; 3]; // (per member: its supervisor was `Restarting` at some poll of the window)
        let m = loop {
            for m in 1..3 {
                restarting[m] |= matches!(c.state(m), crate::node::State::Restarting(_));
            }
            if let Some(m) = leader_of(&c, 1..3).await {
                break m;
            }
            assert!(killed.elapsed() < Duration::from_secs(60), "seed {seed}: no member led within 60 s of the kill\n{}", c.met());
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let other = 3 - m;
        assert!(!restarting[m], "seed {seed}: member {m}'s supervisor went through Restarting to lead\n{}", c.met());
        let new = c.node(m).expect("the member that leads runs a node");
        assert_ne!(new.id, old(m).id, "seed {seed}: member {m} leads on its old node\n{}", c.met());
        let first = std::cell::Cell::new(None);
        c.until("the new leader's write commits", Duration::from_secs(60), || async {
            let ok = c.sql(other, "INSERT INTO t VALUES (2)").await.is_ok(); // (through the follower: it may answer 503 while it follows the new term)
            if ok {
                first.set(Some(killed.elapsed()));
            }
            ok
        })
        .await
        .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        println!("seed {seed}: the new leader's first commit {:.2} s after the kill", first.get().expect("set once committed").as_secs_f64());
        for live in [m, other] {
            c.until(&format!("member {live} counts 2 rows"), Duration::from_secs(30), || async { count(&c, live, "t").await == Some(2) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
        }
        assert!(old(m).drain.draining(), "seed {seed}: member {m}'s old node isn't draining after its new node took over\n{}", c.met());
        c.until(&format!("member {m}'s old node halts once idle"), Duration::from_secs(60), || async { old(m).tasks.ended() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
        assert!(c.node(m).is_some_and(|n| n.id == new.id), "seed {seed}: member {m}'s node changed as its old node halted\n{}", c.met());
    }
}

/// A node its host halted can still meet trouble: a door's connection task outlives the halt and finds the catalog
/// fenced after the next start (audit 12-20 M1). That trouble ends it alone (`Native::retired`): its late restart and its
/// late stop leave the node its host runs now as it is. Member 1 restarts in place; then its halted node asks a restart
/// and a stop, and for 10 s member 1 keeps its new node, never `Restarting` or `Failed`, and a write through it commits.
#[tokio::test(start_paused = true)]
async fn a_halted_nodes_late_trouble_leaves_its_hosts_new_node_alone() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        let old = c.node(1).expect("member 1 runs");
        asked_to_restart(&old, "a test's restart in place");
        c.until("member 1 restarted in place, and its old node halted", Duration::from_secs(60), || async {
            old.tasks.ended() && c.node(1).is_some_and(|n| n.id != old.id) && c.role(1).await.is_some()
        })
        .await
        .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let new = c.node(1).expect("member 1 runs again");
        asked_to_restart(&old, "the halted node's late trouble");
        old.life.stop("the halted node's late stop".into());
        for s in 0..100 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let state = c.state(1);
            assert!(matches!(state, crate::node::State::Running), "seed {seed}: member 1 was {state:?} {:.1} s after its halted node's late trouble", s as f64 / 10.0);
            assert!(c.node(1).is_some_and(|n| n.id == new.id), "seed {seed}: member 1's node changed after its halted node's late trouble");
        }
        c.until("a write commits through member 1", Duration::from_secs(30), || async { c.sql(1, "INSERT INTO t VALUES (1)").await.is_ok() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
}

/// `node`'s restart asked from the test, as a task of its own asks it: the asker unwinds (`Restarting`), caught here.
fn asked_to_restart(node: &crate::node_state::NodeState, why: &str) {
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> () { node.life.restart(why, &[]) }));
    assert!(unwound.is_err(), "a restart unwinds the one that asked it");
}

/// The first of `members` that says it leads (`role`), or None: what the polls of the handover tests ask each time.
async fn leader_of(c: &Cluster, members: impl IntoIterator<Item = usize>) -> Option<usize> {
    for m in members {
        if c.role(m).await.as_deref() == Some("leader") {
            return Some(m);
        }
    }
    None
}

/// When a claim's start beside its old node fails (`PONDRA_TEST_FAIL_BESIDE`), the claimer restarts in place as a claim did
/// before, takes its term back, and the cluster has one leader and every write lands once.
#[tokio::test(start_paused = true)]
async fn a_failed_lead_beside_falls_back_to_a_restart() {
    for seed in seeds() {
        let c = Cluster::new(seed, 3);
        c.set_setting("PONDRA_TEST_FAIL_BESIDE", "1");
        for m in 0..3 {
            c.start(m).await.unwrap();
        }
        c.until("the leader hears all three", Duration::from_secs(30), || async { c.known(0).await == 3 }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        for i in 0..10 {
            insert_once(&c, seed, 1, i).await;
        }
        c.kill(0);
        let killed = crate::clock::Instant::now();
        let mut restarting = [false; 3]; // (per member: its supervisor was `Restarting` at some poll)
        let m = loop {
            for m in 1..3 {
                restarting[m] |= matches!(c.state(m), crate::node::State::Restarting(_));
            }
            let mut leaders = Vec::new();
            for m in 1..3 {
                if c.role(m).await.as_deref() == Some("leader") {
                    leaders.push(m);
                }
            }
            if let [m] = leaders[..] {
                break m;
            }
            assert!(killed.elapsed() < Duration::from_secs(60), "seed {seed}: not exactly one of members 1 and 2 led within 60 s of the kill (leaders: {leaders:?})\n{}", c.met());
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(restarting[m], "seed {seed}: member {m} never restarted: the fallback didn't run\n{}", c.met());
        let other = 3 - m;
        for i in 10..20 {
            insert_once(&c, seed, other, i).await;
        }
        for live in [m, other] {
            c.until(&format!("member {live} counts 20 rows"), Duration::from_secs(30), || async { count(&c, live, "t").await == Some(20) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
        }
        let term = c.stats(m).await.and_then(|s| s["term"].as_u64());
        assert_eq!(term, Some(2), "seed {seed}: member {m} leads term {term:?}, not the term it claimed (2)\n{}", c.met());
    }
}

/// One single-row INSERT of `i` through member `m`, sent again only when it answered nothing (`c.ask` errs): an answered
/// statement is never sent twice, and an answer other than success fails the test.
async fn insert_once(c: &Cluster, seed: u64, m: usize, i: i64) {
    let stmt = format!("INSERT INTO t VALUES ({i})");
    c.until(&format!("row {i} lands"), Duration::from_secs(60), || async {
        match c.ask(m, "POST", "/sql", stmt.clone().into_bytes()).await {
            Ok((status, body)) => {
                assert!((200..300).contains(&status), "seed {seed}: row {i} answered {status}: {}\n{}", String::from_utf8_lossy(&body), c.met());
                true
            }
            Err(_) => false,
        }
    })
    .await
    .unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
}

/// A statement reading on the claimer's old node counts under the new leader: the new lake adopted the old lake's
/// `Readings`, so the new leader sees the old node's statement as its own, and it ends there as the old one's end.
#[tokio::test(start_paused = true)]
async fn a_claimers_old_reading_counts_under_its_new_leader() {
    for seed in seeds() {
        let c = three(seed).await;
        c.sql(0, "CREATE TABLE t (k BIGINT)").await.unwrap();
        c.sql(0, "INSERT INTO t VALUES (1)").await.unwrap();
        for m in 1..3 {
            c.until(&format!("member {m} sees the row"), Duration::from_secs(30), || async { count(&c, m, "t").await == Some(1) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        let began = crate::log::now_ms(); // (the clock `Readings` starts its statements on)
        let r1 = c.reading(1).unwrap_or_else(|| panic!("seed {seed}: member 1 serves"));
        let r2 = c.reading(2).unwrap_or_else(|| panic!("seed {seed}: member 2 serves"));
        c.kill(0);
        let killed = crate::clock::Instant::now();
        let m = loop {
            if let Some(m) = leader_of(&c, 1..3).await {
                break m;
            }
            assert!(killed.elapsed() < Duration::from_secs(90), "seed {seed}: no member led within 90 s of the kill\n{}", c.met());
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let oldest = c.oldest_read(m);
        assert!(oldest.is_some_and(|at| at <= began + 1000), "seed {seed}: member {m} leads and its oldest read is {oldest:?}, not the old node's statement from {began}\n{}", c.met());
        if m == 1 {
            drop(r1);
        } else {
            drop(r2);
        }
        c.until("the old node's statement ends for the new leader", Duration::from_secs(5), || async { c.oldest_read(m).is_none() }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}\n{}", c.met()));
    }
}

/// Is the write of `steps` in, sent through member `m` until it is; or refused, as its parent isn't there or a child names it (23503)?
/// `steps`: the statements of one session, or `/append/…`, a line break and its rows. One sent back (40001) or cut short by a kill goes
/// again, in a session of its own; its own key there already (23505) is its first try's.
async fn stands(c: &Cluster, seed: u64, m: usize, name: &str, steps: &[String]) -> bool {
    for tries in 0..150 {
        let (mut said, session) = ("no answer".to_string(), format!("{name}-{tries:03}"));
        for step in steps.iter().filter(|_| c.up(m)) {
            said = match step.split_once('\n') {
                Some((path, rows)) => match c.ask_with(m, "POST", path, &[], rows.as_bytes().to_vec()).await {
                    Ok((200..=299, ..)) => "ok".into(),
                    Ok((status, code, _)) => code.unwrap_or_else(|| format!("status {status}")),
                    Err(_) => "no answer".into(),
                },
                None => c.code_in(m, &session, step).await,
            };
            if said != "ok" {
                break;
            }
        }
        if steps.len() > 1 && said != "ok" && c.up(m) {
            c.code_in(m, &session, "ROLLBACK").await; // (its locks go now)
        }
        match said.as_str() {
            "ok" | "23505" => return true,
            "23503" => return false,
            _ => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
    panic!("seed {seed}: {name} through member {m} never ended\n{}", c.met())
}

/// Tables `p` (`keys` rows, from 0), and `c` and `a`, a keyed and an append child of it, seen by all three members, whose calls to the
/// bucket and to each other take a few ms from then on: a look and the flush that says it are apart.
async fn family(c: &Cluster, seed: u64, keys: u64) {
    for sql in ["CREATE TABLE p (id BIGINT PRIMARY KEY, v BIGINT)", "CREATE TABLE c (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p)", "CREATE TABLE a (id BIGINT, pid BIGINT REFERENCES p)"] {
        c.sql(0, sql).await.unwrap_or_else(|e| panic!("seed {seed}: {sql}: {e}"));
    }
    c.sql(0, &format!("INSERT INTO p SELECT i, 0 FROM generate_series(0, {}) AS s(i)", keys - 1)).await.unwrap();
    for m in 0..3 {
        c.until(&format!("member {m} sees the parents"), Duration::from_secs(30), || async { count(c, m, "p").await == Some(keys as i64) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        c.faults(m).far(Duration::from_millis(2));
        c.faults(m).set(super::faults::Op::Call, Odds { slow: Duration::from_millis(6), ..Default::default() });
    }
}

/// Invariant 537: a child's row and the delete of its parent, at once, by every way each can go, from three members, the leader
/// killed in the middle: one of the two goes through, never both, never neither, and what each was told is so on every member.
#[tokio::test(start_paused = true)]
async fn a_childs_row_and_its_parents_delete_never_both_land() {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    const KEYS: u64 = 30; // (each member's)
    for seed in seeds() {
        let c = three(seed).await;
        family(&c, seed, 3 * KEYS).await;
        let (cluster, done) = (&c, AtomicUsize::new(0));
        let done = &done;
        let pairs = |m: usize| async move {
            let (mut roll, mut told) = (seed.wrapping_mul(31).wrapping_add(m as u64), vec![]);
            for i in 0..KEYS {
                let mut next = |n: u64| {
                    roll = roll.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                    (roll >> 33) % n
                };
                let k = m as u64 * KEYS + i;
                let (child, parent, by, first, late) = (next(5), next(4), next(3) as usize, next(2) == 0, Duration::from_millis(next(16)));
                let child = match child {
                    0 => vec![format!("INSERT INTO c VALUES ({k}, {k})")],
                    1 => vec!["BEGIN".to_string(), format!("INSERT INTO c VALUES ({k}, {k})"), "COMMIT".to_string()],
                    2 => vec![format!("/append/a?producer=door-{k}&seq=1\n{{\"id\": {k}, \"pid\": {k}}}")],
                    3 => vec![format!("INSERT INTO a SELECT i, i FROM generate_series({k}, {k}) AS s(i)")],
                    _ => vec![format!("MERGE INTO a USING (SELECT {k} AS k) AS s ON false WHEN NOT MATCHED THEN INSERT (id, pid) VALUES (s.k, s.k)")],
                };
                let parent = match parent {
                    0 => vec![format!("DELETE FROM p WHERE id = {k}")],
                    1 => vec!["BEGIN".to_string(), format!("DELETE FROM p WHERE id = {k}"), "COMMIT".to_string()],
                    2 => vec![format!("UPDATE p SET id = id + 1000 WHERE id = {k}")],
                    _ => vec![format!("MERGE INTO p USING (SELECT {k} AS k) AS s ON p.id = s.k WHEN MATCHED THEN DELETE")],
                };
                let (waits, goes) = if first { (Duration::ZERO, late) } else { (late, Duration::ZERO) };
                let (came, went) = futures::join!(
                    async {
                        tokio::time::sleep(waits).await;
                        stands(cluster, seed, m, &format!("the-child-of-{k:03}"), &child).await
                    },
                    async {
                        tokio::time::sleep(goes).await;
                        stands(cluster, seed, by, &format!("the-parent-{k:03}"), &parent).await
                    }
                );
                assert_ne!(came, went, "seed {seed}: of {child:?} (member {m}) and {parent:?} (member {by}) one goes through\n{}", cluster.met());
                told.push((k, came));
                done.fetch_add(1, Relaxed);
            }
            told
        };
        let chaos = async {
            while done.load(Relaxed) < KEYS as usize {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let lead = leader_of(&c, 0..3).await.unwrap_or_else(|| panic!("seed {seed}: no member leads\n{}", c.met()));
            c.kill(lead);
            tokio::time::sleep(Duration::from_secs(6)).await;
            c.start(lead).await.unwrap();
        };
        let (told, ()) = futures::join!(futures::future::join_all((0..3).map(pairs)), chaos);
        let told: Vec<(u64, bool)> = told.into_iter().flatten().collect();
        for m in 0..3 {
            let right = || async {
                let Ok(a) = c.sql(m, "SELECT 'p' AS t, id FROM p UNION ALL SELECT 'c' AS t, pid AS id FROM c UNION ALL SELECT 'c' AS t, pid AS id FROM a").await else { return false };
                let of = |t: &str| rows(&a).iter().filter(|r| r["t"] == t).filter_map(|r| r["id"].as_u64()).collect::<BTreeSet<u64>>();
                let (parents, children) = (of("p"), of("c"));
                children.is_subset(&parents) && told.iter().all(|(k, came)| children.contains(k) == *came && parents.contains(k) == *came)
            };
            c.until(&format!("member {m} has what was told, and no child without its parent"), Duration::from_secs(30), right).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        }
        println!("seed {seed}: of {} pairs {} children came in and the other parents went, the leader killed once", told.len(), told.iter().filter(|(_, came)| *came).count());
    }
}

/// Invariant 537, for the key itself: made on one member while its parent loses a row through another and its child takes one that names it
/// through the third, it either finds the orphan (23503) or leaves none; and from then on each member holds both sides to it.
#[tokio::test(start_paused = true)]
async fn a_key_made_while_its_tables_are_written_leaves_no_orphan() {
    for seed in seeds() {
        let c = three(seed).await;
        let mut kept = 0;
        for r in 0..12u64 {
            for sql in [format!("CREATE TABLE p{r} (id BIGINT PRIMARY KEY)"), format!("CREATE TABLE c{r} (pid BIGINT)"), format!("INSERT INTO p{r} VALUES (1), (2)")] {
                c.sql(0, &sql).await.unwrap_or_else(|e| panic!("seed {seed}: {sql}: {e}"));
            }
            for m in 0..3 {
                c.until(&format!("member {m} sees round {r}"), Duration::from_secs(30), || async { count(&c, m, &format!("p{r}")).await == Some(2) && count(&c, m, &format!("c{r}")).await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
                c.faults(m).far(Duration::from_millis(2));
                c.faults(m).set(super::faults::Op::Call, Odds { slow: Duration::from_millis(6), ..Default::default() });
            }
            // (each goes first in a third of the rounds)
            let cluster = &c;
            let at = |n: u64, m: usize, sql: String| async move {
                tokio::time::sleep(Duration::from_millis((r + n) % 3 * 5)).await;
                let said = cluster.code_in(m, &format!("round-{r:02}-on-member-{m}"), &sql).await;
                assert!(["ok", "23503", "40001"].contains(&said.as_str()), "seed {seed}: {sql} said {said}\n{}", cluster.met());
                said
            };
            let (made, _, _) = futures::join!(
                at(0, (seed + r) as usize % 3, format!("ALTER TABLE c{r} ADD CONSTRAINT k FOREIGN KEY (pid) REFERENCES p{r} (id)")),
                at(1, (seed + r + 1) as usize % 3, format!("DELETE FROM p{r} WHERE id = 1")),
                at(2, (seed + r + 2) as usize % 3, format!("INSERT INTO c{r} VALUES (1)"))
            );
            if made != "ok" {
                continue; // (it found the orphan, or was sent back)
            }
            kept += 1;
            let orphans = format!("SELECT count(*) AS n FROM c{r} LEFT ANTI JOIN p{r} ON p{r}.id = c{r}.pid");
            assert_eq!(c.sql(0, &orphans).await.ok().and_then(|a| rows(&a).first()?["n"].as_i64()), Some(0), "seed {seed}: round {r}\n{}", c.met());
            // (a member that hasn't seen the key yet is sent back by the leader, 40001, and says the same as the others once it has)
            let (one, other) = (r as usize % 3, (r as usize + 1) % 3);
            for (m, sql, goes_in) in [(one, format!("INSERT INTO c{r} VALUES (2)"), true), (other, format!("DELETE FROM p{r} WHERE id = 2"), false), (other, format!("INSERT INTO c{r} VALUES (3)"), false)] {
                assert_eq!(stands(&c, seed, m, &format!("after-round-{r:02}"), std::slice::from_ref(&sql)).await, goes_in, "seed {seed}: {sql} through member {m}\n{}", c.met());
            }
        }
        assert!(kept > 0, "seed {seed}: no round kept its key");
    }
}

/// Invariant 564, in the sim: a DEFERRABLE key, its child and its parent raced from two members. One transaction puts the child in
/// before its parent, beside a child of a parent that was there (BEGIN, the children, the parent, COMMIT); another deletes that second
/// parent, which nothing had looked up since. The transaction stands whole or not at all.
/// A child and its parent's delete never both land, so no child is left naming a parent that is gone, whichever came first.
#[tokio::test(start_paused = true)]
async fn a_deferred_child_put_in_before_its_parent_and_the_parents_delete_leave_no_orphan() {
    for seed in seeds() {
        let c = three(seed).await;
        let mut kept = 0;
        for r in 0..12u64 {
            // (the parent has 1 and 2 committed; the children name 3 and 1, a key that is DEFERRABLE INITIALLY DEFERRED)
            for sql in [format!("CREATE TABLE dp{r} (id BIGINT PRIMARY KEY)"), format!("CREATE TABLE dc{r} (pid BIGINT CONSTRAINT k REFERENCES dp{r} DEFERRABLE INITIALLY DEFERRED)"), format!("INSERT INTO dp{r} VALUES (1), (2)")] {
                c.sql(0, &sql).await.unwrap_or_else(|e| panic!("seed {seed}: {sql}: {e}"));
            }
            for m in 0..3 {
                c.until(&format!("member {m} sees round {r}"), Duration::from_secs(30), || async { count(&c, m, &format!("dp{r}")).await == Some(2) && count(&c, m, &format!("dc{r}")).await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
                c.faults(m).far(Duration::from_millis(2));
                c.faults(m).set(super::faults::Op::Call, Odds { slow: Duration::from_millis(6), ..Default::default() });
            }
            let cluster = &c;
            // (the child's transaction: its statements in one session, which a 40001 or a kill sends again, `stands`)
            let put_in = ["BEGIN".to_string(), format!("INSERT INTO dc{r} VALUES (3), (1)"), format!("INSERT INTO dp{r} VALUES (3)"), "COMMIT".to_string()];
            let at = |n: u64, m: usize, sql: String| async move {
                tokio::time::sleep(Duration::from_millis((r + n) % 3 * 5)).await;
                let said = cluster.code_in(m, &format!("deferred-round-{r:02}-on-member-{m}"), &sql).await;
                assert!(["ok", "23503", "40001"].contains(&said.as_str()), "seed {seed}: {sql} said {said}\n{}", cluster.met());
                said
            };
            // (the child goes in first in a third of the rounds, as the delete does in another third)
            let went = async {
                tokio::time::sleep(Duration::from_millis((r % 3) * 5)).await;
                stands(cluster, seed, (seed + r) as usize % 3, &format!("deferred-put-in-{r:02}"), &put_in).await
            };
            let (went, _) = futures::join!(went, at(1, (seed + r + 1) as usize % 3, format!("DELETE FROM dp{r} WHERE id = 1")));
            // (the child naming 3 and the parent 3 are both in when the transaction stood, and neither when it didn't)
            let child_in = format!("SELECT count(*) AS n FROM dc{r} WHERE pid = 3");
            let parent_in = format!("SELECT count(*) AS n FROM dp{r} WHERE id = 3");
            let (kids, dads) = (rows(&c.sql(0, &child_in).await.unwrap())[0]["n"].as_i64().unwrap(), rows(&c.sql(0, &parent_in).await.unwrap())[0]["n"].as_i64().unwrap());
            assert_eq!((kids, dads), (went as i64, went as i64), "seed {seed}: round {r}: child and parent in together, exactly when the transaction stood\n{}", c.met());
            let orphans = format!("SELECT count(*) AS n FROM dc{r} LEFT ANTI JOIN dp{r} ON dp{r}.id = dc{r}.pid WHERE dc{r}.pid IS NOT NULL");
            assert_eq!(c.sql(0, &orphans).await.ok().and_then(|a| rows(&a).first()?["n"].as_i64()), Some(0), "seed {seed}: round {r}\n{}", c.met());
            if !went {
                continue; // (the delete went first: nothing of the children is in)
            }
            kept += 1;
            // (after it: a child naming the parent goes in on any member, a parent named by a child is refused, a child naming nothing is refused)
            let (one, other) = (r as usize % 3, (r as usize + 1) % 3);
            for (m, sql, goes_in) in [(one, format!("INSERT INTO dc{r} VALUES (2)"), true), (other, format!("DELETE FROM dp{r} WHERE id = 2"), false), (other, format!("INSERT INTO dc{r} VALUES (9)"), false)] {
                assert_eq!(stands(&c, seed, m, &format!("after-deferred-round-{r:02}"), std::slice::from_ref(&sql)).await, goes_in, "seed {seed}: {sql} through member {m}\n{}", c.met());
            }
        }
        assert!(kept > 0, "seed {seed}: no round let its child in");
    }
}

/// Invariant 537, for a key made in a transaction: BEGIN, the key, COMMIT, while its parent loses a row through another member and its
/// child takes one that names that row through the third. The key lands whole or not at all (its COMMIT is refused 23503, or sent back
/// 40001 and run again); when it lands no orphan is there, and from then on each member holds both sides to it.
#[tokio::test(start_paused = true)]
async fn a_key_made_in_a_transaction_while_its_tables_are_written_leaves_no_orphan() {
    for seed in seeds() {
        let c = three(seed).await;
        let mut kept = 0;
        for r in 0..12u64 {
            for sql in [format!("CREATE TABLE tp{r} (id BIGINT PRIMARY KEY)"), format!("CREATE TABLE tc{r} (pid BIGINT)"), format!("INSERT INTO tp{r} VALUES (1), (2)")] {
                c.sql(0, &sql).await.unwrap_or_else(|e| panic!("seed {seed}: {sql}: {e}"));
            }
            for m in 0..3 {
                c.until(&format!("member {m} sees round {r}"), Duration::from_secs(30), || async { count(&c, m, &format!("tp{r}")).await == Some(2) && count(&c, m, &format!("tc{r}")).await == Some(0) }).await.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
                c.faults(m).far(Duration::from_millis(2));
                c.faults(m).set(super::faults::Op::Call, Odds { slow: Duration::from_millis(6), ..Default::default() });
            }
            let cluster = &c;
            // (the key's transaction: its statements in one session, which a 40001 or a kill sends again, `stands`)
            let key = ["BEGIN".to_string(), format!("ALTER TABLE tc{r} ADD CONSTRAINT k FOREIGN KEY (pid) REFERENCES tp{r} (id)"), "COMMIT".to_string()];
            let at = |n: u64, m: usize, sql: String| async move {
                tokio::time::sleep(Duration::from_millis((r + n) % 3 * 5)).await;
                let said = cluster.code_in(m, &format!("round-{r:02}-on-member-{m}"), &sql).await;
                assert!(["ok", "23503", "40001"].contains(&said.as_str()), "seed {seed}: {sql} said {said}\n{}", cluster.met());
                said
            };
            // (the key goes first in a third of the rounds, as the others do)
            let made = async {
                tokio::time::sleep(Duration::from_millis((r % 3) * 5)).await;
                stands(cluster, seed, (seed + r) as usize % 3, &format!("keyed-round-{r:02}"), &key).await
            };
            let (made, gone, put) = futures::join!(
                made,
                at(1, (seed + r + 1) as usize % 3, format!("DELETE FROM tp{r} WHERE id = 1")),
                at(2, (seed + r + 2) as usize % 3, format!("INSERT INTO tc{r} VALUES (1)"))
            );
            if !made {
                continue; // (the COMMIT found the orphan, or it was refused 23503 at the key's own statement)
            }
            kept += 1;
            let orphans = format!("SELECT count(*) AS n FROM tc{r} LEFT ANTI JOIN tp{r} ON tp{r}.id = tc{r}.pid");
            assert_eq!(c.sql(0, &orphans).await.ok().and_then(|a| rows(&a).first()?["n"].as_i64()), Some(0), "seed {seed}: round {r}: the DELETE said {gone}, the INSERT {put}\n{}", c.met());
            // (after it: a row with its parent goes in on any member, and a parent named by a row, or a row with none, is refused)
            let (one, other) = (r as usize % 3, (r as usize + 1) % 3);
            for (m, sql, goes_in) in [(one, format!("INSERT INTO tc{r} VALUES (2)"), true), (other, format!("DELETE FROM tp{r} WHERE id = 2"), false), (other, format!("INSERT INTO tc{r} VALUES (3)"), false)] {
                assert_eq!(stands(&c, seed, m, &format!("after-tx-round-{r:02}"), std::slice::from_ref(&sql)).await, goes_in, "seed {seed}: {sql} through member {m}\n{}", c.met());
            }
        }
        assert!(kept > 0, "seed {seed}: no round kept its key");
    }
}

/// What a parent that loses other keys all the time costs its children's doors: a batch sent back is looked up again by its node
/// (`writer::looked_again`), and past that its client sends it again (40001). Each batch is in once. How many came back to their client
/// is printed, with how many keys went meanwhile: no bound is asserted (`let_go` is a table's, not a key's).
#[tokio::test(start_paused = true)]
async fn a_busy_parents_children_go_in_once_each() {
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    for seed in seeds() {
        let c = three(seed).await;
        family(&c, seed, 3000).await;
        let ended = AtomicBool::new(false);
        let door = async {
            let mut back = 0;
            for seq in 1..=100u64 {
                let (path, body) = (format!("/append/a?producer=door&seq={seq}&prev={}", seq - 1), format!("{{\"id\": {seq}, \"pid\": {}}}", seq % 100));
                let mut tries = 0;
                loop {
                    match c.ask_with(1, "POST", &path, &[], body.clone().into_bytes()).await {
                        Ok((200..=299, ..)) => break,
                        Ok((_, Some(code), _)) if code == "40001" => back += 1,
                        other => panic!("seed {seed}: batch {seq}: {other:?}\n{}", c.met()),
                    }
                    tries += 1;
                    assert!(tries < 50, "seed {seed}: batch {seq} never went in\n{}", c.met());
                }
            }
            ended.store(true, Relaxed);
            back
        };
        let busy = async {
            let mut gone = 0;
            while !ended.load(Relaxed) && gone < 2900 {
                let sql = format!("DELETE FROM p WHERE id = {}", 100 + gone);
                assert_eq!(c.code_in(2, "the-session-that-deletes", &sql).await, "ok", "seed {seed}: {sql}\n{}", c.met());
                gone += 1;
            }
            gone
        };
        let (back, gone) = futures::join!(door, busy);
        let got = c.sql(0, "SELECT count(*) AS n, count(DISTINCT id) AS d FROM a").await.unwrap();
        assert_eq!(rows(&got).first(), Some(&serde_json::json!({"n": 100, "d": 100})), "seed {seed}: each batch once");
        println!("seed {seed}: {back} of 100 batches came back to their client while {gone} keys of their parent went");
    }
}
