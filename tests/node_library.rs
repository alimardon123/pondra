//! A node opened in this process (ADR-061, `library.rs`), in six checks run in order in one test: a
//! process opens one node at a time. `cargo test --release --test node_library`.
//! 1. A follower in this process takes over in place when its leader, another process, is killed: the
//!    node restarts itself, the write lands once, and the node leads afterwards.
//! 2. A panic in one of the node's own loops stops the node and says why, and this process stays; the
//!    lake opens again with the rows acked before the panic.
//! 3. ATTACH of a lake nobody leads needs the pondra program, which a host's process doesn't have: the
//!    error says so by name (invariant 62).
//! 4. A second node can't open while one is open: refused by name, and the first keeps running.
//! 5. A query that grows the host's process past its memory line (`PONDRA_MEMORY_MAX_GB`) is stopped with 53200, not
//!    the host (11-08 audit H3), and the node answers after.
//! 6. A host with an executor of its own, not tokio, asks from a plain thread, reads an answer's head and two of its
//!    pieces, and lets it go: the work stops (its memory comes back, the process goes quiet).
#![cfg(feature = "server")]
#![recursion_limit = "256"] // (as the program's: a node's futures are deep)
use pondra::library::{Opened, State};
use pondra::node::Options;
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

mod common;
use common::{free_addr, Leader};

/// Talks to nodes over HTTP. It has a runtime of its own, since `Opened::open` and `close` block the
/// thread that calls them: each request waits here for its answer, one at a time.
struct At {
    rt: tokio::runtime::Runtime,
    http: reqwest::Client,
}

/// What one request got. Status 0: no connection was made (the node isn't listening: it restarts, or
/// hasn't bound its port yet), so the node never had the request. Status 1: it was sent and no answer
/// came back (a reset, a timeout), so whether it ran isn't known.
struct Reply {
    status: u16,
    code: String, // (`x-pondra-sqlstate`)
    body: String,
}

impl Reply {
    /// How the notes name the answer: its status, and its SQLSTATE when it has one.
    fn label(&self) -> String {
        match (self.status, self.code.as_str()) {
            (0, _) => "no connection".into(),
            (1, _) => "no answer".into(),
            (s, "") => s.to_string(),
            (s, c) => format!("{s} {c}"),
        }
    }

    /// The `n` of a `count(*) AS n` answer that came with 200.
    fn count(&self) -> Option<i64> {
        if self.status != 200 {
            return None;
        }
        let rows: Vec<Value> = serde_json::from_str(&self.body).ok()?;
        rows.first()?.get("n")?.as_i64()
    }
}

impl At {
    fn new() -> At {
        At {
            rt: tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_stack_size(8 << 20).enable_all().build().unwrap(),
            // (a new connection for each request: no pooled one is left to a node that has gone)
            http: reqwest::Client::builder().pool_max_idle_per_host(0).build().unwrap(),
        }
    }

    /// What `request` got back.
    fn reply(&self, request: reqwest::RequestBuilder) -> Reply {
        self.rt.block_on(async {
            match request.send().await {
                Ok(r) => {
                    let status = r.status().as_u16();
                    let code = r.headers().get("x-pondra-sqlstate").and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
                    Reply { status, code, body: r.text().await.unwrap_or_default() }
                }
                Err(e) if e.is_connect() => Reply { status: 0, code: String::new(), body: e.to_string() },
                Err(e) => Reply { status: 1, code: String::new(), body: format!("sent, no answer: {e}") },
            }
        })
    }

    /// `sql` at `url`, waiting at most `within` for its answer.
    fn send_within(&self, url: &str, sql: &str, within: Duration) -> Reply {
        self.reply(self.http.post(format!("{url}/sql")).body(sql.to_string()).timeout(within))
    }

    fn send(&self, url: &str, sql: &str) -> Reply {
        self.send_within(url, sql, Duration::from_secs(20))
    }

    /// `sql` at `url`, which must answer 200.
    fn ok(&self, url: &str, sql: &str) {
        let r = self.send(url, sql);
        assert_eq!(r.status, 200, "{sql} at {url}: {} {}", r.label(), r.body);
    }

    fn get(&self, url: &str, path: &str) -> Reply {
        self.reply(self.http.get(format!("{url}{path}")).timeout(Duration::from_secs(5)))
    }

    /// The node's `/stats`, as a signed-out caller sees it.
    fn stats(&self, url: &str) -> Value {
        serde_json::from_str(&self.get(url, "/stats").body).unwrap_or(Value::Null)
    }

    /// Waits until `/ready` answers 200 (up to 30 s).
    fn wait_ready(&self, url: &str) {
        let ready = poll(30, || (self.get(url, "/ready").status == 200).then_some(()));
        assert!(ready.is_some(), "the leader at {url} is ready within 30 s");
    }

    /// The row count of `table` at `url`, once it answers 200 (up to `secs`: a node catching up answers
    /// 503 for a while).
    fn count_within(&self, url: &str, table: &str, secs: u64) -> Option<i64> {
        poll(secs, || self.send(url, &count_sql(table)).count())
    }
}

fn count_sql(table: &str) -> String {
    format!("SELECT count(*) AS n FROM {table}")
}

/// `step` every 250 ms until it gives an answer, or `secs` pass: the answer, or None.
fn poll<T>(secs: u64, mut step: impl FnMut() -> Option<T>) -> Option<T> {
    let since = std::time::Instant::now();
    loop {
        if let Some(v) = step() {
            return Some(v);
        }
        if since.elapsed() > Duration::from_secs(secs) {
            return None;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// The node's state once `ok` holds of it, or its state after `secs` if it never does.
fn state_within(opened: &Opened, secs: u64, ok: impl Fn(&State) -> bool) -> State {
    poll(secs, || Some(opened.state()).filter(|s| ok(s))).unwrap_or_else(|| opened.state())
}

/// A state's name, without the reason a restart or a failure gives.
fn state_name(state: &State) -> &'static str {
    match state {
        State::Starting => "Starting",
        State::Running => "Running",
        State::Restarting(_) => "Restarting",
        State::Failed(_) => "Failed",
        State::Closed => "Closed",
    }
}

/// The integration tests build base's `testing` feature, but link the library as a host does: a process that installed
/// no machine reads nothing of it (`machine::process`), not a unit test's fixed one (16 GB).
#[test]
fn the_library_is_a_hosts_not_a_unit_tests() {
    assert!(!pondra::registry::unit_tests());
}

#[test]
fn a_library_node_takes_over_recovers_and_refuses_by_name() {
    // (the node's own stacks, as the program's: a query's planning needs more than a test thread's 2 MB, invariant 195)
    std::thread::Builder::new().stack_size(8 << 20).spawn(run).unwrap().join().unwrap();
}

fn run() {
    // (the process's memory line, for check 5: the watch reads it once, at the first node's start)
    std::env::set_var("PONDRA_MEMORY_MAX_GB", "1");
    let at = At::new();
    let dir = std::env::temp_dir().join(format!("pondra-library-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    takes_over(&at, &dir);
    stops_on_a_panic(&at, &dir);
    let open = attach_needs_the_program(&at, &dir);
    one_at_a_time(open, &dir);
    asked_from_any_executor(&dir);
    stops_a_query_not_the_host(&at, &dir);
    let _ = std::fs::remove_dir_all(&dir);
}

/// 1. A follower in this process takes over in place when its leader, another process, is killed: it leads beside
/// its old node (ADR-077 part 2).
fn takes_over(at: &At, dir: &Path) {
    let lake = dir.join("one").display().to_string();
    let (leader_addr, node_addr) = (free_addr(), free_addr());
    let (leader_url, node_url) = (format!("http://{leader_addr}"), format!("http://{node_addr}"));
    let mut leader = Leader::start(&lake, &leader_addr, &dir.join("leader-one.stderr"));
    at.wait_ready(&leader_url);
    at.ok(&leader_url, "CREATE TABLE t (id INT)");
    at.ok(&leader_url, "INSERT INTO t VALUES (1), (2), (3)");

    // The node in this process joins the lake as a follower of the leader in the other process.
    let node = Opened::open(Options::local(&lake, &node_addr)).expect("a node opens in this process on the leader's lake");
    assert_eq!(at.count_within(&node_url, "t", 30), Some(3), "the node in this process reads the leader's three rows");

    // The leader is killed without a word to the lake. The node sees its leader is gone (at once: the
    // leader's process ended on this machine, invariant 370), claims the next term and leads it beside the node
    // that claimed it (ADR-077 part 2): a new node starts on the same ports, and the old one answers what it runs,
    // then halts. Its state never says Restarting. A read meanwhile is answered by one node or the other, or waits in
    // the socket's backlog between them; reads are asked until one is answered after the node says it leads.
    leader.kill();
    let mut seen = BTreeSet::new(); // (the reads' answers)
    let mut states = BTreeSet::new(); // (the node's states, from the kill on)
    let mut led = false;
    let mut read = None;
    let since = std::time::Instant::now();
    while read.is_none() && since.elapsed() < Duration::from_secs(60) {
        states.insert(state_name(&node.state()));
        let r = at.send_within(&node_url, &count_sql("t"), Duration::from_millis(200));
        seen.insert(r.label());
        if led {
            read = r.count();
        }
        led |= at.stats(&node_url)["role"] == "leader";
        std::thread::sleep(Duration::from_millis(250));
    }
    eprintln!("reads from the kill on: {seen:?}; the node's states: {states:?}");
    assert!(led, "the node leads within 60 s of its leader's death (states {states:?}, reads {seen:?})");
    assert!(states.iter().all(|s| ["Running", "Starting"].contains(s)), "the node took over beside its old node, never Restarting: {states:?}");
    assert!(
        seen.iter().all(|s| ["200", "no connection", "no answer", "503 57P03", "503 57P01"].contains(&s.as_str())),
        "only what a node taking over in place answers: {seen:?}"
    );
    assert_eq!(read.expect("reads answer again within 60 s of the leader's death"), 3, "a read after the takeover sees the three rows");

    // The write goes to the node, which leads once it has taken over. It is asked again only after a
    // 503 or no connection, which never ran. After no answer the count says whether it ran, since a
    // request that was sent may have run.
    let mut wrote_seen = BTreeSet::new();
    let wrote = poll(60, || {
        let r = at.send(&node_url, "INSERT INTO t VALUES (4)");
        wrote_seen.insert(r.label());
        match r.status {
            200 => Some(Ok(())),
            0 | 503 => None,
            _ => match at.count_within(&node_url, "t", 20) {
                Some(4) => Some(Ok(())), // (it ran; only its answer was lost)
                Some(3) => None,         // (it didn't run: asked again)
                n => Some(Err(format!("no answer to the INSERT, and the count is {n:?}"))),
            },
        }
    });
    eprintln!("the INSERT's answers: {wrote_seen:?}");
    match wrote {
        Some(Ok(())) => {}
        Some(Err(e)) => panic!("the INSERT into the node after the takeover: {e}"),
        None => panic!("the INSERT into the node after the takeover wasn't answered within 60 s"),
    }
    assert_eq!(at.count_within(&node_url, "t", 10), Some(4), "the write landed once: four rows");

    // The node took over in place, so it is Running, and it leads: `/stats` says `role` (the `leader` address
    // is left out for a signed-out caller).
    assert_eq!(state_within(&node, 10, |s| *s == State::Running), State::Running, "the node runs after taking over");
    let stats = at.stats(&node_url);
    assert_eq!(stats["role"], "leader", "the node leads after taking over: {stats}");
    node.close();
}

/// 2. A panic in one of the node's own loops stops the node and says why; this process stays, and the
/// lake opens again with the rows acked before the panic.
fn stops_on_a_panic(at: &At, dir: &Path) {
    let lake = dir.join("two").display().to_string();
    let addr = free_addr();
    let url = format!("http://{addr}");
    let node = Opened::open(Options::local(&lake, &addr)).expect("a node opens on a new lake");
    at.ok(&url, "CREATE TABLE u (id INT)");
    at.ok(&url, "INSERT INTO u VALUES (1)"); // (acked: committed and durable before this returns)

    // The crash hook panics after a commit's rows are durable, in the commit's own task (log.rs), which
    // the node runs as one of its own loops: the node fails with the panic's words.
    std::env::set_var("PONDRA_CRASH", "after_commit:1");
    // The answer to this INSERT never comes, or is an error: it isn't asked about.
    let _ = at.send_within(&url, "INSERT INTO u VALUES (2)", Duration::from_secs(5));
    let state = state_within(&node, 20, |s| matches!(s, State::Failed(_)));
    std::env::remove_var("PONDRA_CRASH");
    let why = match state {
        State::Failed(why) => why,
        other => panic!("the node is Failed within 20 s of the panic, not {other:?}"),
    };
    assert!(why.contains("PONDRA_CRASH"), "the failure says the panic's words: {why}");
    // Its ports went with the failure, for every holder (`Ports::let_go`, audit 12-20 L6): a client is refused once the
    // node's stop ends, not left in the backlog of a node that won't start again.
    let ask = || at.send_within(&url, "SELECT 1", Duration::from_secs(1));
    assert!(poll(10, || (ask().status == 0).then_some(())).is_some(), "the failed node's port refuses a connection within 10 s: {}", ask().label());
    node.close();

    let again_addr = free_addr();
    let again = Opened::open(Options::local(&lake, &again_addr)).expect("the lake opens again in this process");
    let n = at.count_within(&format!("http://{again_addr}"), "u", 30);
    assert!(n.is_some_and(|n| n >= 1), "the row acked before the panic is still there: {n:?}");
    again.close();
}

/// 3. A lake nobody leads is made by the pondra program (`node::lead_once`), which a host's process
/// doesn't have: ATTACH of a fresh folder says so by name. The node stays open for check 4.
fn attach_needs_the_program(at: &At, dir: &Path) -> Opened {
    // (nothing in this process may name the program: PONDRA_LAUNCHER is what a host gives it)
    std::env::remove_var("PONDRA_LAUNCHER");
    let lake = dir.join("three").display().to_string();
    let addr = free_addr();
    let url = format!("http://{addr}");
    let node = Opened::open(Options::local(&lake, &addr)).expect("a node opens on a new lake");
    let fresh = dir.join("fresh"); // (an empty folder: no lake in it yet)
    let r = at.send(&url, &format!("ATTACH '{}' AS other", fresh.display()));
    assert!(r.status != 200 && r.body.contains("PONDRA_LAUNCHER"), "ATTACH of a lake nobody leads fails, naming PONDRA_LAUNCHER: {} {}", r.label(), r.body);
    node
}

/// 4. A second node can't open while one is open: refused by name, and the first one keeps running.
fn one_at_a_time(open: Opened, dir: &Path) {
    assert_eq!(open.state(), State::Running, "the node from check 3 is open and running");
    let refused = Opened::open(Options::local(&dir.join("four").display().to_string(), &free_addr())).err().expect("a second open is refused");
    let text = format!("{refused:#}");
    assert!(text.contains("close it first"), "the refusal says to close the open node first: {text}");
    assert_eq!(open.state(), State::Running, "the first node is still running after the refusal");
    open.close();
}

/// 6. A host that runs its work on an executor of its own, not tokio (a desktop shell's background executor; review
/// zed-gpui-delta-2026-12-18, H1), asks from a plain thread with `futures`' executor: an answer's head, then two of its
/// pieces (about 1 MB each, written a piece or two ahead), and lets the rest go by dropping it, as such a host cancels.
/// The work that wrote it stops (`library::Body`, `library::answer`): a sort's memory comes back, and an answer that
/// would run for hours leaves the process quiet.
fn asked_from_any_executor(dir: &Path) {
    const MB: f64 = (1 << 20) as f64;
    let lake = dir.join("six").display().to_string();
    let node = Opened::open(Options::local(&lake, &free_addr())).expect("a node opens on a new lake");
    std::thread::scope(|s| {
        let host = std::thread::Builder::new().stack_size(8 << 20).spawn_scoped(s, || {
            assert!(tokio::runtime::Handle::try_current().is_err(), "the host's thread has no tokio runtime");
            let reserved = || {
                let (status, body) = futures::executor::block_on(whole(&node, "SELECT value FROM pondra.metrics WHERE name = 'memory_reserved_bytes'"));
                let rows: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                assert_eq!(status, 200, "pondra.metrics answers: {rows}");
                rows[0]["value"].as_f64().unwrap_or_default()
            };
            let before = reserved();
            // (a sort holds its rows till they are written: 5 M of them, about 40 MB)
            let sorted = two_pieces(&node, "SELECT value FROM generate_series(1, 5000000) ORDER BY value DESC");
            let held = reserved();
            assert!(held > before + 10.0 * MB, "the sort holds its rows while its answer is read: {:.1} MB, {:.1} before", held / MB, before / MB);
            drop(sorted);
            let back = poll(10, || Some(reserved()).filter(|r| *r < before + MB));
            assert!(back.is_some(), "the sort's memory comes back within 10 s of its answer let go: {:.1} MB, {:.1} before", reserved() / MB, before / MB);

            // (10^10 rows: hours of work, were it to go on once let go, or to write its answer ahead of its reader)
            drop(two_pieces(&node, "SELECT value FROM generate_series(1, 10000000000)"));
            std::thread::sleep(Duration::from_millis(500));
            if let Some(from) = cpu_seconds() {
                std::thread::sleep(Duration::from_secs(2));
                let used = cpu_seconds().unwrap_or(from) - from;
                assert!(used < 1.0, "the process is quiet once the long answer is let go: {used:.2} s of CPU in 2 s");
            }
        });
        host.expect("a host thread starts").join().expect("the host's checks pass");
    });
    node.close();
}

/// `sql` asked of `node`, its head and two pieces read by `futures`' executor on this thread: the answer, the rest to come.
fn two_pieces(node: &Opened, sql: &str) -> pondra::library::Answer {
    use futures::executor::block_on;
    let mut answer = block_on(node.ask("POST", "/sql", &[], sql.into(), None).expect("asked")).expect("the answer's head comes");
    assert_eq!(answer.status, 200, "{sql} answers 200");
    for n in 1..=2 {
        let piece = block_on(answer.body.recv()).unwrap_or_else(|| panic!("piece {n} of {sql} comes")).expect("a piece, not an error");
        assert!(!piece.is_empty(), "piece {n} of {sql} has bytes");
    }
    answer
}

/// `sql`'s whole answer from `node`: its status and body, on whatever executor polls it.
async fn whole(node: &Opened, sql: &str) -> (u16, Vec<u8>) {
    let mut answer = node.ask("POST", "/sql", &[], sql.into(), None).expect("asked").await.expect("the answer's head comes");
    let mut body = Vec::new();
    while let Some(piece) = answer.body.recv().await {
        body.extend_from_slice(&piece.expect("a piece, not an error"));
    }
    (answer.status, body)
}

/// The CPU time this process has used, every thread's (Linux: `/proc/self/stat`'s utime and stime, in ticks of 10 ms);
/// `None` where there is no such file.
fn cpu_seconds() -> Option<f64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace().skip(11); // (after the name: the state, field 3, then on to 14)
    let (user, system): (u64, u64) = (fields.next()?.parse().ok()?, fields.next()?.parse().ok()?);
    Some((user + system) as f64 / 100.0)
}

/// 5. A query the pool can't see grow (`array_agg` over 60M values in three groups holds them outside the query memory)
/// grows the host's process past its line of 1 GB: the watch stops it, and its frugal second try, with 53200, as on a
/// node, where the OS would have ended the host (11-08 audit H3). The process stays under twice its line, and the node
/// answers after. (Unstopped, the query peaks at 3.8 GB; stopped, at 1.1 GB. Over 30M values it peaked at 2.1 GB
/// unstopped, and stopped at 1.4 GB here and 1.54 to 1.6 GB on CI's runner, past a bound of 1.5 GB half the time: the
/// line fell near the end of its input, where its memory grows in bigger steps.)
fn stops_a_query_not_the_host(at: &At, dir: &Path) {
    let lake = dir.join("five").display().to_string();
    let addr = free_addr();
    let url = format!("http://{addr}");
    let node = Opened::open(Options::local(&lake, &addr)).expect("a node opens");
    let aggregate = "SELECT value % 3 AS g, cardinality(array_agg(value)) AS n FROM generate_series(1, 60000000) GROUP BY 1";
    let r = at.send_within(&url, aggregate, Duration::from_secs(600));
    assert_eq!((r.status, r.code.as_str()), (503, "53200"), "the query is stopped for memory: {} {}", r.label(), r.body);
    let peak = std::fs::read_to_string("/proc/self/status").ok().and_then(|s| s.lines().find(|l| l.starts_with("VmHWM:"))?.split_whitespace().nth(1)?.parse::<u64>().ok());
    if let Some(kb) = peak {
        assert!(kb < 2 << 20, "the process peaked under twice its line, 2 GB: {} MB", kb >> 10);
    }
    let after = poll(30, || (at.send(&url, "SELECT 1 AS one").status == 200).then_some(()));
    assert!(after.is_some(), "the node answers after the stop");
    node.close();
}
