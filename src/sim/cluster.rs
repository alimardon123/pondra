//! A sim cluster (redesign step 3, piece 3e: l7-wip/step3-sim-plan.md): N members of one lake in this process, on the
//! test's runtime. Each is kept as a lakes server keeps each of its databases (`kept::supervise` under `Host::beside`:
//! started again in place when its own work says so, with no port of its own), its lake the cluster's one bucket seen
//! through its own faults (`store.rs`), reached by name over the sim's network (`net.rs`). A test starts, kills, freezes and cuts members, and asks any of
//! them as its HTTP door is asked.
use super::faults::Faults;
use super::net::Net;
use super::store::Bucket;
use crate::node::kept::Slot;
use crate::node::State;
use anyhow::{anyhow, bail, Result};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

/// How long the test's own request waits for its answer (`Cluster::ask`): the harness's `call`'s 30 s.
const ASKED: Duration = Duration::from_secs(30);

/// One member: its name and faults, and while it is up, its supervisor and the node its last start made.
struct Member {
    name: String,
    faults: Arc<Faults>,
    net: Arc<Net>,
    /// Its doors while it serves (`kept::supervise` holds them).
    running: Slot,
    state: Arc<Mutex<State>>,
    supervisor: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Its host's end: dropped as it is killed, so nothing is told to a supervisor that's gone.
    host: Mutex<Option<crate::node::Host>>,
    node: Mutex<Weak<crate::node_state::NodeState>>,
    /// Its process, as the bucket sees it: each start a new one, ended by its kill (`store::Life`).
    life: Mutex<Arc<super::store::Life>>,
}

impl Member {
    /// Killed: its supervisor and every task of its node end where they are, the calls it was answering get no answer,
    /// and nothing reaches it, as when its process is killed. Nor does it reach the bucket again, though its catalog's own
    /// tasks (SlateDB's) run on. Its objects stay in the bucket.
    fn kill(&self) {
        lock(&self.life).end();
        if let Some(s) = lock(&self.supervisor).take() {
            s.abort();
        }
        if let Some(node) = lock(&self.node).upgrade() {
            node.tasks.abort_all();
            node.claims.clear(); // (the locks of a process that ended are let go: started again, it leads a new term, not its old one)
        }
        lock(&self.host).take();
        lock(&self.running).take();
        self.net.down(&self.name);
    }
}

/// N members of one lake in one process.
pub struct Cluster {
    /// The seed the members' dice are thrown from (each member's its own, from this one).
    pub seed: u64,
    name: String,
    bucket: Arc<Bucket>,
    /// The members' network.
    pub net: Arc<Net>,
    members: Vec<Arc<Member>>,
    /// What each start gives its member besides its lake (`pondra serve`'s flags: `set_start`).
    start: Mutex<crate::node::Start>,
    /// Each guest's faults, by its number, from its first statement on (`guest`).
    guests: Mutex<std::collections::BTreeMap<usize, Arc<Faults>>>,
    /// The key of the program that starts the members, once `owned`: the test's requests come from it.
    owner: Mutex<Option<String>>,
    /// The node settings each start gives its member (`set_setting`), as its settings read them (`Values::put`).
    settings: Mutex<Vec<(&'static str, String)>>,
}

impl Cluster {
    /// A cluster of `n` members, with no faults and none up yet (`start` each).
    pub fn new(seed: u64, n: usize) -> Cluster {
        let name = format!("c{seed}x{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let (bucket, net) = (super::store::bucket(), Net::new());
        let members = (1..=n)
            .map(|i| {
                let faults = Faults::new(seed.wrapping_mul(1_000_003).wrapping_add(i as u64));
                let life = super::store::give(&format!("{name}-m{i}"), bucket.clone(), faults.clone());
                Arc::new(Member {
                    name: format!("m{i}"),
                    faults,
                    net: net.clone(),
                    running: Default::default(),
                    state: Arc::new(Mutex::new(State::Closed)),
                    supervisor: Default::default(),
                    host: Default::default(),
                    node: Default::default(),
                    life: Mutex::new(life),
                })
            })
            .collect();
        Cluster { seed, name, bucket, net, members, start: Default::default(), guests: Default::default(), owner: Default::default(), settings: Default::default() }
    }

    /// Member `m`'s lake (0-based): `sim://<cluster>-<member>/lake`, the cluster's one bucket through its faults.
    pub fn dir(&self, m: usize) -> String { format!("sim://{}-{}/lake", self.name, self.members[m].name) }

    /// Member `m`'s name, as the others reach it.
    pub fn name(&self, m: usize) -> &str { &self.members[m].name }

    /// Starts member `m`, and waits until it serves.
    pub async fn start(&self, m: usize) -> Result<()> {
        let member = self.members[m].clone();
        anyhow::ensure!(lock(&member.supervisor).is_none(), "{} is up already", member.name);
        let (host, told) = crate::node::Host::beside(); // (kept beside the others, reached through its router: no port of its own, restarted in place)
        *lock(&member.life) = super::store::give(&format!("{}-{}", self.name, member.name), self.bucket.clone(), member.faults.clone()); // (a new process)
        let (kept, killed) = (Arc::downgrade(&member), Arc::downgrade(&member));
        let given = crate::node_state::Given {
            dial: Some(self.net.dial(&member.name)),
            started: Some(Arc::new(move |n: &Arc<crate::node_state::NodeState>| {
                if let Some(m) = kept.upgrade() {
                    *lock(&m.node) = Arc::downgrade(n);
                }
            })),
            // (a point it stops at kills it: every task of its node ends, the one that got there by its panic)
            stops: Some(Arc::new(move |point: &str| {
                let Some(m) = killed.upgrade() else { return false };
                m.faults.freezes_at(point); // (or a point it freezes at: its next call waits for its thaw)
                let stops = m.faults.stops_at(point);
                if stops {
                    m.kill();
                }
                stops
            })),
            one_runtime: true,
            clock_off_ms: member.faults.clock_off_ms(),
            release: member.faults.release(),
            reported: member.faults.reported(),
            pieces_in_store: member.faults.pieces_in_store(),
            shuffles_stepped: member.faults.shuffles_stepped(),
        };
        let mut options = crate::node::Options::member(&self.dir(m), &member.name, given);
        options.start = lock(&self.start).clone();
        lock(&self.settings).iter().for_each(|(var, value)| options.settings.put(*var, value));
        options.host = Some(host.clone());
        *lock(&member.host) = Some(host);
        self.net.join(&member.name, member.running.clone(), member.state.clone(), member.faults.clone());
        let (first, started) = std::sync::mpsc::channel();
        let (state, running) = (member.state.clone(), member.running.clone());
        let supervised = async move {
            let _ = crate::node::kept::supervise(options, state, running, told, first).await;
        };
        *lock(&member.supervisor) = Some(crate::spawns::untracked(supervised));
        // (the supervisor says when the first start serves, or why it didn't: asked as the test's time passes)
        loop {
            match started.try_recv() {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(why)) => bail!("{}: {why}", member.name),
                Err(std::sync::mpsc::TryRecvError::Disconnected) => bail!("{}: its supervisor ended before it served", member.name),
                Err(std::sync::mpsc::TryRecvError::Empty) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    }

    /// From now on each member is started by a program with a key (`PONDRA_OWNER_KEY`, the harness's `owner_key`), and the
    /// test's requests come from that program: they may read a path on the members' own disk (`ext::owners_only`).
    pub fn owned(&self) {
        let key = uuid::Uuid::new_v4().simple().to_string();
        self.set_start(|s| s.auth = Arc::new((*s.auth).clone().owned_by(Some(key.clone()))));
        *lock(&self.owner) = Some(key);
    }

    /// Each start from now on is given these (`pondra serve`'s flags: `--flush-ms`, `--tier-secs`, …).
    pub fn set_start(&self, set: impl FnOnce(&mut crate::node::Start)) { set(&mut lock(&self.start)); }

    /// Each start from now on has this node setting, as a process's environment would give it (`settings::Values::put`).
    pub fn set_setting(&self, var: &'static str, value: &str) { lock(&self.settings).push((var, value.to_string())); }

    /// Is member `m` up: started, and not killed since (by the test or a point it stopped at)?
    pub fn up(&self, m: usize) -> bool { lock(&self.members[m].supervisor).as_ref().is_some_and(|s| !s.is_finished()) }

    /// Kills member `m` (`Member::kill`).
    pub fn kill(&self, m: usize) { self.members[m].kill(); }

    /// Tells member `m` to stop, as a SIGTERM tells the program (`Event::Close`): its requests answer first (`drain.rs`).
    pub fn stop(&self, m: usize) {
        if let Some(host) = lock(&self.members[m].host).as_ref() {
            host.tell(crate::node::Event::Close);
        }
    }

    /// Kills member `m` and starts it again.
    pub async fn restart(&self, m: usize) -> Result<()> {
        self.kill(m);
        self.start(m).await
    }

    /// Member `m`'s faults: what its calls to the bucket, and to and from the others, meet.
    pub fn faults(&self, m: usize) -> &Arc<Faults> { &self.members[m].faults }

    /// Asks member `m` `sql` (`POST /sql`, as its door is asked by a client of its own), and gives the answer as JSON.
    pub async fn sql(&self, m: usize, sql: &str) -> Result<serde_json::Value> {
        let (status, body) = self.ask(m, "POST", "/sql", sql.as_bytes().to_vec()).await?;
        match status {
            200..=299 => Ok(serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null)),
            s => Err(anyhow!("{} answered {s}: {}", self.members[m].name, String::from_utf8_lossy(&body))),
        }
    }

    /// One request to member `m`'s router, from no member (from its owner, once `owned`): its status and whole body.
    /// Answered on a task its kill ends (`Net::answer`), within `ASKED` on the sim's clock, as the harness's `call` waits.
    pub async fn ask(&self, m: usize, method: &str, path: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>)> {
        self.ask_with(m, method, path, &[], body).await.map(|(status, _, body)| (status, body))
    }

    /// As `ask`, with `headers`: the answer's status, the SQLSTATE it was refused with (`x-pondra-sqlstate`), and its body.
    pub async fn ask_with(&self, m: usize, method: &str, path: &str, headers: &[(String, String)], body: Vec<u8>) -> Result<(u16, Option<String>, Vec<u8>)> {
        let (name, owner) = (&self.members[m].name, lock(&self.owner).clone());
        let asked = async {
            self.members[m].faults.thawed().await; // (a frozen member answers no one until it is thawed)
            let res = self.net.answer(name, crate::node::request(method, path, headers, body, owner.as_deref())?).await?;
            let status = res.status().as_u16();
            let code = res.headers().get("x-pondra-sqlstate").and_then(|v| v.to_str().ok()).map(str::to_string);
            let body = axum::body::to_bytes(res.into_body(), usize::MAX).await?;
            Ok((status, code, body.to_vec()))
        };
        tokio::time::timeout(ASKED, asked).await.unwrap_or_else(|_| Err(anyhow!("{name}: no answer in {} s", ASKED.as_secs())))
    }

    /// One statement in session `session` on member `m` (`x-pondra-session`, the harness's `http(port, body, session)`):
    /// "ok" when it ran, the SQLSTATE it was refused with, or "no answer" when none came.
    pub async fn code_in(&self, m: usize, session: &str, sql: &str) -> String {
        let headers = [("x-pondra-session".to_string(), session.to_string())];
        match self.ask_with(m, "POST", "/sql", &headers, sql.as_bytes().to_vec()).await {
            Ok((200..=299, ..)) => "ok".into(),
            Ok((status, code, _)) => code.unwrap_or_else(|| format!("status {status}")),
            Err(_) => "no answer".into(),
        }
    }

    /// Member `m`'s `/stats`, or None while it doesn't answer.
    pub async fn stats(&self, m: usize) -> Option<serde_json::Value> {
        let (status, body) = self.ask(m, "GET", "/stats", vec![]).await.ok()?;
        serde_json::from_slice(&body).ok().filter(|_| status == 200)
    }

    /// Member `m`'s role, as its `/stats` says (`leader`, `follower`, …), or None while it doesn't answer.
    pub async fn role(&self, m: usize) -> Option<String> { self.stats(m).await?["role"].as_str().map(str::to_string) }

    /// The members member `m` knows of, as its `/stats` says: a follower's are its leader's last answer, so a follower
    /// knows two or more once it has heard its leader.
    pub async fn known(&self, m: usize) -> usize { self.stats(m).await.and_then(|s| s["nodes"].as_array().map(Vec::len)).unwrap_or(0) }

    /// Waits up to `within` on the sim's clock for `ready`, asked every 100 ms; past it, the error says the faults met.
    pub async fn until<F: std::future::Future<Output = bool>>(&self, what: &str, within: Duration, mut ready: impl FnMut() -> F) -> Result<Duration> {
        let (began, end) = (crate::clock::now(), crate::clock::now() + within);
        while crate::clock::now() < end {
            if ready().await {
                return Ok(began.elapsed());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        bail!("{what}: not within {} s (seed {}; faults met: {})", within.as_secs_f64(), self.seed, self.met())
    }

    /// Every fault each member met, in order: what a failing seed says.
    pub fn met(&self) -> String {
        let guests = lock(&self.guests).iter().map(|(g, f)| format!("g{g}: {:?}", f.met())).collect::<Vec<_>>();
        self.members.iter().map(|m| format!("{}: {:?}", m.name, m.faults.met())).chain(guests).collect::<Vec<_>>().join("; ")
    }

    /// Guest `g`'s faults (`g<g>`: the lake as `pondra sql` reaches it, `sim://<cluster>-g<g>/lake`), none until set.
    pub fn guest_faults(&self, g: usize) -> Arc<Faults> {
        let made = || {
            let faults = Faults::new(self.seed.wrapping_mul(1_000_003).wrapping_add(1_000 + g as u64));
            super::store::give(&format!("{}-g{g}", self.name), self.bucket.clone(), faults.clone());
            faults
        };
        lock(&self.guests).entry(g).or_insert_with(made).clone()
    }

    /// `sql` run as `pondra sql` runs it, with job `job`, by guest `g`: a node with no address and no doors. A plain query
    /// or an export only reads (`statement::reads_only`); anything else leads the lake for the moment if nobody does, or
    /// goes through the leader, or its inbox. It answers, waits for what it wrote to be durable, and ends. Fenced out by a newer writer, or stopped at a point (its process killed), it runs
    /// again with the same job, as the command does, so whoever records the job records it once; it gives up after five.
    pub async fn guest(&self, g: usize, sql: &str, job: &str) -> Result<serde_json::Value> {
        let (name, faults) = (format!("g{g}"), self.guest_faults(g));
        let dir = format!("sim://{}-{name}/lake", self.name);
        let path = format!("/sql?job={}", url::form_urlencoded::byte_serialize(job.as_bytes()).collect::<String>());
        let mut last = anyhow!("not run");
        for tries in 0..5 {
            // (its process: the task that runs it, and its node's tasks, all ended where they are when it stops at a point)
            let node: Arc<Mutex<Weak<crate::node_state::NodeState>>> = Default::default();
            let ran: Arc<Mutex<Option<tokio::task::AbortHandle>>> = Default::default();
            let life = super::store::give(&format!("{}-{name}", self.name), self.bucket.clone(), faults.clone()); // (its process's: `store::Life`)
            let (kept, killed, run_by, stopper, dies) = (node.clone(), node.clone(), ran.clone(), faults.clone(), life.clone());
            let given = crate::node_state::Given {
                dial: Some(self.net.dial(&name)),
                started: Some(Arc::new(move |n: &Arc<crate::node_state::NodeState>| *lock(&kept) = Arc::downgrade(n))),
                stops: Some(Arc::new(move |point: &str| {
                    let stops = stopper.stops_at(point);
                    if stops {
                        dies.end();
                        lock(&run_by).take().inspect(tokio::task::AbortHandle::abort);
                        lock(&killed).upgrade().inspect(|n| n.tasks.abort_all());
                    }
                    stops
                })),
                one_runtime: true,
                clock_off_ms: faults.clock_off_ms(),
                release: faults.release(),
                reported: faults.reported(),
                pieces_in_store: faults.pieces_in_store(),
                shuffles_stepped: faults.shuffles_stepped(),
            };
            // (its host's end is kept while it runs: a node whose host is gone stops the process on a failure, and a guest
            // stopped at a point fails its own work)
            let (host, mut told) = crate::node::Host::beside();
            let kind = crate::statement::guest_for(sql); // (as `pondra sql` picks it)
            let mut options = crate::node::Options::guest(&dir, vec![], kind);
            (options.given, options.host) = (given, Some(host));
            options.settings = options.settings.with("PONDRA_TRIES", tries.to_string()); // (as `write::start_over` hands it on)
            let (path, body) = (path.clone(), sql.as_bytes().to_vec());
            let run = crate::spawns::untracked(async move {
                let node = crate::node::Node::open(options).await?;
                let answer = async {
                    let res = node.ask("POST", &path, body).await?;
                    let (ok, sqlstate) = (res.status().is_success(), res.headers().get("x-pondra-sqlstate").and_then(|v| v.to_str().ok()).map(str::to_string));
                    let body = axum::body::to_bytes(res.into_body(), usize::MAX).await?;
                    anyhow::Ok((ok, sqlstate, String::from_utf8_lossy(&body).into_owned()))
                }
                .await;
                let finished = node.finish().await; // (whatever the answer: a guest that led gives its term back)
                let (ok, sqlstate, said) = answer?;
                if !ok {
                    return Err(crate::write::refusal(sqlstate.as_deref(), said));
                }
                finished?;
                Ok(serde_json::from_str(&said).unwrap_or(serde_json::Value::Null))
            });
            *lock(&ran) = Some(run.abort_handle());
            // (sent back to run again, by whichever of its tasks: the command runs itself again there and then, so what the rest
            // of this run answered, or still waits for, is never seen)
            let mut run = std::pin::pin!(run);
            let ended = loop {
                tokio::select! {
                    biased;
                    Some(event) = told.events.recv() => if let crate::node::Event::Restart(why) = event { break Err(why) },
                    ended = &mut run => break Ok(ended),
                }
            };
            life.end(); // (its process is over, whichever way it ended)
            let ended = match ended {
                Ok(ended) => ended,
                Err(why) => {
                    lock(&ran).take().inspect(tokio::task::AbortHandle::abort);
                    lock(&node).upgrade().inspect(|n| n.tasks.abort_all());
                    last = anyhow!("{name} started over: {why}");
                    continue;
                }
            };
            match ended {
                Ok(Ok(answer)) => return Ok(answer),
                Ok(Err(e)) if crate::write::fenced(&e) => last = e,
                Ok(Err(e)) => return Err(e.context(format!("{name}: {sql}"))),
                // (stopped at a point)
                Err(e) => last = anyhow!("{name} stopped: {e}"),
            }
        }
        Err(last.context(format!("{name}: gave up after five runs of {sql}")))
    }

    /// The cluster's one bucket (what every member's lake is).
    pub fn bucket(&self) -> &Arc<Bucket> { &self.bucket }

    /// Member `m`'s node as it runs now, if it is up.
    pub fn node(&self, m: usize) -> Option<Arc<crate::node_state::NodeState>> { lock(&self.members[m].node).upgrade() }

    /// A reading of member `m`'s lake, as a statement running there holds it from its start (`readings.rs`): the files let
    /// go of meanwhile stay till it ends. None while the member doesn't serve.
    pub fn reading(&self, m: usize) -> Option<crate::readings::Reading> { Some(self.lake(m)?.state::<crate::readings::Readings>().ok()?.begin()) }

    /// Member `m`'s lake as its node serves it now (the lake its doors hold), or None while it doesn't serve.
    pub fn lake(&self, m: usize) -> Option<Arc<crate::store::Lake>> { Some(lock(&self.members[m].running).as_ref()?.pg.clone()?.lake().clone()) }

    /// Member `m`'s supervisor's state now: `Restarting` while it halts to start again, which a claim that leads beside its
    /// old node never goes through (the test checks it at each poll of the window).
    pub fn state(&self, m: usize) -> State { lock(&self.members[m].state).clone() }

    /// The oldest start of a statement reading member `m`'s lake now, as the lake's `Readings` says it (the lake its doors
    /// hold, as `reading` gets it). A node that took over a lake sees the statements its old node runs there as its own, so
    /// this shows them across a handover. None while the member doesn't serve, or nothing reads.
    pub fn oldest_read(&self, m: usize) -> Option<u64> { self.lake(m)?.state::<crate::readings::Readings>().ok()?.oldest() }
}

impl Drop for Cluster {
    /// The members go with the test, and their buckets' names with them.
    fn drop(&mut self) {
        for (i, m) in self.members.iter().enumerate() {
            m.kill();
            super::store::forget(&format!("{}-m{}", self.name, i + 1));
        }
        for g in lock(&self.guests).keys() {
            super::store::forget(&format!("{}-g{g}", self.name));
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { m.lock().unwrap_or_else(PoisonError::into_inner) }
