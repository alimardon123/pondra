//! The sim's network (redesign step 3, piece 3e: l7-wip/step3-sim-plan.md): its members by name, each answered by its
//! own router in this process, as its HTTP door would answer it. A member's calls meet its faults (`Op::Call`) on the
//! way out, and the called member's on the way in, so a frozen member neither sends nor answers until it is thawed. A
//! link between two members can be cut both ways (a partition), and a member that is down answers nothing. Each call
//! a member answers runs on a task of the sim's, which the member's kill ends, as its process's end would.
use super::faults::{Faults, Op, Verdict};
use crate::calls::{Call, Dial, Reply, Verb};
use anyhow::{anyhow, Result};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

/// What answers a member's address: its router while it runs (none while it starts or is down), its faults, and the calls
/// it is answering, which its kill ends.
struct Door {
    running: crate::node::kept::Slot,
    /// Its supervisor's state (`kept::supervise`): while it starts or restarts in place, its port is still its host's.
    state: Arc<Mutex<crate::node::kept::State>>,
    faults: Arc<Faults>,
    answering: Mutex<Vec<tokio::task::AbortHandle>>,
    /// Up while it is on the network: `down` says it isn't, and the answers it was sending break off (`carried`).
    up: tokio::sync::watch::Sender<bool>,
    /// The address its peers see a call from it come from: one of this machine's, as the harness's members are on one
    /// machine, so the nodes' key in the clear is taken from it (`users::nodes_key`, `tls::Peer::own`).
    peer: std::net::SocketAddr,
}

impl Door {
    /// Its router, once a node serves: a peer's call to a member starting a node, or restarting in place, waits in its port's
    /// backlog for the node that serves next, as on a host that binds its ports once (`node::Ports`: ADR-077, "none is
    /// refused"), within the call's own time. None once it is stopped, failed or down. (The test's own requests are told at
    /// once instead, `Net::answer`, so its polls see the start.)
    async fn serving(&self) -> Option<axum::Router> {
        use crate::node::kept::State;
        loop {
            if let Some(r) = lock(&self.running).as_ref() {
                return Some(r.router.clone());
            }
            if !*self.up.borrow() || !matches!(*lock(&self.state), State::Starting | State::Restarting(_) | State::Running) {
                return None; // (`Running` without a router: its supervisor is between a node that stopped serving and the next)
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// `req` answered by `router` on a task this member's kill ends (`Net::down`), as its caller going away does: hyper drops
    /// what a closed connection asked for.
    async fn answered(&self, router: axum::Router, req: http::Request<axum::body::Body>) -> Result<axum::response::Response, tokio::task::JoinError> {
        let answered = crate::spawns::untracked(async move {
            use tower::ServiceExt;
            router.oneshot(req).await.unwrap_or_else(|never| match never {})
        });
        {
            let mut answering = lock(&self.answering);
            answering.retain(|a| !a.is_finished());
            answering.push(answered.abort_handle());
        }
        let _asking = Asking(answered.abort_handle());
        answered.await
    }
}

/// A request being answered, which ends as its caller goes away (`Door::answered`).
struct Asking(tokio::task::AbortHandle);

impl Drop for Asking {
    fn drop(&mut self) { self.0.abort(); }
}

/// A sim cluster's network.
#[derive(Default)]
pub struct Net {
    doors: Mutex<HashMap<String, Arc<Door>>>,
    /// The links cut, each both ways.
    cut: Mutex<HashSet<(String, String)>>,
}

impl Net {
    /// A network with no member on it.
    pub fn new() -> Arc<Net> { Arc::default() }

    /// Member `name` is reached at its name from now on: by its router while `running` holds one, its calls meeting `faults`,
    /// and its peers' calls waiting while its supervisor starts a node (`state`).
    pub(crate) fn join(&self, name: &str, running: crate::node::kept::Slot, state: Arc<Mutex<crate::node::kept::State>>, faults: Arc<Faults>) {
        let mut doors = lock(&self.doors);
        let peer = std::net::SocketAddr::from(([127, 0, 0, doors.len() as u8 + 2], 7000));
        doors.insert(name.to_string(), Arc::new(Door { running, state, faults, answering: Default::default(), up: tokio::sync::watch::Sender::new(true), peer }));
    }

    /// Member `name` is down: the calls it is answering end, unanswered, and nothing reaches it until it joins again.
    pub fn down(&self, name: &str) {
        if let Some(door) = lock(&self.doors).remove(name) {
            door.up.send_replace(false);
            lock(&door.answering).drain(..).for_each(|a| a.abort());
        }
    }

    /// Cuts the link between `a` and `b` (`true`), both ways, or heals it (`false`).
    pub fn cut(&self, a: &str, b: &str, cut: bool) {
        let mut links = lock(&self.cut);
        for link in [(a.to_string(), b.to_string()), (b.to_string(), a.to_string())] {
            if cut {
                links.insert(link);
            } else {
                links.remove(&link);
            }
        }
    }

    /// Heals every link.
    pub fn heal(&self) { lock(&self.cut).clear(); }

    /// The dial member `me` calls the others with (`NodeState::dial`).
    pub fn dial(self: &Arc<Self>, me: &str) -> Arc<dyn Dial> { Arc::new(Dialer { net: self.clone(), me: me.to_string() }) }

    /// `req` from outside the cluster (the test's own) to member `to`, answered as a member's call is (`reach`): on a task
    /// its kill ends, so a killed member's requests change nothing more.
    pub async fn answer(&self, to: &str, req: http::Request<axum::body::Body>) -> Result<axum::response::Response> {
        let none = |why: &str| crate::calls::no_answer(format!("{to}: {why} (the sim)"));
        let Some(door) = lock(&self.doors).get(to).cloned() else { return Err(none("no member answers there")) };
        let Some(router) = lock(&door.running).clone().map(|r| r.router) else { return Err(none("it is starting, or stopped")) };
        door.answered(router, req).await.map_err(|_| none("it went down while answering"))
    }

    /// `c` from `me` (node `node`) to member `to`, answered by its router, or no answer: within `c.timeout` if it has one,
    /// from the call's start to its answer's last piece, as the nodes' HTTP client times a call (reqwest's `timeout`).
    async fn call(&self, me: &str, node: &crate::node_state::NodeState, to: &str, c: Call) -> Result<Reply> {
        let Some(limit) = c.timeout else { return self.reach(me, node, to, c, None).await };
        let at = crate::clock::now() + limit;
        let late = || crate::calls::no_answer(format!("{to}: no answer in {} s (the sim)", limit.as_secs_f64()));
        tokio::time::timeout_at(at, self.reach(me, node, to, c, Some(at))).await.unwrap_or_else(|_| Err(late()))
    }

    /// `call`'s way there and back: the caller's faults, the link, the called member's faults, its router on a task its
    /// kill ends, and its answer carried back (`carried`), its body ending by `deadline`.
    async fn reach(&self, me: &str, node: &crate::node_state::NodeState, to: &str, c: Call, deadline: Option<crate::clock::Instant>) -> Result<Reply> {
        let none = |why: &str| crate::calls::no_answer(format!("{to}: {why} (the sim)"));
        // (it got there, and no answer came back: not `unreached`, as reqwest says of a connection that broke off, in its words)
        let broke = |why: &str| anyhow!("error sending request for url ({to}): {why} (the sim)");
        let (mine, theirs) = {
            let doors = lock(&self.doors);
            (doors.get(me).cloned(), doors.get(to).cloned())
        };
        let shown = format!("{me} -> {to}{}", c.path);
        let my_faults = mine.as_ref().map(|d| d.faults.clone());
        let lost = match &my_faults {
            Some(f) => match f.meet(Op::Call, &shown).await {
                Verdict::Fail => return Err(none("its call failed")),
                v => v == Verdict::Lose,
            },
            None => false, // (a call made as a member starts, before it joins)
        };
        if lock(&self.cut).contains(&(me.to_string(), to.to_string())) {
            return Err(none("the link is cut"));
        }
        let Some(door) = theirs else { return Err(none("no member answers there")) };
        if door.faults.meet(Op::Call, &shown).await == Verdict::Fail {
            return Err(none("its answer failed"));
        }
        let Some(router) = door.serving().await else { return Err(none("it is stopped")) };
        let from = mine.map_or(std::net::SocketAddr::from(([127, 0, 0, 1], 7000)), |d| d.peer);
        let req = request(node, from, c.verb, &c.path, c.json, c.bearer, c.user, c.headers, c.body)?;
        let res = door.answered(router, req).await.map_err(|_| broke("it went down while answering"))?;
        if lost {
            return Err(broke("its answer was lost"));
        }
        let status = res.status().as_u16();
        let sqlstate = res.headers().get("x-pondra-sqlstate").and_then(|v| v.to_str().ok()).map(str::to_string);
        let headers = res.headers().clone();
        let failed = (!res.status().is_success()).then(|| anyhow!("HTTP status {} for {shown}", res.status()));
        let body = carried(res.into_body().into_data_stream().map_err(anyhow::Error::from).boxed(), &door, my_faults, deadline, to);
        Ok(Reply::new(status, sqlstate, failed, body).with_headers(headers))
    }
}

/// An answer's body on its way back from member `door` to a caller meeting `mine`: each piece waits while either is
/// frozen (a stopped process sends nothing more, and one stopped reads nothing), and the answer breaks off with no
/// answer when its member goes down (as a killed process's connection is reset) or past `deadline`.
fn carried(
    body: BoxStream<'static, Result<bytes::Bytes>>,
    door: &Door,
    mine: Option<Arc<Faults>>,
    deadline: Option<crate::clock::Instant>,
    to: &str,
) -> BoxStream<'static, Result<bytes::Bytes>> {
    let (theirs, up, to) = (door.faults.clone(), door.up.subscribe(), to.to_string());
    futures::stream::unfold(Some((body, up)), move |state| {
        let (theirs, mine, to) = (theirs.clone(), mine.clone(), to.clone());
        async move {
            let (mut body, mut up) = state?;
            let broken = |why: &str| Some((Err(crate::calls::no_answer(format!("{to}: {why} (the sim)"))), None));
            let late = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                piece = body.next() => {
                    let piece = piece?;
                    theirs.thawed().await;
                    if let Some(m) = &mine {
                        m.thawed().await;
                        m.hears().await;
                    }
                    Some((piece, Some((body, up))))
                }
                () = async { let _ = up.wait_for(|up| !*up).await; } => broken("it went down while answering"), // (its `Ref` let go at once: Send)
                () = late => broken("no answer in time"),
            }
        }
    })
    .boxed()
}

/// A member's request as a node's HTTP client would send it (`dial::send_call`, `dial::client`): signed with its
/// token, saying who calls, from its own address.
#[allow(clippy::too_many_arguments)]
fn request(
    node: &crate::node_state::NodeState,
    from: std::net::SocketAddr,
    verb: Verb,
    path: &str,
    json: bool,
    bearer: Option<String>,
    user: Option<String>,
    headers: Vec<(String, String)>,
    body: Option<bytes::Bytes>,
) -> Result<http::Request<axum::body::Body>> {
    let method = match verb {
        Verb::Get => "GET",
        Verb::Post => "POST",
        Verb::Delete => "DELETE",
    };
    let mut req = http::Request::builder().method(method).uri(path);
    if let Some(token) = bearer.or_else(|| node.token()) {
        req = req.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
    }
    for (k, v) in crate::format::headers(&node.release) { // (the release it says: `Faults::say_release`)
        req = req.header(k, v);
    }
    if json {
        req = req.header(http::header::CONTENT_TYPE, "application/json");
    }
    if let Some(user) = user {
        req = req.header(crate::auth::AS_USER, user);
    }
    for (k, v) in headers {
        req = req.header(k, v);
    }
    let mut req = req.body(axum::body::Body::from(body.unwrap_or_default()))?;
    req.extensions_mut().insert(axum::extract::ConnectInfo(crate::tls::Peer { addr: from, tls: false, signed: false, local: true }));
    Ok(req)
}

/// A member's dial: the sim's network, from its name.
struct Dialer {
    net: Arc<Net>,
    me: String,
}

impl Dial for Dialer {
    fn url(&self, to: &str) -> String { to.to_string() }

    fn call<'a>(&'a self, node: &'a crate::node_state::NodeState, to: &'a str, c: Call) -> BoxFuture<'a, Result<Reply>> { Box::pin(self.net.call(&self.me, node, to, c)) }

    fn unreached(&self, e: &anyhow::Error) -> bool { crate::calls::is_no_answer(e) }

    fn unsent(&self, e: &anyhow::Error) -> bool { self.unreached(e) }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { m.lock().unwrap_or_else(PoisonError::into_inner) }
