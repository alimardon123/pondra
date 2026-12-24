//! A call from one member to another, as lake code makes it (redesign §9: the trait is base's, a platform implements it):
//! what is sent (`Call`), what comes back (`Reply`), and the `Dial` a node sends with (`NodeState::dial`). The dials
//! themselves are the platform's: a node's HTTP (`dial::Http`), a page's (`dial::Paged`, `dial::Joined`), the sim's
//! (`sim::net`). Lake code calls `calls::call`.
use anyhow::{Context, Result};
use bytes::{Bytes, BytesMut};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::StreamExt;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::time::Duration;

/// The method a call makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verb {
    Get,
    Post,
    Delete,
}

/// The header that carries, with a change a node sends its leader, the user it is for: the leader
/// runs it as that user, so its subqueries read with the user's grants, as where it came in. Only the
/// cluster's own calls may say it (the nodes' key or the admin token, to `/cluster/*`), and it only narrows what they may do.
pub const AS_USER: &str = "x-pondra-as";

/// One request to a member: a path under its address, and what it carries.
pub struct Call {
    pub verb: Verb,
    pub path: String,
    pub body: Option<Bytes>,
    /// Says the body is JSON (`Content-Type: application/json`).
    pub json: bool,
    pub timeout: Option<Duration>,
    /// A key to send instead of the member's own (a branch's key, another server's).
    pub bearer: Option<String>,
    /// The user a change is for, sent to this lake's own leader only (`auth::AS_USER`).
    pub user: Option<String>,
    /// Headers of its own (a follower's beat says what it holds: `cluster::said`).
    pub headers: Vec<(String, String)>,
    /// Asked of whoever leads, whatever term its node follows (`TERM`): what it asks reads nothing its term could have changed.
    pub any_term: bool,
}

impl Call {
    fn new(verb: Verb, path: impl Into<String>, body: Option<Bytes>) -> Call {
        Call { verb, path: path.into(), body, json: false, timeout: None, bearer: None, user: None, headers: vec![], any_term: false }
    }

    /// `GET path`; a query string goes in `path`.
    pub fn get(path: impl Into<String>) -> Call { Call::new(Verb::Get, path, None) }

    /// `DELETE path`.
    pub fn delete(path: impl Into<String>) -> Call { Call::new(Verb::Delete, path, None) }

    /// `POST path` with `body` as it is: no content type is said.
    pub fn post(path: impl Into<String>, body: impl Into<Bytes>) -> Call { Call::new(Verb::Post, path, Some(body.into())) }

    /// `POST path` with `b` encoded as JSON.
    pub fn json<T: Serialize + ?Sized>(path: impl Into<String>, b: &T) -> Result<Call> {
        Ok(Call { json: true, ..Call::post(path, serde_json::to_vec(b)?) })
    }

    /// Says the body is JSON, for a body that was encoded already.
    pub fn as_json(self) -> Call { Call { json: true, ..self } }

    pub fn timeout(self, d: Duration) -> Call { Call { timeout: Some(d), ..self } }

    /// Asked of any term's leader (`any_term`), when `any`.
    pub fn any_term(self, any: bool) -> Call { Call { any_term: any, ..self } }

    pub fn bearer(self, key: String) -> Call { Call { bearer: Some(key), ..self } }

    pub fn as_user(self, user: String) -> Call { Call { user: Some(user), ..self } }

    /// With header `name: value` too.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Call {
        self.headers.push((name.into(), value.into()));
        self
    }
}

/// A member's answer: its status and SQLSTATE, its headers, and its body as it comes.
pub struct Reply {
    pub status: u16,
    pub sqlstate: Option<String>,
    /// Its headers (a leader cut off from the bucket says so in one: `cluster::CUT_OFF_HEADER`).
    pub headers: http::HeaderMap,
    /// The transport's own error for an answer that isn't a success (`checked` returns it).
    failed: Option<anyhow::Error>,
    body: BoxStream<'static, Result<Bytes>>,
}

impl Reply {
    /// An answer as a transport made it: `failed` is its own error when the status isn't a success.
    pub fn new(status: u16, sqlstate: Option<String>, failed: Option<anyhow::Error>, body: BoxStream<'static, Result<Bytes>>) -> Reply {
        Reply { status, sqlstate, headers: http::HeaderMap::new(), failed, body }
    }

    /// The answer with `headers` as its own.
    pub fn with_headers(self, headers: http::HeaderMap) -> Reply { Reply { headers, ..self } }

    /// Was the answer a success (2xx)?
    pub fn ok(&self) -> bool { (200..300).contains(&self.status) }

    /// The answer itself, or the transport's error for a status that isn't a success.
    pub fn checked(mut self) -> Result<Reply> {
        match self.failed.take() {
            Some(e) => Err(e),
            None => Ok(self),
        }
    }

    /// The whole body.
    pub async fn bytes(self) -> Result<Bytes> { gathered(self.body).await }

    /// The answer with its body here whole: an error when it broke off on its way.
    pub async fn whole(self) -> Result<Reply> {
        let body = gathered(self.body).await?;
        Ok(Reply { status: self.status, sqlstate: self.sqlstate, headers: self.headers, failed: self.failed, body: futures::stream::iter([Ok(body)]).boxed() })
    }

    /// The whole body as text (a word a refusal says, read as UTF-8).
    pub async fn text(self) -> Result<String> { Ok(String::from_utf8_lossy(&self.bytes().await?).into_owned()) }

    /// The whole body as JSON.
    pub async fn json<T: DeserializeOwned>(self) -> Result<T> {
        let bytes = self.bytes().await.context("error decoding response body")?;
        serde_json::from_slice(&bytes).context("error decoding response body")
    }

    /// The body a part at a time, as it arrives (a streamed reply).
    pub fn stream(self) -> BoxStream<'static, Result<Bytes>> { self.body }
}

/// A body's parts as one.
async fn gathered(mut body: BoxStream<'static, Result<Bytes>>) -> Result<Bytes> {
    let mut all = BytesMut::new();
    while let Some(part) = body.next().await {
        all.extend_from_slice(&part?);
    }
    Ok(all.freeze())
}

/// How a member reaches another member, or another lake's leader.
pub trait Dial: Send + Sync {
    /// The URL `to` is reached at: a "host:port" as members name themselves, or a URL with its scheme, as given.
    fn url(&self, to: &str) -> String;

    /// Sends `call` to `to`, from node `node`, which signs it with its key (`dial::http`). An error only when no answer came;
    /// a refusal is a `Reply`.
    fn call<'a>(&'a self, node: &'a crate::node_state::NodeState, to: &'a str, call: Call) -> BoxFuture<'a, Result<Reply>>;

    /// Is `e` a call that got no answer (no connection, or none in time)?
    fn unreached(&self, e: &anyhow::Error) -> bool;

    /// Is `e` a call that surely reached nobody, so nothing it asked for was done? One whose answer was lost, or didn't come
    /// in time, isn't: a write may be in (`log::ask_leader`).
    fn unsent(&self, e: &anyhow::Error) -> bool;
}

/// The platform's dial, as the hosts register it (`hosted`, in every form): the one a node has unless its host gives it
/// another (`NodeState::dial`).
#[derive(Default)]
pub struct Dials {
    /// A node's: HTTP between nodes, or a page's, which reaches no other member, in a build with no doors.
    pub native: Option<fn() -> std::sync::Arc<dyn Dial>>,
    /// A joined page's, to its node with the page's own sign-in (`dial::Joined`): never a node's, which carries the nodes' key.
    pub joined: Option<fn(&str, &str) -> std::sync::Arc<dyn Dial>>,
    /// What a member says of itself on every call to another (ADR-039, who calls): the release it runs and the newest lake
    /// format it knows (`format::headers`, which the hosts register).
    pub who: Option<fn(&str) -> [(&'static str, String); 2]>,
}

impl crate::registry::Section for Dials {
    const NAME: &'static str = "dials";
}

/// The dial a node has unless its host gives it another (`Dials::native`).
pub fn native() -> std::sync::Arc<dyn Dial> {
    let native = crate::registry::get().section::<Dials>().native.expect("the hosts register a dial (`hosted`)");
    native()
}

/// A joined page's dial to its node `node`, with the page's sign-in `auth` (`Dials::joined`): how a page calls its node
/// (`write::stage_insert`, `page_records`), in either build.
pub fn joined(node: &str, auth: &str) -> std::sync::Arc<dyn Dial> {
    let joined = crate::registry::get().section::<Dials>().joined.expect("the hosts register a page's dial (`hosted`)");
    joined(node, auth)
}

/// What a member running `release` says of itself on every call to another (`Dials::who`).
pub fn who(release: &str) -> [(&'static str, String); 2] {
    let who = crate::registry::get().section::<Dials>().who.expect("the hosts register who calls (`hosted`)");
    who(release)
}

/// The URL `to` is reached at, by node `node`'s dial.
pub fn url(node: &crate::node_state::NodeState, to: &str) -> String { node.dial.url(to) }

/// Sends `c` to `to` from node `node`, by its dial (see `Dial::call`). To the leader this node follows it says that leader's
/// term (`TERM`).
pub async fn call(node: &crate::node_state::NodeState, to: &str, c: Call) -> Result<Reply> {
    let term = node.calls.follows.read().unwrap_or_else(|e| e.into_inner()).as_ref().filter(|(leader, _)| leader == to && !c.any_term).map(|(_, n)| *n);
    node.dial.call(node, to, term.into_iter().fold(c, |c, n| c.header(TERM, n.to_string()))).await
}

/// `call`, for what only a leader does (a commit, a lock), its answer here whole: waited for as long as it takes while the
/// leader this node follows is there, and `Over` once that one is gone (`over`): five seconds after, which an answer on its way
/// has. One asked of any term's leader has ten seconds more: the next may answer at the same address.
pub async fn lead(node: &crate::node_state::NodeState, to: &str, c: Call) -> Result<Reply> {
    let follows = node.calls.follows.read().unwrap_or_else(|e| e.into_inner()).as_ref().is_some_and(|(leader, _)| leader == to);
    let more = Duration::from_secs(if c.any_term { 15 } else { 5 });
    let mut over = node.calls.over.subscribe();
    let gone = async {
        if !follows || over.wait_for(|over| *over).await.is_err() {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(more).await;
    };
    // (an answer that broke off is no call that reached nobody: `unsent`)
    let answer = async { call(node, to, c).await?.whole().await.map_err(|e| anyhow::anyhow!("its answer broke off: {e:#}")) };
    tokio::select! {
        biased;
        reply = answer => reply,
        _ = gone => Err(Over(to.into()).into()),
    }
}

/// The leader node `node` follows is gone, as its beats say (`Cluster::stop_following`), or its term's mark to one that never
/// beats (`terms::over`): what it still waits for of that leader (`lead`) ends.
pub fn over(node: &crate::node_state::NodeState) { node.calls.over.send_replace(true); }

/// A call to a leader that went away before it answered: it may have done what it was asked for, which a write's sender says
/// (`log::ask_leader`). In its own words nothing ran (57P03, `codes::of`): a lock or a block of ids it asked for is nobody's.
#[derive(Debug)]
pub struct Over(pub String);

impl std::fmt::Display for Over {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{} stopped answering, and no longer leads: ask again", self.0) }
}

impl std::error::Error for Over {}

/// The term a node says it follows, on each call to that term's leader. A leader started again at its own address leads the
/// next term there, while a node of the old one may still finish what it runs, its reads standing where the old term's
/// stream ended: a write of its, taken by the new term, would be built on rows it can't see. So what only a leader does is
/// done for its own term's nodes alone (`server::its_term`, invariant 524).
pub const TERM: &str = "x-pondra-term";

/// Node `node` follows the leader at `addr`, of term `n` (`Cluster::join`).
pub fn follow(node: &crate::node_state::NodeState, addr: &str, n: u64) { *node.calls.follows.write().unwrap_or_else(|e| e.into_inner()) = Some((addr.into(), n)); }

/// Is `e` a call of node `node`'s that got no answer?
pub fn unreached(node: &crate::node_state::NodeState, e: &anyhow::Error) -> bool { node.dial.unreached(e) }

/// Is `e` a call of node `node`'s that surely reached nobody (`Dial::unsent`)?
pub fn unsent(node: &crate::node_state::NodeState, e: &anyhow::Error) -> bool { !e.is::<Over>() && node.dial.unsent(e) }

/// The error of a call that got no answer (`Dial::unreached` says so of it): the sim's (`sim::net`).
#[cfg(all(feature = "doors", any(test, feature = "testing", feature = "sim")))]
pub fn no_answer(why: String) -> anyhow::Error { anyhow::Error::new(NoAnswer(why)) }

/// Is `e` a call that got no answer (`no_answer`)?
#[cfg(all(feature = "doors", any(test, feature = "testing", feature = "sim")))]
pub fn is_no_answer(e: &anyhow::Error) -> bool { e.downcast_ref::<NoAnswer>().is_some() }

/// A call a page sent that got no answer: its send failed, or it ran past its time limit (`Paged::unreached`).
#[derive(Debug)]
pub struct NoAnswer(pub String);

impl std::fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for NoAnswer {}

/// A member's door that answered 503 (`served::busy`: as many staged files as it takes at once), as the source of a generic store
/// failure (`joined.rs`): its sender may send again after a moment (`write::stage_put`).
#[derive(Debug)]
pub struct Busy(pub String);

impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for Busy {}

/// The key node `node` calls the others with: `PONDRA_NODE_KEY` as set, else the lake's own, once known (`Calls`: the node's,
/// not the process's, so the next node in a process (another lake) is never sent it).
pub fn node_key(node: &crate::node_state::NodeState) -> Option<String> {
    crate::env::get("PONDRA_NODE_KEY").or_else(|| node.calls.key.read().unwrap_or_else(|e| e.into_inner()).clone())
}

/// This node learned the lake's key for its nodes (`node.rs`).
pub fn set_node_key(node: &crate::node_state::NodeState, k: String) { *node.calls.key.write().unwrap_or_else(|e| e.into_inner()) = Some(k); }
