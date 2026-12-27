//! The platform's dials: how a node sends a call to another member, or another lake's leader (`calls.rs` says what a
//! call is, and lake code calls `calls::call`). A node reaches the others only through its own dial (`NodeState::dial`,
//! which its host gives it): a node sends the call over HTTP (`dial::Http`), a build with no doors reaches only the
//! node a page joined, over `fetch` with the page's sign-in (`Paged`, `Joined`), so the browser build names no socket
//! and no door, and the sim's members call each other in its process (redesign step 3, piece 3c:
//! l7-wip/step3-sim-plan.md).
use anyhow::{anyhow, Result};
use futures::future::BoxFuture;
use futures::StreamExt;

pub use crate::calls::{Call, Dial, Reply, Verb};
use crate::calls::NoAnswer;

/// The dial a node of this build has unless its host gives it another (`NodeState::dial`): HTTP, or a page's (`Paged`)
/// when the build has no doors. The hosts register it (`hosted`, `calls::Dials`).
#[cfg(feature = "doors")]
pub fn native() -> std::sync::Arc<dyn Dial> { std::sync::Arc::new(Http) }

#[cfg(not(feature = "doors"))]
pub fn native() -> std::sync::Arc<dyn Dial> { std::sync::Arc::new(Paged) }

/// The dial of a build with no doors, which is a page's: it reaches no member, and says so by name. A joined page reaches its
/// node with its own dial (`Joined`), from what its member holds (`members::Joined`), and no other way.
#[cfg_attr(feature = "doors", allow(dead_code))]
pub struct Paged;

impl Dial for Paged {
    fn url(&self, to: &str) -> String { to.to_string() }

    fn call<'a>(&'a self, _: &'a crate::node_state::NodeState, to: &'a str, _: Call) -> BoxFuture<'a, Result<Reply>> {
        Box::pin(async move { Err(anyhow!("{to}: this form reaches no other member")) })
    }

    fn unreached(&self, e: &anyhow::Error) -> bool { e.downcast_ref::<NoAnswer>().is_some() }

    fn unsent(&self, _: &anyhow::Error) -> bool { true }
}

/// A joined page's dial: its node over `fetch`, with the page's own sign-in, and no other member. A page dials its node with it
/// in either build (`write::stage_insert`, `page_records`): a node's own dial (`Http`) carries the nodes' key, which a
/// page never holds.
pub struct Joined {
    /// The node's origin, with no trailing `/` (`members::Joined::node`).
    pub node: String,
    /// The `Authorization` its calls carry (`members::Joined::auth`).
    pub auth: String,
}

impl Dial for Joined {
    fn url(&self, to: &str) -> String { to.to_string() }

    fn call<'a>(&'a self, _: &'a crate::node_state::NodeState, to: &'a str, c: Call) -> BoxFuture<'a, Result<Reply>> { Box::pin(page_call(&self.node, &self.auth, to, c)) }

    fn unreached(&self, e: &anyhow::Error) -> bool { e.downcast_ref::<NoAnswer>().is_some() }

    // (its own refusals are made before the send; a fetch that failed doesn't say whether the node had the request)
    fn unsent(&self, e: &anyhow::Error) -> bool { !self.unreached(e) }
}

/// A joined page's dial to its node `node`, with its sign-in `auth` (`calls::Dials::joined`, which the hosts register).
pub fn joined(node: &str, auth: &str) -> std::sync::Arc<dyn Dial> { std::sync::Arc::new(Joined { node: node.to_string(), auth: auth.to_string() }) }

/// One call of a page to its joined node (`Joined::call`), as `send_call` sends a node's, except for the sign-in: the
/// page's own, and no key or user of the nodes'. A refusal of the call is an error before anything is sent.
async fn page_call(node: &str, auth: &str, to: &str, c: Call) -> Result<Reply> {
    anyhow::ensure!(to.trim_end_matches('/') == node, "{to}: a joined page reaches its node ({node}) and no other member");
    anyhow::ensure!(c.path.starts_with('/'), "{}: a call's path starts with /", c.path);
    anyhow::ensure!(c.bearer.is_none() && c.user.is_none(), "a joined page's calls carry its own sign-in: a key or a user of the nodes' is refused");
    let verb = match c.verb {
        Verb::Get => reqwest::Method::GET,
        Verb::Post => reqwest::Method::POST,
        Verb::Delete => reqwest::Method::DELETE,
    };
    let url = format!("{node}{}", c.path);
    let mut req = crate::net::process().client(crate::net::Policy::ENDPOINT).request(verb, url.as_str()).header(reqwest::header::AUTHORIZATION, auth);
    if c.json {
        req = req.header(reqwest::header::CONTENT_TYPE, "application/json");
    }
    for (k, v) in &c.headers {
        req = req.header(k.as_str(), v.as_str());
    }
    if let Some(body) = c.body {
        req = req.body(body);
    }
    let sent = crate::fetch::send(req);
    let answer = match c.timeout {
        Some(limit) => tokio::time::timeout(limit, sent).await.map_err(|_| anyhow::Error::new(NoAnswer(format!("{url}: no answer in {} s", limit.as_secs_f64()))))?,
        None => sent.await,
    };
    let answer = answer.map_err(|e| anyhow::Error::new(NoAnswer(format!("{url}: {e}"))))?;
    let status = answer.status().as_u16();
    let sqlstate = answer.headers().get("x-pondra-sqlstate").and_then(|v| v.to_str().ok()).map(str::to_string);
    let failed = answer.error_for_status_ref().map(anyhow::Error::from);
    let headers = answer.headers().clone();
    let body = futures::TryStreamExt::map_err(answer.bytes_stream(), anyhow::Error::from);
    Ok(Reply::new(status, sqlstate, failed, body.boxed()).with_headers(headers))
}

/// A client (a connection pool) for calls between nodes, sending `token` (none: unsigned), the `release` it says it runs, and who
/// calls (ADR-039).
#[cfg(feature = "doors")]
pub fn client(token: Option<String>, release: &str) -> reqwest::Client {
    let mut headers: reqwest::header::HeaderMap = token.iter().filter_map(|t| format!("Bearer {t}").parse().ok()).map(|v| (reqwest::header::AUTHORIZATION, v)).collect();
    headers.extend(crate::calls::who(release).into_iter().filter_map(|(k, v)| Some((reqwest::header::HeaderName::from_static(k), v.parse().ok()?)))); // (who calls: ADR-039)
    // (a member that is gone without refusing, its host blackholed, is passed in 5 s, not the system's ~2 min: a node's calls
    // to its members treat a connect that times out as a member not reached, `Http::unreached`)
    let client = |b: reqwest::ClientBuilder| crate::tls::client(b.connect_timeout(std::time::Duration::from_secs(5))).default_headers(headers.clone()).build(); // (HTTPS between nodes: `tls.rs`)
    client(reqwest::Client::builder()).unwrap_or_else(|e| {
        // (a minimal container image with no CA certificates: nodes talk plain HTTP anyway)
        eprintln!("HTTPS calls out will fail: {e} (install the ca-certificates package)");
        client(reqwest::Client::builder().tls_certs_only([])).expect("an HTTP client")
    })
}

/// The client node `node` calls its lake's other nodes with: its token (`NodeState::token`: this process's, else its lake's
/// own key for its nodes, known once the lake is open: the client is made again then). Kept on the node (`Calls`).
#[cfg(feature = "doors")]
pub fn http(node: &crate::node_state::NodeState) -> reqwest::Client { held(&node.calls.client, node.token(), |t| for_nodes(node.net.as_ref(), t, &node.release)) }

/// The client `kept` holds if it was made with `token` and the certificate shown now (`tls::changes`), else one `make` makes
/// with them now, kept.
#[cfg(feature = "doors")]
pub fn held(kept: &std::sync::Mutex<Option<(Option<String>, u64, reqwest::Client)>>, token: Option<String>, make: impl FnOnce(Option<String>) -> reqwest::Client) -> reqwest::Client {
    let mut kept = kept.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let shown = crate::tls::changes();
    if let Some((_, _, c)) = kept.as_ref().filter(|(t, s, _)| *t == token && *s == shown) {
        return c.clone();
    }
    let made = make(token.clone());
    *kept = Some((token, shown, made.clone()));
    made
}

/// A client for the lake's nodes signed with `token`, made by `net` (`net::Net::nodes`), else as a native host makes one
/// (`client`): the calls between nodes go through the form's `Net` (audit 11-09 L5).
#[cfg(feature = "doors")]
pub fn for_nodes(net: &dyn crate::net::Net, token: Option<String>, release: &str) -> reqwest::Client { net.nodes(token.as_deref()).unwrap_or_else(|| client(token, release)) }

/// A client with this process's own token (`node_state::process_token`) and no node's key, for a call no node makes: a store's
/// door's (`served_store.rs`, whose link is made at its first request, before any lake's key is known).
#[cfg(feature = "doors")]
pub fn process_http() -> reqwest::Client { for_nodes(crate::net::process(), crate::node_state::process_token(), crate::node_state::BUILD) } // (no node makes it: this build's release)

/// The node's dial: HTTP between nodes, signed by the calling node's token (`http`).
#[cfg(feature = "doors")]
pub struct Http;

#[cfg(feature = "doors")]
impl crate::calls::Dial for Http {
    fn url(&self, to: &str) -> String {
        if to.contains("://") { to.to_string() } else { crate::tls::url(to) }
    }

    fn call<'a>(&'a self, node: &'a crate::node_state::NodeState, to: &'a str, c: crate::calls::Call) -> futures::future::BoxFuture<'a, anyhow::Result<crate::calls::Reply>> {
        Box::pin(send_call(node, crate::calls::Dial::url(self, to), c))
    }

    fn unreached(&self, e: &anyhow::Error) -> bool {
        e.downcast_ref::<reqwest::Error>().is_some_and(|e| e.is_connect() || e.is_timeout())
    }

    fn unsent(&self, e: &anyhow::Error) -> bool {
        e.downcast_ref::<reqwest::Error>().is_none_or(|e| e.is_connect() || e.is_builder())
    }
}

/// One call over `http(node)`: the request as the node's own calls have always sent it, and the answer as a `Reply`.
#[cfg(feature = "doors")]
async fn send_call(node: &crate::node_state::NodeState, url: String, c: crate::calls::Call) -> anyhow::Result<crate::calls::Reply> {
    use crate::calls::{Reply, Verb};
    let verb = match c.verb {
        Verb::Get => reqwest::Method::GET,
        Verb::Post => reqwest::Method::POST,
        Verb::Delete => reqwest::Method::DELETE,
    };
    let mut req = http(node).request(verb, format!("{url}{}", c.path));
    if c.json {
        req = req.header("content-type", "application/json");
    }
    if let Some(body) = c.body {
        req = req.body(body);
    }
    if let Some(d) = c.timeout {
        req = req.timeout(d);
    }
    if let Some(k) = c.bearer {
        req = req.bearer_auth(k);
    }
    if let Some(user) = c.user {
        req = req.header(crate::calls::AS_USER, user);
    }
    for (k, v) in c.headers {
        req = req.header(k, v);
    }
    let res = req.send().await?;
    let status = res.status().as_u16();
    let sqlstate = res.headers().get("x-pondra-sqlstate").and_then(|v| v.to_str().ok()).map(str::to_string);
    let failed = res.error_for_status_ref().err().map(anyhow::Error::from);
    let headers = res.headers().clone();
    let body = futures::TryStreamExt::map_err(res.bytes_stream(), anyhow::Error::from);
    Ok(Reply::new(status, sqlstate, failed, futures::StreamExt::boxed(body)).with_headers(headers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    #[cfg(feature = "doors")]
    use std::sync::Mutex;

    /// The form's dial reaches no member, and says so by name; a joined page's reaches its node alone and only with the page's
    /// own sign-in, and a call of it that gets no answer is `unreached`, which doesn't say that it was never sent (`unsent`). No
    /// request is sent: each refusal is made before the send.
    #[test]
    fn a_page_reaches_its_joined_node_alone_and_refuses_every_other_call_by_name() {
        // (a Tokio runtime, as the program's: a call's time limit is a Tokio timer)
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
        let node = crate::node_state::NodeState::unhosted();
        let e = rt.block_on(Paged.call(&node, "node-2:7000", Call::get("/cluster/visible"))).err().expect("the form's dial reaches no member");
        assert_eq!(e.to_string(), "node-2:7000: this form reaches no other member");
        assert!(!Paged.unreached(&e) && Paged.unsent(&e));

        let page = Joined { node: "https://n:7000".into(), auth: "Bearer ps_test".into() };
        let call = |to: &str, c: Call| rt.block_on(page.call(&node, to, c));
        let other = call("https://other:7000", Call::get("/cluster/visible")).err().expect("another member is refused");
        assert!(other.to_string().contains("reaches its node (https://n:7000) and no other member"), "{other:#}");
        let bare = call("https://n:7000/", Call::get("no-slash")).err().expect("a path starts with /");
        assert!(bare.to_string().contains("starts with /"), "{bare:#}");
        let keyed = call("https://n:7000", Call::get("/x").bearer("nk_key".into())).err().expect("a node's key is refused");
        assert!(keyed.to_string().contains("own sign-in"), "{keyed:#}");
        let as_user = call("https://n:7000", Call::get("/x").as_user("someone".into())).err().expect("a user of the nodes' is refused");
        assert!(as_user.to_string().contains("own sign-in"), "{as_user:#}");
        // (a send to a port nothing listens on is no answer: `unreached`, which a member's retry relies on)
        let gone_page = Joined { node: "http://127.0.0.1:1".into(), auth: "Bearer ps_test".into() };
        let gone = rt.block_on(gone_page.call(&node, "http://127.0.0.1:1", Call::get("/cluster/visible").timeout(Duration::from_secs(5)))).err().expect("no node answers");
        assert!(gone_page.unreached(&gone) && !gone_page.unsent(&gone), "{gone:#}");
        assert!([&other, &bare, &keyed, &as_user].iter().all(|e| page.unsent(e)), "refused before the send");
    }

    /// A node's call is `unsent` only when it never connected: a request the other side had and never answered, or not in the
    /// call's time, may be done (`log::ask_leader` tells a write's client so).
    #[cfg(feature = "doors")]
    #[tokio::test]
    async fn a_request_that_went_out_is_never_unsent() {
        use tokio::io::AsyncReadExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let node = crate::node_state::NodeState::unhosted();
        let write = |d: Duration| Call::post("/cluster/txn", bytes::Bytes::from_static(b"{}")).timeout(d);
        let hung_up = tokio::spawn(async move {
            let (mut asked, _) = l.accept().await.unwrap();
            asked.read(&mut [0; 1024]).await.unwrap();
            l // (the connection closed with no answer; the listener kept, and its next connection never read)
        });
        let cut = Http.call(&node, &addr, write(Duration::from_secs(10))).await.err().expect("no answer");
        assert!(!Http.unsent(&cut), "{cut:#}");
        let kept = hung_up.await.unwrap();
        let late = Http.call(&node, &addr, write(Duration::from_millis(300))).await.err().expect("none in time");
        assert!(Http.unreached(&late) && !Http.unsent(&late), "{late:#}");
        drop(kept);
        let refused = Http.call(&node, "127.0.0.1:1", write(Duration::from_secs(10))).await.err().expect("nobody listens there");
        assert!(Http.unreached(&refused) && Http.unsent(&refused), "{refused:#}");
    }

    /// A call goes out while another answer of the same member is still read, as a node reads its leader's stream of commits
    /// (`/cluster/log`) for as long as it lives. hyper before 1.12 now and then gave the stream's connection back to the pool
    /// as it began, and the next call waited behind it for good: a `pondra sql --dir` beside a server hung before its statement
    /// was sent (12-27, twice in CI). Of these rounds, each on a client of its own, about one in a hundred did.
    #[cfg(feature = "doors")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_never_waits_behind_a_stream_that_goes_on() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut asked, _)) = l.accept().await {
                tokio::spawn(async move {
                    let mut head = [0; 4096];
                    while let Ok(n @ 1..) = asked.read(&mut head).await {
                        let answer: &[u8] = match head[..n].starts_with(b"GET /log") {
                            true => b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n2\r\nhi\r\n", // (and no end: it goes on)
                            false => b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok",
                        };
                        asked.write_all(answer).await.unwrap();
                    }
                });
            }
        });
        for round in 0..1500 {
            let c = reqwest::Client::builder().tls_certs_only([]).build().unwrap(); // (its connections its own; no certificates read)
            c.get(format!("{to}/committed")).send().await.unwrap().bytes().await.unwrap();
            let mut log = c.get(format!("{to}/log")).send().await.unwrap();
            log.chunk().await.unwrap();
            let call = async { c.get(format!("{to}/ddl")).send().await.unwrap().bytes().await.unwrap() };
            tokio::time::timeout(Duration::from_secs(10), call).await.unwrap_or_else(|_| panic!("round {round}: the call waits behind the stream"));
        }
    }

    /// A member whose host doesn't answer a connect (blackholed: here a listener whose queue is full, so the system drops
    /// the next connect's SYN) is passed in seconds, as not reached, not after the system's ~2 min of SYN retries.
    #[cfg(feature = "doors")]
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_member_that_never_answers_a_connect_is_passed_in_seconds() {
        use std::time::Duration;
        let s = tokio::net::TcpSocket::new_v4().unwrap();
        s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let l = s.listen(1).unwrap();
        let addr = l.local_addr().unwrap();
        let mut held = vec![]; // (connected, never accepted: the queue fills, then a connect hangs)
        while let Ok(c) = tokio::time::timeout(Duration::from_secs(1), tokio::net::TcpStream::connect(addr)).await {
            held.push(c.unwrap());
            assert!(held.len() < 64, "the listener's queue never filled");
        }
        let t = std::time::Instant::now();
        let call = super::client(None, "test").post(format!("http://{addr}/cluster/beat")).send();
        let e = tokio::time::timeout(Duration::from_secs(20), call).await.expect("passed in seconds, not minutes").unwrap_err();
        assert!(e.is_connect() || e.is_timeout(), "taken for a member not reached (`Http::unreached`): {e}");
        assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
        drop((held, l));
    }

    /// A form's `Net` that makes the nodes' clients itself, counting each it makes and the token it was given.
    #[cfg(feature = "doors")]
    #[derive(Default)]
    struct Own(Mutex<Vec<Option<String>>>);

    #[cfg(feature = "doors")]
    impl crate::net::Net for Own {
        fn client(&self, _: crate::net::Policy) -> reqwest::Client { reqwest::Client::new() }
        fn nodes(&self, token: Option<&str>) -> Option<reqwest::Client> {
            self.0.lock().unwrap().push(token.map(str::to_string));
            Some(reqwest::Client::new())
        }
    }

    /// The calls between nodes go through the form's `Net` (audit 11-09 L5): it makes their client, signed with the node's
    /// token, once a token, and again when the token changes.
    #[cfg(feature = "doors")]
    #[test]
    fn the_nodes_client_is_made_by_the_forms_net() {
        let net = Own::default();
        let kept = Mutex::new(None);
        for token in ["the-lakes-key", "the-lakes-key", "an-admin-token"] {
            super::held(&kept, Some(token.to_string()), |t| super::for_nodes(&net, t, crate::node_state::BUILD));
        }
        assert_eq!(*net.0.lock().unwrap(), [Some("the-lakes-key".to_string()), Some("an-admin-token".to_string())]);
    }
}
