//! An extension's requests (`pondra:http/http@1.0.0`, step 15-4): HTTPS to the hosts its grants name (`INSTALL … WITH
//! (network = 'host, …')`, kept in its record), at public addresses only, each name checked as it resolves
//! (`net::Policy::Granted`), each redirect followed only to a granted host, within its call's time and memory. A call runs
//! on a thread of its own (`extension::calling`) and waits here while its request runs on `RUNTIME`, whichever runtime its
//! thread is in, or none.
use super::pondra::http::http::{Error, Request, Response};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use std::sync::{Arc, LazyLock};
use crate::clock::Instant;

/// Redirects a request follows, as many as the node's own requests do (`net::redirects`).
const REDIRECTS: usize = 10;

/// The headers Pondra writes itself: a request that sets one is refused, so its host is always the one its grant names.
const OURS: [&str; 4] = ["host", "content-length", "transfer-encoding", "connection"];

/// The headers that go only to the host they were written for: a redirect to another host drops them, as a browser does.
const SECRET: [&str; 3] = ["authorization", "cookie", "proxy-authorization"];

/// The runtime extensions' requests and file reads run on: a call waits on one from its own thread (`wait`), which may be a
/// runtime's blocking thread, a worker inside `block_in_place`, or a test's one-thread runtime, none of which may start a
/// runtime's `block_on`. Its two threads only wait on the network; its client's connections stay on it.
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_name("pondra-ext-http").enable_all().build().expect("the extensions' requests' runtime")
});

/// What a request may reach and how long and big its answer may be: the extension's name (for its refusals' words), the hosts
/// its grants name, when its call's time ends and the bytes its call's memory has room for.
pub(super) struct Reach {
    pub who: String,
    pub network: Arc<[String]>,
    pub until: Instant,
    pub room: usize,
}

/// Sends `request` as `reach` allows and waits for its whole answer.
pub(super) fn fetch(request: Request, reach: Reach) -> Result<Response, Error> {
    let url = url::Url::parse(&request.url).map_err(|e| Error::Refused(format!("{}: not a URL ({e})", request.url)))?;
    let method = reqwest::Method::from_bytes(request.method.to_ascii_uppercase().as_bytes()).map_err(|_| Error::Refused(format!("{:?} isn't an HTTP method", request.method)))?;
    if method == reqwest::Method::CONNECT {
        return Err(Error::Refused("CONNECT: an extension's requests are HTTPS, not tunnels".to_string()));
    }
    let mut headers = HeaderMap::new();
    for (name, value) in request.headers {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| Error::Refused(format!("{name:?} isn't a header's name")))?;
        if OURS.contains(&name.as_str()) {
            return Err(Error::Refused(format!("the header {name} is Pondra's to write")));
        }
        let value = HeaderValue::from_str(&value).map_err(|_| Error::Refused(format!("the header {name}'s value isn't one a header may have")))?;
        headers.append(name, value);
    }
    wait(exchange(method, url, headers, request.body, reach)).unwrap_or_else(|| Err(Error::Failed("the request stopped before it was answered".to_string())))
}

/// `f` run on `RUNTIME`, waited for from this thread (a call's: its requests, and its file reads, `files`); None when it
/// stopped before it answered.
pub(super) fn wait<T: Send + 'static>(f: impl std::future::Future<Output = T> + Send + 'static) -> Option<T> {
    let (sent, got) = std::sync::mpsc::sync_channel(1);
    RUNTIME.spawn(async move {
        let _ = sent.send(f.await); // (a call gone stops waiting: nothing to tell)
    });
    got.recv().ok()
}

/// The request, and the redirects it is sent on to, each to a granted host (`reached`); the last answer, read whole.
async fn exchange(mut method: reqwest::Method, mut url: url::Url, mut headers: HeaderMap, mut body: Vec<u8>, reach: Reach) -> Result<Response, Error> {
    let client = client();
    reached(&url, &reach)?;
    for hop in 0..=REDIRECTS {
        // (what is left of the call's time, less a tenth the call keeps to answer without its request: `timed-out`, which
        // the function sees, rather than a call stopped past its time)
        let left = reach.until.saturating_duration_since(crate::clock::now()).mul_f64(0.9);
        if left.is_zero() {
            return Err(Error::TimedOut);
        }
        let answer = client.request(method.clone(), url.clone()).headers(headers.clone()).body(body.clone()).timeout(left).send().await.map_err(failed)?;
        let status = answer.status();
        let next = (status.is_redirection() && hop < REDIRECTS)
            .then(|| answer.headers().get(reqwest::header::LOCATION)?.to_str().ok().and_then(|to| url.join(to).ok()))
            .flatten()
            .filter(|to| reached(to, &reach).is_ok());
        if let Some(to) = next {
            use reqwest::{Method, StatusCode};
            // (303, and 301 or 302 after a request other than GET or HEAD: a GET with no body, as a browser sends)
            let get = status == StatusCode::SEE_OTHER || (matches!(status, StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND) && method != Method::GET && method != Method::HEAD);
            if get {
                (method, body) = (Method::GET, Vec::new());
            }
            if to.host_str() != url.host_str() || to.port_or_known_default() != url.port_or_known_default() {
                for h in SECRET {
                    headers.remove(h);
                }
            }
            url = to;
            continue;
        }
        return whole(answer, reach.room).await;
    }
    unreachable!("the last hop's answer is returned")
}

/// An answer read whole, its body within `room` bytes.
async fn whole(mut answer: reqwest::Response, room: usize) -> Result<Response, Error> {
    if answer.content_length().is_some_and(|n| n > room as u64) {
        return Err(Error::TooBig(room as u64));
    }
    let headers = answer.headers().iter().map(|(k, v)| (k.as_str().to_string(), String::from_utf8_lossy(v.as_bytes()).into_owned())).collect();
    let status = answer.status().as_u16();
    let mut body = Vec::new();
    while let Some(chunk) = answer.chunk().await.map_err(failed)? {
        if body.len() + chunk.len() > room {
            return Err(Error::TooBig(room as u64));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Response { status, headers, body })
}

/// Whether `url` may be asked: HTTPS, to a host its grants name (with its port, unless it is HTTPS's own), at an address of
/// the public internet (`net::check`; a name is checked as it resolves, `Policy::Granted`'s).
fn reached(url: &url::Url, reach: &Reach) -> Result<(), Error> {
    if url.scheme() != "https" && !loopback() {
        return Err(Error::Refused(format!("{url}: an extension's requests are https:// only")));
    }
    let host = url.host_str().unwrap_or_default().trim_end_matches('.').to_ascii_lowercase();
    let at = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host,
    };
    if !reach.network.iter().any(|g| *g == at) {
        let granted = match reach.network.is_empty() {
            true => "no host".to_string(),
            false => reach.network.join(", "),
        };
        return Err(Error::NotGranted(format!("{} may reach {granted}, not {at}: an admin grants it with INSTALL {} FROM '…' WITH (network = '{at}')", reach.who, reach.who)));
    }
    if !loopback() {
        crate::net::check(url).map_err(|e| Error::Refused(format!("{url}: {e}")))?;
    }
    Ok(())
}

/// A request that failed, said with what made it fail; past its time, `TimedOut`.
fn failed(e: reqwest::Error) -> Error {
    if e.is_timeout() {
        return Error::TimedOut;
    }
    let mut words = e.to_string();
    let mut cause = std::error::Error::source(&e);
    while let Some(c) = cause {
        words = format!("{words}: {c}");
        cause = c.source();
    }
    match words.contains("not a public address") {
        true => Error::Refused(words),
        false => Error::Failed(words),
    }
}

/// The client requests go out on: the process's (`net::process`), public addresses only and no redirect followed for it
/// (`exchange` follows each itself, to a granted host only). A test's, to its server on this machine, follows none either.
fn client() -> reqwest::Client {
    #[cfg(test)]
    if loopback() {
        return reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none()).build().expect("a test's client");
    }
    crate::net::process().client(crate::net::Policy::Granted)
}

/// In a test, requests may go to this machine over plain HTTP (`LOOPBACK`): its server is a test's own. Never in a build.
fn loopback() -> bool {
    #[cfg(test)]
    return LOOPBACK.load(std::sync::atomic::Ordering::Relaxed);
    #[cfg(not(test))]
    false
}

#[cfg(test)]
pub(crate) static LOOPBACK: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
