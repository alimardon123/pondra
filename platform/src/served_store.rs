//! The store another node serves at its door (`served.rs`, ADR-072 §8): an `ObjectStore` that reads and writes the
//! lake's store over HTTP, for a node with no bucket of its own (`buckets::Buckets::served`, which the hosts fill).

use crate::byte_range;
use crate::store_wire::{chunks, content_span, error, generic, listing_query, lines, object_meta, text_of, Delimited, Meta};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::client::{HttpClient, HttpError, HttpErrorKind, HttpRequest, HttpRequestBody, HttpResponse};
use object_store::path::Path;
use object_store::{
    Attributes, CopyMode, CopyOptions, Error as E, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, TagSet,
    UploadPart,
};
use std::time::Duration;
use url::Url;

const MIB: u64 = 1 << 20;

/// What a `Served` store reaches: the door's base URL, and the client that takes the bucket's turns
/// and carries the node's token and TLS.
#[derive(Clone, Debug)]
struct Link { at: String, base: Url, client: HttpClient }

/// A lake's store on the node at `host:port`, read and written through that node's door. Nothing is
/// connected until the first request: a node's TLS and token are set after `open_store` runs.
#[derive(Debug)]
pub struct Served { at: String, made: std::sync::Mutex<Option<(u64, Result<Link, String>)>> }

impl Served {
    pub fn new(host_port: &str) -> Served { Served { at: host_port.to_string(), made: Default::default() } }

    /// The door's link, made at the first request, and again when the node's certificate changes (`tls::changes`).
    fn link(&self) -> Result<Link, String> {
        let shown = crate::tls::changes();
        let mut made = self.made.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, link)) = made.as_ref().filter(|(s, _)| *s == shown) {
            return link.clone();
        }
        let base = Url::parse(&crate::tls::url(&format!("{}/cluster/store", self.at))).map_err(|e| e.to_string());
        let link = base.map(|base| Link { at: self.at.clone(), base, client: crate::budget::client(&format!("pondra://{}", self.at), crate::dial::process_http()) });
        *made = Some((shown, link.clone()));
        link
    }

    fn link_of(&self) -> object_store::Result<Link> { self.link().map_err(|e| generic(&self.at, e)) }

    fn list_from(&self, prefix: Option<&Path>, offset: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let made = self.link();
        let served = self.at.clone();
        let query = listing_query(prefix, offset);
        let prefix_text = prefix.map(Path::to_string).unwrap_or_default();
        futures::stream::once(async move {
            let link = made.map_err(|e| generic(&served, e))?;
            let answer = link.listing(&query, &prefix_text).await?;
            Ok::<_, E>(lines(chunks(answer.into_body().bytes_stream(), served.clone()), &served))
        })
        .try_flatten()
        .boxed()
    }
}

impl std::fmt::Display for Served {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "pondra://{}", self.at) }
}

/// Until the holder at `at` answers (any HTTP answer, whatever its status), once a second. A node of its
/// lake that starts while the holder is away waits here, and says so once.
pub async fn wait_up(at: &str) {
    let url = crate::tls::url(&format!("{at}/healthz"));
    let mut said = false;
    loop {
        if crate::net::process().client(crate::net::Policy::Cluster).get(url.as_str()).timeout(Duration::from_secs(2)).send().await.is_ok() {
            return;
        }
        if !std::mem::replace(&mut said, true) {
            eprintln!("waiting for pondra://{at} to answer");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// A request its holder never answered: nothing listened at its address, or the link broke before an answer came (a holder
/// stopping, or starting again). A node opening its lake through the door waits for its holder again on one (`node::run`).
#[derive(Debug)]
pub struct Unreached(String);

impl std::fmt::Display for Unreached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
}

impl std::error::Error for Unreached {}

/// Is `e`, or an error it came from, a request its holder never answered (`Unreached`)?
pub fn unreached(e: &anyhow::Error) -> bool { e.chain().any(|c| c.is::<Unreached>()) }

/// What one request sends: its method, URL and headers, and its body (none, or a payload a try sends
/// again: a `PutPayload` is cheap to copy). `conditional`: a write a second try could find its own
/// first write of.
struct Ask { method: Method, url: Url, headers: HeaderMap, body: Option<PutPayload>, conditional: bool }

impl Link {
    /// The URL of the object at `at`: the base, then each part of the path, percent-encoded on its own.
    fn object(&self, at: &Path) -> object_store::Result<Url> {
        if at.parts_count() == 0 {
            return Err(generic(&self.at, "the root of a store is not an object"));
        }
        let mut url = self.base.clone();
        url.path_segments_mut().map_err(|()| generic(&self.at, "has no path to add an object to"))?.extend(at.parts());
        Ok(url)
    }

    /// Send `ask` and return the answer (its body is the caller's to read). A try waits for the
    /// headers 30 s at most, and a second more for each MiB sent. A try that fails is sent again after
    /// 100 ms and then 400 ms: 3 tries in all. A conditional write is sent again only when it never
    /// left this node, since a second try could find its own first write: a timeout or a 503 is its error.
    /// An answer that never came is `Unreached`.
    async fn send(&self, ask: Ask) -> object_store::Result<HttpResponse> {
        let mib = ask.body.as_ref().map_or(0, |b| b.content_length() as u64 / MIB);
        let wait = Duration::from_secs(30 + mib);
        let mut gaps = [100, 400].map(Duration::from_millis).into_iter();
        loop {
            let sent = tokio::time::timeout(wait, self.client.execute(self.request(&ask)?)).await;
            let answer = match sent {
                Ok(answer) => answer,
                Err(_) => Err(HttpError::new(HttpErrorKind::Timeout, std::io::Error::new(std::io::ErrorKind::TimedOut, "no answer in time"))),
            };
            let again = match &answer {
                Ok(r) => !ask.conditional && matches!(r.status().as_u16(), 502..=504),
                Err(e) => !ask.conditional || e.kind() == HttpErrorKind::Connect,
            };
            match gaps.next() {
                Some(gap) if again => tokio::time::sleep(gap).await,
                _ => return answer.map_err(|e| {
                    let why = std::iter::successors(std::error::Error::source(&e), |s| s.source()).map(|s| format!(": {s}")).collect::<String>(); // (reqwest's "error sending request" hides its cause)
                    E::Generic { store: "pondra", source: Box::new(Unreached(format!("pondra://{} {} {} failed: {e}{why}", self.at, ask.method, ask.url.path()))) }
                }),
            }
        }
    }

    /// The request one try sends, built afresh.
    fn request(&self, ask: &Ask) -> object_store::Result<HttpRequest> {
        let body = ask.body.clone().map_or_else(HttpRequestBody::empty, HttpRequestBody::from);
        let mut req = axum::http::Request::builder()
            .method(ask.method.clone())
            .uri(ask.url.as_str())
            .body(body)
            .map_err(|e| generic(&self.at, e))?;
        *req.headers_mut() = ask.headers.clone();
        Ok(req)
    }

    /// The error for an answer that isn't a success, its body read for the text.
    async fn failed(&self, answer: HttpResponse, path: &str, create: bool) -> E {
        let status = answer.status();
        let headers = answer.headers().clone();
        let body = answer.into_body().bytes().await.map(|b| String::from_utf8_lossy(&b).into_owned()).unwrap_or_default();
        error(&self.at, status, &headers, &body, path, create)
    }

    /// The answer to a listing: the door's root with the query, read as a stream by the caller.
    async fn listing(&self, query: &[(&str, String)], prefix: &str) -> object_store::Result<HttpResponse> {
        let mut url = self.base.clone();
        for (key, value) in query {
            url.query_pairs_mut().append_pair(key, value);
        }
        let answer = self.send(Ask { method: Method::GET, url, headers: HeaderMap::new(), body: None, conditional: false }).await?;
        if answer.status() == StatusCode::OK { Ok(answer) } else { Err(self.failed(answer, prefix, false).await) }
    }

    async fn put(&self, at: &Path, payload: PutPayload, mode: PutMode) -> object_store::Result<PutResult> {
        let mut headers = HeaderMap::new();
        let create = matches!(mode, PutMode::Create);
        let conditional = !matches!(mode, PutMode::Overwrite);
        match mode {
            PutMode::Overwrite => {}
            PutMode::Create => {
                headers.insert("if-none-match", HeaderValue::from_static("*"));
            }
            PutMode::Update(version) => {
                let Some(e_tag) = version.e_tag else { return Err(refuse(&self.at, "an update that names no e-tag")) };
                headers.insert("if-match", header_text(&self.at, &e_tag)?);
                if let Some(v) = version.version {
                    headers.insert("x-pondra-version", header_text(&self.at, &v)?);
                }
            }
        }
        let url = self.object(at)?;
        let answer = self.send(Ask { method: Method::PUT, url, headers, body: Some(payload), conditional }).await?;
        if answer.status() != StatusCode::OK {
            return Err(self.failed(answer, at.as_ref(), create).await);
        }
        Ok(PutResult {
            e_tag: text_of(answer.headers(), "etag"),
            version: text_of(answer.headers(), "x-pondra-version"),
            extensions: Default::default(),
        })
    }

    async fn delete(&self, at: &Path) -> object_store::Result<()> {
        let url = self.object(at)?;
        let answer = self.send(Ask { method: Method::DELETE, url, headers: HeaderMap::new(), body: None, conditional: false }).await?;
        if answer.status() == StatusCode::NO_CONTENT { Ok(()) } else { Err(self.failed(answer, at.as_ref(), false).await) }
    }

    async fn copy(&self, from: &Path, to: &Path, create: bool) -> object_store::Result<()> {
        let mut url = self.object(to)?;
        url.query_pairs_mut().append_pair("from", from.as_ref());
        let mut headers = HeaderMap::new();
        if create {
            headers.insert("if-none-match", HeaderValue::from_static("*"));
        }
        let answer = self.send(Ask { method: Method::POST, url, headers, body: None, conditional: create }).await?;
        if answer.status() == StatusCode::NO_CONTENT { Ok(()) } else { Err(self.failed(answer, to.as_ref(), create).await) }
    }
}

/// An operation the door doesn't carry: refused by name, never done some other way.
fn refuse(at: &str, operation: impl Into<String>) -> E {
    E::NotImplemented { operation: operation.into(), implementer: format!("pondra://{at}") }
}

/// Tags and attributes are refused before anything is sent: the door keeps neither (SlateDB tries
/// again without them when a store refuses them, so a refusal is the answer it expects).
fn refuse_tags(at: &str, tags: &TagSet, attributes: &Attributes) -> object_store::Result<()> {
    if tags.is_empty() && attributes.is_empty() { Ok(()) } else { Err(refuse(at, "a write with tags or attributes")) }
}

/// A header value for text this side was given: one no header can carry is refused.
fn header_text(at: &str, text: &str) -> object_store::Result<HeaderValue> {
    HeaderValue::from_str(text).map_err(|e| generic(at, format!("can't send {text:?} in a header: {e}")))
}

/// A multipart upload: its parts are kept until `complete`, which sends them as one PUT (the door's
/// only write of an object).
#[derive(Debug)]
struct Upload { link: Link, at: Path, parts: Vec<PutPayload> }

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.parts.push(data);
        async { Ok(()) }.boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let whole: PutPayload = self.parts.iter().flat_map(|p| p.iter().cloned()).collect();
        self.link.put(&self.at, whole, PutMode::Overwrite).await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.parts.clear();
        Ok(())
    }
}

/// One path of `delete_stream`: deleted, and given back as it was asked for.
async fn delete_one(made: Result<Link, String>, served: String, at: object_store::Result<Path>) -> object_store::Result<Path> {
    let at = at?;
    made.map_err(|e| generic(&served, e))?.delete(&at).await?;
    Ok(at)
}

#[async_trait::async_trait]
impl ObjectStore for Served {
    async fn put_opts(&self, at: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        refuse_tags(&self.at, &opts.tags, &opts.attributes)?;
        self.link_of()?.put(at, payload, opts.mode).await
    }

    async fn put_multipart_opts(&self, at: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        refuse_tags(&self.at, &opts.tags, &opts.attributes)?;
        Ok(Box::new(Upload { link: self.link_of()?, at: at.clone(), parts: Vec::new() }))
    }

    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if options.if_modified_since.is_some() || options.if_unmodified_since.is_some() || options.version.is_some() {
            return Err(refuse(&self.at, "a get with if_modified_since, if_unmodified_since or a version"));
        }
        let link = self.link_of()?;
        let mut headers = HeaderMap::new();
        if let Some(range) = &options.range {
            range.is_valid().map_err(|e| generic(&self.at, e))?;
            headers.insert("range", header_text(&self.at, &byte_range::header(range))?);
        }
        if let Some(e_tag) = &options.if_match {
            headers.insert("if-match", header_text(&self.at, e_tag)?);
        }
        if let Some(e_tag) = &options.if_none_match {
            headers.insert("if-none-match", header_text(&self.at, e_tag)?);
        }
        let method = if options.head { Method::HEAD } else { Method::GET };
        let url = link.object(at)?;
        let answer = link.send(Ask { method, url, headers, body: None, conditional: false }).await?;
        if !answer.status().is_success() {
            return Err(link.failed(answer, &at.to_string(), false).await);
        }
        let meta = object_meta(answer.headers(), at, &self.at)?;
        let range = match answer.status() {
            StatusCode::PARTIAL_CONTENT => content_span(answer.headers(), &self.at)?,
            _ => 0..meta.size,
        };
        let body = chunks(answer.into_body().bytes_stream(), self.at.clone());
        Ok(GetResult {
            payload: GetResultPayload::Stream(body.boxed()),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(&self, at: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> {
        let (made, served) = (self.link(), self.at.clone());
        at.map(move |p| delete_one(made.clone(), served.clone(), p)).buffered(8).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> { self.list_from(prefix, None) }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_from(prefix, Some(offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let link = self.link_of()?;
        let mut query = listing_query(prefix, None);
        query.push(("delimiter", "1".to_string()));
        let answer = link.listing(&query, &prefix.map(Path::to_string).unwrap_or_default()).await?;
        let mut body = Box::pin(chunks(answer.into_body().bytes_stream(), self.at.clone()));
        let mut text = Vec::new();
        while let Some(chunk) = body.next().await {
            text.extend_from_slice(&chunk?);
        }
        let listed: Delimited = serde_json::from_slice(&text).map_err(|e| generic(&self.at, format!("sent a listing that isn't JSON: {e}")))?;
        Ok(ListResult {
            common_prefixes: listed.prefixes.iter().map(|p| Path::parse(p)).collect::<Result<_, _>>()?,
            objects: listed.objects.into_iter().map(Meta::meta).collect::<object_store::Result<_>>()?,
            extensions: Default::default(),
        })
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.link_of()?.copy(from, to, matches!(options.mode, CopyMode::Create)).await
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use chrono::DateTime;

    #[tokio::test]
    async fn a_listing_comes_apart_and_together_across_chunks() {
        let one = serde_json::to_string(&Meta { path: "a/one".into(), size: 3, modified_ns: 1_700_000_000_000_000_001, e_tag: Some("e1".into()), version: None }).unwrap();
        let two = serde_json::to_string(&Meta { path: "a/two".into(), size: 4, modified_ns: 0, e_tag: None, version: Some("v2".into()) }).unwrap();
        let text = format!("{one}\n{two}\n");
        let chunks: Vec<object_store::Result<Bytes>> = text.as_bytes().chunks(7).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
        let got: Vec<ObjectMeta> = lines(futures::stream::iter(chunks), "h:1").try_collect().await.unwrap();
        assert_eq!(got.iter().map(|m| m.location.to_string()).collect::<Vec<_>>(), ["a/one", "a/two"]);
        assert_eq!((got[0].size, got[0].e_tag.as_deref(), got[1].version.as_deref()), (3, Some("e1"), Some("v2")));
        assert_eq!(got[0].last_modified, DateTime::from_timestamp_nanos(1_700_000_000_000_000_001), "times come back exactly");

        let failed: Vec<object_store::Result<Bytes>> = vec![Ok(Bytes::from_static(b"{\"error\":\"gone\",\"status\":404}\n"))];
        let err = lines(futures::stream::iter(failed), "h:1").try_collect::<Vec<_>>().await.unwrap_err();
        assert!(matches!(err, E::NotFound { .. }), "a failure line is the error it carries: {err}");

        let midway: Vec<object_store::Result<Bytes>> = vec![Ok(Bytes::from_static(b"{\"path\":\"a\""))];
        let err = lines(futures::stream::iter(midway), "h:1").try_collect::<Vec<_>>().await.unwrap_err();
        assert!(matches!(err, E::Generic { .. }) && err.to_string().contains("ended midway"), "a body ending midway: {err}");
    }
}
