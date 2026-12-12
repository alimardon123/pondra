//! Reading another's Delta Sharing shares (ADR-046 §3): `ATTACH '<profile>' AS name (TYPE share)` accepts a share, and
//! its tables read as tables, their files fetched by the provider's short-lived links. And where recipients reach this
//! lake's own door (`endpoint`), which a recipient's profile names. The door itself is `sharing.rs`.
use crate::byte_range;
use serde_json::{json as j, Value};
use std::sync::Arc;

/// The `sharing` extension's type of connection: a Delta Sharing server's share, attached as a database
/// (`ATTACH … (TYPE share)`). Its token is the TYPE share secret whose scope covers the server.
pub static SHARING: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "sharing",
    requires: &[],
    register: |r| {
        r.section_mut::<crate::connections::ConnectionTypes>().add(&TABLES);
        r.section_mut::<crate::ext::Sources>().add(&SOURCE); // (a share's tables, read as files: their links are the provider's)
        r.section_mut::<crate::objects::Listers>().add(&crate::shares::SHARES); // (the shares and their recipients, listed by their kinds)
        r.section_mut::<crate::objects::Listers>().add(&crate::shares::RECIPIENTS);
        r.section_mut::<crate::lake_state::Registered>().add::<Endpoint>(); // (and what a lake keeps for its own door)
        #[cfg(feature = "doors")]
        r.section_mut::<crate::lake_state::Registered>().add::<crate::sharing::Used>();
        let s = r.section_mut::<crate::statements::Statements>();
        crate::shares::ENTRIES.iter().for_each(|e| s.add(e));
        let refused = r.section_mut::<crate::refusals::Refusals>();
        crate::shares::REFUSED.iter().for_each(|e| refused.add(e));
    },
};

const SOURCE: crate::ext::Source = crate::ext::Source {
    format: "share",
    resolve: |lake, spec, scope| Box::pin(read(lake, spec, scope)),
    read: None,
    accept: Some(|lake, name, url, options, scope| Box::pin(accept(lake, name, url, options, scope))),
    copy_to: None,
};

const TABLES: crate::connections::ConnectionType = {
    use crate::connections::{ConnectionType, Holds, Opt, URL};
    ConnectionType {
        name: "share",
        holds: Holds::Tables,
        options: &[URL, Opt { name: "share", required: false, about: "which of the server's shares, when it has more than one for the token" }],
        schemes: &[], // (https://, checked when it is attached, which also reads a provider's profile)
        secret_types: &[],
        about: "a share on a Delta Sharing server, its token in the TYPE share secret covering it: url = 'https://host/delta-sharing'",
        open: None,
    }
};

/// Where recipients reach a lake's door, as its node said (invariant 301): `sharing::set_endpoint`.
#[derive(Default)]
pub struct Endpoint(pub(crate) std::sync::OnceLock<String>);

impl crate::lake_state::LakeState for Endpoint {
    const NAME: &'static str = "sharing_endpoint";
    const ABOUT: &'static str = "where recipients reach its Delta Sharing door, as its node said";
    fn make() -> Self {
        Endpoint::default()
    }
}

/// Where recipients reach the lake's door (a profile's `endpoint`): `PONDRA_SHARING_URL` (a cluster's
/// address that outlives its nodes), or its node's (`sharing::set_endpoint`).
pub fn endpoint(lake: &crate::store::Lake) -> String {
    match crate::env::get("PONDRA_SHARING_URL") {
        Some(u) => u.trim_end_matches('/').to_string(),
        None => lake.state::<Endpoint>().ok().and_then(|at| at.0.get().cloned()).unwrap_or_else(|| "http://127.0.0.1:8080/delta-sharing".into()),
    }
}

// ---------------------------------------------------------------- reading another's shares

/// Leader, `ATTACH '<profile>' AS name (TYPE share)`: the token kept as a secret of TYPE share
/// (`share_<name>`, sealed like every secret), and the share it reads (the only one it may, unless
/// `SHARE 's'` says which). A profile sent is an invite; attaching it accepts it.
pub async fn accept(lake: &crate::store::Lake, name: &str, url: &str, mut options: std::collections::BTreeMap<String, String>, scope: &crate::rights::Scope) -> anyhow::Result<std::collections::BTreeMap<String, String>> {
    use anyhow::{ensure, Context};
    ensure!(url.starts_with("http://") || url.starts_with("https://"), "ATTACH '<the share's profile, as JSON>' AS {name} (TYPE share), or ATTACH 'https://…/delta-sharing' AS {name} (TYPE share, TOKEN '…')");
    let endpoint = url.trim_end_matches('/');
    if let Some(token) = options.remove("token") {
        let params = [("type", "share"), ("token", token.as_str()), ("scope", endpoint)].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        crate::ext::create(lake, &format!("share_{name}"), params, true, false).await?;
    }
    let token = crate::ext::share_token(lake, endpoint, scope).await?.with_context(|| format!("no token for {endpoint}: ATTACH '<the share's profile>' AS {name} (TYPE share), or add TOKEN '…'"))?;
    let r = crate::fetch::send(crate::net::timeout(lake.node.net.client(OWN).get(format!("{endpoint}/shares")).bearer_auth(&token), std::time::Duration::from_secs(15))).await.with_context(|| format!("reaching {endpoint}"))?;
    ensure!(!r.status().is_redirection(), "{endpoint} sent its shares' list off its own address: a provider's own calls stay on it");
    let (status, body) = (r.status(), r.json::<Value>().await.unwrap_or_default());
    ensure!(status.is_success(), "{endpoint} says {status}: {}", body["message"].as_str().unwrap_or_default());
    let shares: Vec<String> = body["items"].as_array().into_iter().flatten().filter_map(|s| s["name"].as_str().map(str::to_string)).collect();
    match options.get("share") {
        Some(s) => ensure!(shares.contains(s), "{endpoint} has no share {s} for this token (it has {})", shares.join(", ")),
        None => {
            ensure!(shares.len() == 1, "{endpoint} has {} shares for this token: say which, ATTACH … (TYPE share, SHARE 'one of {}')", shares.len(), shares.join(", "));
            options.insert("share".into(), shares[0].clone());
        }
    }
    Ok(options)
}

/// A shared table, as a table of files: the provider's answer for its newest version (or the
/// spec's `version`), each file read through its link (`share://`), deletion vectors and renamed
/// columns as Delta's readers take them (`read_delta::table`).
pub async fn read(lake: &crate::store::Lake, spec: &crate::ext_names::Spec, scope: &crate::rights::Scope) -> anyhow::Result<crate::store::TableMeta> {
    use anyhow::{ensure, Context};
    let endpoint = spec.urls[0].trim_end_matches('/');
    let o = |k: &str| spec.options.get(k).map(String::as_str).unwrap_or_default();
    let token = crate::ext::share_token(lake, endpoint, scope).await?.with_context(|| format!("no token for {endpoint} (a secret of TYPE share whose SCOPE covers it)"))?;
    let mut ask = j!({});
    if let Some(v) = spec.options.get("version") {
        ask["version"] = j!(v.parse::<i64>().with_context(|| format!("version is a number, not {v}"))?);
    }
    let at = format!("{endpoint}/shares/{}/schemas/{}/tables/{}/query", o("share"), o("schema"), o("table"));
    let ask = lake.node.net.client(OWN).post(&at).bearer_auth(&token).header("delta-sharing-capabilities", "responseformat=delta,parquet;readerfeatures=deletionvectors,columnmapping,timestampntz").json(&ask);
    let r = crate::fetch::send(crate::net::timeout(ask, LIMIT)).await.with_context(|| format!("reaching {endpoint}"))?;
    let status = r.status();
    ensure!(!status.is_redirection(), "{at}: sent off the provider's own address: a provider's own calls stay on it");
    let delta = r.headers().get("delta-sharing-capabilities").and_then(|v| v.to_str().ok()).is_some_and(|c| c.contains("responseformat=delta"));
    // (an answer lists a table's files, a line each: one past ANSWER_MOST is refused, not read whole into memory)
    let text = r.body_within(ANSWER_MOST).await?.map(String::from_utf8).transpose()?.with_context(|| format!("{}.{}.{} at {endpoint}: an answer over {} MB", o("share"), o("schema"), o("table"), ANSWER_MOST >> 20))?;
    ensure!(status.is_success(), "{}.{}.{} at {endpoint}: {status} {}", o("share"), o("schema"), o("table"), serde_json::from_str::<Value>(&text).ok().and_then(|e| e["message"].as_str().map(str::to_string)).unwrap_or(text));
    let lines: Vec<Value> = text.lines().filter(|l| !l.trim().is_empty()).map(serde_json::from_str).collect::<Result<_, _>>()?;
    ensure!(lines.len() >= 2, "{at}: an answer without its protocol and metadata");
    // (a link on the provider's own origin, its scheme, host and port, is reached as the provider is, its admin having
    // named it, and so is one that a secret an admin made covers by its SCOPE (a provider's files in a bucket of a
    // network both reach); any other only on the public internet, every address and redirect checked as it is reached:
    // the `Public` policy)
    let origin = url::Url::parse(endpoint).ok().map(|u| u.origin());
    let secrets = crate::ext::list(lake).await?;
    let named = |u: &str| crate::ext::covering(&secrets, u, scope).is_some_and(|(_, s)| s.scope.is_some() && (!s.temporary || s.trusted));
    let link = |u: &str| -> anyhow::Result<String> {
        let at = url::Url::parse(u).with_context(|| format!("{endpoint}: a link that isn't a URL"))?;
        let own = origin.as_ref().is_some_and(|o| o.is_tuple() && *o == at.origin()) || named(u);
        if !own {
            crate::net::check(&at).with_context(|| format!("{endpoint} links to {}", at.host_str().unwrap_or_default()))?;
        }
        Ok(format!("share://{}/{}", if own { "files" } else { "public" }, base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, u)))
    };
    let (protocol, metadata) = match delta {
        true => (lines[0]["protocol"]["deltaProtocol"].clone(), lines[1]["metaData"]["deltaMetadata"].clone()),
        false => (j!({"minReaderVersion": 1, "minWriterVersion": 1}), lines[1]["metaData"].clone()),
    };
    let adds: Vec<Value> = lines[2..].iter().map(|l| {
        let f = &l["file"];
        let mut add = match delta {
            true => f["deltaSingleAction"]["add"].clone(),
            false => j!({"path": f["url"], "partitionValues": f["partitionValues"], "size": f["size"], "stats": f["stats"]}),
        };
        add["path"] = j!(link(add["path"].as_str().unwrap_or_default())?);
        if add["deletionVector"]["storageType"] == "p" {
            add["deletionVector"]["pathOrInlineDv"] = j!(link(add["deletionVector"]["pathOrInlineDv"].as_str().unwrap_or_default())?); // (a vector of its own: a link too)
        }
        Ok(add)
    }).collect::<anyhow::Result<_>>()?;
    let (own, outside) = (lake.node.net.client(OWN), lake.node.net.client(crate::net::Policy::Public));
    lake.rt.register_object_store(&url::Url::parse("share://files")?, Arc::new(Links { public: false, own: own.clone(), outside: outside.clone() }));
    lake.rt.register_object_store(&url::Url::parse("share://public")?, Arc::new(Links { public: true, own, outside }));
    crate::read_delta::table(endpoint, &protocol, &metadata, adds.iter()).map(crate::ext::table_meta)
}

/// The policy of a provider's own calls (its `/shares`, its tables' `/query` and links on its own origin): a redirect is
/// followed on that origin (scheme, host and port) alone, and one elsewhere is handed back unfollowed, refused or reached
/// as the public internet is (the `Public` policy): a provider can't send this node to an address of its network (audit
/// 10-30 M8).
const OWN: crate::net::Policy = crate::net::Policy::Endpoint { origin_only: true };

/// A provider's call's time limit, and a link's read's.
const LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The files a provider links to (`share://files/<link, base64url>`, or `share://public/…` for a link off its own host):
/// read with a GET of the link and the range asked, as a bucket would answer it. Links end, so nothing of them is kept.
#[derive(Debug)]
struct Links {
    public: bool, // (reached only on the public internet: `outside`)
    own: reqwest::Client,
    outside: reqwest::Client,
}

impl std::fmt::Display for Links {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("a share's links") }
}

/// The most a share's query answer may be: its file list, a line a file.
const ANSWER_MOST: usize = 64 << 20;

/// The most a link read with no end (`Offset`) may send: a whole file of a share, as DataFusion never asks for one.
const LINK_MOST: u64 = 1 << 30;

fn links_error(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> object_store_df::Error { object_store_df::Error::Generic { store: "share", source: e.into() } }

/// DataFusion's object_store is another crate's copy of this one's, so its ranges are written out as ours.
fn ours(r: &object_store_df::GetRange) -> object_store::GetRange {
    match r {
        object_store_df::GetRange::Bounded(b) => object_store::GetRange::Bounded(b.clone()),
        object_store_df::GetRange::Offset(o) => object_store::GetRange::Offset(*o),
        object_store_df::GetRange::Suffix(n) => object_store::GetRange::Suffix(*n),
    }
}

#[async_trait::async_trait]
impl object_store_df::ObjectStore for Links {
    async fn put_opts(&self, _: &object_store_df::path::Path, _: object_store_df::PutPayload, _: object_store_df::PutOptions) -> object_store_df::Result<object_store_df::PutResult> {
        Err(object_store_df::Error::NotSupported { source: "a share is read only".into() })
    }
    async fn put_multipart_opts(&self, _: &object_store_df::path::Path, _: object_store_df::PutMultipartOptions) -> object_store_df::Result<Box<dyn object_store_df::MultipartUpload>> {
        Err(object_store_df::Error::NotSupported { source: "a share is read only".into() })
    }
    async fn get_opts(&self, location: &object_store_df::path::Path, options: object_store_df::GetOptions) -> object_store_df::Result<object_store_df::GetResult> {
        let encoded = location.as_ref().rsplit('/').next().unwrap_or_default();
        let url = String::from_utf8(base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, encoded).map_err(links_error)?).map_err(links_error)?;
        // (a link is signed for GET alone: a HEAD is a GET of the first byte; no range asked is the whole file)
        let want = match (&options.range, options.head) {
            (_, true) => object_store::GetRange::Bounded(0..1),
            (Some(r), _) => ours(r),
            (None, _) => object_store::GetRange::Offset(0),
        };
        let range = byte_range::header(&want);
        let web = if self.public { &self.outside } else { &self.own };
        let mut r = crate::fetch::send(crate::net::timeout(web.get(&url).header("range", &range), LIMIT)).await.map_err(links_error)?;
        if !self.public && r.status().is_redirection() {
            // (a link on the provider's own origin sent elsewhere, to a bucket's signed link say: reached as the public
            // internet is, its address and every redirect checked)
            let to = r.headers().get("location").and_then(|v| v.to_str().ok()).and_then(|l| url::Url::parse(&url).ok()?.join(l).ok()).ok_or_else(|| links_error("the provider's link redirected without a Location"))?;
            crate::net::check(&to).map_err(|e| links_error(format!("the provider's link redirected to {}: {e}", to.host_str().unwrap_or_default())))?;
            r = crate::fetch::send(crate::net::timeout(self.outside.get(to.as_str()).header("range", &range), LIMIT)).await.map_err(links_error)?;
        }
        match r.status().as_u16() {
            200 | 206 => {}
            404 => return Err(object_store_df::Error::NotFound { path: location.to_string(), source: "the provider has no such file now".into() }),
            s => return Err(links_error(format!("the provider's link answered {s} (links end after a while: run the query again)"))),
        }
        let answer = r.headers().get("content-range").and_then(|v| v.to_str().ok()).and_then(byte_range::answered);
        let start = answer.as_ref().map_or(0, |(span, _)| span.start);
        let total = answer.and_then(|(_, size)| size);
        // (no more than was asked: a 206's range, or for a whole file (200) the bytes up to the range's end; a provider
        // that ignores Range is refused past that, not read into memory whole)
        let most = match (&want, r.status().as_u16()) {
            (object_store::GetRange::Bounded(b), 206) => b.end - b.start,
            (object_store::GetRange::Bounded(b), _) => b.end,
            (object_store::GetRange::Suffix(n), _) => *n,
            (object_store::GetRange::Offset(_), _) => LINK_MOST,
        };
        let bytes = match options.head {
            true => bytes::Bytes::new(),
            false => r.body_within(most as usize).await.map_err(links_error)?.map(bytes::Bytes::from).ok_or_else(|| links_error(format!("the provider's link sent more than the {most} bytes asked (one that ignores Range is refused)")))?,
        };
        let size = total.unwrap_or(start + bytes.len() as u64);
        let meta = object_store_df::ObjectMeta { location: location.clone(), last_modified: chrono::DateTime::UNIX_EPOCH, size, e_tag: None, version: None };
        let range = if options.head { 0..size } else { start..start + bytes.len() as u64 };
        let payload = object_store_df::GetResultPayload::Stream(Box::pin(futures::stream::once(async move { Ok(bytes) })));
        Ok(object_store_df::GetResult { payload, meta, range, attributes: Default::default() })
    }
    fn delete_stream(&self, locations: futures::stream::BoxStream<'static, object_store_df::Result<object_store_df::path::Path>>) -> futures::stream::BoxStream<'static, object_store_df::Result<object_store_df::path::Path>> {
        use futures::StreamExt;
        locations.map(|_| Err(object_store_df::Error::NotSupported { source: "a share is read only".into() })).boxed()
    }
    fn list(&self, _: Option<&object_store_df::path::Path>) -> futures::stream::BoxStream<'static, object_store_df::Result<object_store_df::ObjectMeta>> { Box::pin(futures::stream::empty()) }
    async fn list_with_delimiter(&self, _: Option<&object_store_df::path::Path>) -> object_store_df::Result<object_store_df::ListResult> { Ok(object_store_df::ListResult { common_prefixes: vec![], objects: vec![] }) }
    async fn copy_opts(&self, _: &object_store_df::path::Path, _: &object_store_df::path::Path, _: object_store_df::CopyOptions) -> object_store_df::Result<()> {
        Err(object_store_df::Error::NotSupported { source: "a share is read only".into() })
    }
}
