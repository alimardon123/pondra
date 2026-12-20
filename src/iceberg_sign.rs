//! Remote signing for other engines (the catalog review's C3, the 1.0 `iceberg/I10` row): an engine reading or writing a
//! table of a lake on S3 (R2, MinIO) holds none of the bucket's keys. A table's load answer turns signing on (`config`);
//! the engine sends each request it would make of the bucket to its table's `…/sign` route, and the node checks that the
//! caller may make it of that table (a read: its whole rows, as a load asks; a write: INSERT, UPDATE or DELETE) and that
//! it names the table's own objects (a reader's data file: one a version it may still read names, `named`), then signs
//! it with the lake's credentials (AWS Signature Version 4). A grant decides which bytes an engine gets, and the keys
//! never leave the node. Never signed: a delete of a file (a table's files go by its own upkeep), a copy (it reads
//! another object), a listing, an overwrite (a whole PUT and a multipart upload's end carry `If-None-Match: *`), or any
//! of S3's own settings of an object (an ACL, a lock, a storage class, tags, an encryption): of S3's `x-amz-*` headers,
//! which S3 refuses unsigned, an engine sends its payload's alone (`SENDS`), and the node names the lake's encryption
//! itself. A lake on a disk is read where it is, Iceberg signs S3's requests alone,
//! and the node signs with the key the lake's own store holds when it reads the environment's (`as_env`), so other
//! lakes answer no `config`.
//! (The HMAC is over base's SHA-256: `crypto.rs` is the platform's, which an extension doesn't reach.)
use crate::ledger::ByteLru;
use crate::store::Lake;
use anyhow::{Context, Result};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// A bucket's credentials and where it answers, as the lake's own store reads them from the environment (`hosted.rs`).
struct Bucket {
    s3: object_store::aws::AmazonS3,
    region: String,
    /// R2's, MinIO's (`AWS_ENDPOINT`): None on AWS itself.
    endpoint: Option<url::Url>,
    /// Is a bucket named in the host (`bucket.endpoint`) rather than first in the path?
    vhost: bool,
}

/// The lake's bucket and its prefix (`s3://bucket/prefix`), if it is on S3.
fn on_s3(lake: &Lake) -> Option<(&str, &str)> {
    let rest = lake.url.strip_prefix("s3://")?;
    Some(rest.trim_end_matches('/').split_once('/').unwrap_or((rest.trim_end_matches('/'), "")))
}

/// The bucket's store, made once from the environment's credentials (as `vend::signer`'s).
fn bucket(name: &str) -> Result<Arc<Bucket>> {
    static MADE: std::sync::LazyLock<Mutex<HashMap<String, Arc<Bucket>>>> = std::sync::LazyLock::new(Default::default);
    if let Some(b) = MADE.lock().unwrap_or_else(|e| e.into_inner()).get(name) {
        return Ok(b.clone());
    }
    use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey as K};
    let made = AmazonS3Builder::from_env().with_bucket_name(name).with_allow_http(true);
    let endpoint = made.get_config_value(&K::S3Endpoint).or_else(|| made.get_config_value(&K::Endpoint)).filter(|e| !e.is_empty());
    let b = Arc::new(Bucket {
        region: made.get_config_value(&K::Region).filter(|r| !r.is_empty()).unwrap_or_else(|| "us-east-1".into()),
        endpoint: endpoint.map(|e| url::Url::parse(&e)).transpose().context("AWS_ENDPOINT")?,
        vhost: made.get_config_value(&K::VirtualHostedStyleRequest).is_some_and(|v| v == "true"),
        s3: made.build()?,
    });
    MADE.lock().unwrap_or_else(|e| e.into_inner()).insert(name.to_string(), b.clone());
    Ok(b)
}

/// What a table's load answer tells an engine (its `config`) so that it signs through the catalog: Iceberg's Java
/// client's `s3.remote-signing-enabled`, PyIceberg's `s3.signer` (on its fsspec files: pyarrow's don't sign), the table's
/// route (`s3.signer.endpoint`, under the catalog's URI), and where the bucket answers. Nothing for a lake not on S3.
pub fn config(lake: &Lake, ns: &str, table: &str) -> Map<String, Value> {
    let Some(b) = on_s3(lake).filter(|_| as_env(lake).is_some()).and_then(|(name, _)| bucket(name).ok()) else { return Map::new() };
    let part = |s: &str| percent_encoding::utf8_percent_encode(s, UNRESERVED).to_string();
    let mut out = Map::new();
    out.insert("s3.remote-signing-enabled".into(), json!("true"));
    out.insert("s3.signer".into(), json!("S3V4RestSigner"));
    out.insert("py-io-impl".into(), json!("pyiceberg.io.fsspec.FsspecFileIO"));
    out.insert("s3.signer.endpoint".into(), json!(format!("v1/namespaces/{}/tables/{}/sign", part(ns), part(table))));
    out.insert("client.region".into(), json!(b.region));
    out.insert("s3.region".into(), json!(b.region));
    if let Some(e) = &b.endpoint {
        out.insert("s3.endpoint".into(), json!(e.as_str().trim_end_matches('/')));
        out.insert("s3.path-style-access".into(), json!((!b.vhost).to_string()));
    }
    out
}

/// What an engine asks to have signed of `table`'s objects.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Asked {
    /// A GET of an object: its bytes.
    Read,
    /// A HEAD of an object, or a listing of the table's folder (`list-type=2`): names and sizes, no rows. A writer asks
    /// them too, before it writes (is the file there already?).
    Look,
    /// A whole PUT, or a multipart upload's start (`uploads`): an object made, encrypted as the lake's are.
    Make { whole: bool },
    /// A multipart upload's part or abort.
    Upload,
    /// A multipart upload's end, which makes its object.
    Done,
}

/// Of S3's own headers (`x-amz-*`), the ones an engine sends: its payload's hash, checksums and length, the request's
/// date and session. Any other would set what outlives the grant that wrote the file (who reads it, how long it stays,
/// whether the lake can read it), so it isn't signed, and S3 refuses one unsigned.
const SENDS: [&str; 6] = ["x-amz-content-sha256", "x-amz-date", "x-amz-security-token", "x-amz-trailer", "x-amz-decoded-content-length", "x-amz-sdk-checksum-algorithm"];

/// How the lake's own store reaches its bucket, if with the key the environment gives it (`hosted::bucket`, which this
/// module signs with too): not when a secret's settings name the lake (`reaches`), a key the node holds elsewhere.
/// Some(true): nothing here may write it.
fn as_env(lake: &Lake) -> Option<bool> {
    match lake.node.reaches.of(&lake.url) {
        Some(r) if r.params.is_some() => None,
        r => Some(r.is_some_and(|r| r.read_only)),
    }
}

/// What a request does, if the catalog signs such requests: an object's reads and writes and a listing of a folder
/// (`Asked`), never a delete of an object, a copy, another of S3's sub-resources (an ACL, tags, a lifecycle) or a
/// header of S3's that sets one (`SENDS`).
fn asked(method: &str, query: &[(String, String)], headers: &[(String, Vec<String>)], bucket: bool) -> Result<Asked> {
    let refuse = |why: String| crate::codes::coded("42501", format!("permission denied: the catalog doesn't sign {why}"));
    let takes: &[&str] = match bucket {
        true => &["x-id", "list-type", "prefix", "delimiter", "max-keys", "continuation-token", "start-after", "encoding-type", "fetch-owner"],
        false => &["x-id", "partNumber", "uploadId", "uploads"],
    };
    if let Some((n, _)) = query.iter().find(|(n, _)| !takes.contains(&n.as_str())) {
        return Err(refuse(format!("a request for `{n}`: only a table's objects' reads and writes, and its folder's listing")));
    }
    // (a name said twice is refused: the store reads one of them, which needn't be the one checked here, audit 12-13 L9)
    if let Some((n, _)) = query.iter().enumerate().map(|(i, q)| (&q.0, i)).find(|(n, i)| query[..*i].iter().any(|(m, _)| m == *n)) {
        return Err(refuse(format!("a request naming `{n}` twice: each of its parameters once")));
    }
    if headers.iter().any(|(n, _)| n.eq_ignore_ascii_case("x-amz-copy-source")) {
        return Err(refuse("a copy (it reads another object)".into()));
    }
    let sends = |n: &str| n.starts_with("x-amz-checksum-") || SENDS.contains(&n) || !n.starts_with("x-amz-");
    if let Some((n, _)) = headers.iter().find(|(n, _)| !sends(&n.to_ascii_lowercase())) {
        return Err(refuse(format!("{n}: of S3's own headers an engine sends its payload's (a hash, a checksum, a length) and the date alone")));
    }
    let has = |k: &str| query.iter().any(|(n, _)| n == k);
    Ok(match (method, bucket, has("uploads"), has("uploadId"), has("partNumber")) {
        ("GET", true, ..) if query.iter().any(|(n, v)| n == "list-type" && v == "2") && has("prefix") => Asked::Look,
        ("GET", false, false, false, _) => Asked::Read,
        ("HEAD", false, false, false, _) => Asked::Look,
        ("PUT", false, false, false, false) => Asked::Make { whole: true },
        ("POST", false, true, false, false) => Asked::Make { whole: false },
        ("PUT", false, false, true, true) | ("DELETE", false, false, true, false) => Asked::Upload,
        ("POST", false, false, true, false) => Asked::Done,
        ("DELETE", false, ..) => return Err(refuse("a file's delete: a table's files go when its upkeep finds no version naming them".into())),
        _ => return Err(refuse(format!("this {method} of {}", if bucket { "the bucket" } else { "an object" }))),
    })
}

/// `asked` (Iceberg's S3SignRequest: `method`, `uri`, `headers`), a request an engine would make of `table`'s objects,
/// signed: its URI, and its headers with the signature's (Iceberg's S3SignResponse). Refused (42501) unless the object
/// is the table's (in its folder; for a read, a file its version names too) and the caller may: read the table's rows
/// for its bytes, read or write it for a HEAD or its folder's listing, write it (INSERT, UPDATE or DELETE) for an upload.
/// A whole PUT and a multipart upload's end are signed with `If-None-Match: *` (S3 checks it on both: an INSERT never
/// rewrites a committed file's rows), an upload's start and a whole PUT with the lake's encryption
/// (`AWS_SSE_KMS_KEY_ID`) where it has one.
pub async fn sign(lake: &Lake, table: &str, asked_for: &Value, who: &crate::auth::Principal) -> Result<Value> {
    let (name, prefix) = on_s3(lake).ok_or_else(|| crate::codes::coded("0A000", format!("{} isn't in a bucket: an engine reads its files where they are (Iceberg signs S3's requests); give the lake an s3:// URL", lake.url)))?;
    let read_only = as_env(lake).ok_or_else(|| crate::codes::coded("0A000", format!("{} is reached with a secret's key: the catalog signs with the one the environment gives the node alone; leave the secret out, and let the environment's key sign", lake.url)))?;
    let b = bucket(name)?;
    let said = |what: String| crate::codes::coded("22023", what);
    let method = asked_for["method"].as_str().ok_or_else(|| said("a request to sign names its method".into()))?.to_ascii_uppercase();
    let uri = asked_for["uri"].as_str().ok_or_else(|| said("a request to sign names its uri".into()))?;
    let url = url::Url::parse(uri).map_err(|e| said(format!("the uri to sign, {uri}: {e}")))?;
    let mut headers: Vec<(String, Vec<String>)> = asked_for["headers"].as_object().into_iter().flatten()
        .filter(|(n, _)| !n.eq_ignore_ascii_case("authorization"))
        .map(|(n, v)| (n.clone(), v.as_array().map(|a| a.iter().filter_map(|s| s.as_str().map(str::to_string)).collect()).unwrap_or_else(|| v.as_str().map(|s| vec![s.to_string()]).unwrap_or_default())))
        .collect();
    let query = query(&url);
    let key = key(&b, name, &url)?;
    let listing = key.is_empty();
    let what = asked(&method, &query, &headers, listing)?;
    // (the object, or for a listing the folder it lists, under the lake's prefix: `data/{folder}/…`)
    let object = match listing {
        true => query.iter().find(|(n, _)| n == "prefix").map(|(_, v)| v.clone()).unwrap_or_default(),
        false => key,
    };
    let not_its = || crate::codes::coded("42501", format!("permission denied: {object} isn't one of {table}'s objects"));
    if object.trim_end_matches('/').split('/').any(|p| p.is_empty() || p == "." || p == "..") {
        return Err(not_its());
    }
    let path = if prefix.is_empty() { Some(object.as_str()) } else { object.strip_prefix(prefix).and_then(|k| k.strip_prefix('/')) };
    let folder = match lake.table_meta_if(table).await? {
        Some(_) => crate::store::folder_of(lake, table).await?,
        None => crate::statement::table_folder(lake, table).await?, // (a staged create's: where its files go before its commit makes it)
    };
    let inside = path.and_then(|p| p.strip_prefix("data/")).and_then(|p| p.strip_prefix(folder.as_str())).is_some_and(|p| p.starts_with('/') && (p.len() > 1 || what == Asked::Look));
    use crate::rights::{may_via, Action, Object, Via};
    let may = |a: Action| may_via(who, a, Object::Table(table), Via::Door);
    let reads = may(Action::SelectAll);
    let writes = || may(Action::Insert).or_else(|_| may(Action::Update)).or_else(|_| may(Action::Delete));
    match what {
        Asked::Read | Asked::Look if reads.is_ok() => {
            // (a reader's: a listing of the table's folder, a HEAD there; its metadata; a data file a kept version names,
            // in its folder or outside it, a branch's or a clone's. Not another in its folder: one a change replaced and
            // the retention let go of, or one no commit made yours yet)
            let ok = match what {
                Asked::Look if listing => inside,
                Asked::Look => inside || named(lake, table, path).await?,
                _ => (inside && path.is_some_and(crate::iceberg::metadata_file)) || named(lake, table, path).await?,
            };
            if !ok {
                return Err(not_its());
            }
        }
        Asked::Read => return Err(reads.unwrap_err()),
        Asked::Look | Asked::Make { .. } | Asked::Upload | Asked::Done => {
            writes()?;
            if read_only && what != Asked::Look {
                return Err(crate::codes::coded("25006", format!("{} is read-only here: the catalog signs no write to it", lake.url)));
            }
            if !inside {
                return Err(not_its());
            }
        }
    }
    if matches!(what, Asked::Make { whole: true } | Asked::Done) {
        put(&mut headers, "If-None-Match", "*".into());
    }
    if let Asked::Make { .. } = what {
        if let Some(k) = crate::store::sse_kms_from_env() {
            put(&mut headers, "x-amz-server-side-encryption", "aws:kms".into());
            put(&mut headers, "x-amz-server-side-encryption-aws-kms-key-id", k);
        }
    }
    let key = b.s3.credentials().get_credential().await.context("the lake's credentials, to sign with")?;
    let now = chrono::DateTime::from_timestamp_micros(crate::clock::wall_us() as i64).context("the clock")?;
    sigv4(&method, &url, &mut headers, &key, &b.region, now)?;
    let headers: Map<String, Value> = headers.into_iter().map(|(n, v)| (n, json!(v))).collect();
    Ok(json!({"uri": url.as_str(), "headers": headers})) // (as parsed: what was checked and signed is where it goes)
}

/// Does a version of `table` a reader may still read name the file at `path` (under the lake): the current one (its
/// files, sealed ones too, and their delete files), or one before it whose file a change replaced and the retention
/// keeps for the readers still reading it (`TableMeta::garbage`: a snapshot the catalog still lists names no other)?
async fn named(lake: &Lake, table: &str, path: Option<&str>) -> Result<bool> {
    let (Some(p), Some(m)) = (path, lake.table_meta_if(table).await?) else { return Ok(false) };
    Ok(names(&m, p) || match &m.sealed {
        Some(s) => sealed(lake, &m, &s.list).await?.contains(p),
        None => false,
    })
}

/// `named` of the files the table's entry holds: its recent files and their delete files, and the replaced ones.
fn names(m: &crate::store::TableMeta, p: &str) -> bool {
    m.files.iter().any(|f| f.path == p || deletes(f).any(|d| d == p)) || m.garbage.iter().chain(&m.garbage_deletes).any(|(g, _)| g == p)
}

/// The files a file's deletes are in (an Iceberg engine's too: an equality delete, a deletion vector).
fn deletes(f: &crate::store::DataFile) -> impl Iterator<Item = &str> {
    use crate::scan::Delete;
    f.deletes.iter().filter_map(|d| match d {
        Delete::Positions { path, .. } | Delete::Blob { path, .. } | Delete::Vector { path, .. } | Delete::Equality { path, .. } => Some(path.as_str()),
        Delete::Inline { .. } => None,
    })
}

/// The paths of a table's sealed files (`manifest::list`) and their delete files: those its lake keeps (`Sealed`) for the
/// list `list`, else read and kept.
async fn sealed(lake: &Lake, meta: &crate::store::TableMeta, list: &str) -> Result<Arc<HashSet<String>>> {
    let kept = lake.state::<Sealed>()?;
    let lock = || kept.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(paths) = lock().get(list).cloned() {
        return Ok(paths);
    }
    let mut paths = HashSet::new();
    for m in crate::manifest::list(lake, meta).await? {
        for f in crate::manifest::files(lake, &m).await? {
            paths.extend(deletes(&f).map(str::to_string));
            paths.insert(f.path);
        }
    }
    let paths = Arc::new(paths);
    let bytes = paths.iter().map(|p| p.len() + PER_PATH).sum();
    let left = lock().put(list.to_string(), paths.clone(), bytes);
    drop(left); // (let go of outside the lock)
    Ok(paths)
}

/// The paths of the sealed files of the tables whose reads it signed lately, a lake's (its state, `lake_state.rs`), by
/// their manifest list: a list is named by what it holds, so its paths never change. `manifest::list` and `files` keep
/// the manifests' bytes (`Lake::manifests`) but parse them at each call, and an engine has a read of each file it reads
/// signed, so each list's paths are kept as one set, looked up at once. At most `SEALED_BYTES`, the least recently used
/// going first, charged to the lake's line (`cache_bytes{cache="iceberg_signed"}`), which takes them back when it needs
/// the memory. A table with more sealed files than that (some 500,000) isn't kept: its manifests are read at each read
/// signed. Never needed for a right answer.
pub struct Sealed(Mutex<ByteLru<String, Arc<HashSet<String>>>>);

/// The most the kept sets hold, a lake's.
const SEALED_BYTES: usize = 64 << 20;

/// What a set is charged for a path besides its bytes: the string's own and the set's slot.
const PER_PATH: usize = 48;

impl crate::lake_state::LakeState for Sealed {
    const NAME: &'static str = "iceberg_signed";
    const ABOUT: &'static str = "the paths of the sealed files of the tables it signed engines' reads of lately, by their manifest list";
    fn make() -> Self { Sealed(Mutex::new(ByteLru::new(SEALED_BYTES))) }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for Sealed {
    fn held(&self) -> usize { crate::ledger::Charged::held(&self.0) }
    fn give_back(&self, bytes: usize) -> usize { crate::ledger::Charged::give_back(&self.0, bytes) }
    fn gives_back(&self) -> bool { true }
}

/// The object `url` names in bucket `name`, as S3 names it (decoded; empty: the bucket itself), when `url` is that
/// bucket's at its endpoint: in the path (`endpoint/bucket/key`) or the host (`bucket.endpoint/key`); on AWS, its
/// regional or global host.
fn key(b: &Bucket, name: &str, url: &url::Url) -> Result<String> {
    let host = |u: &url::Url| u.host_str().map(|h| u.port().map_or_else(|| h.to_string(), |p| format!("{h}:{p}")));
    let at = host(url).unwrap_or_default();
    let hosts = match &b.endpoint {
        Some(e) => vec![host(e).unwrap_or_default()],
        None => vec![format!("s3.{}.amazonaws.com", b.region), "s3.amazonaws.com".to_string()],
    };
    let path = url.path();
    let raw = if hosts.contains(&at) {
        path.strip_prefix('/').and_then(|p| p.strip_prefix(name)).and_then(|p| if p.is_empty() { Some(p) } else { p.strip_prefix('/') })
    } else if hosts.iter().any(|h| at == format!("{name}.{h}")) {
        path.strip_prefix('/')
    } else {
        None
    };
    let raw = raw.ok_or_else(|| crate::codes::coded("42501", format!("permission denied: {url} isn't the lake's bucket {name}")))?;
    let key = percent_encoding::percent_decode_str(raw).decode_utf8().context("an object's name")?.into_owned();
    if !key.is_empty() && key.split('/').any(|p| p.is_empty() || p == "." || p == "..") {
        return Err(crate::codes::coded("42501", format!("permission denied: {key} isn't an object's plain name")));
    }
    Ok(key)
}

/// `url`'s query, each name and value decoded (`%xx` only: S3's clients send a space as `%20`, so `+` is a plus).
fn query(url: &url::Url) -> Vec<(String, String)> {
    let dec = |s: &str| percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned();
    url.query().unwrap_or_default().split('&').filter(|p| !p.is_empty()).map(|p| p.split_once('=').map_or_else(|| (dec(p), String::new()), |(n, v)| (dec(n), dec(v)))).collect()
}

/// What SigV4 leaves as it is in a name or a value: RFC 3986's unreserved characters.
const UNRESERVED: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

/// Signs a request to S3 (AWS Signature Version 4) as it will be sent: `headers` gain `x-amz-date`, the payload's
/// `x-amz-content-sha256` (the engine's own, else a trailer's streamed upload or an unsigned payload: a remote signer
/// never sees the body), the session token if any, and `Authorization`. Signed: the host, every `x-amz-*`, and the
/// headers whose change would change what is read or written (a range, an MD5, a type, an encoding, a condition).
fn sigv4(method: &str, url: &url::Url, headers: &mut Vec<(String, Vec<String>)>, key: &object_store::aws::AwsCredential, region: &str, now: chrono::DateTime<chrono::Utc>) -> Result<()> {
    let has = |headers: &[(String, Vec<String>)], n: &str| headers.iter().position(|(h, _)| h.eq_ignore_ascii_case(n));
    let payload = match has(headers, "x-amz-content-sha256").map(|i| headers[i].1.join(",")) {
        Some(p) if p.starts_with("STREAMING-AWS4-HMAC-SHA256") => {
            return Err(crate::codes::coded("42501", "permission denied: an upload signed chunk by chunk needs the key itself; the catalog signs unsigned payloads"))
        }
        Some(p) => p,
        None if has(headers, "x-amz-trailer").is_some() => "STREAMING-UNSIGNED-PAYLOAD-TRAILER".to_string(),
        None => "UNSIGNED-PAYLOAD".to_string(),
    };
    let (stamp, day) = (now.format("%Y%m%dT%H%M%SZ").to_string(), now.format("%Y%m%d").to_string());
    put(headers, "x-amz-date", stamp.clone());
    put(headers, "x-amz-content-sha256", payload.clone());
    if let Some(t) = &key.token {
        put(headers, "x-amz-security-token", t.clone());
    }
    let host = url.host_str().map(|h| url.port().map_or_else(|| h.to_string(), |p| format!("{h}:{p}"))).context("a uri without a host")?;
    let signed_too = ["content-md5", "content-type", "content-encoding", "range", "if-none-match", "if-match"];
    let mut canon: Vec<(String, String)> = headers.iter()
        .map(|(n, v)| (n.to_ascii_lowercase(), v))
        .filter(|(n, _)| n.starts_with("x-amz-") || signed_too.contains(&n.as_str()))
        .map(|(n, v)| (n, v.iter().map(|s| s.split_whitespace().collect::<Vec<_>>().join(" ")).collect::<Vec<_>>().join(",")))
        .collect();
    canon.push(("host".into(), host));
    canon.sort();
    let names = canon.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(";");
    let enc = |s: &str| percent_encoding::utf8_percent_encode(s, UNRESERVED).to_string();
    let mut q: Vec<(String, String)> = query(url).iter().map(|(n, v)| (enc(n), enc(v))).collect();
    q.sort();
    let request = format!("{method}\n{}\n{}\n{}\n{names}\n{payload}",
        if url.path().is_empty() { "/" } else { url.path() },
        q.iter().map(|(n, v)| format!("{n}={v}")).collect::<Vec<_>>().join("&"),
        canon.iter().map(|(n, v)| format!("{n}:{v}\n")).collect::<String>());
    let scope = format!("{day}/{region}/s3/aws4_request");
    let to_sign = format!("AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}", crate::text::hex(&crate::text::sha256(request.as_bytes())));
    let k = [day.as_bytes(), region.as_bytes(), b"s3", b"aws4_request"].iter().fold(format!("AWS4{}", key.secret_key).into_bytes(), |k, part| hmac(&k, part).to_vec());
    let signature = crate::text::hex(&hmac(&k, to_sign.as_bytes()));
    put(headers, "Authorization", format!("AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={names}, Signature={signature}", key.key_id));
    Ok(())
}

/// `headers` with `n` (named in any case) set to `v` alone.
fn put(headers: &mut Vec<(String, Vec<String>)>, n: &str, v: String) {
    match headers.iter_mut().find(|(h, _)| h.eq_ignore_ascii_case(n)) {
        Some((_, vs)) => *vs = vec![v],
        None => headers.push((n.to_string(), vec![v])),
    }
}

/// HMAC-SHA-256 (RFC 2104) over base's SHA-256.
fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 64];
    match key.len() > 64 {
        true => k[..32].copy_from_slice(&crate::text::sha256(key)),
        false => k[..key.len()].copy_from_slice(key),
    }
    let inner: Vec<u8> = k.iter().map(|b| b ^ 0x36).chain(data.iter().copied()).collect();
    let outer: Vec<u8> = k.iter().map(|b| b ^ 0x5c).chain(crate::text::sha256(&inner)).collect();
    crate::text::sha256(&outer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signed(method: &str, uri: &str, headers: &[(&str, &str)]) -> (Vec<(String, Vec<String>)>, String) {
        let key = object_store::aws::AwsCredential { key_id: "AKIAIOSFODNN7EXAMPLE".into(), secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(), token: None };
        let mut h: Vec<(String, Vec<String>)> = headers.iter().map(|(n, v)| (n.to_string(), vec![v.to_string()])).collect();
        let now = chrono::DateTime::parse_from_rfc3339("2013-05-24T00:00:00Z").unwrap().with_timezone(&chrono::Utc);
        sigv4(method, &url::Url::parse(uri).unwrap(), &mut h, &key, "us-east-1", now).unwrap();
        let auth = h.iter().find(|(n, _)| n == "Authorization").unwrap().1[0].clone();
        (h, auth)
    }

    #[test]
    fn a_request_is_signed_as_aws_documents_it() {
        // (AWS's own examples of Signature Version 4 for S3: an object's range, and a listing's query)
        let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let (_, auth) = signed("GET", "https://examplebucket.s3.amazonaws.com/test.txt", &[("Range", "bytes=0-9"), ("x-amz-content-sha256", empty)]);
        assert!(auth.ends_with("SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"), "{auth}");
        let (_, auth) = signed("GET", "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", &[("X-Amz-Content-SHA256", empty)]);
        assert!(auth.ends_with("Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"), "{auth}");
        // (no payload hash of the engine's: unsigned, or a trailer's when it streams one; the engine's own headers kept)
        let (h, _) = signed("PUT", "http://127.0.0.1:9000/b/k", &[("User-Agent", "x"), ("X-Amz-Trailer", "x-amz-checksum-crc32")]);
        let of = |n: &str| h.iter().find(|(h, _)| h.eq_ignore_ascii_case(n)).map(|(_, v)| v[0].as_str());
        assert_eq!((of("x-amz-content-sha256"), of("user-agent"), of("x-amz-date")), (Some("STREAMING-UNSIGNED-PAYLOAD-TRAILER"), Some("x"), Some("20130524T000000Z")));
        assert_eq!(hmac(b"key", b"The quick brown fox jumps over the lazy dog"), *b"\xf7\xbc\x83\xf4\x30\x53\x84\x24\xb1\x32\x98\xe6\xaa\x6f\xb1\x43\xef\x4d\x59\xa1\x49\x46\x17\x59\x97\x47\x9d\xbc\x2d\x1a\x3c\xd8");
    }

    #[test]
    fn a_readers_engine_reaches_the_sign_route() {
        use crate::auth::{Auth, Role};
        for end in ["sign", "plan", "tasks"] {
            assert_eq!(Auth::needed(&format!("/v1/namespaces/a/tables/t/{end}"), "POST"), Role::Read, "{end}");
        }
        // (a commit to a table named `sign` is a commit; so is any POST elsewhere under /v1)
        assert_eq!((Auth::needed("/v1/namespaces/a/tables/sign", "POST"), Auth::needed("/v1/transactions/commit", "POST")), (Role::Write, Role::Write));
    }

    #[test]
    fn only_an_objects_reads_and_writes_are_signed() {
        let q = |s: &str| query(&url::Url::parse(&format!("http://h/b/k?{s}")).unwrap());
        let none: Vec<(String, Vec<String>)> = vec![];
        assert_eq!(asked("GET", &q(""), &none, false).unwrap(), Asked::Read);
        assert_eq!(asked("HEAD", &q(""), &none, false).unwrap(), Asked::Look);
        assert_eq!(asked("GET", &q("list-type=2&prefix=lake/data/t/x/&delimiter=/&max-keys=1"), &none, true).unwrap(), Asked::Look);
        assert_eq!(asked("PUT", &q("x-id=PutObject"), &none, false).unwrap(), Asked::Make { whole: true });
        assert_eq!(asked("POST", &q("uploads"), &none, false).unwrap(), Asked::Make { whole: false });
        assert_eq!(asked("PUT", &q("partNumber=1&uploadId=u"), &none, false).unwrap(), Asked::Upload);
        assert_eq!(asked("DELETE", &q("uploadId=u"), &none, false).unwrap(), Asked::Upload);
        assert_eq!(asked("POST", &q("uploadId=u"), &none, false).unwrap(), Asked::Done);
        for (m, s, bucket) in [("DELETE", "", false), ("GET", "acl", false), ("PUT", "tagging", false), ("POST", "delete", true), ("GET", "uploadId=u", false),
            ("GET", "list-type=2", true), ("GET", "", true), ("PUT", "", true), ("GET", "list-type=2&prefix=p", false),
            ("GET", "list-type=2&prefix=lake/data/t/x/&prefix=other/", true), ("PUT", "partNumber=1&uploadId=u&uploadId=v", false)] {
            assert!(asked(m, &q(s), &none, bucket).is_err(), "{m} ?{s} {bucket}");
        }
        assert!(asked("PUT", &q(""), &[("x-amz-copy-source".to_string(), vec!["/b/other".to_string()])], false).is_err());
        // (of S3's own headers, an engine's payload's and the date pass; any setting of the object is refused)
        let h = |n: &str| vec![(n.to_string(), vec!["v".to_string()])];
        for n in ["x-amz-content-sha256", "X-Amz-Date", "x-amz-trailer", "x-amz-decoded-content-length", "x-amz-sdk-checksum-algorithm", "x-amz-checksum-crc32", "x-amz-checksum-mode", "Content-Type", "User-Agent"] {
            assert!(asked("PUT", &q(""), &h(n), false).is_ok(), "{n}");
        }
        for n in ["x-amz-acl", "x-amz-grant-read", "x-amz-object-lock-mode", "x-amz-object-lock-legal-hold", "x-amz-storage-class", "X-Amz-Server-Side-Encryption",
            "x-amz-server-side-encryption-aws-kms-key-id", "x-amz-server-side-encryption-customer-key", "x-amz-tagging", "x-amz-website-redirect-location", "x-amz-meta-a"] {
            assert!(asked("PUT", &q(""), &h(n), false).is_err() && asked("POST", &q("uploads"), &h(n), false).is_err(), "{n}");
        }
        // (a named endpoint: a bucket in the host, `b.127.0.0.1`, is no host the URL standard takes)
        let b = Bucket { s3: object_store::aws::AmazonS3Builder::new().with_bucket_name("b").with_region("auto").build().unwrap(), region: "auto".into(), endpoint: Some(url::Url::parse("http://store.test:9000").unwrap()), vhost: false };
        let k = |u: &str| key(&b, "b", &url::Url::parse(u).unwrap());
        assert_eq!(k("http://store.test:9000/b/lake/data/t/x%20y.parquet").unwrap(), "lake/data/t/x y.parquet");
        assert_eq!(k("http://b.store.test:9000/lake/data/t/a").unwrap(), "lake/data/t/a");
        assert_eq!((k("http://store.test:9000/b").unwrap(), k("http://store.test:9000/b/?list-type=2").unwrap()), (String::new(), String::new()));
        for u in ["http://store.test:9000/other/lake/data/t/a", "http://elsewhere:9000/b/lake/data/t/a", "http://store.test:9000/b/lake/data//a", "http://store.test:9000/bb/x", "http://store.test:9000/b//x"] {
            assert!(k(u).is_err(), "{u}");
        }
    }

    #[test]
    fn a_reader_is_signed_the_files_a_version_it_may_read_names() {
        use crate::scan::Delete;
        let mut m = crate::store::TableMeta::default();
        let positions = Delete::Positions { path: "data/t/a-deletes.parquet".into(), file: "data/t/a.parquet".into(), rows: 1, bytes: 1 };
        let vector = Delete::Blob { path: "data/t/a.puffin".into(), offset: 4, size: 8 };
        m.files = vec![crate::store::DataFile { path: "data/t/a.parquet".into(), deletes: vec![positions, vector], ..Default::default() }];
        m.garbage = vec![("data/t/replaced.parquet".into(), 1)];
        m.garbage_deletes = vec![("data/t/replaced-deletes.parquet".into(), 1)];
        for p in ["data/t/a.parquet", "data/t/a-deletes.parquet", "data/t/a.puffin", "data/t/replaced.parquet", "data/t/replaced-deletes.parquet"] {
            assert!(names(&m, p), "{p}");
        }
        // (a file in the folder no version names: one no commit made the table's, or one the retention let go of)
        for p in ["data/t/stray.parquet", "data/t/a.parquet.tmp", "data/t/", ""] {
            assert!(!names(&m, p), "{p}");
        }
    }

    #[tokio::test]
    async fn a_sealed_file_is_named_through_the_lakes_kept_paths() -> anyhow::Result<()> {
        use crate::store::{json, table_key, DataFile, Made, TableMeta};
        let lake = Lake::open(&format!("memory://signed-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let file = |n: usize| DataFile { path: format!("data/t/f{n}.parquet"), rows: 1, bytes: 10, ord: n as u64, ..Default::default() };
        let mut meta = TableMeta::made(Made { columns: vec![("id".into(), "Int64".into())], ..Default::default() });
        meta.files = (0..crate::manifest::INLINE + 10).map(file).collect();
        assert!(crate::manifest::seal(&lake, "t", &mut meta).await?);
        lake.cat.commit(vec![(table_key("t"), json(&meta))], &[]).await?;
        let sealed = meta.files.iter().map(|f| f.ord).min().expect("files kept inline") as usize - 1;
        for (p, named) in [(file(0).path, true), (file(sealed).path, true), (file(crate::manifest::INLINE + 9).path, true), ("data/t/stray.parquet".into(), false)] {
            assert_eq!(super::named(&lake, "t", Some(&p)).await?, named, "{p}");
        }
        // (read once, then kept by the lake, charged to its line)
        assert!(crate::ledger::Charged::held(&*lake.state::<Sealed>()?) > 0);
        Ok(())
    }
}
