//! TLS on every door (ADR-035 §5). With a certificate (`--tls-cert` and `--tls-key`, or
//! `PONDRA_TLS_CERT` and `PONDRA_TLS_KEY`: PEM files), HTTP, Kafka and Flight take TLS on their
//! own ports, telling it from plain by the first byte (a TLS handshake starts with 22), and
//! Postgres takes it as Postgres does (`sslmode=require`).
//!
//! - **Plain connections** are then taken only from this machine (loopback), unless
//!   `PONDRA_TLS=optional`: a password or a token never crosses a network in the clear.
//! - **Nodes call each other over HTTPS** (`url`, `dial::http`), trusting `PONDRA_TLS_CA` (or,
//!   without one, the node's own certificate: every node of a lake has the same) beside the
//!   system's authorities.
//! - **Mutual TLS between nodes**: with `PONDRA_TLS_CA`, a node shows its certificate when it calls
//!   another, and a request signed with the nodes' key is taken only over a connection whose
//!   certificate that authority signed (`server::guard`). Clients may show one too; none is asked.
//! - **A renewed certificate is shown without a restart**: every door shows the certificate through one source
//!   (`Shown`), which `set` replaces (the seam for a certificate Pondra fetches and renews itself, G1) and `look` reads
//!   again from its files when they change (certbot's renewal, a Kubernetes Secret mounted again), looking at most once
//!   a second, on a handshake or a call out. A renewal is shown only when the other nodes would take it (`Trust`):
//!   - with an authority (`PONDRA_TLS_CA`), when that authority signed it and it is valid now, and, for each name the
//!     other nodes reach this node by, as a server's certificate for that name;
//!   - without one, the system's certificate authorities stand in: a renewal is shown when none of the other nodes
//!     reaches this node by a name the one shown names (one behind an address it doesn't name), or when the system's
//!     authorities sign it for each such name. A renewal of a private authority's is refused then, as the other
//!     nodes trust only what the file shown holds: `--tls-ca` gives them that authority, so it is shown.
//!   A renewal that is refused leaves the one shown, and `certificate` says so (`refused`). A node's calls to another show
//!   the new one from then, and trust every certificate this node has shown (`client`).
//! - **Behind your own proxy** (`PONDRA_TRUSTED_PROXIES`): a request from one of its addresses is
//!   counted by the client it names in `X-Forwarded-For` (`Peer::client`), so one client's failed
//!   sign-ins don't lock a user out for everyone behind it.
use anyhow::{Context, Result};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context as Cx, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls::{self, pki_types::pem::PemObject, pki_types::CertificateDer, pki_types::PrivateKeyDer, pki_types::ServerName, ServerConfig, client::danger::ServerCertVerifier as _};

/// The doors' TLS settings, read once (`init`); the certificate they show can change (`Shown`).
struct Tls {
    http: tokio_rustls::TlsAcceptor,
    flight: tokio_rustls::TlsAcceptor,
    other: tokio_rustls::TlsAcceptor, // (Kafka, Postgres)
    ca: Option<Vec<u8>>,              // PONDRA_TLS_CA
    optional: bool,
    shown: Arc<Shown>,
}

/// The certificate and key every door shows, which can change while the node runs (`set`, `look`): each handshake
/// takes the one shown then, and a node's calls to another show it too (`client`). The files it is read from again
/// when they change (none without an authority: `load`), their stamp when last read, and when they were looked at.
#[derive(Debug)]
struct Shown {
    now: std::sync::RwLock<Now>,
    files: Option<(String, String)>,
    read: std::sync::Mutex<(Option<Stamp>, crate::clock::Instant)>,
    /// The files' stamp when what they held was last refused, said once in the log though they are read at every look
    /// until they make a pair that is shown (`look`).
    refused: std::sync::Mutex<Option<Stamp>>,
    /// What the other nodes trust this node's certificate by (`Trust`): always there, with or without an authority.
    trust: Trust,
}

/// What the other nodes take this node's certificate by. With `PONDRA_TLS_CA` (`authority`), the lake's authority: as a
/// client's certificate when this node calls them, and as a server's at each name they reach it by. Without one, the
/// system's certificate authorities (`system_roots`) stand in for the server's check, and nothing is asked as a client's
/// (no mutual TLS without an authority). `None` where the system has no authorities: a renewal with a name is refused then.
#[derive(Debug)]
struct Trust {
    client: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
    server: Option<Arc<rustls::client::WebPkiServerVerifier>>,
    /// The names the other nodes reach this node at that the certificate shown names (`reached_at`): a renewal must name
    /// them too, or the nodes calling it would refuse it.
    names: std::sync::Mutex<Vec<ServerName<'static>>>,
    /// Whether `roots` is the lake's authority (`PONDRA_TLS_CA`), which the other nodes are given, not the system's.
    authority: bool,
}

impl Trust {
    fn new(roots: rustls::RootCertStore, provider: Arc<rustls::crypto::CryptoProvider>, authority: bool) -> Result<Trust> {
        let roots = Arc::new(roots);
        let client: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>> = match authority {
            true => Some(rustls::server::WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build()?),
            false => None,
        };
        let server = match rustls::client::WebPkiServerVerifier::builder_with_provider(roots, provider).build() {
            Ok(server) => Some(server),
            Err(_) if !authority => None, // (the system has none: a minimal image, which must still start)
            Err(e) => return Err(e.into()),
        };
        Ok(Trust { client, server, names: Default::default(), authority })
    }

    /// Would the other nodes take `certified`: as a client's (with an authority), and as a server's at each name they reach
    /// this node by? The words say the remedy, which differs with the authority.
    fn takes(&self, certified: &rustls::sign::CertifiedKey, cert: &str) -> Result<()> {
        let now = rustls::pki_types::UnixTime::now();
        if let Some(client) = &self.client {
            client
                .verify_client_cert(&certified.cert[0], &certified.cert[1..], now)
                .map_err(|e| anyhow::anyhow!("{cert} isn't a certificate the lake's authority (PONDRA_TLS_CA) signed and that is valid now: {e}"))?;
        }
        let names = self.names.lock().unwrap().clone();
        for name in names.iter() {
            let Some(server) = &self.server else {
                anyhow::bail!("{cert} can't be checked: this machine's system has no certificate authorities, and the other nodes trust only what the file shown holds: restart every node with it, or give them the authority (--tls-ca)");
            };
            server.verify_server_cert(&certified.cert[0], &certified.cert[1..], name, &[], now).map_err(|e| match self.authority {
                true => anyhow::anyhow!("{cert} isn't a server's certificate for {}, where the other nodes reach this one: {e}", name.to_str()),
                false => anyhow::anyhow!("{cert} isn't signed by an authority this machine trusts for {}, and the other nodes trust only what the file shown holds: restart every node with it, or give them the authority (--tls-ca): {e}", name.to_str()),
            })?;
        }
        Ok(())
    }
}

/// Each certificate file's last change (since the Unix epoch), length and, on Unix, change time: moved by every write and
/// by a change of owner or mode, and set by nobody, it tells a pair written again within the second at the same lengths
/// (a renewal's second write), or a key given to the node's user after it was copied in, from the pair read last.
type Stamp = [(std::time::Duration, u64, i128); 2];

/// The files' stamp, when both can be looked at.
fn stamps(files: &(String, String)) -> Option<Stamp> {
    let changed = |m: &std::fs::Metadata| m.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).unwrap_or_default();
    #[cfg(unix)]
    let owned = |m: &std::fs::Metadata| {
        use std::os::unix::fs::MetadataExt;
        i128::from(m.ctime()) * 1_000_000_000 + i128::from(m.ctime_nsec())
    };
    #[cfg(not(unix))]
    let owned = |_: &std::fs::Metadata| 0;
    let at = |p: &str| std::fs::metadata(p).ok().map(|m| (changed(&m), m.len(), owned(&m)));
    Some([at(&files.0)?, at(&files.1)?])
}

/// How often the files are looked at, at most (on a handshake, or a call out: `changes`).
const LOOK: std::time::Duration = std::time::Duration::from_secs(1);

/// The certificate shown now: made for the doors, its PEM files for the calls out, and how many times it changed (a
/// node's kept client is made again when it does: `dial::held`).
#[derive(Debug)]
struct Now {
    certified: Arc<rustls::sign::CertifiedKey>,
    pem: Vec<u8>,
    key: Vec<u8>,
    changes: u64,
    /// Every certificate this process has shown, as PEM, each once: the other nodes' files are mounted again at a different
    /// second, so a node's calls out trust all of them, not the one shown now (`client`).
    trusted: Vec<Vec<u8>>,
    /// When the leaf certificate ends, as Unix seconds (`ends`), read when it was made.
    ends: Option<u64>,
}

impl Now {
    fn made(certified: Arc<rustls::sign::CertifiedKey>, pem: Vec<u8>, key: Vec<u8>, changes: u64, trusted: Vec<Vec<u8>>) -> Now {
        let ends = ends(&certified.cert[0]);
        Now { certified, pem, key, changes, trusted, ends }
    }
}

/// When the leaf certificate ends, as Unix seconds, read from its DER: the certificate, its TBS part, the version (when
/// there is one), then the serial, signature and issuer skipped, and the validity's notAfter, a UTCTime or a
/// GeneralizedTime. None for bytes that aren't one: it never panics on what the files hold.
fn ends(cert: &CertificateDer) -> Option<u64> {
    let (_, body, _) = element(cert)?;
    let (_, mut tbs, _) = element(body)?;
    if tbs.first()? == &0xa0 {
        tbs = element(tbs)?.2;
    }
    for _ in 0..3 {
        tbs = element(tbs)?.2; // (serial, signature, issuer)
    }
    let (_, validity, _) = element(tbs)?;
    let (tag, time, _) = element(element(validity)?.2)?;
    matches!(tag, 0x17 | 0x18).then(|| time_of(time, tag)).flatten()
}

/// One DER element: its tag, its contents and what follows it. None where the bytes are cut short, or a length is
/// indefinite or longer than four bytes.
fn element(der: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = der.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (len, rest) = match first {
        0..=0x7f => (usize::from(first), rest),
        _ => {
            let n = usize::from(first & 0x7f);
            if n == 0 || n > 4 {
                return None;
            }
            let (num, rest) = (rest.get(..n)?, rest.get(n..)?);
            (num.iter().fold(0, |len, b| len << 8 | usize::from(*b)), rest)
        }
    };
    (rest.len() >= len).then(|| (tag, &rest[..len], &rest[len..]))
}

/// A UTCTime (`YYMMDDHHMMSSZ`, years 00 to 49 are 20xx, 50 to 99 19xx) or a GeneralizedTime (`YYYYMMDDHHMMSSZ`) as Unix
/// seconds. Only the Zulu form is taken, as RFC 5280 requires of a certificate's.
fn time_of(t: &[u8], tag: u8) -> Option<u64> {
    let digits = |d: &[u8]| d.iter().all(u8::is_ascii_digit).then(|| d.iter().fold(0i64, |n, c| n * 10 + i64::from(c - b'0')));
    let (year, rest) = match tag {
        0x17 => (digits(t.get(..2)?)?, t.get(2..)?),
        _ => (digits(t.get(..4)?)?, t.get(4..)?),
    };
    let year = match tag {
        0x17 if year < 50 => 2000 + year,
        0x17 => 1900 + year,
        _ => year,
    };
    let fields = rest.strip_suffix(b"Z")?;
    if fields.len() != 10 {
        return None;
    }
    let n = |i: usize| digits(fields.get(i..i + 2)?);
    let (month, day, hour, min, sec) = (n(0)?, n(2)?, n(4)?, n(6)?, n(8)?);
    if !((1..=12).contains(&month) && (1..=31).contains(&day) && hour < 24 && min < 60 && sec < 60) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    u64::try_from(days * 86_400 + hour * 3600 + min * 60 + sec).ok()
}

/// The days from 1970-01-01 to a date, in the proleptic Gregorian calendar (H. Hinnant's civil-day count).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

impl rustls::server::ResolvesServerCert for Shown {
    fn resolve(&self, _: rustls::server::ClientHello<'_>) -> Option<Arc<rustls::sign::CertifiedKey>> {
        self.look();
        Some(self.now.read().unwrap().certified.clone())
    }
}

impl Shown {
    /// The certificate files' stamp, when both can be looked at.
    fn stamps(&self) -> Option<Stamp> { stamps(self.files.as_ref()?) }

    /// Reads the files again when they changed, at most once a `LOOK`, saying in the log what it found.
    fn look(&self) {
        if self.files.is_none() || self.read.lock().unwrap().1.elapsed() < LOOK {
            return;
        }
        match self.reread() {
            Ok(true) => eprintln!("TLS: the certificate changed: shown from the next connection"),
            Ok(false) => {}
            Err(e) => {
                let stamps = self.stamps();
                if std::mem::replace(&mut *self.refused.lock().unwrap(), stamps) != stamps {
                    eprintln!("TLS: the certificate's files changed, but what they hold isn't shown, so the one before still is (they are read again at each look, a second apart, until it is): {e:#}");
                }
            }
        }
    }

    /// Reads the files again if either changed since they were last read, and shows what they hold from the next
    /// handshake. Ok(true) when it changed. A pair that doesn't make a certificate and its key (a renewal half
    /// written, a key that isn't the certificate's) is refused, the one shown stays, and the files are read again at the
    /// next look, changed or not (a renewal's second file, written after the first). A pair the other nodes would not
    /// take (`Trust`: not signed by the authority, not valid now, or not a server's for a name they reach) is refused the
    /// same way; one dated ahead of this node's clock is shown at the first look after it becomes valid. Files holding
    /// the pair shown already are no change: Ok(false), and nothing is refused any more.
    fn reread(&self) -> Result<bool> {
        let stamps = self.stamps();
        let mut read = self.read.lock().unwrap();
        let before = std::mem::replace(&mut *read, (stamps, crate::clock::now())).0;
        drop(read);
        let (Some((cert, key)), Some(_)) = (&self.files, stamps) else { return Ok(false) };
        if before == stamps {
            return Ok(false);
        }
        let read = |p: &str| std::fs::read(p).with_context(|| format!("reading {p}"));
        let files = read(cert).and_then(|pem| Ok((pem, read(key)?)));
        let shown = files.and_then(|(pem, key_pem)| {
            if self.holds(&pem, &key_pem) {
                *self.refused.lock().unwrap() = None;
                return Ok(false);
            }
            self.show(pem, key_pem, cert, key).map(|()| true)
        });
        if shown.is_err() {
            self.read.lock().unwrap().0 = before; // (so the next look reads them again: they may make a pair by then)
        }
        shown
    }

    /// Are `pem` and `key_pem` the pair shown now?
    fn holds(&self, pem: &[u8], key_pem: &[u8]) -> bool {
        let now = self.now.read().unwrap();
        now.pem == pem && now.key == key_pem
    }

    /// The other nodes reach this node at `addr` (`host:port`, a database's with its path): from now on a renewal must
    /// name its host too, when the certificate shown does (a name it doesn't is none a renewal must keep). Only the name
    /// is checked, not the signature: a self-signed certificate that names the node keeps its name, and so does one that
    /// has expired.
    fn reached_at(&self, addr: &str) {
        let addr = addr.split('/').next().unwrap_or_default();
        let host = match addr.strip_prefix('[') {
            Some(v6) => v6.split(']').next().unwrap_or_default(),
            None => addr.rsplit_once(':').map_or(addr, |(host, _)| host),
        };
        let Ok(name) = ServerName::try_from(host.to_string()) else { return };
        let named = {
            let now = self.now.read().unwrap();
            rustls::server::ParsedCertificate::try_from(&now.certified.cert[0]).is_ok_and(|parsed| rustls::client::verify_server_name(&parsed, &name).is_ok())
        };
        let mut names = self.trust.names.lock().unwrap();
        if named && !names.contains(&name) {
            names.push(name);
        }
    }

    /// Shows `pem` and `key_pem` from the next handshake and call, when the key is the certificate's.
    fn show(&self, pem: Vec<u8>, key_pem: Vec<u8>, cert: &str, key: &str) -> Result<()> {
        let certified = Arc::new(certified(&pem, &key_pem, cert, key)?);
        self.trust.takes(&certified, cert)?;
        let mut now = self.now.write().unwrap();
        let mut trusted = std::mem::take(&mut now.trusted);
        if !trusted.contains(&pem) {
            trusted.push(pem.clone());
        }
        *now = Now::made(certified, pem, key_pem, now.changes + 1, trusted);
        drop(now);
        *self.refused.lock().unwrap() = None; // (a pair shown: nothing is refused now)
        Ok(())
    }
}

/// A certificate chain and its private key, as PEM, made one for the doors to show; refused when the key isn't the
/// certificate's. `cert` and `key` name them in what it says.
fn certified(pem: &[u8], key_pem: &[u8], cert: &str, key: &str) -> Result<rustls::sign::CertifiedKey> {
    let certs = CertificateDer::pem_slice_iter(pem).collect::<Result<Vec<_>, _>>().with_context(|| format!("{cert}: not a PEM certificate"))?;
    anyhow::ensure!(!certs.is_empty(), "{cert} holds no certificate");
    let private = PrivateKeyDer::from_pem_slice(key_pem).with_context(|| format!("{key}: not a PEM private key"))?;
    rustls::sign::CertifiedKey::from_der(certs, private, &rustls::crypto::aws_lc_rs::default_provider()).with_context(|| format!("{key} is not {cert}'s key"))
}

/// The other nodes reach this node at `addr`, its cluster name (`Node::start`): a renewal must name its host too, when the
/// certificate shown does (`Shown::reached_at`).
pub fn advertised(addr: &str) {
    if let Some(t) = tls() {
        t.shown.reached_at(addr);
    }
}

/// Shows `cert_pem` and `key_pem` at every door from the next handshake (G1: a certificate fetched and renewed while
/// the node runs). Refused, and the one shown kept, when the key isn't the certificate's, when nodes trust an authority
/// and it did not sign the certificate or it is not valid now, or when TLS is off.
#[allow(dead_code)] // (the seam: `pondra server init`'s renewals call it)
pub fn set(cert_pem: &[u8], key_pem: &[u8]) -> Result<()> {
    let t = tls().context("this node takes no TLS: start it with --tls-cert and --tls-key")?;
    t.shown.show(cert_pem.to_vec(), key_pem.to_vec(), "the certificate", "the key")
}

static TLS: OnceLock<Option<Tls>> = OnceLock::new();

fn tls() -> Option<&'static Tls> { TLS.get_or_init(|| load().unwrap_or_else(|e| panic!("TLS: {e:#}"))).as_ref() }

/// Read the certificate now, so a mistake is said at start (`pondra serve`).
pub fn init() -> Result<()> {
    if TLS.get().is_none() {
        let _ = TLS.set(load()?);
    }
    if PROXIES.get().is_none() {
        let _ = PROXIES.set(ranges(&crate::env::get(TRUSTED_PROXIES).unwrap_or_default()).context(TRUSTED_PROXIES)?);
    }
    Ok(())
}

/// Does this node take TLS?
pub fn on() -> bool { tls().is_some() }

/// How many times the certificate shown changed since start (`set`, `look`): a client made before shows the one before.
pub fn changes() -> u64 {
    tls().map_or(0, |t| {
        t.shown.look(); // (a renewal is taken up by the calls out too, though no one called this node since)
        t.shown.now.read().unwrap().changes
    })
}

/// `http://` or `https://`, for a call to another node.
pub fn url(rest: &str) -> String { format!("{}://{rest}", if on() { "https" } else { "http" }) }

fn load() -> Result<Option<Tls>> {
    let (Some(cert), Some(key)) = (crate::env::get("PONDRA_TLS_CERT"), crate::env::get("PONDRA_TLS_KEY")) else {
        anyhow::ensure!(crate::env::get("PONDRA_TLS_CERT").is_none() && crate::env::get("PONDRA_TLS_KEY").is_none(), "--tls-cert and --tls-key go together");
        return Ok(None);
    };
    let read = |p: &str| std::fs::read(p).with_context(|| format!("reading {p}"));
    let stamp = stamps(&(cert.clone(), key.clone())); // (before the files are read: a renewal landing as they are is read again)
    let (pem, key_pem, ca) = (read(&cert)?, read(&key)?, crate::env::get("PONDRA_TLS_CA").map(|p| read(&p)).transpose()?);
    let trusted = vec![pem.clone()];
    let now = Now::made(Arc::new(certified(&pem, &key_pem, &cert, &key)?), pem, key_pem, 0, trusted);
    // (the files are read again whatever the trust: a renewal is shown only when the other nodes would take it (`Trust`),
    // and without an authority the system's authorities check it, so a renewal they sign is taken with no restart)
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let (roots, authority) = match &ca {
        Some(ca) => {
            let mut roots = rustls::RootCertStore::empty();
            for c in CertificateDer::pem_slice_iter(ca) {
                roots.add(c?)?;
            }
            (roots, true)
        }
        None => (system_roots(), false),
    };
    let trust = Trust::new(roots.clone(), provider.clone(), authority)?;
    let shown = Arc::new(Shown { now: std::sync::RwLock::new(now), files: Some((cert, key)), read: std::sync::Mutex::new((stamp, crate::clock::now())), refused: Default::default(), trust });
    let config = |alpn: &[&[u8]]| -> Result<tokio_rustls::TlsAcceptor> {
        let builder = ServerConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions()?;
        let builder = match authority {
            true => builder.with_client_cert_verifier(rustls::server::WebPkiClientVerifier::builder_with_provider(roots.clone().into(), provider.clone()).allow_unauthenticated().build()?),
            false => builder.with_no_client_auth(), // (no mutual TLS without an authority)
        };
        let mut c = builder.with_cert_resolver(shown.clone());
        c.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        Ok(tokio_rustls::TlsAcceptor::from(Arc::new(c)))
    };
    let optional = crate::env::get("PONDRA_TLS").is_some_and(|v| v == "optional");
    let tls = Tls { http: config(&[b"h2", b"http/1.1"])?, flight: config(&[b"h2"])?, other: config(&[])?, ca, optional, shown };
    Ok(Some(tls))
}

/// The client nodes call each other with, trusting the lake's certificate and showing the one shown now (mTLS). Without an
/// authority it trusts every certificate this process has shown (`Now::trusted`), the system's authorities beside them
/// (reqwest's own roots), and shows no identity.
pub fn client(b: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    let Some(t) = tls() else { return b };
    let now = t.shown.now.read().unwrap();
    let roots = match &t.ca {
        Some(ca) => pem_roots(std::slice::from_ref(ca)),
        None => pem_roots(&now.trusted),
    };
    let b = roots.into_iter().fold(b, |b, c| b.add_root_certificate(c));
    match (&t.ca, reqwest::Identity::from_pem(&[now.pem.as_slice(), b"\n", now.key.as_slice()].concat())) {
        (Some(_), Ok(me)) => b.identity(me),
        _ => b,
    }
}

/// The certificates in each PEM bundle (what a node's calls out trust).
fn pem_roots(bundles: &[Vec<u8>]) -> Vec<reqwest::Certificate> {
    bundles.iter().flat_map(|pem| reqwest::Certificate::from_pem_bundle(pem).unwrap_or_default()).collect()
}

/// The system's certificate authorities, read once at start, for a node without `PONDRA_TLS_CA` (`Trust`). Best
/// effort: a store that can't be read, or a certificate in it that isn't one, is skipped, and a minimal image has none.
fn system_roots() -> rustls::RootCertStore {
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    roots
}

/// What the certificate shown is, for the metrics and `pondra status`: when its leaf ends (Unix seconds, None where it
/// can't be read), and whether the files hold a pair that is refused, so isn't shown (`look`). None without TLS.
#[derive(Debug, Clone, Copy)]
pub struct Certificate {
    pub ends: Option<u64>,
    pub refused: bool,
}

/// The certificate the doors show now (`Certificate`), after looking at the files once, as a handshake does.
pub fn certificate() -> Option<Certificate> {
    let t = tls()?;
    t.shown.look();
    let refused = t.shown.refused.lock().unwrap().is_some();
    let ends = t.shown.now.read().unwrap().ends;
    Some(Certificate { ends, refused })
}

/// Which door a connection came to (each says its own protocols in the handshake).
#[derive(Clone, Copy, PartialEq)]
pub enum Door {
    Http,
    Flight,
    Kafka,
}

/// What a connection is: who, over TLS or not, with a certificate the lake's authority signed.
#[derive(Clone, Copy, Debug)]
pub struct Peer {
    pub addr: SocketAddr,
    pub tls: bool,
    pub signed: bool,
    pub local: bool, // (from this machine: loopback, or to its own address)
}

impl Peer {
    /// Is this connection taken? Over TLS; plain only from this machine, or when TLS is off or
    /// optional (a password or a token never crosses a network in the clear).
    pub fn allowed(&self) -> bool { listening().allowed(self.tls, self.local) }

    /// Is it a node's (for the nodes' key)? With mutual TLS, only with the authority's certificate.
    pub fn may_be_node(&self) -> bool { self.signed || self.local || tls().is_none_or(|t| t.ca.is_none()) }

    /// May a password cross this connection? (`net::Listening::may_send_password`, the doors' one rule.)
    pub fn may_send_password(&self) -> bool { listening().may_send_password(self.tls, self.local) }

    /// The address a request comes from, as failed sign-ins are counted (`auth::guessing`) and pages on
    /// this machine are told apart (`from_here`): this connection's; from this machine, the client's that
    /// `pondra serve --lakes` names (`CLIENT`) with the key it gave this node; from a proxy of
    /// `PONDRA_TRUSTED_PROXIES`, the client its `X-Forwarded-For` names. Anyone else's word for it is never taken.
    pub fn client(&self, headers: &axum::http::HeaderMap) -> std::net::IpAddr {
        named(headers, server_key().filter(|_| self.local)).or_else(|| forwarded(headers, self.addr.ip(), proxies())).unwrap_or(self.addr.ip())
    }

    /// The scheme and host a browser reached this node at, for a sign-in's redirect address (ADR-074 §5):
    /// the one `pondra serve --lakes` names (`ORIGIN`, with the key it gave this node); from a proxy of
    /// `PONDRA_TRUSTED_PROXIES`, its `X-Forwarded-Proto` and `X-Forwarded-Host`; else this connection's
    /// scheme and the request's `Host`, or over HTTP/2 its URI's authority (browsers send `:authority` there, and
    /// no `Host`). (A provider sends a code only to an address registered with it.)
    pub fn origin(&self, headers: &axum::http::HeaderMap, uri: &axum::http::Uri) -> Option<String> {
        let said = |name: &str| headers.get(name)?.to_str().ok()?.split(',').next().map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        let named = said(ORIGIN).and_then(|v| v.split_once(' ').map(|(k, o)| (k.to_string(), o.to_string())));
        if let (Some((given, origin)), Some(key)) = (named, server_key().filter(|_| self.local)) {
            if crate::crypto::same(given.as_bytes(), key.as_bytes()) {
                return Some(origin);
            }
        }
        let proxied = proxies().iter().any(|p| within(self.addr.ip(), *p));
        let scheme = proxied.then(|| said("x-forwarded-proto")).flatten().unwrap_or_else(|| if self.tls { "https" } else { "http" }.to_string());
        let host = proxied.then(|| said("x-forwarded-host")).flatten().or_else(|| said("host")).or_else(|| uri.authority().map(|a| a.to_string()))?;
        let plain = !host.is_empty() && host.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':' | b'[' | b']'));
        (matches!(scheme.as_str(), "http" | "https") && plain).then(|| format!("{scheme}://{host}"))
    }

    /// Is the request a page's on this machine (saving the console's settings, choosing the Python a
    /// node runs)? Behind `pondra serve --lakes` the connection is always this machine's, so the client's
    /// own address decides.
    pub fn from_here(&self, headers: &axum::http::HeaderMap) -> bool { self.client(headers).is_loopback() }

    /// Is the request this machine's own, with no proxy between (the nodes' key while the lake's keys are in
    /// the clear: `users::nodes_key`)? From this machine, from no proxy of `PONDRA_TRUSTED_PROXIES`, for no
    /// client `pondra serve --lakes` names elsewhere, and with no header a proxy adds: nginx, Caddy, a mesh's
    /// sidecar or a tunnel on this host make every connection local.
    pub fn own(&self, headers: &axum::http::HeaderMap) -> bool {
        self.local && !proxies().iter().any(|p| within(self.addr.ip(), *p)) && self.client(headers) == self.addr.ip() && !proxied(headers)
    }
}

/// Does a request carry a header a proxy adds (`Forwarded`, `Via`, `X-Forwarded-*`, `X-Real-IP`, Envoy's,
/// Cloudflare's)? No node's own call sends one.
fn proxied(headers: &axum::http::HeaderMap) -> bool {
    headers.keys().map(|k| k.as_str()).any(|k| {
        matches!(k, "forwarded" | "via" | "x-real-ip" | "true-client-ip" | "cf-connecting-ip") || k.starts_with("x-forwarded-") || k.starts_with("x-envoy-")
    })
}

/// Your own load balancers and ingresses, as addresses and ranges (`PONDRA_TRUSTED_PROXIES`:
/// `10.0.0.0/8,192.168.1.5`), read at start (`init`).
static PROXIES: OnceLock<Vec<(std::net::IpAddr, u8)>> = OnceLock::new();

fn proxies() -> &'static [(std::net::IpAddr, u8)] {
    PROXIES.get_or_init(|| ranges(&crate::env::get(TRUSTED_PROXIES).unwrap_or_default()).unwrap_or_default())
}

/// `10.0.0.0/8, 192.168.1.5, fd00::/8` as (address, prefix length) pairs; an address alone is itself.
fn ranges(text: &str) -> Result<Vec<(std::net::IpAddr, u8)>> {
    let one = |p: &str| -> Result<(std::net::IpAddr, u8)> {
        let (addr, bits) = p.split_once('/').map_or((p, None), |(a, b)| (a, Some(b)));
        let ip: std::net::IpAddr = addr.parse().with_context(|| format!("{p:?} is not an address or a range (10.0.0.0/8)"))?;
        let most = if ip.is_ipv4() { 32 } else { 128 };
        let bits = match bits {
            None => most,
            Some(b) => b.parse::<u8>().ok().filter(|b| *b <= most).with_context(|| format!("{p:?}: a range's length is 0 to {most}"))?,
        };
        Ok((ip.to_canonical(), bits))
    };
    text.split(',').map(str::trim).filter(|p| !p.is_empty()).map(one).collect()
}

/// Is `ip` in the range (`net`, `bits`)?
fn within(ip: std::net::IpAddr, (net, bits): (std::net::IpAddr, u8)) -> bool {
    use std::net::IpAddr::{V4, V6};
    match (ip.to_canonical(), net) {
        (V4(a), V4(n)) => bits == 0 || (u32::from(a) ^ u32::from(n)) >> (32 - bits as u32) == 0,
        (V6(a), V6(n)) => bits == 0 || (u128::from(a) ^ u128::from(n)) >> (128 - bits as u32) == 0,
        _ => false,
    }
}

/// The client a trusted proxy names: in `X-Forwarded-For`, each proxy adds the address it was called
/// from at the end, so the last address that isn't one of ours is the client (what comes before it is
/// the client's own word). None from anyone else, or when a hop isn't an address.
fn forwarded(headers: &axum::http::HeaderMap, from: std::net::IpAddr, proxies: &[(std::net::IpAddr, u8)]) -> Option<std::net::IpAddr> {
    let ours = |ip: std::net::IpAddr| proxies.iter().any(|p| within(ip, *p));
    if !ours(from) {
        return None;
    }
    let hops: Vec<&str> = headers.get_all("x-forwarded-for").iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(',')).map(str::trim).collect();
    for hop in hops.into_iter().rev() {
        // (some proxies add the port: `10.0.0.7:5123`, `[fd00::7]:5123`)
        let ip = hop.parse::<std::net::IpAddr>().ok().or_else(|| hop.parse::<SocketAddr>().ok().map(|a| a.ip()))?.to_canonical();
        if !ours(ip) {
            return Some(ip);
        }
    }
    None
}

/// The address a `CLIENT` header names, when it carries `key` (`<key> <address>`).
fn named(headers: &axum::http::HeaderMap, key: Option<&str>) -> Option<std::net::IpAddr> {
    let (given, addr) = headers.get(CLIENT)?.to_str().ok()?.split_once(' ')?;
    crate::crypto::same(given.as_bytes(), key?.as_bytes()).then_some(())?;
    addr.parse().ok()
}

/// How this process's doors take a connection (`net::Listening`), from its TLS as read at start (`init`): the host hands
/// it to a door it starts (Postgres's, `pg::Door`), and `Peer`'s rules are the same one. Flight's Basic handshake and
/// Kafka's SASL/PLAIN ask theirs of a `Peer` (`Peer::may_send_password`).
pub fn listening() -> crate::net::Listening { crate::net::Listening { set_up: tls().is_some(), optional: tls().is_some_and(|t| t.optional) } }

#[cfg(test)]
mod tests {
    use super::*;

    // Two certificates for 127.0.0.1 and their keys, made for these tests alone (openssl, P-256, 100 years, CA:FALSE:
    // rustls refuses an authority's certificate shown as a server's own): they guard nothing.
    const A_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBvDCCAWKgAwIBAgIUUYKA8poYlFJRPwgN67YDNeVH5IIwCgYIKoZIzj0EAwIw\nGDEWMBQGA1UEAwwNcG9uZHJhIHRlc3QgYTAgFw0yNjEyMDcyMDU1MTNaGA8yMTI2\nMTExMzIwNTUxM1owGDEWMBQGA1UEAwwNcG9uZHJhIHRlc3QgYTBZMBMGByqGSM49\nAgEGCCqGSM49AwEHA0IABGz+NZW7FTseOKquqPlc1p3lFi99gHLs6HrHITSswT/T\nCTd8ree3CtpYNGXgpb3fmwFYQt2m1w92vKxOzXlzxxKjgYcwgYQwHQYDVR0OBBYE\nFPMedjUJjCtphJ4cq4MMnUEH6XXdMB8GA1UdIwQYMBaAFPMedjUJjCtphJ4cq4MM\nnUEH6XXdMA8GA1UdEQQIMAaHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8E\nBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwEwCgYIKoZIzj0EAwIDSAAwRQIhAJVC\nuriiXbpNhFkeQ7n25rz7JyhYt8+a6PgC7rIHoLf8AiBmLwkoIUXXI1jJfyS1a28k\nL0D6LKQqBLY+9s5wEoV4/g==\n-----END CERTIFICATE-----";
    const A_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgQ9COmKPSsr/SSp7/\nFlepjkjfkznB9fqqmQZzr0Ih5ryhRANCAARs/jWVuxU7Hjiqrqj5XNad5RYvfYBy\n7Oh6xyE0rME/0wk3fK3ntwraWDRl4KW935sBWELdptcPdrysTs15c8cS\n-----END PRIVATE KEY-----";
    const B_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBvTCCAWKgAwIBAgIUfk/CMcBXhgZqFEpr+mmyrmrNrFswCgYIKoZIzj0EAwIw\nGDEWMBQGA1UEAwwNcG9uZHJhIHRlc3QgYjAgFw0yNjEyMDcyMDU1MTNaGA8yMTI2\nMTExMzIwNTUxM1owGDEWMBQGA1UEAwwNcG9uZHJhIHRlc3QgYjBZMBMGByqGSM49\nAgEGCCqGSM49AwEHA0IABBV/ZhIWBcIPtpCMN+KM9qDPBNJDbvoHTiFJy67oyN3x\n05OfV1Av8sz0dbCisjzLjwaIXL9wtnGQvhg2EpGM/L2jgYcwgYQwHQYDVR0OBBYE\nFAn8xaO+8ePunMoeJ+AXbuOuGkiiMB8GA1UdIwQYMBaAFAn8xaO+8ePunMoeJ+AX\nbuOuGkiiMA8GA1UdEQQIMAaHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8E\nBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwEwCgYIKoZIzj0EAwIDSQAwRgIhAN7I\n3xZepqIySkDr8K09MNdWKHU0bQgUj3FtkqKFULbcAiEA28svooATn7o+tmwY8R3c\nIKAuXgRe0DWPjKqYl2oeNSE=\n-----END CERTIFICATE-----";
    const B_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgONL7qmlzpnqm8c4s\nF0b+SfMUJkq5YISYIbvNcwJyiEOhRANCAAQVf2YSFgXCD7aQjDfijPagzwTSQ276\nB04hScuu6Mjd8dOTn1dQL/LM9HWworI8y48GiFy/cLZxkL4YNhKRjPy9\n-----END PRIVATE KEY-----";
    // Certificates and keys for 127.0.0.1 (P-256, made for these tests alone with Python's cryptography): an authority, a
    // certificate it signed, one another authority signed, and one it signed that expired in 2021: they guard nothing.
    const CA_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBeDCCAR6gAwIBAgIURYmN15FWlcbWk2PkhzkyIosoTPswCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOcG9uZHJhIHRlc3QgY2EwIBcNMjYwMTAxMDAwMDAwWhgPMjEy\nNjAxMDEwMDAwMDBaMBkxFzAVBgNVBAMMDnBvbmRyYSB0ZXN0IGNhMFkwEwYHKoZI\nzj0CAQYIKoZIzj0DAQcDQgAEMqaQKsXPkXYt89hYbreerjOkIk98rlBKggp8Tag5\nFUinLUUyQ5A9k+DqVkWPdpxiAWN4H1v8TNhbUwRs4URRZ6NCMEAwDwYDVR0TAQH/\nBAUwAwEB/zAOBgNVHQ8BAf8EBAMCAQYwHQYDVR0OBBYEFBLLFmPPkOYbVRIim0DY\neIST/rLwMAoGCCqGSM49BAMCA0gAMEUCIFJFn6ycDjhzQcGdxhbeD0l/XK1qho2j\naiOTVSidB8uSAiEAs24WnAh2weP9P5nK4vqyI65KB1k/82vDmGMNOtmPtnk=\n-----END CERTIFICATE-----";
    const C_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBxzCCAW2gAwIBAgIUE6jU9zit3VEaoVCMuWbuuL5MTFUwCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOcG9uZHJhIHRlc3QgY2EwIBcNMjYwMTAxMDAwMDAwWhgPMjEy\nNjAxMDEwMDAwMDBaMBgxFjAUBgNVBAMMDXBvbmRyYSB0ZXN0IGMwWTATBgcqhkjO\nPQIBBggqhkjOPQMBBwNCAARtQZcM2j5MAhh6u8Hnl6qtIyF8W1aI33nyE0TFGmOg\nL7M6CwTyuLPMJ/+6x/bT0ZHQwyEbYLELx1jGUGD35nybo4GRMIGOMAwGA1UdEwEB\n/wQCMAAwDgYDVR0PAQH/BAQDAgeAMB0GA1UdJQQWMBQGCCsGAQUFBwMBBggrBgEF\nBQcDAjAPBgNVHREECDAGhwR/AAABMB8GA1UdIwQYMBaAFBLLFmPPkOYbVRIim0DY\neIST/rLwMB0GA1UdDgQWBBSqNavbVxKhgHUxztXiJ9iBBSsEFzAKBggqhkjOPQQD\nAgNIADBFAiBin8Vo9tc205EvHtr5rz8ebNJYBr6S2CCfK4cl9l+sRQIhALPYy6E3\n1iKqlVi1mZ28p0BMzDXFgR+Bk1Fh/Hurljky\n-----END CERTIFICATE-----";
    const C_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgdBtyietPwG4oTbIM\n5/GBYtkaEEMbps2clny52kdcmSChRANCAARtQZcM2j5MAhh6u8Hnl6qtIyF8W1aI\n33nyE0TFGmOgL7M6CwTyuLPMJ/+6x/bT0ZHQwyEbYLELx1jGUGD35nyb\n-----END PRIVATE KEY-----";
    const D_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIByDCCAW6gAwIBAgIUZnt2BugBFVGE3BcbP0AjF36gbAUwCgYIKoZIzj0EAwIw\nGjEYMBYGA1UEAwwPcG9uZHJhIG90aGVyIGNhMCAXDTI2MDEwMTAwMDAwMFoYDzIx\nMjYwMTAxMDAwMDAwWjAYMRYwFAYDVQQDDA1wb25kcmEgdGVzdCBkMFkwEwYHKoZI\nzj0CAQYIKoZIzj0DAQcDQgAE26POuF7+8L2jPzprL0ENlA+ep9jDk8xgoEfBnOT4\nU2anM2Tq6JLkhz56TuGmjYvBu8nYCjF69SJPFyaap+LLSqOBkTCBjjAMBgNVHRMB\nAf8EAjAAMA4GA1UdDwEB/wQEAwIHgDAdBgNVHSUEFjAUBggrBgEFBQcDAQYIKwYB\nBQUHAwIwDwYDVR0RBAgwBocEfwAAATAfBgNVHSMEGDAWgBRa85KSUh4mAvrXX9ok\npqAn9FwtATAdBgNVHQ4EFgQUv2883wiM89dzHZ41bPn59sSixM8wCgYIKoZIzj0E\nAwIDSAAwRQIhAJpeuRyp1XpNfaHOHaihsakfEy91RVoGy0sONJ8UPyucAiAK6gKG\nVB9ymAKY0HpWw5u1n3ZKDE+yCUlU+YGczg+5oQ==\n-----END CERTIFICATE-----";
    const D_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgx5e3wB37xI4/L03n\n7OR1pcvMA6Zcy/cgbJ4GrQuB12ChRANCAATbo864Xv7wvaM/OmsvQQ2UD56n2MOT\nzGCgR8Gc5PhTZqczZOrokuSHPnpO4aaNi8G7ydgKMXr1Ik8XJpqn4stK\n-----END PRIVATE KEY-----";
    const E_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBxTCCAWugAwIBAgIUXv6vpXUCGsGbB6D+rW0DvRzsBZUwCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOcG9uZHJhIHRlc3QgY2EwHhcNMjAwMTAxMDAwMDAwWhcNMjEw\nMTAxMDAwMDAwWjAYMRYwFAYDVQQDDA1wb25kcmEgdGVzdCBlMFkwEwYHKoZIzj0C\nAQYIKoZIzj0DAQcDQgAEuH3PKolwdIDe6c18MIiGrWBTjnDu2bwl8SriN0ODq3wO\nTc/yuWV/5wPQ4sP3OTDBIOVFawy/MhvkBXUheFXbEKOBkTCBjjAMBgNVHRMBAf8E\nAjAAMA4GA1UdDwEB/wQEAwIHgDAdBgNVHSUEFjAUBggrBgEFBQcDAQYIKwYBBQUH\nAwIwDwYDVR0RBAgwBocEfwAAATAfBgNVHSMEGDAWgBQSyxZjz5DmG1USIptA2HiE\nk/6y8DAdBgNVHQ4EFgQUAI5SwAtrR3qQoZLHft7Q6Grv+twwCgYIKoZIzj0EAwID\nSAAwRQIgT4jqBqmN2cYSgFH9DIkthBJYz3E/je5eBy1/uo9gyR8CIQCn6SljZMUH\noMmm8QRSlUNmElFrh1xi1dNsgKf43jwJPw==\n-----END CERTIFICATE-----";
    const E_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgzWcGaxHQcc9fB1ct\nDZb7KIQu1lNx9p1WanpphqbhQ1yhRANCAAS4fc8qiXB0gN7pzXwwiIatYFOOcO7Z\nvCXxKuI3Q4OrfA5Nz/K5ZX/nA9Diw/c5MMEg5UVrDL8yG+QFdSF4VdsQ\n-----END PRIVATE KEY-----";
    // (an authority of its own, and certificates it signed: f valid from 2100 on, one dated ahead of this node's clock; g
    // for 127.0.0.1, valid now; h for 10.9.9.9; i for 127.0.0.1, but a client's only)
    const LATER_CA_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBejCCASCgAwIBAgIUUyIzt4C4ey6hOjVpVgsv8ARS9BgwCgYIKoZIzj0EAwIw\nGjEYMBYGA1UEAwwPcG9uZHJhIGxhdGVyIGNhMCAXDTI2MDEwMTAwMDAwMFoYDzIx\nMjYwMTAxMDAwMDAwWjAaMRgwFgYDVQQDDA9wb25kcmEgbGF0ZXIgY2EwWTATBgcq\nhkjOPQIBBggqhkjOPQMBBwNCAASq5zsXvI1LGhzqXoL2rVXv55uEESkP6CAAov9t\ncbFG+gzxPNSBZZ+TYiEIcqGmvjSXY0ClG/vfYAZf2bT6Oq76o0IwQDAPBgNVHRMB\nAf8EBTADAQH/MA4GA1UdDwEB/wQEAwIBBjAdBgNVHQ4EFgQU6QGkN8SGXGVWXKxA\nn0pIgWHynVMwCgYIKoZIzj0EAwIDSAAwRQIgSd2i4wDARp+/l1dE+SnQlbyGgKC2\n4C29WBbYNqkjga8CIQCIQUDHKRMW9Z3UkQkUhgi/XNlecJy2F3dBsUMjy9Z4SA==\n-----END CERTIFICATE-----";
    const F_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBqDCCAU+gAwIBAgIULrie3AuVR51lQ58VYHCiGba6HGcwCgYIKoZIzj0EAwIw\nGjEYMBYGA1UEAwwPcG9uZHJhIGxhdGVyIGNhMCIYDzIxMDAwMTAxMDAwMDAwWhgP\nMjEyNjAxMDEwMDAwMDBaMBgxFjAUBgNVBAMMDXBvbmRyYSB0ZXN0IGYwWTATBgcq\nhkjOPQIBBggqhkjOPQMBBwNCAASZDR8jVF09Mp62vIu5YyycxQzgd6NhnZQ7yT9+\n6fOiuK+7QSGvMbJ87ICs9kXIMuLtqRcP/K6NiV/VRXrw/GCdo3EwbzAMBgNVHRMB\nAf8EAjAAMA4GA1UdDwEB/wQEAwIHgDAdBgNVHSUEFjAUBggrBgEFBQcDAQYIKwYB\nBQUHAwIwDwYDVR0RBAgwBocEfwAAATAfBgNVHSMEGDAWgBTpAaQ3xIZcZVZcrECf\nSkiBYfKdUzAKBggqhkjOPQQDAgNHADBEAiApG4Sr5HyqKSfDNiAJlMyks3UHyI6z\ne6cjIFGf6vWiGAIge0B6KiXirVRiMpfIhJBKMZuKDVQ9wLmDzBQ2v/C1Kp4=\n-----END CERTIFICATE-----";
    const F_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg01cRZXwNftZVTSbk\nJrGtugdaZMjKQrfjAugRX3fHHrehRANCAASZDR8jVF09Mp62vIu5YyycxQzgd6Nh\nnZQ7yT9+6fOiuK+7QSGvMbJ87ICs9kXIMuLtqRcP/K6NiV/VRXrw/GCd\n-----END PRIVATE KEY-----";
    const G_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBqDCCAU2gAwIBAgIUMTDAeW0w5pw2CaZ4E8ljQTPIzjwwCgYIKoZIzj0EAwIw\nGjEYMBYGA1UEAwwPcG9uZHJhIGxhdGVyIGNhMCAXDTI2MDEwMTAwMDAwMFoYDzIx\nMjYwMTAxMDAwMDAwWjAYMRYwFAYDVQQDDA1wb25kcmEgdGVzdCBnMFkwEwYHKoZI\nzj0CAQYIKoZIzj0DAQcDQgAEL+3eEtEin7onTTNOmProDfuf0VvPshRwphWZtc3G\nfdR4lp2ljlHMkE3jH+hbgw0eAiTANNw1NCsiYOceEJBDQaNxMG8wDAYDVR0TAQH/\nBAIwADAOBgNVHQ8BAf8EBAMCB4AwHQYDVR0lBBYwFAYIKwYBBQUHAwEGCCsGAQUF\nBwMCMA8GA1UdEQQIMAaHBH8AAAEwHwYDVR0jBBgwFoAU6QGkN8SGXGVWXKxAn0pI\ngWHynVMwCgYIKoZIzj0EAwIDSQAwRgIhALrWHjibDILvSPbQxvzrKboTnTdvauYo\ns45seZU23zaBAiEA7+Uf19WvYzPo7vjSTdb0rer/l6G1aOWVWYIDJr+6t84=\n-----END CERTIFICATE-----";
    const G_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgYre8U4+GBEwpzn19\nSIlPlA7ljdyrpLyXCnogsH0wgWChRANCAAQv7d4S0SKfuidNM06Y+ugN+5/RW8+y\nFHCmFZm1zcZ91HiWnaWOUcyQTeMf6FuDDR4CJMA03DU0KyJg5x4QkENB\n-----END PRIVATE KEY-----";
    const H_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBqDCCAU2gAwIBAgIUCi1F0ncf+6uQ33iB5bY9++c86lowCgYIKoZIzj0EAwIw\nGjEYMBYGA1UEAwwPcG9uZHJhIGxhdGVyIGNhMCAXDTI2MDEwMTAwMDAwMFoYDzIx\nMjYwMTAxMDAwMDAwWjAYMRYwFAYDVQQDDA1wb25kcmEgdGVzdCBoMFkwEwYHKoZI\nzj0CAQYIKoZIzj0DAQcDQgAE4Frz7wBRSZt+l+z5gV6xg6ntpwEipONi/qr7FS57\noX+Kr6LcSe6rW6LirgkoOTwH1UEpm1EMthKAK40KNfeTZqNxMG8wDAYDVR0TAQH/\nBAIwADAOBgNVHQ8BAf8EBAMCB4AwHQYDVR0lBBYwFAYIKwYBBQUHAwEGCCsGAQUF\nBwMCMA8GA1UdEQQIMAaHBAoJCQkwHwYDVR0jBBgwFoAU6QGkN8SGXGVWXKxAn0pI\ngWHynVMwCgYIKoZIzj0EAwIDSQAwRgIhALWiJATxfCNg/4WpNqFmtp78M7UHQJNp\nPy4YFIvSprbzAiEAj6hhGFclESL+O95XDYsnSEPVCPcKH0LaschH541EsfM=\n-----END CERTIFICATE-----";
    const H_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQglGzBLM4vHGiVlj3i\nRFCvpqvyol+dmq4V/nBCTHsOt4ShRANCAATgWvPvAFFJm36X7PmBXrGDqe2nASKk\n42L+qvsVLnuhf4qvotxJ7qtbouKuCSg5PAfVQSmbUQy2EoArjQo195Nm\n-----END PRIVATE KEY-----";
    const I_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBnjCCAUOgAwIBAgIUb1UYT7Z0/c/l2l4UncdGiW3IF0AwCgYIKoZIzj0EAwIw\nGjEYMBYGA1UEAwwPcG9uZHJhIGxhdGVyIGNhMCAXDTI2MDEwMTAwMDAwMFoYDzIx\nMjYwMTAxMDAwMDAwWjAYMRYwFAYDVQQDDA1wb25kcmEgdGVzdCBpMFkwEwYHKoZI\nzj0CAQYIKoZIzj0DAQcDQgAEVWX5zdnhMUm2jknEhGXu2VEAHLn0nJmkcsjIx7z4\n82MaB/DKvZszKfTqaSexa9hVP86ADVv99NHBDXtJFTijV6NnMGUwDAYDVR0TAQH/\nBAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwIwDwYDVR0R\nBAgwBocEfwAAATAfBgNVHSMEGDAWgBTpAaQ3xIZcZVZcrECfSkiBYfKdUzAKBggq\nhkjOPQQDAgNJADBGAiEA8LEiTf5N3RHP85aWyLSBSPTp7p1yq6mXgfv5R6j44H4C\nIQDhfgD9OWR8+qskdw6MQSP+Zzj/re0bTmVdrqCCMzcnMA==\n-----END CERTIFICATE-----";
    const I_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg/nO/e3wDIMbB0RqG\njOrvC9+pG7aotiE7kh25rTmexbyhRANCAARVZfnN2eExSbaOScSEZe7ZUQAcufSc\nmaRyyMjHvPjzYxoH8Mq9mzMp9OppJ7Fr2FU/zoANW/300cENe0kVOKNX\n-----END PRIVATE KEY-----";
    // A self-signed certificate for 127.0.0.1 (P-256, 100 years, CA:FALSE, made for these tests alone with openssl): it
    // names the node but no authority signed it.
    const S_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBvDCCAWKgAwIBAgIUSGygOKCuCdyBGW3Med48BBu+bJowCgYIKoZIzj0EAwIw\nGDEWMBQGA1UEAwwNcG9uZHJhIHRlc3QgczAgFw0yNjEyMjcxOTEyMTZaGA8yMTI2\nMTIwMzE5MTIxNlowGDEWMBQGA1UEAwwNcG9uZHJhIHRlc3QgczBZMBMGByqGSM49\nAgEGCCqGSM49AwEHA0IABBT2hh7JB75VGn54kvgfh3fT/PPUqDPKnEuCNRS0AcHk\n1whW5pM6OSkX/PAFXnsC0jl3H+XPhtK6W/56keVGIoqjgYcwgYQwHQYDVR0OBBYE\nFGwPbKv2j6EvSfaNJykrA7910E81MB8GA1UdIwQYMBaAFGwPbKv2j6EvSfaNJykr\nA7910E81MA8GA1UdEQQIMAaHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8E\nBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwEwCgYIKoZIzj0EAwIDSAAwRQIhALUu\nVSl2E537WLOEHTLV+MfLbPoFmt8D7ZL3HrwojZZpAiBquvDdgpeYwwv4YASI8wzS\nU/h0wDzXnfF/xfKA0bfRAg==\n-----END CERTIFICATE-----";
    const S_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgHl0YAKO7FI5pE/N8\nVHP5/k8Bh6fYCTjeGb8C1h+zKf2hRANCAAQU9oYeyQe+VRp+eJL4H4d30/zz1Kgz\nypxLgjUUtAHB5NcIVuaTOjkpF/zwBV57AtI5dx/lz4bSulv+epHlRiKK\n-----END PRIVATE KEY-----";

    /// A renewed certificate is shown from the next handshake, through the acceptor the door already has (G1). Its
    /// files rewritten, a look (`Shown::reread`) shows the new one, and a client that trusts only the new one connects;
    /// files that haven't changed are not read again. A key that isn't the certificate's is refused, the one shown
    /// stays, and the files are read again at the next look until they make a pair. `set` would show any pair the same way.
    /// Without an authority nothing is reached by a name the one shown names, so nothing checks a renewal here; `refused`
    /// is set while a pair is refused and cleared once the pair shown is back, and every certificate shown is trusted by
    /// the calls out (`client`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_renewed_certificate_is_shown_without_a_restart() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-tls-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
        let mut at = std::time::SystemTime::now();
        let write = |c: &str, k: &str, when: std::time::SystemTime| -> Result<()> {
            for (p, text) in [(&cert, c), (&key, k)] {
                std::fs::write(p, text)?;
                std::fs::File::options().write(true).open(p)?.set_modified(when)?; // (a change a look sees, however fine the clock)
            }
            Ok(())
        };
        write(A_PEM, A_KEY, at)?;
        let files = (cert.to_string_lossy().into_owned(), key.to_string_lossy().into_owned());
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let now = Now::made(Arc::new(certified(A_PEM.as_bytes(), A_KEY.as_bytes(), "a", "a")?), A_PEM.into(), A_KEY.into(), 0, vec![A_PEM.into()]);
        let trust = Trust::new(rustls::RootCertStore::empty(), provider.clone(), false)?;
        let shown = Arc::new(Shown { now: std::sync::RwLock::new(now), files: Some(files.clone()), read: std::sync::Mutex::new((stamps(&files), crate::clock::now())), refused: Default::default(), trust });
        let calls = || { let now = shown.now.read().unwrap(); (now.pem.clone(), now.changes) }; // (what a node's calls out show)
        let looked_long_ago = || shown.read.lock().unwrap().1 = crate::clock::now().checked_sub(LOOK * 2).expect("a time before"); // (the next handshake looks)
        let refused = || shown.refused.lock().unwrap().is_some();

        let server = ServerConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions()?.with_no_client_auth().with_cert_resolver(shown.clone());
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move { let _ = acceptor.accept(tcp).await; });
            }
        });
        // (does a client that trusts `pem` alone finish a handshake with the door?)
        let trusts = |pem: &'static str| {
            let provider = provider.clone();
            async move {
                let mut roots = rustls::RootCertStore::empty();
                roots.add(CertificateDer::from_pem_slice(pem.as_bytes()).expect("a certificate")).expect("a root");
                let config = rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().expect("versions").with_root_certificates(roots).with_no_client_auth();
                let tcp = TcpStream::connect(addr).await.expect("the door");
                let name = rustls::pki_types::ServerName::try_from("127.0.0.1").expect("a name").to_owned();
                tokio_rustls::TlsConnector::from(Arc::new(config)).connect(name, tcp).await.is_ok()
            }
        };
        assert!(trusts(A_PEM).await && !trusts(B_PEM).await, "the certificate it started with is shown");
        assert!(!shown.reread()?, "files that haven't changed aren't read again");

        at += std::time::Duration::from_secs(2);
        write(B_PEM, B_KEY, at)?;
        looked_long_ago();
        assert!(trusts(B_PEM).await && !trusts(A_PEM).await, "a handshake reads the renewed files and shows them, from that handshake");
        assert_eq!(calls(), (B_PEM.as_bytes().to_vec(), 1), "and the node's calls out show them, made again");

        at += std::time::Duration::from_secs(2);
        write(A_PEM, B_KEY, at)?;
        looked_long_ago();
        assert!(trusts(B_PEM).await, "a key that isn't the certificate's is refused at the handshake, and the one shown stays");
        assert!(refused(), "the refused pair is said to be refused (`certificate`)");
        assert_eq!(calls(), (B_PEM.as_bytes().to_vec(), 1), "for the calls out too");
        let refusal = shown.reread().expect_err("the refused pair is read again at the next look, unchanged (it may be valid by then)");
        assert!(format!("{refusal:#}").contains("is not"), "it says why: {refusal:#}");
        assert_eq!(calls(), (B_PEM.as_bytes().to_vec(), 1), "and the one shown stays");

        // (the pair shown put back, its files written again: no change, and nothing is refused any more)
        tokio::time::sleep(std::time::Duration::from_millis(20)).await; // (past the coarse clock a change time keeps)
        write(B_PEM, B_KEY, at)?;
        looked_long_ago();
        shown.look();
        assert!(!refused(), "the pair shown is back: nothing refused");
        assert_eq!(calls(), (B_PEM.as_bytes().to_vec(), 1), "and no change");

        write(A_PEM, A_KEY, at)?;
        assert!(shown.reread()?, "the pair put right is shown at the next look");
        assert_eq!(calls(), (A_PEM.as_bytes().to_vec(), 2), "for the calls out too");
        let trusted = pem_roots(&shown.now.read().unwrap().trusted);
        assert_eq!(trusted.len(), 2, "both certificates shown are trusted by the calls out, A and B");
        if cfg!(unix) {
            // Written again in the same second with the same lengths (a renewal's second write): the times and lengths
            // are the ones read last, and only the change time, which nobody sets, says so.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await; // (past the coarse clock a change time keeps)
            write(B_PEM, B_KEY, at)?;
            assert!(shown.reread()?, "files written again with the times and lengths they had are read");
            assert_eq!(calls(), (B_PEM.as_bytes().to_vec(), 3), "and shown");
        }
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A renewal the lake's authority did not sign, or that is not valid now (expired, or not yet valid), is refused and the
    /// one shown kept (`show`, with the authority's `Trust` as `load` makes it); a pair the authority signed, valid now, is shown.
    #[test]
    fn a_renewal_the_authority_did_not_sign_or_that_is_not_valid_now_is_refused() -> Result<()> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(CertificateDer::from_pem_slice(CA_PEM.as_bytes())?)?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let trust = Trust::new(roots, provider.clone(), true)?;
        let now = Now::made(Arc::new(certified(C_PEM.as_bytes(), C_KEY.as_bytes(), "c", "c")?), C_PEM.into(), C_KEY.into(), 0, vec![C_PEM.into()]);
        let shown = Shown { now: std::sync::RwLock::new(now), files: None, read: std::sync::Mutex::new((None, crate::clock::now())), refused: Default::default(), trust };
        let state = || { let now = shown.now.read().unwrap(); (now.pem.clone(), now.changes) }; // (what a node's calls out show, and how often it changed)
        for (pem, key, name) in [(D_PEM, D_KEY, "d"), (E_PEM, E_KEY, "e")] {
            let refused = shown.show(pem.as_bytes().to_vec(), key.as_bytes().to_vec(), name, name).expect_err("a pair the authority did not sign, or not valid now");
            assert!(format!("{refused:#}").contains("authority"), "it says why: {refused:#}");
            assert_eq!(state(), (C_PEM.as_bytes().to_vec(), 0), "the one shown stays");
        }
        shown.show(C_PEM.as_bytes().to_vec(), C_KEY.as_bytes().to_vec(), "c", "c")?;
        assert_eq!(state(), (C_PEM.as_bytes().to_vec(), 1), "a pair the authority signed, valid now, is shown");

        // One the authority signed, but dated ahead of this node's clock, is refused as not valid yet (and read again at
        // each look until it is: `reread`).
        let mut later = rustls::RootCertStore::empty();
        later.add(CertificateDer::from_pem_slice(LATER_CA_PEM.as_bytes())?)?;
        let now = Now::made(Arc::new(certified(G_PEM.as_bytes(), G_KEY.as_bytes(), "g", "g")?), G_PEM.into(), G_KEY.into(), 0, vec![G_PEM.into()]);
        let shown = Shown { now: std::sync::RwLock::new(now), files: None, read: std::sync::Mutex::new((None, crate::clock::now())), refused: Default::default(), trust: Trust::new(later, provider, true)? };
        let state = || { let now = shown.now.read().unwrap(); (now.pem.clone(), now.changes) };
        let refused = shown.show(F_PEM.as_bytes().to_vec(), F_KEY.as_bytes().to_vec(), "f", "f").expect_err("a certificate not valid yet");
        assert!(format!("{refused:#}").contains("not valid yet"), "it says why: {refused:#}");

        // Once the other nodes reach it at an address the one shown names, a renewal must name it too, as a server's.
        shown.reached_at("127.0.0.1:8080");
        shown.reached_at("10.1.2.3:8080"); // (one the certificate shown doesn't name: none a renewal must keep)
        shown.reached_at("127.0.0.1:5432/db"); // (the same host again, a database's on the server)
        assert_eq!(shown.trust.names.lock().unwrap().len(), 1, "the names the one shown names, once each");
        let refused = shown.show(H_PEM.as_bytes().to_vec(), H_KEY.as_bytes().to_vec(), "h", "h").expect_err("a renewal for another name");
        assert!(format!("{refused:#}").contains("127.0.0.1, where the other nodes reach this one"), "it says why: {refused:#}");
        let refused = shown.show(I_PEM.as_bytes().to_vec(), I_KEY.as_bytes().to_vec(), "i", "i").expect_err("a client's certificate alone");
        assert!(format!("{refused:#}").contains("a server's certificate"), "it says why: {refused:#}");
        assert_eq!(state(), (G_PEM.as_bytes().to_vec(), 0), "the one shown stays");
        shown.show(G_PEM.as_bytes().to_vec(), G_KEY.as_bytes().to_vec(), "g", "g")?;
        assert_eq!(state(), (G_PEM.as_bytes().to_vec(), 1), "a renewal for the name, signed, valid now, is shown");
        Ok(())
    }

    /// Without an authority, the system's authorities stand in for the other nodes' check (`Trust`): with no name reached
    /// by, a renewal is shown; reached by a name the one shown names, it is shown only when the system signed it for that
    /// name, else refused with the remedy. A certificate that names the node keeps its name though self-signed or expired,
    /// and where the system has no authorities a renewal with a name is refused.
    #[test]
    fn without_an_authority_the_system_stands_in_for_the_other_nodes() -> Result<()> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let system = |pem: &str| -> Result<rustls::RootCertStore> {
            let mut roots = rustls::RootCertStore::empty();
            if !pem.is_empty() {
                roots.add(CertificateDer::from_pem_slice(pem.as_bytes())?)?;
            }
            Ok(roots)
        };
        let shown = |pem: &str, key: &str, roots: rustls::RootCertStore| -> Result<Shown> {
            let now = Now::made(Arc::new(certified(pem.as_bytes(), key.as_bytes(), "x", "x")?), pem.into(), key.into(), 0, vec![pem.into()]);
            Ok(Shown { now: std::sync::RwLock::new(now), files: None, read: std::sync::Mutex::new((None, crate::clock::now())), refused: Default::default(), trust: Trust::new(roots, provider.clone(), false)? })
        };
        let pem_of = |s: &Shown| s.now.read().unwrap().pem.clone();

        let none = shown(C_PEM, C_KEY, system(CA_PEM)?)?;
        none.show(D_PEM.into(), D_KEY.into(), "d", "d")?;
        assert_eq!(pem_of(&none), D_PEM.as_bytes(), "no name reached: a renewal is shown, as nothing needs checking");

        let signed_by_system = shown(C_PEM, C_KEY, system(CA_PEM)?)?;
        signed_by_system.reached_at("127.0.0.1:8080");
        let refused = signed_by_system.show(D_PEM.into(), D_KEY.into(), "d", "d").expect_err("reached by a name, and not signed by the system");
        assert!(format!("{refused:#}").contains("an authority this machine trusts for 127.0.0.1") && format!("{refused:#}").contains("--tls-ca"), "it says why and the remedy: {refused:#}");
        assert_eq!(pem_of(&signed_by_system), C_PEM.as_bytes(), "the one shown stays");
        let refused = signed_by_system.show(S_PEM.into(), S_KEY.into(), "s", "s").expect_err("self-signed, for the name");
        assert!(format!("{refused:#}").contains("trusts"), "a self-signed renewal is refused: {refused:#}");
        signed_by_system.show(C_PEM.into(), C_KEY.into(), "c", "c")?;
        assert_eq!(signed_by_system.now.read().unwrap().changes, 1, "a renewal the system signed for the name is shown");

        let kept = shown(S_PEM, S_KEY, system(CA_PEM)?)?; // (self-signed, names the node: its name is kept)
        kept.reached_at("127.0.0.1:8080");
        assert_eq!(kept.trust.names.lock().unwrap().len(), 1, "a self-signed certificate that names the node keeps its name");
        let expired = shown(E_PEM, E_KEY, system(CA_PEM)?)?;
        expired.reached_at("127.0.0.1:8080");
        assert_eq!(expired.trust.names.lock().unwrap().len(), 1, "one that expired keeps its name too");

        let no_system = shown(C_PEM, C_KEY, system("")?)?; // (a minimal image: no authorities)
        no_system.reached_at("127.0.0.1:8080");
        let refused = no_system.show(C_PEM.into(), C_KEY.into(), "c", "c").expect_err("a name, and no authorities to check it");
        assert!(format!("{refused:#}").contains("has no certificate authorities"), "it says why: {refused:#}");
        Ok(())
    }

    /// The leaf's expiry is read from the DER: a UTCTime (2021) and a GeneralizedTime (2126) alike, the days counted from the
    /// epoch, and bytes cut short or odd give None, never a panic.
    #[test]
    fn a_certificate_says_when_it_ends_and_odd_bytes_say_nothing() -> Result<()> {
        let der = |pem: &str| CertificateDer::from_pem_slice(pem.as_bytes());
        assert_eq!(ends(&der(A_PEM)?), Some(4_950_276_913), "a GeneralizedTime: 2126-11-13 20:55:13");
        assert_eq!(ends(&der(C_PEM)?), Some(4_922_899_200), "a GeneralizedTime at a year's start");
        assert_eq!(ends(&der(S_PEM)?), Some(4_951_998_736), "a self-signed one");
        assert_eq!(ends(&der(E_PEM)?), Some(1_609_459_200), "a UTCTime: 2021-01-01, expired");
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2000, 3, 1), 11_017, "across a leap day");
        let a = der(A_PEM)?;
        assert!((0..a.len()).all(|n| ends(&CertificateDer::from(&a[..n])).is_none()), "a certificate cut short says nothing");
        assert_eq!(ends(&CertificateDer::from(&[0x30, 0x84, 0xff][..])), None, "a length past the bytes");
        assert_eq!(ends(&CertificateDer::from(&[0x30, 0x80][..])), None, "an indefinite length");
        assert_eq!(time_of(b"2612072055ZZ", 0x17), None, "a time not in the Zulu form");
        assert_eq!(time_of(b"991301000000Z", 0x17), None, "a month that isn't one");
        Ok(())
    }

    #[test]
    fn a_client_named_is_taken_only_with_the_servers_key() {
        let key = "0123456789abcdef0123";
        let said = |v: &str| { let mut h = axum::http::HeaderMap::new(); h.insert(CLIENT, v.parse().unwrap()); h };
        assert_eq!(named(&said(&format!("{key} 10.0.0.7")), Some(key)), Some([10, 0, 0, 7].into()), "the lakes server, with its key");
        assert_eq!(named(&said("0123456789abcdef0124 10.0.0.7"), Some(key)), None, "another process here, with a key of its own");
        assert_eq!(named(&said("10.0.0.7"), Some(key)), None, "an address alone");
        assert_eq!(named(&said(&format!("{key} 10.0.0.7")), None), None, "a node no server gave a key (or a connection from another machine)");
        let there = Peer { addr: SocketAddr::from(([10, 0, 0, 2], 9)), tls: true, signed: false, local: false };
        assert_eq!(there.client(&said(&format!("{key} 10.0.0.7"))).to_string(), "10.0.0.2", "another machine's word isn't taken");
    }

    #[test]
    fn a_trusted_proxy_names_its_client_and_no_one_else_does() {
        let lb: std::net::IpAddr = [10, 0, 0, 2].into();
        let ours = ranges("10.0.0.0/24, fd00::/8").unwrap();
        let said = |v: &str| { let mut h = axum::http::HeaderMap::new(); h.insert("x-forwarded-for", v.parse().unwrap()); h };
        let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
        assert_eq!(forwarded(&said("203.0.113.9"), lb, &ours), Some(ip("203.0.113.9")), "the client our load balancer names");
        assert_eq!(forwarded(&said("1.2.3.4, 203.0.113.9, 10.0.0.3"), lb, &ours), Some(ip("203.0.113.9")), "past our own proxies, not the client's own word before it");
        assert_eq!(forwarded(&said("203.0.113.9:5123"), lb, &ours), Some(ip("203.0.113.9")), "with a port");
        assert_eq!(forwarded(&said("203.0.113.9"), ip("192.0.2.1"), &ours), None, "from anyone else, not taken");
        assert_eq!(forwarded(&said("not an address"), lb, &ours), None, "a hop that isn't an address");
        assert_eq!(forwarded(&said("10.0.0.3"), lb, &ours), None, "only our proxies named: the connection's own address");
        assert_eq!(forwarded(&said("203.0.113.9"), ip("::ffff:10.0.0.2"), &ours), Some(ip("203.0.113.9")), "an IPv4 proxy seen over IPv6");
        assert_eq!(forwarded(&said("2001:db8::1"), ip("fd00::5"), &ours), Some(ip("2001:db8::1")), "IPv6 ranges");
        assert_eq!(forwarded(&said("203.0.113.9"), lb, &[]), None, "none trusted by default");
        assert!(ranges("0.0.0.0/0").unwrap().iter().all(|r| within(ip("8.8.8.8"), *r)), "a range of every address");
        for bad in ["10.0.0.0/33", "lb.internal", "10.0.0.0/x"] {
            assert!(ranges(bad).is_err(), "{bad} refused at start");
        }
    }

    #[test]
    fn a_request_is_this_machines_own_only_with_no_proxy_between() {
        let at = |ip: [u8; 4], local| Peer { addr: SocketAddr::from((ip, 9)), tls: false, signed: false, local };
        let with = |k: &'static str| { let mut h = axum::http::HeaderMap::new(); h.insert(k, "203.0.113.9".parse().unwrap()); h };
        let none = axum::http::HeaderMap::new();
        assert!(at([127, 0, 0, 1], true).own(&none), "a node or a shell on this machine");
        assert!(!at([10, 0, 0, 2], false).own(&none), "another machine");
        for k in ["x-forwarded-for", "x-forwarded-proto", "forwarded", "via", "x-real-ip", "x-envoy-external-address", "cf-connecting-ip"] {
            assert!(!at([127, 0, 0, 6], true).own(&with(k)), "a proxy on this host (nginx, Caddy, Istio's sidecar, cloudflared) adds {k}");
        }
        assert!(at([127, 0, 0, 1], true).own(&with("x-request-id")), "a header anyone sends");
    }

    #[test]
    fn a_plain_connection_from_this_machine_may_send_a_password() {
        let local = SocketAddr::from(([127, 0, 0, 1], 9));
        assert!(listening().may_send_password(false, local.ip().is_loopback()));
        assert!(Peer { addr: local, tls: false, signed: false, local: true }.may_send_password());
    }
}

/// Postgres: is a client taken, TLS or not (`dbserver.rs`, before it hands the connection on; its door asks its own
/// `Listening`)?
pub fn pg_allowed(secure: bool, addr: SocketAddr) -> bool { listening().allowed(secure, addr.ip().is_loopback()) }

/// The header `pondra serve --lakes` names its client's address in, on what it passes to a database's
/// node: that node sees only the server, on this machine (`Peer::client`). It reads `<key> <address>`,
/// with the server's key (`lakes_key`), which only the server's process holds, so no other process here can name an address.
pub const CLIENT: &str = "x-pondra-client";

/// The header `pondra serve --lakes` names the scheme and host its client reached it at in, and the
/// database's path (`<key> https://host:port/db/name`), as `CLIENT` names the client (`Peer::origin`).
pub const ORIGIN: &str = "x-pondra-origin";

/// The key of a folder of lakes' server in this process, for its `CLIENT` and `ORIGIN` headers (`lakes_key`): its
/// databases' nodes are in the same process (`dbserver.rs`). Unset: no such server here, and nobody's headers are taken.
static LAKES_KEY: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// The key a folder of lakes' server signs its `CLIENT` and `ORIGIN` headers with: made once, by the server, for the
/// process.
pub fn lakes_key() -> &'static str { LAKES_KEY.get_or_init(|| uuid::Uuid::new_v4().simple().to_string()) }

/// The key the nodes in this process take those headers with (none: no lakes server here).
fn server_key() -> Option<&'static str> { LAKES_KEY.get().map(String::as_str) }

/// The proxies whose word for their clients' addresses is taken (`proxies`).
pub const TRUSTED_PROXIES: &str = "PONDRA_TRUSTED_PROXIES";

/// Postgres's acceptor, for `pgwire::tokio::process_socket`.
pub fn pg() -> Option<tokio_rustls::TlsAcceptor> { tls().map(|t| t.other.clone()) }

/// A connection, plain or TLS.
pub enum Conn {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

/// Take a connection: TLS if it starts a handshake and this node has a certificate. A plain one
/// from another machine is refused here, but for HTTP's, which is answered why (`server::guard`).
pub async fn accept(tcp: TcpStream, door: Door) -> std::io::Result<(Conn, Peer)> {
    let addr = tcp.peer_addr()?;
    let local = addr.ip().is_loopback() || tcp.local_addr().is_ok_and(|l| l.ip() == addr.ip());
    let _ = tcp.set_nodelay(true); // (a small answer goes out at once)
    let mut first = [0u8; 1];
    let Some(t) = tls() else { return Ok((Conn::Plain(tcp), Peer { addr, tls: false, signed: false, local })) };
    let n = tokio::time::timeout(std::time::Duration::from_secs(10), tcp.peek(&mut first)).await.map_err(|_| std::io::ErrorKind::TimedOut)??;
    if n == 0 || first[0] != 22 {
        let peer = Peer { addr, tls: false, signed: false, local };
        if door != Door::Http && !peer.allowed() {
            return Err(std::io::ErrorKind::PermissionDenied.into());
        }
        return Ok((Conn::Plain(tcp), peer));
    }
    let acceptor = match door {
        Door::Http => &t.http,
        Door::Flight => &t.flight,
        Door::Kafka => &t.other,
    };
    let s = tokio::time::timeout(std::time::Duration::from_secs(10), acceptor.accept(tcp)).await.map_err(|_| std::io::ErrorKind::TimedOut)??;
    let signed = t.ca.is_some() && s.get_ref().1.peer_certificates().is_some_and(|c| !c.is_empty()); // (verified in the handshake)
    Ok((Conn::Tls(Box::new(s)), Peer { addr, tls: true, signed, local }))
}

/// A door's connections, handshakes done apart so a slow one holds no other up.
pub struct Doors {
    rx: tokio::sync::mpsc::Receiver<(Conn, Peer)>,
    addr: SocketAddr,
    /// The node whose HTTP door this is (`for_node`): told when it takes a connection (`Drain::took`).
    node: Option<std::sync::Arc<crate::node_state::NodeState>>,
}

impl Doors {
    /// Listen on `addr`: the accept loop on `tasks` (the node's, or the database server's), and each connection's handshake
    /// there as `conn` (a door's connection, `auth::Door`). The socket belongs to the door: it stops when the door is dropped.
    pub async fn bind(addr: &str, door: Door, tasks: &crate::spawns::Tasks, conn: impl crate::spawns::Carry + Copy) -> Result<Doors> {
        let listener = TcpListener::bind(addr).await.with_context(|| format!("listening on {addr}"))?;
        Doors::serve(listener, door, tasks, conn, std::future::pending::<()>()).await
    }

    /// Serve a socket bound already (`pondra serve` and a library's host bind their ports once, for every start of a node:
    /// ADR-077), until `until` is ready or the door is dropped, whichever comes first. A socket the door was given keeps
    /// taking connections for the next start of the node, so the loop must stop at the node's close, not only when the
    /// door is dropped: a Flight connection keeps the door open after its node has closed (tonic's `incoming`).
    pub async fn serve(listener: TcpListener, door: Door, tasks: &crate::spawns::Tasks, conn: impl crate::spawns::Carry + Copy, until: impl std::future::Future<Output = ()> + Send + 'static) -> Result<Doors> {
        let (tx, rx) = tokio::sync::mpsc::channel(256);
        let local = listener.local_addr()?;
        let handshakes = tasks.clone();
        tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            tokio::pin!(until);
            loop {
                // (the stop comes first: a connection that is ready when the node has closed is left in the backlog for the next start, not taken and dropped)
                let tcp = tokio::select! {
                    biased;
                    _ = &mut until => return,
                    _ = tx.closed() => return,
                    r = listener.accept() => match r {
                        Ok((tcp, _)) => tcp,
                        Err(_) => {
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await; // (out of file handles: a moment)
                            continue;
                        }
                    },
                };
                let tx = tx.clone();
                handshakes.spawn_as(conn, async move {
                    if let Ok(c) = accept(tcp, door).await {
                        let _ = tx.send(c).await;
                    }
                });
            }
        });
        Ok(Doors { rx, addr: local, node: None })
    }

    /// The door is this node's: its drain is told when it takes a connection (`Drain::took`).
    pub fn for_node(self, node: std::sync::Arc<crate::node_state::NodeState>) -> Doors { Doors { node: Some(node), ..self } }

    /// The next connection, handshake done.
    pub async fn next(&mut self) -> Option<(Conn, Peer)> { self.rx.recv().await }

    /// As a stream (tonic's `serve_with_incoming`).
    pub fn stream(self) -> impl futures::Stream<Item = std::io::Result<Conn>> + Send {
        futures::stream::unfold(self, |mut d| async move { d.next().await.map(|(c, _)| (Ok(c), d)) })
    }
}

impl axum::serve::Listener for Doors {
    type Io = Conn;
    type Addr = Peer;
    async fn accept(&mut self) -> (Conn, Peer) {
        match self.next().await {
            Some(c) => {
                if let Some(node) = &self.node {
                    node.drain.took();
                }
                c
            }
            None => std::future::pending().await, // (the accept loop ends at its `until`, or when the door is dropped: no more connections)
        }
    }
    fn local_addr(&self) -> std::io::Result<Peer> { Ok(Peer { addr: self.addr, tls: false, signed: false, local: true }) }
}

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, Doors>> for Peer {
    fn connect_info(s: axum::serve::IncomingStream<'_, Doors>) -> Peer { *s.remote_addr() }
}

impl tonic::transport::server::Connected for Conn {
    type ConnectInfo = Peer; // (a request's `extensions().get::<Peer>()`: Flight's)
    fn connect_info(&self) -> Peer { self.peer() }
}

impl Conn {
    pub fn is_tls(&self) -> bool { matches!(self, Conn::Tls(_)) }

    /// Who is at the other end.
    pub fn peer(&self) -> Peer {
        let (tcp, signed) = match self {
            Conn::Plain(s) => (s, false),
            Conn::Tls(s) => (s.get_ref().0, s.get_ref().1.peer_certificates().is_some_and(|c| !c.is_empty()) && tls().is_some_and(|t| t.ca.is_some())),
        };
        let addr = tcp.peer_addr().unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
        let local = addr.ip().is_loopback() || tcp.local_addr().is_ok_and(|l| l.ip() == addr.ip());
        Peer { addr, tls: self.is_tls(), signed, local }
    }
}

impl AsyncRead for Conn {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Cx<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Cx<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_write_vectored(self: Pin<&mut Self>, cx: &mut Cx<'_>, bufs: &[std::io::IoSlice<'_>]) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_write_vectored(cx, bufs),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_write_vectored(cx, bufs),
        }
    }
    fn is_write_vectored(&self) -> bool {
        match self {
            Conn::Plain(s) => s.is_write_vectored(),
            Conn::Tls(s) => s.is_write_vectored(),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Cx<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_flush(cx),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Cx<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}
