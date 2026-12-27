//! What the hosts give the floors below (redesign step 5, piece 8g): the platform's implementations, which only a host may
//! name. Every form is a host of this crate's (the program, the library, the page), so each registers them alike here.
//! - The buckets a lake's store opens (`buckets::Buckets`): a machine's folders (`folders.rs`: a lake's, and a lake in
//!   memory's spill folder), the clouds' clients, each request a turn of its bucket's budget (`budget.rs`, C5), with a
//!   secret's settings when its reach names one (`ext::build`); a node's door (`pondra://`, `served.rs`); a branch's base's
//!   share of its bucket's turns; DataFusion's reader of a lake in memory (`bridge.rs`).
//! - The dial a node calls the others with (`calls::Dials`): HTTP between nodes, or a page's (`dial.rs`), and a joined page's
//!   dial to its node (`dial::joined`, with the page's own sign-in).
//! - The process's allocator's counts and purge (`machine::Allocator`): jemalloc's on Linux with glibc (`jemalloc.rs`).
use crate::buckets::{At, Store};
use anyhow::Result;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::ClientConfigKey;
use std::collections::BTreeMap;
use std::sync::Arc;

pub static HOSTED: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "hosted",
    requires: &[],
    register: |r| {
        let b = r.section_mut::<crate::buckets::Buckets>();
        b.open = Some(bucket);
        #[cfg(feature = "doors")] // (a page reads no lake through a node's door: it joins the node instead; and it has no folder)
        {
            b.served = Some(|at| Arc::new(crate::served_store::Served::new(at)) as Store);
            b.folder = Some(crate::folders::folder);
            b.spill = Some(crate::folders::spill);
            b.file_url = Some(crate::folders::file_url);
            b.streamed = Some(streamed);
        }
        b.share = Some(crate::budget::share);
        b.answered = Some(crate::budget::answered);
        b.reader = Some(|s| Arc::new(crate::bridge::Bridge::lakes(s)) as Arc<dyn object_store_df::ObjectStore>);
        r.section_mut::<crate::calls::Dials>().native = Some(crate::dial::native); // (HTTP between nodes, or a page's)
        r.section_mut::<crate::calls::Dials>().joined = Some(crate::dial::joined); // (a joined page's, to its node)
        r.section_mut::<crate::calls::Dials>().who = Some(crate::format::headers); // (who calls: ADR-039)
        #[cfg(all(feature = "doors", target_os = "linux", target_env = "gnu"))]
        {
            let a = r.section_mut::<crate::machine::Allocator>();
            a.thread_net = Some(crate::jemalloc::thread_net);
            a.purge = Some(crate::jemalloc::purge);
            a.stats = Some(crate::jemalloc::stats);
            a.pool = Some(crate::jemalloc::pool);
        }
        let metrics = r.section_mut::<crate::node_metrics::Entries>();
        metrics.add(&TURNS);
        metrics.add(&TURNS_MOST);
        #[cfg(feature = "doors")]
        {
            metrics.add(&CERT_EXPIRES);
            metrics.add(&CERT_REFUSED);
        }
    },
};

/// `buckets::streamed` on a machine: a file a megabyte a call.
#[cfg(feature = "doors")]
fn streamed(got: object_store_df::GetResult) -> crate::buckets::Pieces {
    use futures::{StreamExt, TryStreamExt};
    match got.payload {
        object_store_df::GetResultPayload::File(file, _) => crate::folders::pieces(file, got.range, crate::folders::STEP)
            .map_err(|e| object_store_df::Error::Generic { store: "file", source: Box::new(e) })
            .boxed(),
        _ => got.into_stream(),
    }
}

/// Each bucket's and branch base's turns (`budget::turns`): the process's, as the budget is.
fn turns(most: bool) -> Vec<crate::node_metrics::Sample> {
    let at = |b: &String, l: &String| vec![("bucket", b.clone()), ("lake", l.clone())];
    crate::budget::turns().iter().map(|(b, l, n, m)| (at(b, l), (if most { *m } else { *n }) as f64)).collect()
}

// (`most`: one series per bucket and lake in the process, and a process of many buckets and lakes can have many: 64)
static TURNS: crate::node_metrics::Metric = crate::node_metrics::Metric {
    name: "bucket_turns",
    kind: crate::node_metrics::Kind::Gauge,
    most: 64,
    help: "requests this process may have at once at a bucket (every lake in it shares them), or at another lake in it it reads (a branch's base: a quarter)",
    read: |_| turns(false),
    process: true, // (the process\'s: every lake it serves)
};

static TURNS_MOST: crate::node_metrics::Metric = crate::node_metrics::Metric {
    name: "bucket_turns_most",
    kind: crate::node_metrics::Kind::Gauge,
    most: 64,
    help: "the most requests it had at once there so far",
    read: |_| turns(true),
    process: true, // (the process\'s: every lake it serves)
};

// (the certificate the doors show, `tls.rs`: the doors' only, so these are registered here, not beside the lake's metrics;
// a node without TLS has no sample, so `pondra.metrics` says null for each. Plain gauges: a reader not given the process's
// samples still gets them, as a node's own certificate is its own.)
#[cfg(feature = "doors")]
static CERT_EXPIRES: crate::node_metrics::Metric = crate::node_metrics::Metric {
    name: "tls_certificate_expires_seconds",
    kind: crate::node_metrics::Kind::Gauge,
    most: 1,
    help: "when the certificate the doors show ends, as Unix time; no row without TLS",
    read: |_| crate::tls::certificate().and_then(|c| c.ends).map_or_else(Vec::new, |e| vec![(vec![], e as f64)]),
    process: false,
};

#[cfg(feature = "doors")]
static CERT_REFUSED: crate::node_metrics::Metric = crate::node_metrics::Metric {
    name: "tls_certificate_refused",
    kind: crate::node_metrics::Kind::Gauge,
    most: 1,
    help: "1 while the certificate's files hold a pair that isn't shown (the log says why), else 0; no row without TLS",
    read: |_| crate::tls::certificate().map_or_else(Vec::new, |c| vec![(vec![], f64::from(u8::from(c.refused)))]),
    process: false,
};

/// A lake's whole bucket: with a secret's settings when its reach names one, else as the environment says (`AWS_*`, with
/// `AWS_ENDPOINT` for R2 and MinIO; `GOOGLE_*`; `AZURE_*`).
fn bucket(at: &At, params: Option<&BTreeMap<String, String>>) -> Result<Store> {
    // Idle connections are dropped after 15 s rather than reused: through proxies and NATs that
    // silently forget idle connections, a reused one hung a PUT for the full 30 s timeout on R2.
    let (idle, after) = (ClientConfigKey::PoolIdleTimeout, "15s");
    // Every request to the bucket takes a turn of its budget, retries too (`budget.rs`, C5).
    let turns = || crate::budget::Budget::of(at.root);
    if params.is_none() {
        crate::ext::has_keys(at.root)?;
    }
    let (nobody, region) = (crate::own_keys::none(at.scheme), crate::own_keys::region(at.bucket)); // (`own_keys::look`, as the node started)
    Ok(match (params, at.scheme) {
        #[cfg(all(feature = "doors", any(test, feature = "sim")))]
        (None, "sim") => crate::sim::store::open(at)?, // (the sim's members' one bucket, each through its own faults)
        (Some(_), _) => crate::ext::build(&url::Url::parse(at.root)?, params, crate::ext::For::Lake(crate::net::StoreConnector(Arc::new(turns()))))?,
        (None, "s3") => {
            let b = crate::store::with_kms(crate::own_keys::amazon(), crate::store::sse_kms_from_env()).with_bucket_name(at.bucket).with_allow_http(true).with_config(AmazonS3ConfigKey::Client(idle), after);
            let b = match region { Some(r) => b.with_region(r), None => b };
            let b = if nobody { b.with_skip_signature(true) } else { b };
            Arc::new(b.with_http_connector(turns()).build()?)
        }
        (None, "gs") => Arc::new(if nobody { crate::own_keys::google().with_skip_signature(true) } else { crate::own_keys::google() }.with_bucket_name(at.bucket).with_config(GoogleConfigKey::Client(idle), after).with_http_connector(turns()).build()?),
        (None, _) => Arc::new(if nobody { crate::own_keys::azure().with_skip_signature(true) } else { crate::own_keys::azure() }.with_url(at.root).with_config(AzureConfigKey::Client(idle), after).with_http_connector(turns()).build()?),
    })
}

#[cfg(test)]
mod tests {
    /// Every form registers the platform's stores: a bucket, a branch base's share and DataFusion's reader, and (a node's
    /// forms) a node's door.
    #[test]
    fn the_hosts_give_the_lake_its_buckets() {
        let b = crate::buckets::get();
        assert!(b.open.is_some() && b.share.is_some() && b.reader.is_some());
        assert!(crate::registry::get().section::<crate::calls::Dials>().native.is_some(), "and a node's dial");
        assert!(crate::registry::get().section::<crate::calls::Dials>().joined.is_some(), "and a joined page's");
        assert!(crate::registry::get().section::<crate::calls::Dials>().who.is_some(), "and who calls");
        #[cfg(feature = "doors")]
        assert!(b.served.is_some());
    }
}
