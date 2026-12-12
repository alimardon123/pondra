//! OpenTelemetry (OTLP/HTTP, JSON): a node's metrics pushed to the collector its operator names. The same entries `GET /metrics`
//! gives (`node_metrics`), as the standard's `ExportMetricsServiceRequest`. Nothing is sent unless an endpoint is set. The
//! variables are OpenTelemetry's own (`OTEL_*`, the registry's settings section: `SETTINGS` below). The push is a job kind
//! (`jobs.rs`): every node wakes every 10 s and pushes when the export interval has passed since its last push.
use crate::app::App;
use crate::env;
use crate::jobs::{self, On, Wakes};
use crate::lake_state::LakeState;
use crate::node_metrics::{self, Entries, Metric};
use crate::registry;
use crate::settings::{standard, Kind as Shape, Setting, Unset};
use crate::store::Lake;
use percent_encoding::percent_decode_str;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{json, Value};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

/// The variables OpenTelemetry names, which a node reads as the standard does (the registry's settings section).
pub const SETTINGS: &[Setting] = &[
    // The collector's base URL: `/v1/metrics` is added to it (`url`).
    standard("OTEL_EXPORTER_OTLP_ENDPOINT", Shape::Url, Unset::No),
    // The full URL the metrics are sent to, taken as it is (it wins over the base one).
    standard("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", Shape::Url, Unset::No),
    // Headers sent with each push, `k=v,k2=v2`, the values percent-decoded (`headers`).
    standard("OTEL_EXPORTER_OTLP_HEADERS", Shape::Secret, Unset::No),
    // How often a node pushes, in ms.
    standard("OTEL_METRIC_EXPORT_INTERVAL", Shape::Int, Unset::Is("60000")),
    // The service's name in the resource.
    standard("OTEL_SERVICE_NAME", Shape::Text, Unset::Is("pondra")),
    // Resource attributes, `k=v,…`, added to the resource after the node's own.
    standard("OTEL_RESOURCE_ATTRIBUTES", Shape::List, Unset::No),
];

/// The telemetry extension: its settings, its push job and the state the push keeps for each lake.
pub const TELEMETRY: registry::BuiltIn = registry::BuiltIn {
    name: "telemetry",
    requires: &["settings"],
    register: |r| {
        r.section_mut::<crate::settings::Settings>().add(SETTINGS);
        r.section_mut::<jobs::Kinds>().add(&KIND);
        r.section_mut::<crate::lake_state::Registered>().add::<Pushed>();
    },
};

/// The push, every 10 s on every node, readers too (`On::Every`). A run with no endpoint, or before the export interval has
/// passed, returns at once.
pub(crate) const KIND: jobs::Kind = jobs::Kind {
    name: "telemetry",
    wakes: Wakes::Every(Duration::from_secs(10)),
    on: On::Every,
    counted: "telemetry",
    run: |a| Box::pin(push(a)),
    extension: "telemetry",
    backups: false,
    vital: false,
};

/// What the push keeps for its lake (`lake_state.rs`): when it last pushed, and the time its counters began (the first
/// push's), which every cumulative counter's start time is.
pub(crate) struct Pushed {
    last: Mutex<Option<crate::clock::Instant>>,
    began: OnceLock<u64>,
}

impl LakeState for Pushed {
    const NAME: &'static str = "telemetry";
    const ABOUT: &'static str = "when this node last pushed its metrics to an OpenTelemetry collector (OTEL_METRIC_EXPORT_INTERVAL), and when its counters began";
    fn make() -> Self {
        Pushed { last: Mutex::new(None), began: OnceLock::new() }
    }
}

/// Where the metrics go: `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` as it is, else `OTEL_EXPORTER_OTLP_ENDPOINT` with `/v1/metrics`
/// added; None when neither is set, and then nothing is sent.
pub(crate) fn url() -> Option<String> {
    url_of(env::get("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"), env::get("OTEL_EXPORTER_OTLP_ENDPOINT"))
}

fn url_of(metrics: Option<String>, base: Option<String>) -> Option<String> {
    match (metrics, base) {
        (Some(full), _) => Some(full),
        (None, Some(base)) => Some(format!("{}/v1/metrics", base.trim_end_matches('/'))),
        (None, None) => None,
    }
}

/// `k=v,k2=v2` as its pairs, each key and value trimmed; a pair without `=` is skipped.
fn pairs(text: &str) -> Vec<(String, String)> {
    text.split(',').filter_map(|p| p.split_once('=')).map(|(k, v)| (k.trim().to_string(), v.trim().to_string())).filter(|(k, _)| !k.is_empty()).collect()
}

/// `OTEL_EXPORTER_OTLP_HEADERS` as its pairs, the values percent-decoded (`abc%20d` is `abc d`).
fn headers_of(text: &str) -> Vec<(String, String)> {
    pairs(text).into_iter().map(|(k, v)| (k, percent_decode_str(&v).decode_utf8_lossy().into_owned())).collect()
}

fn kv(key: &str, value: String) -> Value {
    json!({"key": key, "value": {"stringValue": value}})
}

/// The OTLP/JSON request for one push (`ExportMetricsServiceRequest`): the resource, and one metric for each entry of the
/// metrics section with a sample now (`node_metrics::samples`, so each entry's cap holds). `start_ns` is the first push's
/// time, `now_ns` this push's, both as the nanoseconds OTLP's JSON writes as strings. The push is the operator's: the one
/// who names the endpoint is given every entry (`node_metrics::sees_process`, an operator's scope), the process's among them.
pub(crate) fn body(lake: &Lake, start_ns: u64, now_ns: u64) -> Value {
    let mut attributes = vec![
        kv("service.name", env::text("OTEL_SERVICE_NAME")),
        kv("service.version", crate::node_state::BUILD.to_string()),
        kv("service.instance.id", lake.node.id.clone()),
        kv("pondra.lake", crate::ddl::lake_name(lake)),
    ];
    attributes.extend(pairs(&env::get("OTEL_RESOURCE_ATTRIBUTES").unwrap_or_default()).into_iter().map(|(k, v)| kv(&k, v)));
    let metrics: Vec<Value> = registry::get().section::<Entries>().all().iter().filter_map(|m| metric(m, lake, start_ns, now_ns)).collect();
    json!({"resourceMetrics": [{
        "resource": {"attributes": attributes},
        "scopeMetrics": [{"scope": {"name": "pondra", "version": crate::node_state::BUILD}, "metrics": metrics}],
    }]})
}

/// One entry as an OTLP metric: a Sum for a counter (cumulative, monotonic), a Gauge for a gauge; None when it has no sample.
fn metric(m: &Metric, lake: &Lake, start_ns: u64, now_ns: u64) -> Option<Value> {
    let points: Vec<Value> = node_metrics::samples(m, lake)
        .into_iter()
        .map(|(labels, v)| {
            let attributes: Vec<Value> = labels.iter().map(|(k, v)| kv(k, v.clone())).collect();
            json!({"attributes": attributes, "startTimeUnixNano": start_ns.to_string(), "timeUnixNano": now_ns.to_string(), "asDouble": v})
        })
        .collect();
    if points.is_empty() {
        return None;
    }
    let (field, data) = match m.kind {
        node_metrics::Kind::Counter => ("sum", json!({"dataPoints": points, "aggregationTemporality": 2, "isMonotonic": true})),
        node_metrics::Kind::Gauge => ("gauge", json!({"dataPoints": points})),
    };
    let mut out = json!({"name": format!("pondra_{}", m.name), "description": m.help});
    out[field] = data;
    Some(out)
}

/// One push, if an endpoint is set and the export interval has passed since the last one: the body POSTed to it as JSON with
/// the headers, through the admin-named service's client (`Policy::ENDPOINT`: the system's certificates and the proxy, never
/// the nodes' token), with one time limit of the interval or 10 s, whichever is less. A response that isn't 2xx fails the run:
/// the runner counts it under `background_failures_total{job="telemetry"}` and backs it off.
async fn push(app: App) -> anyhow::Result<()> {
    let Some(url) = url() else { return Ok(()) };
    let lake = &app.lake;
    let state = lake.state::<Pushed>()?;
    let interval = Duration::from_millis(env::value::<u64>("OTEL_METRIC_EXPORT_INTERVAL"));
    let last = *state.last.lock().unwrap_or_else(|e| e.into_inner());
    if last.is_some_and(|t| t.elapsed() < interval) {
        return Ok(());
    }
    let mut headers = HeaderMap::new();
    for (k, v) in headers_of(&env::get("OTEL_EXPORTER_OTLP_HEADERS").unwrap_or_default()) {
        headers.insert(HeaderName::from_bytes(k.as_bytes())?, HeaderValue::from_str(&v)?);
    }
    let now_ns = crate::clock::wall_us() * 1000;
    let start_ns = *state.began.get_or_init(|| now_ns);
    let payload = serde_json::to_vec(&body(lake, start_ns, now_ns))?;
    let client = lake.node.net.client(crate::net::Policy::ENDPOINT);
    let limit = interval.min(Duration::from_secs(10));
    let answer = crate::net::timeout(client.post(&url).headers(headers).header(reqwest::header::CONTENT_TYPE, "application/json").body(payload), limit).send().await?;
    let status = answer.status();
    if !status.is_success() {
        let text = answer.bytes().await.unwrap_or_default();
        let first = String::from_utf8_lossy(&text[..text.len().min(200)]).into_owned();
        anyhow::bail!("the OpenTelemetry collector answered {status}: {first}");
    }
    *state.last.lock().unwrap_or_else(|e| e.into_inner()) = Some(crate::clock::now());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The metrics endpoint as it is; else the base one with `/v1/metrics` (its trailing `/` trimmed); else none.
    #[test]
    fn the_url_is_the_metrics_endpoint_else_the_base_one_else_none() {
        assert_eq!(url_of(Some("https://c.example/otlp/m".into()), Some("https://base.example".into())).as_deref(), Some("https://c.example/otlp/m"));
        assert_eq!(url_of(None, Some("http://127.0.0.1:4318/".into())).as_deref(), Some("http://127.0.0.1:4318/v1/metrics"));
        assert_eq!(url_of(None, Some("http://127.0.0.1:4318".into())).as_deref(), Some("http://127.0.0.1:4318/v1/metrics"));
        assert_eq!(url_of(None, None), None, "nothing is sent unless an endpoint is set");
    }

    /// Headers are `k=v` pairs with the values percent-decoded; a pair without `=` is skipped.
    #[test]
    fn the_headers_are_decoded_pairs_and_a_pair_without_equals_is_skipped() {
        assert_eq!(headers_of("x-key=abc%20d,bare,x-two=a%2Cb"), vec![("x-key".to_string(), "abc d".to_string()), ("x-two".to_string(), "a,b".to_string())]);
        assert_eq!(pairs("deployment.environment=test, team = core ,bare"), vec![("deployment.environment".to_string(), "test".to_string()), ("team".to_string(), "core".to_string())]);
        assert!(headers_of("").is_empty());
    }

    /// On a test lake the body is the OTLP shape: a Sum for a counter, a Gauge for a gauge, nanos as strings, the resource's
    /// attributes, and each entry's samples within its cap.
    #[tokio::test]
    async fn the_body_has_a_sum_a_gauge_string_nanos_and_capped_samples() {
        let lake = Lake::open(&format!("memory://telemetry-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        crate::metrics::add(&lake.node.metrics.object_writes, 7);
        let b = body(&lake, 1_000, 2_000);
        let resource = &b["resourceMetrics"][0]["resource"]["attributes"];
        assert_eq!(resource[0], kv("service.name", "pondra".into()), "the default name");
        assert_eq!(resource[1]["value"]["stringValue"], crate::node_state::BUILD);
        assert_eq!(resource[2]["key"], "service.instance.id");
        assert_eq!(resource[3]["key"], "pondra.lake");
        let scope = &b["resourceMetrics"][0]["scopeMetrics"][0];
        assert_eq!((scope["scope"]["name"].as_str(), scope["scope"]["version"].as_str()), (Some("pondra"), Some(crate::node_state::BUILD)));
        let metrics = scope["metrics"].as_array().expect("a list of metrics");
        let named = |n: &str| metrics.iter().find(|m| m["name"] == n).unwrap_or_else(|| panic!("{n} is pushed")).clone();
        let writes = named("pondra_object_requests_total");
        assert_eq!((writes["sum"]["aggregationTemporality"].as_u64(), writes["sum"]["isMonotonic"].as_bool()), (Some(2), Some(true)));
        assert!(writes["gauge"].is_null(), "a counter is a Sum");
        let point = &writes["sum"]["dataPoints"][0];
        assert_eq!((point["startTimeUnixNano"].as_str(), point["timeUnixNano"].as_str()), (Some("1000"), Some("2000")), "the nanos are strings");
        assert!(point["asDouble"].as_f64().is_some_and(|v| v >= 7.0), "{point}");
        let depth = named("pondra_queries_running");
        assert!(depth["gauge"]["dataPoints"].is_array() && depth["sum"].is_null(), "a gauge is a Gauge");
        for m in registry::get().section::<Entries>().all() {
            let pushed = metrics.iter().find(|x| x["name"] == format!("pondra_{}", m.name));
            if let Some(pushed) = pushed {
                let kind = if m.kind == node_metrics::Kind::Counter { "sum" } else { "gauge" };
                let points = pushed[kind]["dataPoints"].as_array().map_or(0, |p| p.len());
                assert!(points >= 1 && points <= m.most as usize, "{}: {points} points, {} the most", m.name, m.most);
            }
        }
    }
}
