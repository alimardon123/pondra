//! OpenTelemetry (OTLP/HTTP, JSON): a node's metrics pushed to the collector its operator names. The same entries `GET /metrics`
//! gives (`node_metrics`), as the standard's `ExportMetricsServiceRequest`. Nothing is sent unless an endpoint is set. The
//! variables are OpenTelemetry's own (`OTEL_*`, the registry's settings section: `SETTINGS` below). The push is a job kind
//! (`jobs.rs`): every node wakes every 10 s and pushes when the export interval has passed since its last push.
use crate::app::App;
use crate::context::{hex, Traceparent};
use crate::env;
use crate::jobs::{self, On, Wakes};
use crate::lake_state::LakeState;
use crate::node_metrics::{self, Entries, Metric};
use crate::registry;
use crate::settings::{standard, Kind as Shape, Setting, Topic, Unset};
use crate::store::Lake;
use percent_encoding::percent_decode_str;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{json, Value};
use futures::StreamExt;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// The variables OpenTelemetry names, which a node reads as the standard does (the registry's settings section).
pub const SETTINGS: &[Setting] = &[
    // The collector's base URL: `/v1/metrics` is added to it (`url`).
    standard("OTEL_EXPORTER_OTLP_ENDPOINT", Shape::Url, Unset::No)
        .on(Topic::Telemetry, r#"the collector's base URL. The node posts its metrics to `/v1/metrics` under it"#),
    // The full URL the metrics are sent to, taken as it is (it wins over the base one).
    standard("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", Shape::Url, Unset::No)
        .on(Topic::Telemetry, r#"the full URL the metrics are posted to, taken as it is. It wins over the base URL"#),
    // Headers sent with each push, `k=v,k2=v2`, the values percent-decoded (`headers`).
    standard("OTEL_EXPORTER_OTLP_HEADERS", Shape::Secret, Unset::No)
        .on(Topic::Telemetry, r#"headers sent with each push, as `k=v,k2=v2`. Each value is percent-decoded, so `abc%20d` is `abc d`. A push follows a redirect only on its endpoint's own scheme, host and port, so these headers never reach another host"#),
    // How often a node pushes, in ms.
    standard("OTEL_METRIC_EXPORT_INTERVAL", Shape::Int, Unset::Is("60000"))
        .on(Topic::Telemetry, r#"how often a node pushes, in milliseconds"#),
    // How long a push may take, in ms.
    standard("OTEL_EXPORTER_OTLP_TIMEOUT", Shape::Int, Unset::Is("10000"))
        .on(Topic::Telemetry, r#"how long a push may take, in milliseconds"#),
    // The wire protocol: a node sends `http/json` only, and a push with any other fails, saying so (`protocol`).
    standard("OTEL_EXPORTER_OTLP_PROTOCOL", Shape::Text, Unset::Is("http/json"))
        .on(Topic::Telemetry, r#"the protocol: the metrics' and the spans' own win over the general one. A node sends `http/json` only: any other (an SDK's default `http/protobuf`, or `grpc`) fails each metrics push, or for the spans sends none, saying so once in the node's log; the message names the variable"#),
    // The metrics' own protocol (it wins over the one above).
    standard("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", Shape::Text, Unset::No)
        .on(Topic::Telemetry, r#"the protocol: the metrics' and the spans' own win over the general one. A node sends `http/json` only: any other (an SDK's default `http/protobuf`, or `grpc`) fails each metrics push, or for the spans sends none, saying so once in the node's log; the message names the variable"#)
        .says_default(r#"`http/json`"#),
    // The spans' own protocol (it wins over the general one), the same `http/json` only.
    standard("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", Shape::Text, Unset::No)
        .on(Topic::Telemetry, r#"the protocol: the metrics' and the spans' own win over the general one. A node sends `http/json` only: any other (an SDK's default `http/protobuf`, or `grpc`) fails each metrics push, or for the spans sends none, saying so once in the node's log; the message names the variable"#)
        .says_default(r#"`http/json`"#),
    // `true` sends nothing, whatever else is set.
    standard("OTEL_SDK_DISABLED", Shape::Bool, Unset::Is("false"))
        .on(Topic::Telemetry, r#"`true` sends nothing, whatever else is set"#),
    // The service's name in the resource.
    standard("OTEL_SERVICE_NAME", Shape::Text, Unset::Is("pondra"))
        .on(Topic::Telemetry, r#"the service's name in the resource"#),
    // Resource attributes, `k=v,…`, added to the resource after the node's own.
    standard("OTEL_RESOURCE_ATTRIBUTES", Shape::List, Unset::No)
        .on(Topic::Telemetry, r#"more resource attributes, as `k=v,k2=v2`"#),
    // The full URL the spans are sent to, taken as it is (it wins over the base one: `OTEL_EXPORTER_OTLP_ENDPOINT` + `/v1/traces`).
    standard("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", Shape::Url, Unset::No)
        .on(Topic::Telemetry, r#"the full URL the spans are posted to, taken as it is. It wins over the base URL, under which the spans go to `/v1/traces`"#),
    // How many finished spans may wait to be sent; one more is dropped and counted (`pondra_spans_dropped_total`).
    standard("OTEL_BSP_MAX_QUEUE_SIZE", Shape::Int, Unset::Is("2048"))
        .on(Topic::Telemetry, r#"how many finished spans may wait to be sent. One more is dropped and counted"#),
    // How many queued spans make a batch: once that many wait, the push runs at once, not at its next 10 s.
    standard("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", Shape::Int, Unset::Is("512"))
        .on(Topic::Telemetry, r#"the most spans one POST carries; once this many wait, they are sent at once, not at the next 10-second look"#),
    // Which traces are kept: `always_on`, `always_off`, `traceidratio`, or one of these `parentbased_` ones, which follow the
    // caller's sampling flag where there is a caller (`Sampler::of`). Anything else is `parentbased_always_on`.
    standard("OTEL_TRACES_SAMPLER", Shape::Text, Unset::Is("parentbased_always_on"))
        .on(Topic::Telemetry, r#"which traces are kept: `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off` or `parentbased_traceidratio`. Any other name is the default"#),
    // The share of traces the ratio samplers keep, from 0 to 1.
    standard("OTEL_TRACES_SAMPLER_ARG", Shape::Float, Unset::Is("1.0"))
        .on(Topic::Telemetry, r#"the share of traces the ratio samplers keep, from 0 to 1"#),
];

/// The telemetry extension: its settings, its push job and the state the push keeps for each lake.
pub const TELEMETRY: registry::BuiltIn = registry::BuiltIn {
    name: "telemetry",
    requires: &["settings"],
    register: |r| {
        r.section_mut::<crate::settings::Settings>().add(SETTINGS);
        r.section_mut::<jobs::Kinds>().add(&KIND);
        r.section_mut::<crate::lake_state::Registered>().add::<Pushed>();
        r.section_mut::<Entries>().add(&SPANS_DROPPED);
        r.section_mut::<SpanKinds>().add(&STATEMENT_SPAN);
        r.section_mut::<SpanKinds>().add(&JOB_SPAN);
        r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "span_kinds", columns: &[("span", crate::lists::Cell::Text), ("kind", crate::lists::Cell::Text), ("made_for", crate::lists::Cell::Text), ("attributes", crate::lists::Cell::Text)], rows: crate::lists::Rows::Built(span_rows) });
    },
};

/// A kind of span this build makes (`pondra.span_kinds`, and the table of spans on the observability page written from
/// it): its name, its OTLP kind, what it is made for and its attributes, as the page says them.
pub(crate) struct SpanKind { pub span: &'static str, pub kind: &'static str, pub made_for: &'static str, pub attributes: &'static str }

/// The registry's section of span kinds: the core's (a statement's, a job run's) and each extension's (`ai`'s model calls).
#[derive(Default)]
pub(crate) struct SpanKinds(Vec<&'static SpanKind>);
impl crate::registry::Section for SpanKinds { const NAME: &'static str = "span kinds"; }
impl SpanKinds { pub(crate) fn add(&mut self, k: &'static SpanKind) { self.0.push(k); } }

/// A statement's span (`statement_ended`), as the observability page's table says it.
const STATEMENT_SPAN: SpanKind = SpanKind {
    span: "the letters its statement starts with, upper case (`SELECT`, `INSERT`; `STATEMENT` when it starts with none)",
    kind: "server",
    made_for: "each statement a door was sent. A statement inside another (a procedure's, a script's) has none of its own",
    attributes: "`db.system.name` (`pondra`), `db.namespace` (the lake's name), `db.operation.name`, `pondra.door` (the door it came in by, as the audit log names it), `pondra.outcome` (`ok`, `failed`, `refused` or `stopped`), `db.response.returned_rows` when the statement says how many, and on a failure `db.response.status_code` and `error.type`, both the SQLSTATE",
};

/// A job run's span (`job_ended`), as the observability page's table says it.
const JOB_SPAN: SpanKind = SpanKind {
    span: "`pondra.job` followed by the job's kind",
    kind: "internal",
    made_for: "each background job's run that failed or took 10 ms or more, but the telemetry push's own. A run that finds nothing to do takes far less, and an idle node makes about ten a second",
    attributes: "`pondra.job` (the kind)",
};

/// `pondra.span_kinds`: every span kind the registry's section gives.
fn span_rows(r: &crate::registry::Registry) -> Vec<Value> {
    r.section::<SpanKinds>().0.iter().map(|k| json!({"span": k.span, "kind": k.kind, "made_for": k.made_for, "attributes": k.attributes})).collect()
}

/// The push, every 10 s on every node, readers too (`On::Every`). A run with no endpoint, or before the export interval has
/// passed, returns at once.
pub(crate) const KIND: jobs::Kind = jobs::Kind {
    name: "telemetry",
    wakes: Wakes::Every(Duration::from_secs(10)),
    on: On::Every,
    counted: "telemetry",
    run: |a| Box::pin(push(a)),
    extension: "telemetry",
    backups: true, // (a backup is when an operator watches, and a push writes nothing to the lake)
    vital: false,
    looks_at: &[],
};

/// What the push keeps for its lake (`lake_state.rs`): when it last pushed, and when its counters began (the node's start,
/// `NodeState::began_wall_us`, read once so that every push gives a counter the same start time: a collector takes a
/// new one for a reset). Per lake, never per process: a folder of lakes runs each database as a node of its own
/// (`dbserver.rs`), each pushing as its own instance with a queue of its own, as each OpenTelemetry SDK has its own batch
/// processor; so the process's entries (`Metric::process`) come once for each database, under its `pondra.lake` (12-14
/// audit L11; one exporter for the whole process would be a process static, which per_node_check refuses).
pub(crate) struct Pushed {
    last: Mutex<Option<crate::clock::Instant>>,
    began: OnceLock<u64>,
    traces: Option<Arc<Tracing>>, // (made only when a traces endpoint is set: with none, a statement pays nothing for tracing)
}

impl LakeState for Pushed {
    const NAME: &'static str = "telemetry";
    const ABOUT: &'static str = "when this node last pushed its metrics to an OpenTelemetry collector (OTEL_METRIC_EXPORT_INTERVAL), and when its counters began; the spans it has not yet sent";
    fn make() -> Self {
        // (the traces' protocol is checked once, here: a refused one makes no traces, said in one line, so no span is made,
        // queued and dropped, and the push doesn't fail every run for it)
        let url = traces_of(env::flag("OTEL_SDK_DISABLED"), env::get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"), env::get("OTEL_EXPORTER_OTLP_ENDPOINT"));
        let url = url.filter(|_| match protocol("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL") {
            Ok(()) => true,
            Err(refused) => {
                eprintln!("no spans are sent: {refused:#}");
                false
            }
        });
        let traces = url.map(|url| {
            Arc::new(Tracing::new(url, env::value::<usize>("OTEL_BSP_MAX_QUEUE_SIZE"), env::value::<usize>("OTEL_BSP_MAX_EXPORT_BATCH_SIZE"), Sampler::of(&env::text("OTEL_TRACES_SAMPLER"), env::value::<f64>("OTEL_TRACES_SAMPLER_ARG"))))
        });
        Pushed { last: Mutex::new(None), began: OnceLock::new(), traces }
    }
}

/// The spans a node keeps for the traces endpoint (`Pushed::traces`): the finished ones not yet sent, at most `most` of them,
/// with the sampler that decides which traces a statement or a job run joins.
pub(crate) struct Tracing {
    queue: Mutex<VecDeque<Value>>,
    most: usize,
    batch: usize, // (that many waiting: the push is asked to run now, `queue`; and at most that many a POST, `push`)
    dropped: AtomicU64,
    sampler: Sampler,
    url: String, // (where the spans are sent: `traces_url_of`)
}

impl Tracing {
    fn new(url: String, most: usize, batch: usize, sampler: Sampler) -> Tracing {
        Tracing { queue: Mutex::new(VecDeque::new()), most, batch: batch.max(1), dropped: AtomicU64::new(0), sampler, url }
    }

    /// Queues a finished span. Past `most` it is dropped and counted; this never waits. True when it made the queue a batch
    /// long (`batch`): then the push is asked to run now (`queue`), so a burst is sent as it comes, not dropped.
    fn queued(&self, span: Value) -> bool {
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        match queue.len() < self.most {
            true => {
                queue.push_back(span);
                queue.len() == self.batch
            }
            false => {
                self.dropped.fetch_add(1, Relaxed);
                false
            }
        }
    }
}

/// OpenTelemetry's samplers, as `OTEL_TRACES_SAMPLER` names them.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Sampler {
    AlwaysOn,
    AlwaysOff,
    Ratio(f64),
    ParentOn,
    ParentOff,
    ParentRatio(f64),
}

impl Sampler {
    /// The sampler `name` (`OTEL_TRACES_SAMPLER`) is, with `arg` (`OTEL_TRACES_SAMPLER_ARG`) as its ratio; anything else is the
    /// default, `parentbased_always_on`.
    pub(crate) fn of(name: &str, arg: f64) -> Sampler {
        match name {
            "always_on" => Sampler::AlwaysOn,
            "always_off" => Sampler::AlwaysOff,
            "traceidratio" => Sampler::Ratio(arg),
            "parentbased_always_off" => Sampler::ParentOff,
            "parentbased_traceidratio" => Sampler::ParentRatio(arg),
            _ => Sampler::ParentOn,
        }
    }

    /// Whether a trace with `parent` (the caller's traceparent, if it sent one) and id `trace` is kept. A parent-based sampler
    /// follows the parent's flag where there is a parent; with none, it is its root sampler (always on or off, or the ratio).
    pub(crate) fn keeps(&self, parent: Option<&Traceparent>, trace: &[u8; 16]) -> bool {
        match *self {
            Sampler::AlwaysOn => true,
            Sampler::AlwaysOff => false,
            Sampler::Ratio(r) => ratio_keeps(r, trace),
            Sampler::ParentOn => parent.is_none_or(|p| p.sampled),
            Sampler::ParentOff => parent.is_some_and(|p| p.sampled),
            Sampler::ParentRatio(r) => parent.map_or_else(|| ratio_keeps(r, trace), |p| p.sampled),
        }
    }
}

/// Whether the trace `trace` is in the share `ratio` (0 to 1) of traces: by its last eight bytes, as the standard reads them.
fn ratio_keeps(ratio: f64, trace: &[u8; 16]) -> bool {
    let id = u64::from_be_bytes(trace[8..16].try_into().unwrap_or([0; 8])) >> 1;
    (id as f64) < ratio.clamp(0.0, 1.0) * (1u64 << 63) as f64
}

/// Where the metrics go: `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` as it is, else `OTEL_EXPORTER_OTLP_ENDPOINT` with `/v1/metrics`
/// added; None when neither is set, and then nothing is sent.
pub(crate) fn url() -> Option<String> {
    if env::flag("OTEL_SDK_DISABLED") {
        return None;
    }
    url_of(env::get("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"), env::get("OTEL_EXPORTER_OTLP_ENDPOINT"))
}

/// The protocol a signal is sent with: its own variable `own` (`OTEL_EXPORTER_OTLP_METRICS_PROTOCOL` or
/// `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL`) if set, else the general one. Refused unless it is `http/json`: an SDK's default is
/// `http/protobuf`, and an operator who sets `grpc` would otherwise get JSON POSTed to a gRPC port.
fn protocol(own: &str) -> anyhow::Result<()> {
    match env::get(own) {
        Some(set) => protocol_of(own, Some(set.as_str())),
        None => protocol_of("OTEL_EXPORTER_OTLP_PROTOCOL", env::get("OTEL_EXPORTER_OTLP_PROTOCOL").as_deref()),
    }
}

/// `set`, the value of the variable `name`, must be `http/json` or unset; anything else fails, naming the variable and the value.
fn protocol_of(name: &str, set: Option<&str>) -> anyhow::Result<()> {
    match set.map(str::trim) {
        None | Some("http/json") => Ok(()),
        Some(other) => anyhow::bail!("this node sends http/json only, and {name} is {other}: set it to http/json, or unset it"),
    }
}

fn url_of(metrics: Option<String>, base: Option<String>) -> Option<String> {
    endpoint_of(metrics, base, "/v1/metrics")
}

/// Where the spans go, as `url` says for the metrics: `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` as it is, else the base one with
/// `/v1/traces`; None when neither is set.
fn traces_url_of(traces: Option<String>, base: Option<String>) -> Option<String> {
    endpoint_of(traces, base, "/v1/traces")
}

/// `traces_url_of`, but None when `disabled` (`OTEL_SDK_DISABLED`): then no span is made, queued or sent (`Pushed::make`).
fn traces_of(disabled: bool, traces: Option<String>, base: Option<String>) -> Option<String> {
    if disabled { None } else { traces_url_of(traces, base) }
}

fn endpoint_of(full: Option<String>, base: Option<String>, path: &str) -> Option<String> {
    match (full, base) {
        (Some(full), _) => Some(full),
        (None, Some(base)) => Some(format!("{}{path}", base.trim_end_matches('/'))),
        (None, None) => None,
    }
}

/// `k=v,k2=v2` as its pairs, each key and value trimmed; a pair without `=` is skipped.
fn pairs(text: &str) -> Vec<(String, String)> {
    text.split(',').filter_map(|p| p.split_once('=')).map(|(k, v)| (k.trim().to_string(), v.trim().to_string())).filter(|(k, _)| !k.is_empty()).collect()
}

/// `OTEL_EXPORTER_OTLP_HEADERS` or `OTEL_RESOURCE_ATTRIBUTES` as its pairs, the values percent-decoded (`abc%20d` is
/// `abc d`), as the standard reads both.
fn decoded(text: &str) -> Vec<(String, String)> {
    pairs(text).into_iter().map(|(k, v)| (k, percent_decode_str(&v).decode_utf8_lossy().into_owned())).collect()
}

pub(crate) fn kv(key: &str, value: String) -> Value {
    json!({"key": key, "value": {"stringValue": value}})
}

/// The OTLP/JSON request for one push (`ExportMetricsServiceRequest`): the resource, and one metric for each entry of the
/// metrics section with a sample now (`node_metrics::samples`, so each entry's cap holds). `start_ns` is when the
/// counters began, `now_ns` this push's time, both as the nanoseconds OTLP's JSON writes as strings. The push is the
/// operator's: the one who names the endpoint is given every entry (`node_metrics::sees_process`, an operator's scope), the
/// process's among them.
pub(crate) fn body(lake: &Lake, start_ns: u64, now_ns: u64) -> Value {
    attributes_and(lake, decoded(&env::get("OTEL_RESOURCE_ATTRIBUTES").unwrap_or_default()), start_ns, now_ns)
}

/// `body` with the attributes `OTEL_RESOURCE_ATTRIBUTES` gives (`resource`).
fn attributes_and(lake: &Lake, extra: Vec<(String, String)>, start_ns: u64, now_ns: u64) -> Value {
    let metrics: Vec<Value> = registry::get().section::<Entries>().all().iter().filter_map(|m| metric(m, lake, start_ns, now_ns)).collect();
    json!({"resourceMetrics": [{
        "resource": resource(lake, extra),
        "scopeMetrics": [{"scope": {"name": "pondra", "version": crate::node_state::BUILD}, "metrics": metrics}],
    }]})
}

/// The resource a push names, for its metrics and its spans alike: the service's name is `OTEL_SERVICE_NAME`'s, else theirs
/// (`extra`'s), else `pondra`, as the standard has it; the node's own three keys win over theirs; each key is given once.
fn resource(lake: &Lake, extra: Vec<(String, String)>) -> Value {
    let service = env::get("OTEL_SERVICE_NAME")
        .or_else(|| extra.iter().find(|(k, _)| k == "service.name").map(|(_, v)| v.clone()))
        .unwrap_or_else(|| env::text("OTEL_SERVICE_NAME"));
    let own = [
        ("service.name", service),
        ("service.version", crate::node_state::BUILD.to_string()),
        ("service.instance.id", lake.node.id.clone()),
        ("pondra.lake", crate::ddl::lake_name(lake)),
    ];
    let mut attributes: Vec<Value> = own.iter().map(|(k, v)| kv(k, v.clone())).collect();
    let mut seen: std::collections::HashSet<String> = own.iter().map(|(k, _)| k.to_string()).collect();
    attributes.extend(extra.into_iter().filter(|(k, _)| seen.insert(k.clone())).map(|(k, v)| kv(&k, v)));
    json!({"attributes": attributes})
}

/// One entry as an OTLP metric: a Sum for a counter (cumulative, monotonic), a Gauge for a gauge; None when it has no sample.
fn metric(m: &Metric, lake: &Lake, start_ns: u64, now_ns: u64) -> Option<Value> {
    let points: Vec<Value> = node_metrics::samples(m, lake)
        .into_iter()
        .map(|(labels, v)| {
            let attributes: Vec<Value> = labels.iter().map(|(k, v)| kv(k, v.clone())).collect();
            let mut point = json!({"attributes": attributes, "timeUnixNano": now_ns.to_string(), "asDouble": v});
            if m.kind == node_metrics::Kind::Counter {
                point["startTimeUnixNano"] = json!(start_ns.to_string()); // (a cumulative sum's start; a gauge has none)
            }
            point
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

/// One run: the queued spans sent to the traces endpoint, every run (`Tracing`: a failed send drops them, counted), and the
/// metrics pushed to the metrics endpoint if one is set and the export interval has passed since the last push. Each POST
/// goes with the headers, through the admin-named service's client (`Policy::ENDPOINT`: the system's certificates and the
/// proxy, never the nodes' token), within `OTEL_EXPORTER_OTLP_TIMEOUT`. The metrics' protocol other than `http/json` (the
/// traces' is checked once, `Pushed::make`), or a response that isn't 2xx, fails the run: the runner counts it under `background_failures_total{job="telemetry"}` and backs it off.
async fn push(app: App) -> anyhow::Result<()> {
    let lake = &app.lake;
    let state = lake.state::<Pushed>()?;
    let interval = Duration::from_millis(env::value::<u64>("OTEL_METRIC_EXPORT_INTERVAL"));
    let mut sent = Ok(());
    if let Some(tracing) = state.traces.as_ref() {
        let spans: Vec<Value> = std::mem::take(&mut *tracing.queue.lock().unwrap_or_else(|e| e.into_inner())).into_iter().collect();
        // (at most `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` spans a POST; after a failed one the rest are dropped too, counted)
        for batch in spans.chunks(tracing.batch) {
            if sent.is_ok() {
                sent = post(lake, &tracing.url, traces_body(lake, batch.to_vec())).await;
            }
            if sent.is_err() {
                tracing.dropped.fetch_add(batch.len() as u64, Relaxed);
            }
        }
    }
    let metrics = push_metrics(lake, &state, interval).await;
    sent.and(metrics)
}

/// The metrics pushed, if an endpoint is set and the export interval has passed since the last push (`push`).
async fn push_metrics(lake: &Lake, state: &Pushed, interval: Duration) -> anyhow::Result<()> {
    let Some(url) = url() else { return Ok(()) };
    let last = *state.last.lock().unwrap_or_else(|e| e.into_inner());
    if last.is_some_and(|t| t.elapsed() < interval) {
        return Ok(());
    }
    protocol("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL")?;
    let now_ns = crate::clock::wall_us() * 1000;
    let start_ns = *state.began.get_or_init(|| lake.node.began_wall_us() * 1000);
    post(lake, &url, body(lake, start_ns, now_ns)).await?;
    *state.last.lock().unwrap_or_else(|e| e.into_inner()) = Some(crate::clock::now());
    Ok(())
}

/// `payload` POSTed to `url` as JSON, with the `OTEL_EXPORTER_OTLP_HEADERS` (`push`), within `OTEL_EXPORTER_OTLP_TIMEOUT`.
/// Not 2xx is an error.
async fn post(lake: &Lake, url: &str, payload: Value) -> anyhow::Result<()> {
    let mut headers = HeaderMap::new();
    for (k, v) in decoded(&env::get("OTEL_EXPORTER_OTLP_HEADERS").unwrap_or_default()) {
        headers.insert(HeaderName::from_bytes(k.as_bytes())?, HeaderValue::from_str(&v)?);
    }
    let client = lake.node.net.client(crate::net::Policy::Endpoint { origin_only: true }); // (its headers carry the backend's key: a redirect elsewhere is not followed, 12-14 audit L9)
    let limit = Duration::from_millis(env::value::<u64>("OTEL_EXPORTER_OTLP_TIMEOUT").max(1));
    let request = client.post(url).headers(headers).header(reqwest::header::CONTENT_TYPE, "application/json").body(serde_json::to_vec(&payload)?);
    let answer = crate::fetch::send(crate::net::timeout(request, limit)).await?;
    let status = answer.status();
    if !status.is_success() {
        // (the first chunk alone, so an endpoint that answers a long body can't make the node hold it)
        let text = answer.bytes_stream().next().await.and_then(Result::ok).unwrap_or_default();
        let first = String::from_utf8_lossy(&text[..text.len().min(200)]).into_owned();
        anyhow::bail!("the OpenTelemetry collector answered {status}: {first}");
    }
    Ok(())
}

/// The OTLP/JSON request for the queued spans (`ExportTraceServiceRequest`): the same resource as the metrics', one scope, the
/// spans.
fn traces_body(lake: &Lake, spans: Vec<Value>) -> Value {
    let extra = decoded(&env::get("OTEL_RESOURCE_ATTRIBUTES").unwrap_or_default());
    json!({"resourceSpans": [{
        "resource": resource(lake, extra),
        "scopeSpans": [{"scope": {"name": "pondra", "version": crate::node_state::BUILD}, "spans": spans}],
    }]})
}

/// A span's ids and start, begun when its statement or job run starts (`begin`, `begin_root`): what `statement_ended` and
/// `job_ended` finish it with. Its trace is the caller's (`parent`'s), or a new one.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Begun {
    pub trace: [u8; 16],
    pub span: [u8; 8],
    pub parent: Option<[u8; 8]>,
    pub start_ns: u64,
}

/// A statement's span begins, if tracing is on and its trace is sampled: it joins the caller's trace, else begins one. The
/// caller's traceparent is the door's own (`context::traceparent`, a header), else the one `sql` names in a sqlcommenter
/// comment at its end (`Traceparent::commented`: the Postgres port's way to take one). None when no traces endpoint is set
/// (then nothing is done beyond one state lookup) or the sampler drops it.
pub(crate) fn begin(lake: &Lake, sql: &str) -> Option<Begun> {
    let pushed = lake.state::<Pushed>().ok()?;
    let tracing = pushed.traces.as_ref()?; // (the caller's traceparent looked for only when tracing is on)
    begin_with(tracing, crate::context::traceparent().or_else(|| Traceparent::commented(sql)))
}

/// A job run's span begins: a trace of its own, never a caller's (`begin`, for a run no statement asked for).
pub(crate) fn begin_root(lake: &Lake) -> Option<Begun> {
    let pushed = lake.state::<Pushed>().ok()?;
    begin_with(pushed.traces.as_ref()?, None)
}

/// A span begun on the lake's traces (`begin`, `begin_root`): None when the sampler drops the trace.
fn begin_with(tracing: &Tracing, caller: Option<Traceparent>) -> Option<Begun> {
    let trace = match caller {
        Some(c) => c.trace,
        None => random::<16>()?,
    };
    if !tracing.sampler.keeps(caller.as_ref(), &trace) {
        return None;
    }
    Some(Begun { trace, span: random::<8>()?, parent: caller.map(|c| c.span), start_ns: crate::clock::wall_us() * 1000 })
}

/// A v4 UUID's bytes that have no fixed bit: byte 6 holds its version and byte 8 its variant, which would put every id the
/// ratio samplers read in one quarter of the range (L1's review of #1720).
const UUID_RANDOM: [usize; 14] = [0, 1, 2, 3, 4, 5, 7, 9, 10, 11, 12, 13, 14, 15];

/// `N` random bytes, never all zero (a trace or span id is not): every bit random, taken from v4 UUIDs' random bytes alone
/// (`UUID_RANDOM`). (The engine floor reaches no platform module, so not `crypto::random`.) Always Some: the Option is the
/// caller's way to make no span.
fn random<const N: usize>() -> Option<[u8; N]> {
    loop {
        let mut out = [0u8; N];
        for chunk in out.chunks_mut(UUID_RANDOM.len()) {
            let bytes = uuid::Uuid::new_v4().into_bytes();
            for (o, &i) in chunk.iter_mut().zip(UUID_RANDOM.iter()) {
                *o = bytes[i];
            }
        }
        if out.iter().any(|b| *b != 0) {
            return Some(out);
        }
    }
}

/// How a statement ended, for its span (`statement_ended`).
pub(crate) struct Ended<'a> {
    pub door: &'a str,
    pub outcome: &'a str, // ok, failed, refused or stopped
    pub code: Option<&'a str>, // the SQLSTATE of a failure
    pub rows: Option<u64>,
    pub took: Duration,
}

/// A statement's span, finished and queued (`Tracing::queued`): a SERVER span named by its first word (`span_name`). Its
/// text and an error's message are never sent (either may hold data: the database conventions leave the text opt-in).
pub(crate) fn statement_ended(lake: &Lake, begun: Begun, sql: &str, ended: Ended) {
    let word = span_name(sql);
    let mut attributes = vec![
        kv("db.system.name", "pondra".into()),
        kv("db.namespace", crate::ddl::lake_name(lake)),
        kv("db.operation.name", word.clone()),
        kv("pondra.door", ended.door.to_string()),
        kv("pondra.outcome", ended.outcome.to_string()),
    ];
    if let Some(rows) = ended.rows {
        attributes.push(kv_int("db.response.returned_rows", rows));
    }
    if let Some(code) = ended.code {
        attributes.push(kv("db.response.status_code", code.to_string()));
        attributes.push(kv("error.type", code.to_string()));
    }
    let span = span(&begun, &word, 2, ended.took, attributes, ended.outcome != "ok");
    queue(lake, span);
}

/// A job run's span, finished and queued: an INTERNAL span named `pondra.job <kind>`, its status an error when it failed.
/// Only a run that failed or took `JOB_SPAN_LEAST` or more: a job's run that finds nothing to do takes well under a
/// millisecond, and an idle node runs ten of them a second, which would bury the runs that did work.
pub(crate) fn job_ended(lake: &Lake, begun: Begun, kind: &str, failed: bool, took: Duration) {
    if !failed && took < JOB_SPAN_LEAST {
        return;
    }
    let attributes = vec![kv("pondra.job", kind.to_string())];
    queue(lake, span(&begun, &format!("pondra.job {kind}"), 1, took, attributes, failed));
}

/// `span` queued on the lake's traces (`Tracing::queued`); nothing when the lake has none.
fn queue(lake: &Lake, span: Value) {
    let Ok(pushed) = lake.state::<Pushed>() else { return };
    if pushed.traces.as_ref().is_some_and(|t| t.queued(span)) {
        jobs::ask(lake, KIND.name); // (a batch waits: the push runs at the runner's next look, its backoff still holding)
    }
}

/// One span as OTLP/JSON: its ids in hex, its start and end as nanos strings, its attributes, and a status of error (code 2)
/// when `failed`. Its parent is named when the caller sent one.
fn span(begun: &Begun, name: &str, kind: u8, took: Duration, attributes: Vec<Value>, failed: bool) -> Value {
    let end_ns = begun.start_ns + took.as_nanos() as u64;
    let mut span = json!({
        "traceId": hex(&begun.trace),
        "spanId": hex(&begun.span),
        "name": name,
        "kind": kind,
        "startTimeUnixNano": begun.start_ns.to_string(),
        "endTimeUnixNano": end_ns.to_string(),
        "attributes": attributes,
    });
    if let Some(parent) = begun.parent {
        span["parentSpanId"] = json!(hex(&parent));
    }
    if failed {
        span["status"] = json!({"code": 2});
    }
    span
}

pub(crate) fn kv_int(key: &str, value: u64) -> Value {
    json!({"key": key, "value": {"intValue": value.to_string()}})
}

/// A statement's open span, as its plan carries it to the tasks that run it (`carry`): its own span, its tracer and its lake.
pub(crate) struct Open { begun: Begun, tracing: Arc<Tracing>, lake: Arc<Lake> }

/// The open span of the statement `app` runs, as `context::scope_span` keeps it; None when the lake has no traces.
pub(crate) fn open(app: &App, begun: &Begun) -> Option<crate::context::Handed> {
    let tracing = app.lake.state::<Pushed>().ok()?.traces.clone()?;
    Some(Arc::new(Open { begun: *begun, tracing, lake: app.lake.clone() }))
}

/// A statement's open span in its plan's options: the extension `pondra_span`, which the plan's tasks find there (`call`).
#[derive(Clone)]
struct Carried(Arc<Open>);

impl std::fmt::Debug for Carried {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "pondra_span {}", hex(&self.0.begun.trace)) }
}

impl datafusion::common::config::ExtensionOptions for Carried {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any { self }
    fn cloned(&self) -> Box<dyn datafusion::common::config::ExtensionOptions> { Box::new(self.clone()) }
    fn set(&mut self, _: &str, _: &str) -> datafusion::common::Result<()> {
        Err(datafusion::common::DataFusionError::Configuration("pondra_span is not a setting".into()))
    }
    fn entries(&self) -> Vec<datafusion::common::config::ConfigEntry> { vec![] } // (so `SHOW ALL` lists nothing)
}

impl datafusion::common::config::ConfigExtension for Carried {
    const PREFIX: &'static str = "pondra_span";
}

/// The statement running here's open span, if it has one, into the state's options, so the plan's tasks have it (`call`).
/// Only then is the config touched: `options_mut` copies the options, and a statement with no span must pay nothing. The
/// span stays in the plan this state runs: a spread query runs its steps, the leader's own too, on the session's task context
/// (`spmd`), and another node's on its own options (`Carried` lists no entries, so none is sent), so a spread query's model
/// calls have no span. A plan kept past its statement (a portal's rows fetched later) makes its model calls under that
/// statement's span, ended by then: a child after its parent, as OTLP allows. Nothing keys on the options (no plan or answer
/// cache reads them), so a carried span changes no plan and no remembered answer. (L1's review of #1727.)
pub(crate) fn carry(state: &mut datafusion::execution::SessionState) {
    let Some(open) = crate::context::span().and_then(|s| s.downcast::<Open>().ok()) else { return };
    state.config_mut().options_mut().extensions.insert(Carried(open));
}

/// A model call's span, begun before the call and finished after it (`ended`): a child of its statement's span.
pub(crate) struct Call { open: Arc<Open>, span: [u8; 8], start_ns: u64, t: crate::clock::Instant }

/// The span of a model call made for a plan with `options` (`carry`), begun now; None when its statement has none.
pub(crate) fn call(options: &datafusion::common::config::ConfigOptions) -> Option<Call> {
    let open = options.extensions.get::<Carried>()?.0.clone();
    Some(Call { open, span: random::<8>()?, start_ns: crate::clock::wall_us() * 1000, t: crate::clock::now() })
}

impl Call {
    /// The call's span, finished and queued as a CLIENT span named `name` (`chat <model>`): its attributes as given, and a
    /// status of error when `failed`. Its trace is its statement's, and its parent the statement's span.
    pub(crate) fn ended(self, name: &str, attributes: Vec<Value>, failed: bool) {
        let begun = Begun { trace: self.open.begun.trace, span: self.span, parent: Some(self.open.begun.span), start_ns: self.start_ns };
        if self.open.tracing.queued(span(&begun, name, 3, self.t.elapsed(), attributes, failed)) {
            jobs::ask(&self.open.lake, KIND.name); // (a batch waits: as `queue` does)
        }
    }
}

/// The shortest job run that has a span of its own when it did not fail (`job_ended`).
const JOB_SPAN_LEAST: Duration = Duration::from_millis(10);

/// `spans_dropped_total`: spans not sent, the queue full (`OTEL_BSP_MAX_QUEUE_SIZE`) or a send failed; 0 when tracing is off.
const SPANS_DROPPED: Metric = Metric {
    name: "spans_dropped_total",
    kind: node_metrics::Kind::Counter,
    most: 1,
    help: "spans not sent: the queue was full (OTEL_BSP_MAX_QUEUE_SIZE), or the collector refused or could not be reached",
    read: |l| {
        let dropped = l.state::<Pushed>().ok().and_then(|p| p.traces.as_ref().map(|t| t.dropped.load(Relaxed))).unwrap_or(0);
        vec![(vec![], dropped as f64)]
    },
    process: false,
};

/// A statement's span name: its first word's leading letters, upper case, at most `NAME_MOST` (`SELECT'secret'` is SELECT:
/// no literal reaches a span's name, 12-14 audit L10); STATEMENT when it starts with none (`(SELECT 1)`, only comments).
fn span_name(sql: &str) -> String {
    let word: String = crate::text::first_word(sql).chars().take_while(char::is_ascii_alphabetic).take(NAME_MOST).collect();
    match word.is_empty() {
        true => "STATEMENT".into(),
        false => word.to_ascii_uppercase(),
    }
}

/// The most letters a span's name takes of its statement's first word: past the longest SQL has (`DEALLOCATE`, `CHECKPOINT`),
/// and a bound on what a word that is none makes.
const NAME_MOST: usize = 24;

#[cfg(test)]
mod tests {
    use super::*;

    /// A span's name is its statement's first word's leading letters, upper case and bounded: never a literal glued to it.
    #[test]
    fn a_span_is_named_by_its_first_words_letters() {
        assert_eq!(span_name("select 1"), "SELECT");
        assert_eq!(span_name("  -- a note\n/* and */ insert INTO t VALUES (1)"), "INSERT", "past comments");
        assert_eq!(span_name("SELECT'secret'"), "SELECT", "no literal glued to the word");
        assert_eq!(span_name("COPY(SELECT 1) TO 'f'"), "COPY");
        assert_eq!(span_name("(SELECT 1)"), "STATEMENT", "no word first");
        assert_eq!(span_name("-- only a comment"), "STATEMENT");
        assert_eq!(span_name(&"x".repeat(100)), "X".repeat(NAME_MOST), "bounded");
    }

    /// Unset or `http/json` sends; any other protocol (an SDK's `http/protobuf`, `grpc`) is refused, naming the variable and the value,
    /// for the metrics', the spans' and the general one.
    #[test]
    fn only_http_json_is_sent() {
        for name in ["OTEL_EXPORTER_OTLP_PROTOCOL", "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"] {
            assert!(protocol_of(name, None).is_ok() && protocol_of(name, Some("http/json")).is_ok());
            for other in ["http/protobuf", "grpc"] {
                let e = protocol_of(name, Some(other)).expect_err(other).to_string();
                assert!(e.contains("http/json only") && e.contains(other) && e.contains(name), "{e}");
            }
        }
    }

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
        assert_eq!(decoded("x-key=abc%20d,bare,x-two=a%2Cb"), vec![("x-key".to_string(), "abc d".to_string()), ("x-two".to_string(), "a,b".to_string())]);
        assert_eq!(pairs("deployment.environment=test, team = core ,bare"), vec![("deployment.environment".to_string(), "test".to_string()), ("team".to_string(), "core".to_string())]);
        assert!(decoded("").is_empty());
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
        assert!(depth["gauge"]["dataPoints"][0]["startTimeUnixNano"].is_null(), "a gauge's point has no start time");
        for m in registry::get().section::<Entries>().all() {
            let pushed = metrics.iter().find(|x| x["name"] == format!("pondra_{}", m.name));
            if let Some(pushed) = pushed {
                let kind = if m.kind == node_metrics::Kind::Counter { "sum" } else { "gauge" };
                let points = pushed[kind]["dataPoints"].as_array().map_or(0, |p| p.len());
                assert!(points >= 1 && points <= m.most as usize, "{}: {points} points, {} the most", m.name, m.most);
            }
        }
    }

    /// The node's own keys win over `OTEL_RESOURCE_ATTRIBUTES`' and each key is given once; its `service.name` is taken
    /// when `OTEL_SERVICE_NAME` is not set (no test sets it). A counter's start time is the node's start, before now.
    #[tokio::test]
    async fn the_resource_keeps_the_nodes_keys_and_takes_their_service_name() {
        let lake = Lake::open(&format!("memory://telemetry-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        let theirs = |k: &str, v: &str| (k.to_string(), v.to_string());
        let extra = vec![theirs("service.name", "shop"), theirs("service.instance.id", "theirs"), theirs("team", "core"), theirs("team", "two")];
        let b = attributes_and(&lake, extra, 1, 2);
        let attributes = b["resourceMetrics"][0]["resource"]["attributes"].as_array().expect("the resource's attributes").clone();
        let keys: Vec<&str> = attributes.iter().filter_map(|a| a["key"].as_str()).collect();
        assert_eq!(keys, ["service.name", "service.version", "service.instance.id", "pondra.lake", "team"]);
        assert_eq!(attributes[0]["value"]["stringValue"], "shop", "their service.name, OTEL_SERVICE_NAME unset");
        assert_eq!(attributes[2]["value"]["stringValue"], lake.node.id.as_str(), "the node's own id wins");
        assert_eq!(attributes[4]["value"]["stringValue"], "core", "a key once, the first");
        let began = lake.node.began_wall_us();
        assert!(began > 0 && began <= crate::clock::wall_us(), "the node's start is before now");
    }

    /// OTEL_SDK_DISABLED=true means no traces endpoint, so no span is made, queued or sent.
    #[test]
    fn the_sdk_disabled_sends_no_spans() {
        let url = || Some("https://c.example/otlp/t".to_string());
        assert_eq!(traces_of(true, url(), Some("https://base.example".into())), None);
        assert_eq!(traces_of(false, url(), None).as_deref(), Some("https://c.example/otlp/t"));
    }

    /// The traces endpoint as it is; else the base one with `/v1/traces` (its trailing `/` trimmed); else none.
    #[test]
    fn the_traces_url_is_the_traces_endpoint_else_the_base_one_else_none() {
        assert_eq!(traces_url_of(Some("https://c.example/otlp/t".into()), Some("https://base.example".into())).as_deref(), Some("https://c.example/otlp/t"));
        assert_eq!(traces_url_of(None, Some("http://127.0.0.1:4318/".into())).as_deref(), Some("http://127.0.0.1:4318/v1/traces"));
        assert_eq!(traces_url_of(None, None), None, "nothing is sent unless an endpoint is set");
    }

    /// Each sampler as the standard names it: the always ones; a ratio of 0 keeps none and 1 all (a ratio is read off the
    /// trace's last eight bytes); a parent-based one follows the caller's flag, and with no caller is its root sampler.
    #[test]
    fn each_sampler_keeps_the_traces_it_names() {
        let trace = [0x5a; 16];
        let sampled = Traceparent::parse("00-5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a-b7ad6b7169203331-01");
        let unsampled = Traceparent::parse("00-5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a-b7ad6b7169203331-00");
        assert_eq!(Sampler::of("always_on", 0.0), Sampler::AlwaysOn);
        assert_eq!(Sampler::of("nonsense", 0.0), Sampler::ParentOn, "anything else is the default");
        assert!(Sampler::AlwaysOn.keeps(unsampled.as_ref(), &trace) && Sampler::AlwaysOn.keeps(None, &trace));
        assert!(!Sampler::AlwaysOff.keeps(sampled.as_ref(), &trace));
        assert!(!Sampler::Ratio(0.0).keeps(None, &trace) && Sampler::Ratio(1.0).keeps(None, &trace), "a ratio of 0 keeps none, 1 all");
        assert!(!Sampler::Ratio(-3.0).keeps(None, &trace) && Sampler::Ratio(7.0).keeps(None, &trace), "the ratio is clamped to 0 to 1");
        assert!(!Sampler::ParentOn.keeps(unsampled.as_ref(), &trace), "a parent unsampled under parentbased_always_on is dropped");
        assert!(Sampler::ParentOn.keeps(sampled.as_ref(), &trace) && Sampler::ParentOn.keeps(None, &trace));
        assert!(Sampler::ParentOff.keeps(sampled.as_ref(), &trace) && !Sampler::ParentOff.keeps(None, &trace));
        assert!(!Sampler::ParentRatio(1.0).keeps(unsampled.as_ref(), &trace), "a parent's flag wins over the ratio");
        assert!(Sampler::ParentRatio(1.0).keeps(None, &trace) && !Sampler::ParentRatio(0.0).keeps(None, &trace));
    }

    /// A ratio keeps about that share of new traces: of 10,000 random trace ids, `Ratio(0.25)` keeps 20 to 30% and `Ratio(0.75)`
    /// 70 to 80% (L1's review of #1720: a v4 UUID's fixed bits made 0.5 or less keep none). Ids are never all zero, and no bit of
    /// a trace id is fixed: each is set in some ids and clear in others.
    #[test]
    fn a_ratio_keeps_about_its_share_of_random_traces() {
        let ids: Vec<[u8; 16]> = (0..10_000).map(|_| random::<16>().expect("randomness")).collect();
        let kept = |r: f64| ids.iter().filter(|t| Sampler::Ratio(r).keeps(None, t)).count();
        assert!((2_000..=3_000).contains(&kept(0.25)), "{} of 10000 kept at 0.25", kept(0.25));
        assert!((7_000..=8_000).contains(&kept(0.75)), "{} of 10000 kept at 0.75", kept(0.75));
        assert!(ids.iter().all(|t| t.iter().any(|b| *b != 0)) && random::<8>().is_some_and(|s| s.iter().any(|b| *b != 0)));
        let (any, all) = ids.iter().fold(([0u8; 16], [0xffu8; 16]), |(mut any, mut all), t| {
            for i in 0..16 {
                (any[i], all[i]) = (any[i] | t[i], all[i] & t[i]);
            }
            (any, all)
        });
        assert_eq!((any, all), ([0xff; 16], [0; 16]), "no bit is fixed");
    }

    /// A statement's span as OTLP/JSON: its ids in hex (32 and 16 characters), its parent's span id when it has one, the
    /// nanos as strings, no status when it is ok, and status 2 with the SQLSTATE when it failed. The statement's text is in
    /// no span.
    #[test]
    fn a_statement_span_has_hex_ids_nanos_as_strings_and_a_status_only_when_it_failed() {
        let begun = Begun { trace: [0xab; 16], span: [0xcd; 8], parent: Some([0x12; 8]), start_ns: 1_000 };
        let attributes = vec![kv("pondra.door", "http".into()), kv("db.response.status_code", "42P01".into())];
        let failed = span(&begun, "SELECT", 2, Duration::from_nanos(500), attributes.clone(), true);
        assert_eq!(failed["traceId"], "abababababababababababababababab");
        assert_eq!(failed["spanId"], "cdcdcdcdcdcdcdcd");
        assert_eq!(failed["parentSpanId"], "1212121212121212");
        assert_eq!((failed["startTimeUnixNano"].as_str(), failed["endTimeUnixNano"].as_str()), (Some("1000"), Some("1500")));
        assert_eq!((failed["kind"].as_u64(), failed["name"].as_str()), (Some(2), Some("SELECT")));
        assert_eq!(failed["status"]["code"], 2);
        let ok = span(&Begun { parent: None, ..begun }, "SELECT", 2, Duration::from_nanos(500), attributes, false);
        assert!(ok["status"].is_null() && ok["parentSpanId"].is_null(), "{ok}");
        assert!(!ok.to_string().contains("db.query.text"), "the text is never sent");
    }

    /// A model call's span is a CLIENT span in its statement's trace, a child of the statement's span, with the attributes
    /// given; a plan with no statement span gives none, and `carry` puts one into the options only when the statement has one.
    #[tokio::test]
    async fn a_model_call_is_a_client_span_under_its_statements() {
        let lake = Lake::open(&format!("memory://telemetry-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory");
        let tracing = Arc::new(Tracing::new("http://c.example/v1/traces".into(), 10, 512, Sampler::AlwaysOn));
        let (trace, statement) = ([0x11; 16], [0x22; 8]);
        let open = Open { begun: Begun { trace, span: statement, parent: None, start_ns: 1_000 }, tracing: tracing.clone(), lake };
        let handed: crate::context::Handed = Arc::new(open);
        let mut state = datafusion::prelude::SessionContext::new().state();
        carry(&mut state);
        assert!(state.config_options().extensions.get::<Carried>().is_none(), "no statement, no span");
        crate::context::scope_span(Some(handed), async {
            carry(&mut state);
            let options = state.config_options().clone();
            let c = call(&options).expect("the statement's span is in the options");
            c.ended("chat llama3.2", vec![kv("gen_ai.operation.name", "chat".into()), kv_int("gen_ai.usage.input_tokens", 5)], false);
        })
        .await;
        assert!(call(&datafusion::common::config::ConfigOptions::default()).is_none());
        let queue = tracing.queue.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(queue.len(), 1, "one span queued");
        let s = &queue[0];
        assert_eq!((s["traceId"].as_str(), s["parentSpanId"].as_str()), (Some(hex(&trace).as_str()), Some(hex(&statement).as_str())));
        assert_eq!((s["kind"].as_u64(), s["name"].as_str()), (Some(3), Some("chat llama3.2")));
        assert_eq!(s["attributes"][0]["value"]["stringValue"], "chat");
        assert_eq!(s["attributes"][1]["value"]["intValue"], "5");
        assert!(s["status"].is_null(), "ok, no status");
    }

    /// The queue keeps `most` spans, drops the rest and counts them; a sent batch leaves the queue empty.
    #[test]
    fn the_queue_drops_past_its_most_and_counts_them() {
        let tracing = Tracing::new("http://c.example/v1/traces".into(), 2, 512, Sampler::AlwaysOn);
        let full: Vec<bool> = (0..5).map(|i| tracing.queued(json!({"n": i}))).collect();
        assert!(full.iter().all(|f| !f), "no batch of 512 in a queue of 2");
        assert_eq!(tracing.queue.lock().unwrap().len(), 2);
        assert_eq!(tracing.dropped.load(Relaxed), 3);
        let begun = begin_with(&tracing, None).expect("an always-on sampler begins a root span");
        assert!(begun.parent.is_none() && begun.span != [0; 8] && begun.trace != [0; 16]);
        let caller = Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
        let joined = begin_with(&tracing, caller).expect("a caller's trace is joined");
        assert_eq!((joined.trace, joined.parent), (caller.unwrap().trace, Some(caller.unwrap().span)));
        let off = Tracing::new("http://c.example/v1/traces".into(), 2, 512, Sampler::ParentOn);
        let unsampled = Traceparent::parse("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00");
        assert!(begin_with(&off, unsampled).is_none(), "a dropped trace has no span");
        let batched = Tracing::new("http://c.example/v1/traces".into(), 10, 3, Sampler::AlwaysOn);
        let asks: Vec<bool> = (0..5).map(|i| batched.queued(json!({"n": i}))).collect();
        assert_eq!(asks, [false, false, true, false, false], "the push is asked for once, as the queue becomes a batch");
    }
}
