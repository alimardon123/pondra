//! Models, in SQL. Pondra carries no model: these call an OpenAI-compatible endpoint (your own
//! vLLM or Ollama, or a hosted one), so the binary stays small and the GPU stays outside it.
//!
//! * `ai_complete(prompt [, model])` — the model's answer as text.
//! * `ai_embed(text [, model])` — the embedding, a `FLOAT[]` to store in a column.
//! * `cosine_similarity(a, b)`, `cosine_distance`, `l2_distance`, `dot_product` — over those columns,
//!   for the "most like this" queries (`ORDER BY cosine_distance(v, $query) LIMIT 10`), under
//!   DuckDB's and DataFusion's names too (`array_cosine_similarity`, `array_distance`, …).
//!
//! Where to call: `PONDRA_AI_URL` (default `http://127.0.0.1:11434/v1`, Ollama's), `PONDRA_AI_KEY`
//! if it wants one, `PONDRA_AI_MODEL` and `PONDRA_EMBED_MODEL` for the default models. A batch asks
//! each distinct text once, embeddings `EMBEDS` to a request; a node has at most
//! `PONDRA_AI_CALLS` requests in flight, whatever its queries, and tries again after a 429, a 5xx
//! or a lost connection. A row whose call still fails is null, so one bad row doesn't lose a query.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float32Builder, Float64Array, Float64Builder, ListBuilder, StringBuilder};
use datafusion::arrow::datatypes::{ArrowPrimitiveType, DataType, Field, Float32Type, Float64Type};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl}, ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::common::config::ConfigOptions;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{atomic::{AtomicU64, Ordering::Relaxed}, Arc, OnceLock};
use std::time::Duration;
use crate::settings::{node, Kind, Setting, Settings, Topic, Unset};
use crate::telemetry::{kv, kv_int, SpanKind};

const EMBEDS: usize = 64; // texts in one embeddings request
const TRIES: u32 = 5; // a call, and four more after a 429, a 5xx or a lost connection

// (the process's, as the endpoint and its turns are: `PONDRA_AI_URL` and `PONDRA_AI_CALLS` are its environment's)
pub static CALLS: AtomicU64 = AtomicU64::new(0); // requests to the endpoint that were answered…
pub static FAILED: AtomicU64 = AtomicU64::new(0); // …that failed for good (their rows are null)…
pub static RETRIED: AtomicU64 = AtomicU64::new(0); // …and that were tried again

/// The `ai` extension: its functions in every session, and its settings.
pub static AI: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "ai",
    requires: &["settings"],
    register: |r| {
        r.section_mut::<crate::engine::Functions>().add("ai", |ctx| {
            register(&ctx);
            ctx
        });
        r.section_mut::<Settings>().add(SETTINGS);
        r.section_mut::<crate::node_metrics::Entries>().add(&REQUESTS);
        r.section_mut::<crate::telemetry::SpanKinds>().add(&MODEL_CALL_SPAN);
    },
};

/// A model call's span (`telemetry::call`, `pondra.span_kinds`): each request to the endpoint, in a statement whose span is kept.
const MODEL_CALL_SPAN: SpanKind = SpanKind {
    span: "`chat` or `embeddings`, then the model's name (`chat llama3.2`)",
    kind: "client",
    made_for: "each request `ai_complete` and `ai_embed` make to the model's endpoint, in a statement whose span is kept: a child of the statement's span. Its tries again (after a 429, a 5xx or a lost connection) are in the same span. A query spread across nodes makes none: its steps run on the session's own options, not the statement's",
    attributes: "`gen_ai.operation.name` (`chat` or `embeddings`), `gen_ai.request.model`, `gen_ai.response.model` when the endpoint names it, `gen_ai.usage.input_tokens` and `gen_ai.usage.output_tokens` when it counts them, `server.address` and `server.port` (`PONDRA_AI_URL`'s), and on a failure `error.type` (the HTTP status, `unreached` when the request never reached the endpoint, else `_OTHER`)",
};

/// Its requests to the endpoint, a metric of the node's (`node_metrics`): the process's counts, as the endpoint is.
static REQUESTS: crate::node_metrics::Metric = crate::node_metrics::Metric {
    name: "ai_requests_total",
    kind: crate::node_metrics::Kind::Counter,
    most: 3, // (answered, failed, retried)
    help: "requests ai_complete and ai_embed made to the model's endpoint from this process: answered, failed for good (their rows NULL), tried again",
    read: |_| [("answered", &CALLS), ("failed", &FAILED), ("retried", &RETRIED)].into_iter().map(|(r, c)| (vec![("result", r.to_string())], c.load(Relaxed) as f64)).collect(),
    process: true, // (the process\'s: every lake it serves)
};

/// The endpoint the AI functions call, and how (the registry's settings section, `settings.rs`).
pub const SETTINGS: &[Setting] = &[
    node("PONDRA_AI_CALLS", Kind::Int, Unset::Is("16"))
        .on(Topic::Ai, r#"requests a node has in flight to that endpoint at most, from all its queries together"#),
    node("PONDRA_AI_KEY", Kind::Secret, Unset::No)
        .on(Topic::Ai, r#"sent as a bearer token to that endpoint, if it wants one"#),
    node("PONDRA_AI_MODEL", Kind::Text, Unset::Is("llama3.2"))
        .on(Topic::Ai, r#"the model `ai_complete` uses when the call names none"#),
    node("PONDRA_AI_TIMEOUT_SECS", Kind::Secs, Unset::Is("300"))
        .on(Topic::Ai, r#"how long one request may take before its rows are `NULL`"#),
    node("PONDRA_AI_URL", Kind::Url, Unset::Is("http://127.0.0.1:11434/v1"))
        .on(Topic::Ai, r#"the OpenAI-compatible endpoint that [`ai_complete` and `ai_embed`](/pondra/sql/functions/#models) call"#),
    node("PONDRA_EMBED_MODEL", Kind::Text, Unset::Is("nomic-embed-text"))
        .on(Topic::Ai, r#"the model `ai_embed` uses when the call names none"#),
];

pub fn register(ctx: &SessionContext) {
    for embed in [false, true] {
        let f = Ai { embed, signature: Signature::one_of(vec![TypeSignature::String(1), TypeSignature::String(2)], Volatility::Volatile) };
        ctx.register_udf(AsyncScalarUDF::new(Arc::new(f)).into_scalar_udf());
    }
    // One function per meaning (invariant 126), in two forms: ours and pgvector's (a DOUBLE, NULL for a vector
    // with no length), and DuckDB's names with DuckDB's answers (a FLOAT for two FLOAT vectors, NaN for a vector with
    // no length, NULL for two empty ones). DataFusion's own were a second, slower code for three of them.
    let metrics: [(&'static str, Metric, bool, &[&'static str]); 9] = [
        ("cosine_similarity", Metric::Cosine, false, &[]),
        ("cosine_distance", Metric::CosineDistance, false, &[]),
        ("l2_distance", Metric::L2, false, &[]),
        ("dot_product", Metric::Dot, false, &["inner_product"]),
        ("array_cosine_similarity", Metric::Cosine, true, &["list_cosine_similarity"]),
        ("array_cosine_distance", Metric::CosineDistance, true, &["list_cosine_distance"]),
        ("array_distance", Metric::L2, true, &["list_distance"]),
        ("array_inner_product", Metric::Dot, true, &["list_inner_product", "array_dot_product", "list_dot_product"]),
        ("array_negative_inner_product", Metric::NegDot, true, &["list_negative_inner_product", "array_negative_dot_product", "list_negative_dot_product"]),
    ];
    for (name, metric, duck, aliases) in metrics {
        let f = Distance { name, metric, duck, signature: Signature::user_defined(Volatility::Immutable) };
        ctx.register_udf(ScalarUDF::new_from_impl(f).with_aliases(aliases.iter().copied()));
    }
}

/// `ai_complete(prompt [, model])` and `ai_embed(text [, model])`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Ai {
    embed: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Ai {
    fn name(&self) -> &str { if self.embed { "ai_embed" } else { "ai_complete" } }
    fn signature(&self) -> &Signature { &self.signature }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.embed {
            true => vector(DataType::Float32),
            false => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> { exec_err!("{} is asynchronous", self.name()) }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Ai {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let text = |v: &ColumnarValue| -> Result<ArrayRef> {
            Ok(match v {
                ColumnarValue::Array(a) => datafusion::arrow::compute::cast(a, &DataType::Utf8)?,
                ColumnarValue::Scalar(s) => datafusion::arrow::compute::cast(&s.to_array_of_size(args.number_rows)?, &DataType::Utf8)?,
            })
        };
        let [input, model] = match &args.args[..] {
            [input] => [text(input)?, text(&ColumnarValue::Scalar(default_model(self.embed).into()))?],
            [input, model] => [text(input)?, text(model)?],
            _ => return exec_err!("{}(text [, model])", self.name()),
        };
        let (input, model) = (input.as_string::<i32>(), model.as_string::<i32>());
        // (the model as the query wrote it: a constant, or the default; a column's values are the user's data, kept out of spans)
        let named = matches!(&args.args[..], [_] | [_, ColumnarValue::Scalar(_)]);
        // Each distinct (model, text) is asked once: a column of repeated labels, or every row
        // asking the same question, costs one call.
        let mut asked: HashMap<(&str, &str), usize> = HashMap::new();
        let row: Vec<Option<usize>> = (0..input.len()).map(|i| {
            (input.is_valid(i) && model.is_valid(i)).then(|| {
                let n = asked.len();
                *asked.entry((model.value(i), input.value(i))).or_insert(n)
            })
        }).collect();
        let mut questions: Vec<(&str, &str)> = vec![("", ""); asked.len()];
        asked.into_iter().for_each(|(q, n)| questions[n] = q);
        let answers = ask(self.embed, &questions, named, &args.config_options).await;
        let answer = |i: usize| row[i].and_then(|n| answers[n].as_ref());
        Ok(ColumnarValue::Array(match self.embed {
            true => vectors((0..input.len()).map(answer)),
            false => {
                let mut out = StringBuilder::new();
                (0..input.len()).for_each(|i| out.append_option(answer(i).and_then(|v| v.as_str())));
                Arc::new(out.finish())
            }
        }))
    }
}

/// Every question's answer, in order (`None` where its call failed): embeddings `EMBEDS` texts to a
/// request (by model), completions one each, at most `PONDRA_AI_CALLS` requests in flight on the node. `options` are the
/// plan's, which carry the statement's span (`telemetry::call`).
async fn ask(embed: bool, questions: &[(&str, &str)], named: bool, options: &ConfigOptions) -> Vec<Option<Value>> {
    let mut models: Vec<Vec<usize>> = Vec::new(); // (each model's questions)
    for (n, (model, _)) in questions.iter().enumerate() {
        match models.iter_mut().find(|m| questions[m[0]].0 == *model) {
            Some(texts) => texts.push(n),
            None => models.push(vec![n]),
        }
    }
    let size = if embed { EMBEDS } else { 1 };
    let requests: Vec<Vec<usize>> = models.iter().flat_map(|texts| texts.chunks(size).map(<[usize]>::to_vec)).collect();
    let mut out = vec![None; questions.len()];
    let mut done = futures::stream::iter(requests.into_iter().map(|texts| request(embed, questions, named, texts, options))).buffer_unordered(usize::MAX);
    while let Some(answered) = done.next().await {
        answered.into_iter().for_each(|(n, a)| out[n] = a);
    }
    out
}

/// One request's answers (its questions all of one model), each with its question's number.
async fn request(embed: bool, questions: &[(&str, &str)], named: bool, texts: Vec<usize>, options: &ConfigOptions) -> Vec<(usize, Option<Value>)> {
    let model = questions[texts[0]].0;
    let inputs: Vec<&str> = texts.iter().map(|&n| questions[n].1).collect();
    let _turn = turns().acquire().await;
    let answers = match spanned(options, embed, named, &inputs, model).await {
        Ok(answers) => answers.into_iter().map(Some).collect(),
        Err(e) if inputs.len() > 1 && refused(&e) => {
            // (an endpoint that takes one text a request: each alone)
            let mut out = Vec::new();
            for &text in &inputs {
                out.push(spanned(options, embed, named, &[text], model).await.map_err(|e| failed(embed, &e)).ok().and_then(|a| a.into_iter().next()));
            }
            out
        }
        Err(e) => {
            failed(embed, &e);
            vec![None; texts.len()]
        }
    };
    texts.into_iter().zip(answers).collect::<Vec<_>>()
}

/// `call` for one request, in its span when its statement has one (`telemetry::call`): named for its operation, and for its
/// model when the query wrote the model as a constant (a column's are the user's data), with the endpoint's address, what
/// the reply said, and `error.type` when it failed.
async fn spanned(options: &ConfigOptions, embed: bool, named: bool, inputs: &[&str], model: &str) -> anyhow::Result<Vec<Value>> {
    let traced = crate::telemetry::call(options);
    let reply = call(embed, inputs, model).await;
    if let Some(traced) = traced {
        let op = if embed { "embeddings" } else { "chat" };
        let (name, model_attribute) = span_of(op, model, named);
        let mut attributes = vec![kv("gen_ai.operation.name", op.into())];
        attributes.extend(model_attribute.map(|m| kv("gen_ai.request.model", m)));
        attributes.extend(endpoint());
        match &reply {
            Ok((_, said)) => attributes.extend(said.attributes()),
            Err(e) => attributes.push(kv("error.type", failure_type(e))),
        }
        traced.ended(&name, attributes, reply.is_err());
    }
    reply.map(|(answers, _)| answers)
}

/// A request's span name and its model attribute: `chat gpt-4o` with `gen_ai.request.model`, where the query named the
/// model as a constant (`named`); the operation alone, with no model, where a column chose it per row.
fn span_of(op: &str, model: &str, named: bool) -> (String, Option<String>) {
    match named {
        true => (format!("{op} {model}"), Some(model.to_string())),
        false => (op.to_string(), None),
    }
}

/// What a reply says about itself, for its span: the model it answered with, and its token counts (either may be missing).
#[derive(Debug, Default, PartialEq)]
struct Said {
    model: Option<String>,
    input: Option<u64>,
    output: Option<u64>,
}

impl Said {
    /// The span attributes for what the reply said (`gen_ai.response.model`, the usage's two counts), those it has.
    fn attributes(&self) -> Vec<Value> {
        let mut out = Vec::new();
        out.extend(self.model.as_ref().map(|m| kv("gen_ai.response.model", m.clone())));
        out.extend(self.input.map(|n| kv_int("gen_ai.usage.input_tokens", n)));
        out.extend(self.output.map(|n| kv_int("gen_ai.usage.output_tokens", n)));
        out
    }
}

/// What an OpenAI-shaped reply says (`model`, `usage.prompt_tokens`, `usage.completion_tokens`): each where it is.
fn said_by(out: &Value) -> Said {
    Said { model: out["model"].as_str().map(str::to_string), input: out["usage"]["prompt_tokens"].as_u64(), output: out["usage"]["completion_tokens"].as_u64() }
}

/// `PONDRA_AI_URL`'s host and port, as the span's `server.address` and `server.port`; none when the URL doesn't parse.
fn endpoint() -> Vec<Value> {
    let Ok(url) = reqwest::Url::parse(&crate::env::text("PONDRA_AI_URL")) else { return vec![] };
    let host = url.host_str().map(|h| kv("server.address", h.to_string()));
    let port = url.port_or_known_default().map(|p| kv_int("server.port", u64::from(p)));
    host.into_iter().chain(port).collect()
}

/// What a failed call's `error.type` is: the HTTP status it got; `unreached` when the request never reached the endpoint
/// (`fetch::unreached`); else `_OTHER`, as the conventions name the rest (a reply with no answer in it, one that isn't JSON).
fn failure_type(e: &anyhow::Error) -> String {
    match e.downcast_ref::<reqwest::Error>().map(|r| (r.status(), r)) {
        Some((Some(status), _)) => status.as_u16().to_string(),
        Some((None, r)) if crate::fetch::unreached(r) => "unreached".to_string(),
        _ => "_OTHER".to_string(),
    }
}

/// A batch the endpoint wouldn't take as it was sent (or answered only in part).
fn refused(e: &anyhow::Error) -> bool {
    let status = e.downcast_ref::<reqwest::Error>().and_then(|e| e.status()).map(|s| s.as_u16());
    matches!(status, Some(400 | 413 | 422)) || e.to_string().starts_with("no answer")
}

/// A call that failed for good: counted, and said on the node's standard error once every ten
/// seconds at most (an endpoint that is down fails every row of every batch).
fn failed(embed: bool, e: &anyhow::Error) {
    static SAID: AtomicU64 = AtomicU64::new(0);
    FAILED.fetch_add(1, Relaxed);
    let now = crate::log::now_us() / 1_000_000;
    let last = SAID.load(Relaxed);
    if last + 10 <= now && SAID.compare_exchange(last, now, Relaxed, Relaxed).is_ok() {
        eprintln!("{}: {e:#} (its rows are NULL)", if embed { "ai_embed" } else { "ai_complete" });
    }
}

/// The node's turns at the endpoint (`PONDRA_AI_CALLS`, 16): every query on the node shares them, so
/// many partitions on many nodes never storm a provider.
fn turns() -> &'static tokio::sync::Semaphore {
    static TURNS: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    TURNS.get_or_init(|| tokio::sync::Semaphore::new(crate::env::value::<usize>("PONDRA_AI_CALLS").max(1)))
}

/// One request to the endpoint: the answers' texts, or the embeddings as JSON arrays, one per input, and what the reply said
/// (`said_by`). A 429, a 5xx or a request that never reached it is tried again, after what `Retry-After` says or
/// half a second doubling each time; anything else (a 400: the model's name, say) fails at once.
async fn call(embed: bool, inputs: &[&str], model: &str) -> anyhow::Result<(Vec<Value>, Said)> {
    let url = crate::env::text("PONDRA_AI_URL");
    let (path, body) = match embed {
        true => ("embeddings", json!({"model": model, "input": inputs})),
        false => ("chat/completions", json!({"model": model, "messages": [{"role": "user", "content": inputs[0]}]})),
    };
    let secs = crate::env::value("PONDRA_AI_TIMEOUT_SECS");
    let mut wait = Duration::from_millis(500);
    for tries in 1.. {
        let req = crate::net::process().client(crate::net::Policy::ENDPOINT).post(format!("{}/{path}", url.trim_end_matches('/'))).json(&body); // (not the nodes' client: its token is theirs alone)
        let mut req = crate::net::timeout(req, Duration::from_secs(secs));
        if let Some(key) = crate::env::get("PONDRA_AI_KEY") {
            req = req.bearer_auth(key);
        }
        let reply = crate::fetch::send(req).await;
        let again = match &reply {
            Ok(r) if r.status() == 429 || r.status().is_server_error() => {
                let said = r.headers().get("retry-after").and_then(|v| v.to_str().ok()?.parse::<f64>().ok());
                Some(said.map_or(wait, |s| Duration::from_secs_f64(s.clamp(0.0, 60.0))))
            }
            Err(e) if crate::fetch::unreached(e) => Some(wait),
            _ => None,
        };
        match again {
            Some(after) if tries < TRIES => {
                RETRIED.fetch_add(1, Relaxed);
                tokio::time::sleep(after).await;
                wait *= 2;
                continue;
            }
            _ => {}
        }
        let out: Value = reply?.error_for_status()?.json().await?;
        CALLS.fetch_add(1, Relaxed);
        let said = said_by(&out);
        let answers: Vec<Value> = match embed {
            true => {
                let mut data = out["data"].as_array().cloned().unwrap_or_default();
                data.sort_by_key(|d| d["index"].as_u64().unwrap_or(0)); // (in the inputs' order, whatever order they come in)
                data.into_iter().map(|d| d["embedding"].clone()).collect()
            }
            false => vec![out["choices"][0]["message"]["content"].clone()],
        };
        anyhow::ensure!(answers.len() == inputs.len() && answers.iter().all(|a| !a.is_null()), "no answer in {out}");
        return Ok((answers, said));
    }
    unreachable!()
}

fn default_model(embed: bool) -> String {
    match embed {
        true => crate::env::text("PONDRA_EMBED_MODEL"),
        false => crate::env::text("PONDRA_AI_MODEL"),
    }
}

fn vector(of: DataType) -> DataType { DataType::List(Arc::new(Field::new("item", of, true))) }

/// JSON arrays of numbers as a `FLOAT[]` column.
fn vectors<'a>(answers: impl Iterator<Item = Option<&'a Value>>) -> ArrayRef {
    let mut out = ListBuilder::new(Float32Builder::new()).with_field(Arc::new(Field::new("item", DataType::Float32, true)));
    for a in answers {
        match a.and_then(|v| v.as_array()) {
            Some(v) => {
                v.iter().for_each(|x| out.values().append_option(x.as_f64().map(|f| f as f32)));
                out.append(true);
            }
            None => out.append_null(),
        }
    }
    Arc::new(out.finish())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Metric {
    Cosine,
    CosineDistance,
    L2,
    Dot,
    /// The dot product negated (DuckDB's, an ascending ORDER BY's nearest first).
    NegDot,
}

/// Cosine similarity or distance, Euclidean distance or dot product of two vectors, row by row (null
/// where either is null or holds a null, or where their lengths differ).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Distance {
    name: &'static str,
    metric: Metric,
    /// DuckDB's form: its type, and its answers where a vector has no length.
    duck: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Distance {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    /// A DOUBLE; DuckDB's form answers in its vectors' float type.
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types.first() {
            Some(DataType::List(f)) if self.duck => Ok(f.data_type().clone()),
            _ => Ok(DataType::Float64),
        }
    }

    /// Both sides become lists of one float type: `FLOAT` if either is (a query's vector, a list of
    /// doubles, is cast once rather than every row of the column), else `DOUBLE`. DuckDB's form is a `DOUBLE`
    /// where either side is one, as DuckDB binds it.
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let item = |t: &DataType| match t {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f.data_type().clone()),
            _ => None,
        };
        let [a, b] = types else { return plan_err!("{}(a, b): two vectors", self.name) };
        let items = [a, b].map(|t| item(t).or_else(|| t.is_null().then_some(DataType::Null)));
        let ok = |t: &DataType| t.is_numeric() || t.is_null();
        match items {
            [Some(x), Some(y)] if ok(&x) && ok(&y) => {
                let double = self.duck && [&x, &y].contains(&&DataType::Float64);
                let of = if !double && [&x, &y].contains(&&DataType::Float32) || [&x, &y].iter().all(|t| t.is_null()) { DataType::Float32 } else { DataType::Float64 };
                Ok(vec![vector(of.clone()), vector(of)])
            }
            _ => plan_err!("{}(a, b) takes two vectors (lists of numbers), not {a} and {b}", self.name),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let both = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let sides = args.args.iter().map(|a| match a {
            ColumnarValue::Array(a) => Ok((a.clone(), false)),
            ColumnarValue::Scalar(s) => Ok((s.to_array_of_size(1)?, true)),
        }).collect::<Result<Vec<_>>>()?;
        let rows = if both { 1 } else { args.number_rows };
        let (out, floats): (ArrayRef, bool) = match sides[0].0.data_type() {
            DataType::List(f) if f.data_type() == &DataType::Float32 => (Arc::new(over::<Float32Type>(self.name, &sides, rows, self.metric, self.duck)?) as ArrayRef, true),
            _ => (Arc::new(over::<Float64Type>(self.name, &sides, rows, self.metric, self.duck)?) as ArrayRef, false),
        };
        let out = if self.duck && floats { datafusion::arrow::compute::cast(&out, &DataType::Float32)? } else { out };
        Ok(match both {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// The metric for each row, straight from the lists' values (no copy of a vector); a side that is
/// one vector for every row (a literal, a parameter) has its length worked out once. Vectors of
/// two lengths are an error, as in DuckDB, pgvector and DataFusion: a NULL would hide the bug. A
/// cosine of a vector with no length is NULL (it has no direction). DuckDB's (`duck`) is NaN there (0 / 0), NULL for two
/// empty vectors, and its cosine is `x·y / √(|x|²|y|²)` kept within ±1, so a vector's with itself is 1 exactly.
fn over<T: ArrowPrimitiveType>(name: &str, sides: &[(ArrayRef, bool)], rows: usize, metric: Metric, duck: bool) -> Result<Float64Array>
where
    T::Native: Into<f64>,
{
    let lists = [sides[0].0.as_list::<i32>(), sides[1].0.as_list::<i32>()];
    let values = lists.map(|l| l.values().as_primitive::<T>());
    let vector = |s: usize, i: usize| -> Option<&[T::Native]> {
        let i = if sides[s].1 { 0 } else { i };
        let o = lists[s].value_offsets();
        let (from, to) = (o[i] as usize, o[i + 1] as usize);
        let holes = values[s].nulls().is_some_and(|n| n.slice(from, to - from).null_count() > 0);
        (lists[s].is_valid(i) && !holes).then(|| &values[s].values()[from..to])
    };
    let squares = |v: &[T::Native]| sum(v, v, |a, b| a * b);
    let once = [0, 1].map(|s| sides[s].1.then(|| vector(s, 0).map(squares)).flatten());
    let mut out = Float64Builder::with_capacity(rows);
    for i in 0..rows {
        let (Some(x), Some(y)) = (vector(0, i), vector(1, i)) else {
            out.append_null();
            continue;
        };
        if x.len() != y.len() {
            return exec_err!("{name}: vectors of {} and {} numbers", x.len(), y.len());
        }
        let cosine = || {
            let [sx, sy] = [once[0].unwrap_or_else(|| squares(x)), once[1].unwrap_or_else(|| squares(y))];
            match duck {
                true if x.is_empty() => None,
                true => Some((sum(x, y, |a, b| a * b) / (sx * sy).sqrt()).clamp(-1.0, 1.0)),
                false => match sx.sqrt() * sy.sqrt() {
                    0.0 => None,
                    n => Some(sum(x, y, |a, b| a * b) / n),
                },
            }
        };
        out.append_option(match metric {
            Metric::Dot => Some(sum(x, y, |a, b| a * b)),
            Metric::NegDot => Some(-sum(x, y, |a, b| a * b)),
            Metric::L2 => Some(sum(x, y, |a, b| (a - b) * (a - b)).sqrt()),
            Metric::Cosine => cosine(),
            Metric::CosineDistance => cosine().map(|c| 1.0 - c),
        });
    }
    Ok(out.finish())
}

/// Σ f(x[i], y[i]) in doubles, over eight running sums so the compiler can use the CPU's vector
/// instructions (one running sum must add in order, which it can't spread over lanes).
#[inline(always)]
fn sum<N: Copy + Into<f64>>(x: &[N], y: &[N], f: impl Fn(f64, f64) -> f64) -> f64 {
    let mut lanes = [0f64; 8];
    let (xs, ys) = (x.chunks_exact(8), y.chunks_exact(8));
    let (xr, yr) = (xs.remainder(), ys.remainder());
    for (a, b) in xs.zip(ys) {
        for j in 0..8 {
            lanes[j] += f(a[j].into(), b[j].into());
        }
    }
    lanes.iter().sum::<f64>() + xr.iter().zip(yr).map(|(a, b)| f((*a).into(), (*b).into())).sum::<f64>()
}

#[cfg(test)]
mod tests {
    /// A model a column chose stays out of its span: named only where the query wrote the model as a constant.
    #[test]
    fn a_model_a_column_chose_stays_out_of_its_span() {
        assert_eq!(super::span_of("chat", "gpt-4o", true), ("chat gpt-4o".to_string(), Some("gpt-4o".to_string())));
        assert_eq!(super::span_of("embeddings", "customer said: hi", false), ("embeddings".to_string(), None));
    }

    /// A reply's model and token counts are read where it has them, and a reply with no usage says none.
    #[test]
    fn a_reply_says_its_model_and_its_tokens_where_it_has_them() {
        let reply = serde_json::json!({"model": "m1", "choices": [{"message": {"content": "x"}}], "usage": {"prompt_tokens": 5, "completion_tokens": 7}});
        assert_eq!(super::said_by(&reply), super::Said { model: Some("m1".into()), input: Some(5), output: Some(7) });
        let no_usage = serde_json::json!({"choices": [{"message": {"content": "x"}}]});
        assert_eq!(super::said_by(&no_usage), super::Said::default(), "no model, no counts");
        assert_eq!(super::said_by(&serde_json::json!({"usage": {"prompt_tokens": 3}})), super::Said { input: Some(3), ..Default::default() });
    }

    /// The extension's settings are the build's, each found by its name and read with its default.
    #[test]
    fn its_settings_are_the_builds() {
        for s in super::SETTINGS {
            assert!(crate::settings::find(s.var).is_some_and(|f| f.var == s.var), "{} is in the build's settings", s.var);
        }
        assert_eq!(crate::env::text("PONDRA_AI_URL"), "http://127.0.0.1:11434/v1");
    }
}
