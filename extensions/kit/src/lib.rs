//! Write a Pondra extension in Rust (ADR-075, E4). Functions take and give plain Rust values; this crate makes them the
//! WebAssembly component every Pondra 1.x loads: it says what the extension has (`describe()`), reads each batch's Arrow
//! columns into your arguments, writes your answers back, and gives a table function's rows a batch at a time.
//!
//! ```ignore
//! use pondra_extension::Extension;
//!
//! fn hello() -> Extension {
//!     Extension::new("hello", "0.1")
//!         .scalar("greet", |name: String| format!("hello, {name}"))
//!         .scalar("add", |a: i64, b: i64| a + b)
//!         .table("count_to", ["i"], |n: i64| (1..=n).map(|i| (i,)))
//! }
//!
//! pondra_extension::export!(hello);
//! ```
//!
//! Built for `wasm32-unknown-unknown` and made a component with `wasm-tools component new`, it imports nothing but what
//! it uses of Pondra's capabilities (`log`, `clock`, `http`, `settings`, `secret`, `files`): no sockets, no WASI.
//!
//! - **Types come from the signature:** an argument or an answer is `i64`, `i32`, `f64`, `bool` or `String` (Arrow's
//!   `Int64`, `Int32`, `Float64`, `Boolean`, `Utf8`), or an `Option` of one. A NULL argument gives NULL without calling a
//!   function whose argument isn't an `Option`, as SQL's functions do; `None` answers NULL.
//! - **An error fails the query, in your words:** answer `Result<T, String>`.
//! - **A table function** gives an iterator of tuples, one value per column, named by `table`'s list.
//! - **Deterministic unless you say so:** `volatile()` marks the function before it; one of an extension that reads the
//!   clock or sends requests is volatile whatever it says.
//! - **Requests** (`get`, `fetch`) go over HTTPS to the hosts you name with `network`, once the admin grants them:
//!   `INSTALL name FROM '…' WITH (network = 'api.example.com')`.
//! - **Settings** you declare with `Extension::setting` a session sets under your extension's name, `SET name.key = …`;
//!   your functions read them with `setting`.
//! - **Secrets** you name with `Extension::secret` your functions read with `secret`, once the admin lends them:
//!   `INSTALL name FROM '…' WITH (secrets = 'maps_key')`.
//! - **Files** (`file_size`, `read_file`) are read by URL, a byte range at a time, under the places the admin grants,
//!   `INSTALL name FROM '…' WITH (files = 's3://maps/')`, and only where the caller may read them.
extern crate self as pondra_extension;

use arrow_array::{cast::AsArray, types, Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{Field, Schema};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

#[doc(hidden)]
pub use wit_bindgen as __wit_bindgen;

#[doc(hidden)]
pub mod bindings {
    wit_bindgen::generate!({
        path: "../../wit",
        world: "extension-with-tables",
        generate_all,
        pub_export_macro: true,
        export_macro_name: "__export_world",
        default_bindings_module: "pondra_extension::bindings",
        runtime_path: "pondra_extension::__wit_bindgen::rt",
    });
}

/// The world of a part with jobs and clauses (P3, P1): the same imports as `bindings`, mapped to them (so `Request` and `HttpError`
/// are one type in both), and the exports `job` and `clause`. Only `export_all!` uses it.
#[doc(hidden)]
pub mod all_bindings {
    wit_bindgen::generate!({
        path: "../../wit",
        world: "extension-with-all",
        generate_all,
        pub_export_macro: true,
        export_macro_name: "__export_world_with_all",
        default_bindings_module: "pondra_extension::all_bindings",
        runtime_path: "pondra_extension::__wit_bindgen::rt",
        with: {
            "pondra:log/log@1.0.0": crate::bindings::pondra::log::log,
            "pondra:clock/clock@1.0.0": crate::bindings::pondra::clock::clock,
            "pondra:http/http@1.0.0": crate::bindings::pondra::http::http,
            "pondra:settings/settings@1.0.0": crate::bindings::pondra::settings::settings,
            "pondra:secret/secret@1.0.0": crate::bindings::pondra::secret::secret,
            "pondra:files/files@1.0.0": crate::bindings::pondra::files::files,
            "pondra:request/request@1.0.0": crate::bindings::pondra::request::request,
        },
    });
}

/// Writes a line to the node's log, with your extension's name (at most 100 a call).
pub fn log(message: &str) { bindings::pondra::log::log::write(bindings::pondra::log::log::Level::Info, message) }

/// The time: microseconds since 1970-01-01 UTC. A function that calls it is volatile.
pub fn now_micros() -> i64 { bindings::pondra::clock::clock::now() }

pub use bindings::pondra::http::http::{Error as HttpError, Request, Response};

/// Sends `request` over HTTPS and waits for its whole answer: only to a host the extension names (`Extension::network`)
/// and its INSTALL grants, within the call's time and memory. A function of an extension that sends requests is volatile.
pub fn fetch(request: &Request) -> Result<Response, HttpError> { bindings::pondra::http::http::fetch(request) }

/// `GET url`, as `fetch` sends it.
pub fn get(url: &str) -> Result<Response, HttpError> { fetch(&Request { method: "GET".into(), url: url.into(), headers: vec![], body: vec![] }) }

/// One of the extension's settings (`Extension::setting`) as the caller's session set it (`SET name.key = …`), else its
/// default: text as `SET` took it (an `int`'s digits, a `bool`'s `true` or `false`). Every call of one query reads the same.
pub fn setting(name: &str) -> Option<String> { bindings::pondra::settings::settings::get(name) }

/// The lake's secret `name` (one the extension names, `Extension::secret`, and its INSTALL lends it): its fields by their
/// names (`key_id`, `secret`, `token`, …, and `type`), as the lake keeps it; or why not, in Pondra's words.
pub fn secret(name: &str) -> Result<Vec<(String, String)>, String> { bindings::pondra::secret::secret::value(name) }

/// The size in bytes of the file at `url` (`s3://…`, `https://…`, `@connection/…`): under a place the extension's INSTALL
/// grants (`Extension::files`), and one its caller may read. A function of an extension that reads files is volatile.
pub fn file_size(url: &str) -> Result<u64, String> { bindings::pondra::files::files::size(url) }

/// `length` bytes of the file at `url` from `offset` (fewer at its end), as `file_size` reads it.
pub fn read_file(url: &str, offset: u64, length: u64) -> Result<Vec<u8>, String> { bindings::pondra::files::files::read(url, offset, length) }

/// A value an argument or an answer can be: its Arrow type, read from a column's row and written to a column.
pub trait Value: Sized + 'static {
    /// Its Arrow type, as `describe()` names it.
    const TYPE: &'static str;
    /// The row's value, or None for NULL.
    fn read(column: &dyn Array, row: usize) -> Option<Self>;
    /// A column of these values.
    fn column(values: Vec<Option<Self>>) -> ArrayRef;
}

macro_rules! primitive {
    ($t:ty, $name:literal, $arrow:ty, $array:ty) => {
        impl Value for $t {
            const TYPE: &'static str = $name;
            fn read(column: &dyn Array, row: usize) -> Option<Self> {
                let c = column.as_primitive::<$arrow>();
                c.is_valid(row).then(|| c.value(row))
            }
            fn column(values: Vec<Option<Self>>) -> ArrayRef { Arc::new(<$array>::from(values)) }
        }
    };
}
primitive!(i64, "Int64", types::Int64Type, Int64Array);
primitive!(i32, "Int32", types::Int32Type, Int32Array);
primitive!(f64, "Float64", types::Float64Type, Float64Array);

impl Value for bool {
    const TYPE: &'static str = "Boolean";
    fn read(column: &dyn Array, row: usize) -> Option<Self> {
        let c = column.as_boolean();
        c.is_valid(row).then(|| c.value(row))
    }
    fn column(values: Vec<Option<Self>>) -> ArrayRef { Arc::new(BooleanArray::from(values)) }
}

impl Value for String {
    const TYPE: &'static str = "Utf8";
    fn read(column: &dyn Array, row: usize) -> Option<Self> {
        let c = column.as_string::<i32>();
        c.is_valid(row).then(|| c.value(row).to_string())
    }
    fn column(values: Vec<Option<Self>>) -> ArrayRef { Arc::new(StringArray::from(values)) }
}

/// An argument: a value (a NULL skips the call: the answer is NULL), or an `Option` of one (the call sees the NULL).
pub trait Arg: Sized + 'static {
    const TYPE: &'static str;
    /// Some(the argument), or None when the row's NULL means the function isn't called.
    fn arg(column: &dyn Array, row: usize) -> Option<Self>;
}

impl<T: Value> Arg for T {
    const TYPE: &'static str = T::TYPE;
    fn arg(column: &dyn Array, row: usize) -> Option<Self> { T::read(column, row) }
}

impl<T: Value> Arg for Option<T> {
    const TYPE: &'static str = T::TYPE;
    fn arg(column: &dyn Array, row: usize) -> Option<Self> { Some(T::read(column, row)) }
}

/// An answer: a value, an `Option` of one (None is NULL), or a `Result` whose error fails the query in its words.
pub trait Answer: Sized + 'static {
    type Of: Value;
    fn answer(self) -> Result<Option<Self::Of>, String>;
}

impl<T: Value> Answer for T {
    type Of = T;
    fn answer(self) -> Result<Option<T>, String> { Ok(Some(self)) }
}

impl<T: Value> Answer for Option<T> {
    type Of = T;
    fn answer(self) -> Result<Option<T>, String> { Ok(self) }
}

impl<T: Value> Answer for Result<T, String> {
    type Of = T;
    fn answer(self) -> Result<Option<T>, String> { self.map(Some) }
}

impl<T: Value> Answer for Result<Option<T>, String> {
    type Of = T;
    fn answer(self) -> Result<Option<T>, String> { self }
}

/// A cell of a table function's row: a value, or an `Option` of one (None is NULL).
pub trait Cell: 'static {
    type Of: Value;
    fn cell(self) -> Option<Self::Of>;
}

impl<T: Value> Cell for T {
    type Of = T;
    fn cell(self) -> Option<T> { Some(self) }
}

impl<T: Value> Cell for Option<T> {
    type Of = T;
    fn cell(self) -> Option<T> { self }
}

/// A row of a table function: a tuple, one cell per column.
pub trait Row: Sized + 'static {
    /// Its columns' Arrow types.
    fn types() -> Vec<&'static str>;
    /// Rows as columns.
    fn columns(rows: Vec<Self>) -> Vec<ArrayRef>;
}

/// A function's body, made from a Rust closure: its arguments' types, and how it answers a batch.
type Run = Box<dyn Fn(&[ArrayRef], usize) -> Result<ArrayRef, String>>;
/// A table function's body: its arguments' types, and the batches of its rows for one call.
type Open = Box<dyn Fn(&[ArrayRef]) -> Result<Box<dyn Iterator<Item = Result<RecordBatch, String>>>, String>>;

/// A closure that can be a scalar function: its arguments' types from its signature (`M` tells the arities apart).
pub trait Scalar<M>: 'static {
    fn arguments() -> Vec<&'static str>;
    fn returns() -> &'static str;
    fn run(self) -> Run;
}

/// A closure that can be a table function, with rows of type `R`.
pub trait Table<M>: 'static {
    fn arguments() -> Vec<&'static str>;
    fn types() -> Vec<&'static str>;
    fn open(self, names: Vec<String>) -> Open;
}

/// The rows a table function gives at once, at most.
const BATCH: usize = 1000;

macro_rules! arities {
    ($($a:ident $i:tt),*) => {
        impl<F, R, $($a),*> Scalar<(R, $($a,)*)> for F
        where F: Fn($($a),*) -> R + 'static, R: Answer, $($a: Arg),*
        {
            fn arguments() -> Vec<&'static str> { vec![$($a::TYPE),*] }
            fn returns() -> &'static str { <R::Of as Value>::TYPE }
            #[allow(non_snake_case)]
            fn run(self) -> Run {
                Box::new(move |columns: &[ArrayRef], rows: usize| {
                    let _ = columns; // (none, for a function of no arguments)
                    let mut out = Vec::with_capacity(rows);
                    #[allow(unused_variables)]
                    for row in 0..rows {
                        $(let Some($a) = $a::arg(columns[$i].as_ref(), row) else { out.push(None); continue };)*
                        out.push((self)($($a),*).answer()?);
                    }
                    Ok(<R::Of as Value>::column(out))
                })
            }
        }

        impl<F, I, T, $($a),*> Table<(T, $($a,)*)> for F
        where F: Fn($($a),*) -> I + 'static, I: IntoIterator<Item = T> + 'static, T: Row, $($a: Arg),*
        {
            fn arguments() -> Vec<&'static str> { vec![$($a::TYPE),*] }
            fn types() -> Vec<&'static str> { T::types() }
            #[allow(non_snake_case)]
            fn open(self, names: Vec<String>) -> Open {
                let schema = Arc::new(Schema::new(names.iter().zip(T::types()).map(|(n, t)| Field::new(n, data_type(t), true)).collect::<Vec<_>>()));
                Box::new(move |columns: &[ArrayRef]| {
                    let _ = columns;
                    #[allow(unused_variables)]
                    let rows: Box<dyn Iterator<Item = T>> = match ($($a::arg(columns[$i].as_ref(), 0),)*) {
                        ($(Some($a),)*) => Box::new((self)($($a),*).into_iter()),
                        #[allow(unreachable_patterns)]
                        _ => Box::new(std::iter::empty()), // (a NULL argument: no rows)
                    };
                    let schema = schema.clone();
                    let mut rows = rows.peekable();
                    Ok(Box::new(std::iter::from_fn(move || {
                        rows.peek()?;
                        let batch: Vec<T> = rows.by_ref().take(BATCH).collect();
                        Some(RecordBatch::try_new(schema.clone(), T::columns(batch)).map_err(|e| e.to_string()))
                    })))
                })
            }
        }
    };
}
arities!();
arities!(A 0);
arities!(A 0, B 1);
arities!(A 0, B 1, C 2);
arities!(A 0, B 1, C 2, D 3);

macro_rules! rows {
    ($($t:ident $i:tt),+) => {
        impl<$($t: Cell),+> Row for ($($t,)+) {
            fn types() -> Vec<&'static str> { vec![$(<$t::Of as Value>::TYPE),+] }
            #[allow(non_snake_case)]
            fn columns(rows: Vec<Self>) -> Vec<ArrayRef> {
                let ($(mut $t,)+) = ($(Vec::<Option<$t::Of>>::with_capacity(rows.len()),)+);
                for row in rows {
                    $($t.push(row.$i.cell());)+
                }
                vec![$(<$t::Of as Value>::column($t)),+]
            }
        }
    };
}

rows!(A 0);
rows!(A 0, B 1);
rows!(A 0, B 1, C 2);
rows!(A 0, B 1, C 2, D 3);
rows!(A 0, B 1, C 2, D 3, E 4);
rows!(A 0, B 1, C 2, D 3, E 4, F 5);

fn data_type(name: &str) -> arrow_schema::DataType {
    use arrow_schema::DataType::*;
    match name {
        "Int64" => Int64,
        "Int32" => Int32,
        "Float64" => Float64,
        "Boolean" => Boolean,
        _ => Utf8,
    }
}

/// One function of an extension.
struct Function {
    name: String,
    arguments: Vec<&'static str>,
    returns: Option<&'static str>,
    columns: Vec<(String, &'static str)>,
    volatile: bool,
    run: Option<Run>,
    open: Option<Open>,
}

/// One clause of an extension (P1): its word, one line on it, and what it rewrites a statement's text into, given the word's
/// places in it.
struct Clause {
    word: String,
    about: String,
    run: Box<dyn Fn(&str, &[usize]) -> Result<String, String>>,
}

/// One job of an extension (P3): its name, how often it runs (`every`, read as a task's SCHEDULE is), one line on it, and
/// what it does, the SQL to run in order.
struct Job {
    name: String,
    every: String,
    about: String,
    run: Box<dyn Fn() -> Result<Vec<String>, String>>,
}

/// What an extension has: its name, its version, its functions, the hosts its requests reach, the secrets and the places of
/// files it reads, its settings, and its jobs.
pub struct Extension {
    name: String,
    version: String,
    functions: Vec<Function>,
    network: Vec<String>,
    secrets: Vec<String>,
    files: Vec<String>,
    settings: Vec<(String, &'static str, Option<String>, String)>,
    requires: Vec<(String, String)>,
    jobs: Vec<Job>,
    clauses: Vec<Clause>,
}

impl Extension {
    /// An extension of this name and version, with no functions yet.
    pub fn new(name: &str, version: &str) -> Self { Extension { name: name.into(), version: version.into(), functions: vec![], network: vec![], secrets: vec![], files: vec![], settings: vec![], requires: vec![], jobs: vec![], clauses: vec![] } }

    /// A job: a task of the extension's own, run as its role every `every` (a SCHEDULE: `'1 hour'`, `'cron 0 2 * * *'`). `run`
    /// answers the SQL to run, in order; an empty list is nothing to do. INSTALL makes it a task named `<extension>_<name>`.
    /// A tick that failed halfway is tried again, and a statement that landed is known by its text and passed over: so answer
    /// the same text for the same work. A time worked out here differs at each try and lands twice; write `now()` in the SQL.
    /// Needs `export_all!`.
    pub fn job(mut self, name: &str, every: &str, about: &str, run: impl Fn() -> Result<Vec<String>, String> + 'static) -> Self {
        self.jobs.push(Job { name: name.into(), every: every.into(), about: about.into(), run: Box::new(run) });
        self
    }

    /// A clause (P1): a word a statement may carry, anywhere Pondra's SQL is read (`FROM t SESSIONIZE BY user`). `run` is given the
    /// whole statement's text and the byte offsets of the word in it (outside strings, comments and quoted names), and answers the
    /// whole statement in Pondra's SQL, or the text it was given when the word is no clause here (a column named so). Its answer
    /// is the same for the same text, in every session and at every door: so `run` reads nothing but its arguments. Needs `export_all!`.
    pub fn clause(mut self, word: &str, about: &str, run: impl Fn(&str, &[usize]) -> Result<String, String> + 'static) -> Self {
        self.clauses.push(Clause { word: word.into(), about: about.into(), run: Box::new(run) });
        self
    }

    /// An installed extension this one needs, at a version in `version`'s range (`>=1.2, <2`; a bare `1.2` is `>=1.2, <2`;
    /// empty: any). It is installed only once that one is, at a fitting version, and no INSTALL or UNINSTALL leaves it
    /// without it (`UNINSTALL … CASCADE` takes it too).
    pub fn requires(mut self, name: &str, version: &str) -> Self {
        self.requires.push((name.into(), version.into()));
        self
    }

    /// The hosts its requests reach (`api.example.com`, with `:port` when it isn't 443): it is installed only when its
    /// INSTALL grants each, `WITH (network = 'api.example.com')`.
    pub fn network<const N: usize>(mut self, hosts: [&str; N]) -> Self {
        self.network.extend(hosts.iter().map(|h| h.to_string()));
        self
    }

    /// A secret of the lake its functions read (`secret(name)`): it is installed only when its INSTALL lends it, `WITH
    /// (secrets = 'name')`.
    pub fn secret(mut self, name: &str) -> Self {
        self.secrets.push(name.into());
        self
    }

    /// The places its files are read from (`s3://maps/`, `@tiles/`): it is installed only when its INSTALL grants a prefix of
    /// each, `WITH (files = 's3://maps/')`. Read with `file_size` and `read_file`.
    pub fn files<const N: usize>(mut self, places: [&str; N]) -> Self {
        self.files.extend(places.iter().map(|p| p.to_string()));
        self
    }

    /// A setting a session sets as `SET <extension>.<name> = …`: of type `kind` (`text`, `int`, `float` or `bool`, checked as
    /// it is set), `default` where a session didn't set it, `about` in one line for `SHOW ALL`. Read with `setting(name)`.
    pub fn setting(mut self, name: &str, kind: &'static str, default: Option<&str>, about: &str) -> Self {
        self.settings.push((name.into(), kind, default.map(str::to_string), about.into()));
        self
    }

    /// A scalar function: SQL calls `name(…)` with one argument per closure parameter, each row once.
    pub fn scalar<M>(mut self, name: &str, f: impl Scalar<M>) -> Self {
        fn types<M, F: Scalar<M>>(_: &F) -> (Vec<&'static str>, &'static str) { (F::arguments(), F::returns()) }
        let (arguments, returns) = types(&f);
        self.functions.push(Function { name: name.into(), arguments, returns: Some(returns), columns: vec![], volatile: false, run: Some(f.run()), open: None });
        self
    }

    /// A table function: `SELECT * FROM name(…)` gives the closure's rows, its tuples' values in the columns named here.
    pub fn table<M, const N: usize>(mut self, name: &str, columns: [&str; N], f: impl Table<M>) -> Self {
        fn types<M, F: Table<M>>(_: &F) -> (Vec<&'static str>, Vec<&'static str>) { (F::arguments(), F::types()) }
        let (arguments, kinds) = types(&f);
        assert_eq!(kinds.len(), N, "{name}: {N} column names for rows of {} values", kinds.len());
        let names: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
        let columns = names.iter().cloned().zip(kinds).collect();
        self.functions.push(Function { name: name.into(), arguments, returns: None, columns, volatile: false, run: None, open: Some(f.open(names)) });
        self
    }

    /// Marks the function added last volatile: called again for each batch, never taken as a constant.
    pub fn volatile(mut self) -> Self {
        if let Some(f) = self.functions.last_mut() {
            f.volatile = true;
        }
        self
    }

    fn describe(&self) -> String {
        let text = quoted;
        let functions: Vec<String> = self.functions.iter().map(|f| {
            let arguments = f.arguments.iter().map(|a| text(a)).collect::<Vec<_>>().join(", ");
            let shape = match f.returns {
                Some(r) => format!("\"returns\": {}", text(r)),
                None => format!("\"columns\": [{}]", f.columns.iter().map(|(n, t)| format!("{{\"name\": {}, \"type\": {}}}", text(n), text(t))).collect::<Vec<_>>().join(", ")),
            };
            format!("{{\"name\": {}, \"arguments\": [{arguments}], {shape}, \"volatile\": {}}}", text(&f.name), f.volatile)
        }).collect();
        let network = self.network.iter().map(|h| text(h)).collect::<Vec<_>>().join(", ");
        let settings: Vec<String> = self.settings.iter().map(|(name, kind, default, about)| {
            let default = default.as_deref().map_or("null".to_string(), text);
            format!("{{\"name\": {}, \"type\": {}, \"default\": {default}, \"about\": {}}}", text(name), text(kind), text(about))
        }).collect();
        let secrets = self.secrets.iter().map(|n| text(n)).collect::<Vec<_>>().join(", ");
        let files = self.files.iter().map(|p| text(p)).collect::<Vec<_>>().join(", ");
        let requires: Vec<String> = self.requires.iter().map(|(n, v)| format!("{{\"name\": {}, \"version\": {}}}", text(n), text(v))).collect();
        let jobs: Vec<String> = self.jobs.iter().map(|j| format!("{{\"name\": {}, \"every\": {}, \"about\": {}}}", text(&j.name), text(&j.every), text(&j.about))).collect();
        let clauses: Vec<String> = self.clauses.iter().map(|c| format!("{{\"word\": {}, \"about\": {}}}", text(&c.word), text(&c.about))).collect();
        format!("{{\"name\": {}, \"version\": {}, \"network\": [{network}], \"secrets\": [{secrets}], \"files\": [{files}], \"settings\": [{}], \"requires\": [{}], \"jobs\": [{}], \"clauses\": [{}], \"functions\": [{}]}}", text(&self.name), text(&self.version), settings.join(", "), requires.join(", "), jobs.join(", "), clauses.join(", "), functions.join(", "))
    }
}

/// A string as JSON writes it: quoted, with its quotes, backslashes and line breaks escaped.
fn quoted(s: &str) -> String { format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n").replace('\r', "\\r")) }

thread_local! {
    static CALLS: RefCell<(u32, HashMap<u32, Box<dyn Iterator<Item = Result<RecordBatch, String>>>>)> = RefCell::new((0, HashMap::new()));
}

fn read(bytes: &[u8]) -> Result<RecordBatch, String> {
    let mut reader = StreamReader::try_new(bytes, None).map_err(|e| e.to_string())?;
    reader.next().ok_or("an empty batch")?.map_err(|e| e.to_string())
}

fn write(batch: &RecordBatch) -> Result<Vec<u8>, String> {
    let mut out = vec![];
    let mut writer = StreamWriter::try_new(&mut out, &batch.schema()).map_err(|e| e.to_string())?;
    writer.write(batch).map_err(|e| e.to_string())?;
    writer.finish().map_err(|e| e.to_string())?;
    drop(writer);
    Ok(out)
}

/// What `export!` calls: the world's exports, answered from your extension.
#[doc(hidden)]
pub mod run {
    use super::*;

    pub fn describe(e: &Extension) -> String { e.describe() }

    pub fn call(e: &Extension, name: &str, batch: &[u8]) -> Result<Vec<u8>, String> {
        let f = e.functions.iter().find(|f| f.name == name).and_then(|f| f.run.as_ref()).ok_or_else(|| format!("{} has no function {name}", e.name))?;
        let batch = read(batch)?;
        let column = f(batch.columns(), batch.num_rows())?;
        let schema = Arc::new(Schema::new(vec![Field::new("out", column.data_type().clone(), true)]));
        write(&RecordBatch::try_new(schema, vec![column]).map_err(|e| e.to_string())?)
    }

    pub fn open(e: &Extension, name: &str, arguments: &[u8]) -> Result<u32, String> {
        let f = e.functions.iter().find(|f| f.name == name).and_then(|f| f.open.as_ref()).ok_or_else(|| format!("{} has no table function {name}", e.name))?;
        let rows = f(read(arguments)?.columns())?;
        Ok(CALLS.with(|c| {
            let (next, calls) = &mut *c.borrow_mut();
            *next += 1;
            calls.insert(*next, rows);
            *next
        }))
    }

    pub fn next(handle: u32) -> Result<Option<Vec<u8>>, String> {
        let batch = CALLS.with(|c| c.borrow_mut().1.get_mut(&handle).map(|rows| rows.next()));
        match batch {
            None => Err(format!("no call {handle}")),
            Some(None) => Ok(None),
            Some(Some(batch)) => write(&batch?).map(Some),
        }
    }

    pub fn close(handle: u32) { CALLS.with(|c| c.borrow_mut().1.remove(&handle)); }

    /// The clause `word` of the statement `text`, rewritten at the places `at` (byte offsets), by the clause's `run`.
    pub fn clause(e: &Extension, word: &str, text: &str, at: &[u32]) -> Result<String, String> {
        let c = e.clauses.iter().find(|c| c.word == word).ok_or_else(|| format!("{} has no clause {word}", e.name))?;
        let at: Vec<usize> = at.iter().map(|&p| p as usize).collect();
        (c.run)(text, &at)
    }

    /// The job `name`'s answer: `{"sql": [...]}`, the statements its `run` gave.
    pub fn job(e: &Extension, name: &str) -> Result<String, String> {
        let j = e.jobs.iter().find(|j| j.name == name).ok_or_else(|| format!("{} has no job {name}", e.name))?;
        let sql: Vec<String> = (j.run)()?.iter().map(|s| quoted(s)).collect();
        Ok(format!("{{\"sql\": [{}]}}", sql.join(", ")))
    }
}

/// Makes the function `$make` (`fn() -> Extension`) your extension: the component's exports, answered from it.
#[macro_export]
macro_rules! export {
    ($make:path) => {
        #[doc(hidden)]
        struct __PondraExtension;

        impl __PondraExtension {
            fn with<T>(f: impl FnOnce(&$crate::Extension) -> T) -> T {
                thread_local! { static MADE: $crate::Extension = $make(); }
                MADE.with(f)
            }
        }

        impl $crate::bindings::Guest for __PondraExtension {
            fn describe() -> String { Self::with($crate::run::describe) }
            fn call(name: String, batch: Vec<u8>) -> Result<Vec<u8>, String> { Self::with(|e| $crate::run::call(e, &name, &batch)) }
            fn open(name: String, arguments: Vec<u8>) -> Result<u32, String> { Self::with(|e| $crate::run::open(e, &name, &arguments)) }
            fn next(handle: u32) -> Result<Option<Vec<u8>>, String> { $crate::run::next(handle) }
            fn close(handle: u32) { $crate::run::close(handle) }
        }

        $crate::bindings::__export_world!(__PondraExtension);
    };
}

/// Makes the function `$make` (`fn() -> Extension`) your extension, which runs jobs and carries clauses too (`Extension::job`,
/// `Extension::clause`): `export!`, and the component also exports `job` and `clause`. A part with neither is better with `export!`:
/// it exports no `job` nor `clause`, and a Pondra needn't ask. A job or clause a part doesn't have is answered "has no …".
#[macro_export]
macro_rules! export_all {
    ($make:path) => {
        #[doc(hidden)]
        struct __PondraExtension;

        impl __PondraExtension {
            fn with<T>(f: impl FnOnce(&$crate::Extension) -> T) -> T {
                thread_local! { static MADE: $crate::Extension = $make(); }
                MADE.with(f)
            }
        }

        impl $crate::all_bindings::Guest for __PondraExtension {
            fn describe() -> String { Self::with($crate::run::describe) }
            fn call(name: String, batch: Vec<u8>) -> Result<Vec<u8>, String> { Self::with(|e| $crate::run::call(e, &name, &batch)) }
            fn open(name: String, arguments: Vec<u8>) -> Result<u32, String> { Self::with(|e| $crate::run::open(e, &name, &arguments)) }
            fn next(handle: u32) -> Result<Option<Vec<u8>>, String> { $crate::run::next(handle) }
            fn close(handle: u32) { $crate::run::close(handle) }
            fn job(name: String) -> Result<String, String> { Self::with(|e| $crate::run::job(e, &name)) }
            fn clause(word: String, text: String, at: Vec<u32>) -> Result<String, String> { Self::with(|e| $crate::run::clause(e, &word, &text, &at)) }
        }

        $crate::all_bindings::__export_world_with_all!(__PondraExtension);
    };
}
