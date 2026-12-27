//! The host of extensions' WebAssembly parts (ADR-075 §2, E2a in designs/extensions-before-1-0.md): Wasmtime with the
//! component model, calling the world in `wit/extension.wit`. A part is compiled once per Wasmtime release and kept on disk
//! by its SHA-256 (`compiled`), and each call runs in a store of its own, so no call sees another's memory and a part holds
//! nothing between batches. A part imports only the capabilities this Pondra offers (`OFFERED`: the node's log and the
//! clock, E5, and requests to the hosts its grants name, its own settings, the secrets its grants lend it and the files
//! under the places they name, step 15-4: `http`, `settings`, `secret`, `files`); one that imports any other is refused by
//! the import's name when it is loaded (ADR-075 §3). Arguments and answers cross as Arrow IPC.
use crate::codes::coded;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use wasmtime::component::{Component, Linker};
use wasmtime::{Config, Engine, Store};

wasmtime::component::bindgen!({ path: "wit", world: "extension" });

/// An extension's file format as DataFusion reads and writes files (step 15-6).
pub(crate) mod format;

/// An extension's requests to the hosts its grants name (`pondra:http`, step 15-4).
pub(crate) mod http;

/// An extension's reads of files under the places its grants name, as its caller may read them (`pondra:files`, step 15-4).
mod files;
pub(crate) use files::under;

/// The world of an extension with table functions too (`open`, `next`, `close`): asked for only when `describe()` names one.
mod tables {
    wasmtime::component::bindgen!({ path: "wit", world: "extension-with-tables", with: {
        "pondra:log/log": super::pondra::log::log,
        "pondra:clock/clock": super::pondra::clock::clock,
        "pondra:http/http": super::pondra::http::http,
        "pondra:settings/settings": super::pondra::settings::settings,
        "pondra:secret/secret": super::pondra::secret::secret,
        "pondra:files/files": super::pondra::files::files,
    } });
}

/// The world of an extension with statements too (`statement`): asked for only when `describe()` names one (step 15-5).
mod with_statements {
    wasmtime::component::bindgen!({ path: "wit", world: "extension-with-statements", with: {
        "pondra:log/log": super::pondra::log::log,
        "pondra:clock/clock": super::pondra::clock::clock,
        "pondra:http/http": super::pondra::http::http,
        "pondra:settings/settings": super::pondra::settings::settings,
        "pondra:secret/secret": super::pondra::secret::secret,
        "pondra:files/files": super::pondra::files::files,
    } });
}

/// The world of an extension with aggregates too (`update`, `merge`, `finish`): asked for only when `describe()` names one
/// (step 15-5c).
mod with_aggregates {
    wasmtime::component::bindgen!({ path: "wit", world: "extension-with-aggregates", with: {
        "pondra:log/log": super::pondra::log::log,
        "pondra:clock/clock": super::pondra::clock::clock,
        "pondra:http/http": super::pondra::http::http,
        "pondra:settings/settings": super::pondra::settings::settings,
        "pondra:secret/secret": super::pondra::secret::secret,
        "pondra:files/files": super::pondra::files::files,
    } });
}

/// The world of an extension with jobs too (`job`): asked for only when `describe()` names one (P3).
mod with_jobs {
    wasmtime::component::bindgen!({ path: "wit", world: "extension-with-jobs", with: {
        "pondra:log/log": super::pondra::log::log,
        "pondra:clock/clock": super::pondra::clock::clock,
        "pondra:http/http": super::pondra::http::http,
        "pondra:settings/settings": super::pondra::settings::settings,
        "pondra:secret/secret": super::pondra::secret::secret,
        "pondra:files/files": super::pondra::files::files,
    } });
}

/// The world of an extension with clauses too (`clause`): asked for only when `describe()` names one (P1).
mod with_clauses {
    wasmtime::component::bindgen!({ path: "wit", world: "extension-with-clauses", with: {
        "pondra:log/log": super::pondra::log::log,
        "pondra:clock/clock": super::pondra::clock::clock,
        "pondra:http/http": super::pondra::http::http,
        "pondra:settings/settings": super::pondra::settings::settings,
        "pondra:secret/secret": super::pondra::secret::secret,
        "pondra:files/files": super::pondra::files::files,
    } });
}

/// The world of an extension with file formats too (`infer`, `read-*`, `write-*`): asked for only when `describe()` names
/// one (step 15-6).
mod with_formats {
    wasmtime::component::bindgen!({ path: "wit", world: "extension-with-file-formats", with: {
        "pondra:log/log": super::pondra::log::log,
        "pondra:clock/clock": super::pondra::clock::clock,
        "pondra:http/http": super::pondra::http::http,
        "pondra:settings/settings": super::pondra::settings::settings,
        "pondra:secret/secret": super::pondra::secret::secret,
        "pondra:files/files": super::pondra::files::files,
    } });
}

/// The capabilities this Pondra offers an extension's part, each a package versioned on its own (`wit/deps`). A part that
/// imports any other is refused by its name (`load`); an import's `@2`, if one comes, is offered beside its `@1`.
pub const OFFERED: [&str; 7] = ["pondra:log/log@1.0.0", "pondra:clock/clock@1.0.0", HTTP, SETTINGS, SECRET, FILES, REQUEST];

/// The clock, requests and files: every function of a part that imports one is volatile, whatever its `describe()` says
/// (ADR-075 §2), so a spread query never takes two nodes' times, or two answers of a server's, as one, and no answer that
/// read a file outside the lake is remembered past the file's next change.
const VOLATILE: [&str; 3] = ["pondra:clock/clock@1.0.0", HTTP, FILES];

/// Requests (step 15-4): a part that imports it names the hosts it reaches (`describe()`'s `network`), which its INSTALL
/// grants (`Loaded::network`).
const HTTP: &str = "pondra:http/http@1.0.0";

/// Its own settings (step 15-4): a part that imports it declares them (`describe()`'s `settings`), which a session sets
/// under the extension's name (`SET h3.resolution = 9`) and its calls read (`Loaded::set`).
const SETTINGS: &str = "pondra:settings/settings@1.0.0";

/// The lake's secrets (step 15-4): a part that imports it names those it reads (`describe()`'s `secrets`), which its INSTALL
/// grants by name and its calls read as the lake keeps them (`Loaded::granted`).
const SECRET: &str = "pondra:secret/secret@1.0.0";

/// Files outside the lake (step 15-4): a part that imports it may name the places it reads (`describe()`'s `files`), which its
/// INSTALL grants a prefix of, and reads a file only under a granted place and only as its caller may (`Loaded::called_by`).
const FILES: &str = "pondra:files/files@1.0.0";

/// The caller's own SQL (step 15-4): a part whose `describe()` names statements may import it, and its `query` answers only
/// while the part carries one out, as the statement's caller reads (`Loaded::asked_by`).
const REQUEST: &str = "pondra:request/request@1.0.0";

/// `OFFERED` in words: `a, b and c`.
fn offered() -> String {
    match OFFERED.split_last() {
        Some((last, [])) => last.to_string(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
        None => String::new(),
    }
}

/// The lines a call may write to the node's log (`pondra:log`); past them it writes one line saying how many more it had.
const LINES: u32 = 100;

/// One function an extension has, as its `describe()` says: a scalar's answer is `returns`; a table function's rows have
/// `columns` (and its `returns` is Null); an aggregate's groups each keep a row of its `state` columns (step 15-5c).
#[derive(Debug, Clone, PartialEq)]
pub struct Function {
    pub name: String,
    pub arguments: Vec<DataType>,
    pub returns: DataType,
    pub volatile: bool,
    pub columns: Vec<(String, DataType)>,
    pub state: Vec<DataType>,
}

impl Function {
    pub fn is_table(&self) -> bool { !self.columns.is_empty() }

    pub fn is_aggregate(&self) -> bool { !self.state.is_empty() }

    /// A table function's rows' schema.
    pub fn schema(&self) -> Arc<Schema> { Arc::new(Schema::new(self.columns.iter().map(|(n, t)| Field::new(n, t.clone(), true)).collect::<Vec<_>>())) }
}

/// An extension's WebAssembly part, compiled and ready to call: its name and version, its functions, and the kinds of object,
/// statements and file formats it adds (`describe()`'s `kinds`, `statements` and `file_formats`, kept in its record:
/// `extension::Installed`); the hosts it asks to reach, the secrets it asks to read and the places of files it reads
/// (`describe()`'s `network`, `secrets` and `files`), and what its calls are given (`Given`: none as loaded, a lake's record
/// grants them).
#[derive(Clone)]
pub struct Loaded {
    pub name: String,
    pub version: String,
    pub functions: Vec<Function>,
    pub kinds: Vec<crate::extension::KindAdded>,
    pub statements: Vec<crate::extension::StatementAdded>,
    pub formats: Vec<crate::ext_names::FormatAdded>,
    pub asks: Vec<String>,
    pub secrets: Vec<String>,
    pub files: Vec<String>,
    pub settings: Vec<crate::extension::SettingAdded>,
    /// What it requires of the other installed extensions (P2, `describe()`'s `requires`): INSTALL checks it (`extension`).
    pub requires: Vec<crate::ext_requires::Requires>,
    /// The jobs it runs (P3, `describe()`'s `jobs`): each a task of its extension's, run as its role (`ext_jobs`).
    pub jobs: Vec<crate::extension::JobAdded>,
    /// The clauses it adds (P1, `describe()`'s `clauses`): each word a statement may carry, which `clause` rewrites.
    pub clauses: Vec<crate::extension::ClauseAdded>,
    given: Given,
    pre: ExtensionPre<Held>,
    tables: Option<tables::ExtensionWithTablesPre<Held>>,
    said: Option<with_statements::ExtensionWithStatementsPre<Held>>,
    folds: Option<with_aggregates::ExtensionWithAggregatesPre<Held>>,
    formatted: Option<with_formats::ExtensionWithFileFormatsPre<Held>>,
    jobbed: Option<with_jobs::ExtensionWithJobsPre<Held>>,
    clausal: Option<with_clauses::ExtensionWithClausesPre<Held>>,
}

impl std::fmt::Debug for Loaded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{} {}", self.name, self.version) }
}

/// What a part's calls are given beside their arguments, kept once and shared by every call's store (step 15-4): the hosts
/// its requests reach (`pondra:http`), the secrets it is lent (`pondra:secret`) and the places its files are read from
/// (`pondra:files`), each as a lake's record of it grants them (`Loaded::granted`); its settings' values (`pondra:settings`),
/// each its default as loaded and what a session set over it (`Loaded::set`); what reads a file as the call's caller may
/// (`Loaded::called_by`); and what answers a statement's queries as its caller (`Loaded::asked_by`). (No `Debug`: a secret's fields are never written out.)
#[derive(Clone, Default)]
struct Given {
    network: Arc<[String]>,
    values: Arc<[(String, String)]>,
    secrets: Arc<[Lent]>,
    files: Arc<[String]>,
    reader: Option<Arc<dyn Reads>>,
    asker: Option<Arc<dyn Asks>>,
}

/// What reads a file for a part's calls (`pondra:files`, step 15-4), as the caller of the query or statement that called it
/// may read it (`ext_host::call::Caller`). Its futures run on the extensions' own runtime (`http::wait`), each within its call's
/// time.
pub trait Reads: Send + Sync {
    /// The file's size in bytes.
    fn size(&self, url: String) -> futures::future::BoxFuture<'static, Result<u64>>;
    /// The file's bytes in `range` (fewer at its end).
    fn read(&self, url: String, range: std::ops::Range<u64>) -> futures::future::BoxFuture<'static, Result<bytes::Bytes>>;
}

/// What answers a statement's queries (`pondra:request`, step 15-4): read-only SQL as the statement's caller, with the
/// caller's rights (`ext_host::call::Asker`), waited for from the call's own thread.
pub trait Asks: Send + Sync {
    /// `sql`'s rows as Arrow IPC stream bytes, by `until`, at most `room` bytes of them; or why not, coded.
    fn query(&self, sql: String, until: crate::clock::Instant, room: usize) -> Result<Vec<u8>>;
}

/// A secret a part is lent, by its name: its fields (and `type`) as the lake kept them when its query was planned, or why
/// its calls can't read it (gone, or sealed by a key this node doesn't have).
pub type Lent = (String, std::result::Result<Vec<(String, String)>, String>);

/// How often the engine's epoch ticks: a call past its time is stopped within a tick of it, at its next loop or call.
const TICK: std::time::Duration = std::time::Duration::from_millis(10);

/// The process's Wasmtime: compiled code is the engine's, so one is shared by every node in a process. Its epoch ticks on a
/// thread of its own (`TICK`), which is how a call that runs past its time is stopped (epoch interruption, E2c).
fn engine() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(|| {
        let mut config = Config::new();
        config.wasm_component_model(true);
        config.epoch_interruption(true);
        let engine = Engine::new(&config).expect("Wasmtime's engine");
        let ticking = engine.weak();
        std::thread::Builder::new()
            .name("pondra-wasm-epoch".into())
            .spawn(move || {
                while let Some(engine) = ticking.upgrade() {
                    engine.increment_epoch();
                    drop(engine);
                    std::thread::sleep(TICK);
                }
            })
            .expect("the extensions' clock thread");
        engine
    })
}

/// A call's limits: its part's memory (`PONDRA_EXTENSION_MB`, 256), and its time for one batch (`PONDRA_EXTENSION_SECS`, 30),
/// each the node's admin's, read when the call starts (`now`).
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub mb: usize,
    pub secs: f64, // (fractions too: `PONDRA_EXTENSION_SECS`)
}

/// A batch's time as the engine's epoch deadline: in ticks, at least one.
fn ticks(secs: f64) -> u64 { ((secs * 1000.0 / TICK.as_millis() as f64).ceil() as u64).max(1) }

impl Limits {
    pub fn now() -> Self { Limits { mb: crate::env::value::<usize>("PONDRA_EXTENSION_MB"), secs: crate::env::secs("PONDRA_EXTENSION_SECS").as_secs_f64() } }
}

/// What a call's store holds: its memory's limit and whether the call reached it, for its log lines the extension's name
/// and how many it wrote, and for its requests the hosts its grants name and when its time ends.
struct Held {
    max_bytes: usize,
    /// The bytes of every linear memory the call's part has grown, and of its tables' elements, together.
    memory: usize,
    full: bool,
    who: String,
    lines: u32,
    until: crate::clock::Instant,
    given: Given,
}

impl pondra::log::log::Host for Held {
    fn write(&mut self, level: pondra::log::log::Level, message: String) {
        use pondra::log::log::Level;
        self.lines += 1;
        if self.lines > LINES {
            return; // (counted: said once, when the call ends)
        }
        let level = match level {
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
        };
        let cut: String = message.chars().take(1000).collect::<String>().replace(['\n', '\r'], " ");
        said(format!("extension {}: {level}: {cut}", self.who));
    }
}

impl pondra::clock::clock::Host for Held {
    fn now(&mut self) -> i64 { crate::log::now_us() as i64 } // (the node's clock, in microseconds since 1970)
}

impl pondra::http::http::Host for Held {
    fn fetch(&mut self, request: pondra::http::http::Request) -> Result<pondra::http::http::Response, pondra::http::http::Error> {
        let room = self.max_bytes.saturating_sub(self.memory);
        http::fetch(request, http::Reach { who: self.who.clone(), network: self.given.network.clone(), until: self.until, room })
    }
}

impl pondra::settings::settings::Host for Held {
    fn get(&mut self, name: String) -> Option<String> { self.given.values.iter().find(|(n, _)| *n == name).map(|(_, v)| v.clone()) }
}

impl pondra::files::files::Host for Held {
    fn size(&mut self, url: String) -> std::result::Result<u64, String> { files::size(url, self.reach()) }

    fn read(&mut self, url: String, offset: u64, length: u64) -> std::result::Result<Vec<u8>, String> { files::read(url, offset..offset.saturating_add(length), self.reach()) }
}

impl Held {
    /// What a call's file reads may reach (`files::Reach`): the places granted, read as its caller may, within its time and
    /// the bytes its memory has room for.
    fn reach(&self) -> files::Reach {
        files::Reach { who: self.who.clone(), files: self.given.files.clone(), reader: self.given.reader.clone(), until: self.until, room: self.max_bytes.saturating_sub(self.memory) }
    }
}

impl pondra::request::request::Host for Held {
    fn query(&mut self, sql: String) -> std::result::Result<Vec<u8>, String> {
        let Some(asker) = self.given.asker.clone() else {
            return Err(format!("{}'s query: a query is asked only while the extension carries out a statement (a function takes its rows as arguments)", self.who));
        };
        asker.query(sql, self.until, self.max_bytes.saturating_sub(self.memory)).map_err(|e| format!("{e:#}"))
    }
}

impl pondra::secret::secret::Host for Held {
    fn value(&mut self, name: String) -> std::result::Result<Vec<(String, String)>, String> {
        match self.given.secrets.iter().find(|(n, _)| *n == name) {
            Some((_, fields)) => fields.clone(),
            None => Err(format!("{} isn't lent the secret {name}: its INSTALL grants it, WITH (secrets = '{name}')", self.who)),
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if self.lines > LINES {
            said(format!("extension {}: {} more lines not written (a call writes at most {LINES})", self.who, self.lines - LINES));
        }
    }
}

/// A line an extension wrote, to the node's log (in a test, kept for it too).
fn said(line: String) {
    #[cfg(test)]
    SAID.with(|s| s.borrow_mut().push(line.clone()));
    eprintln!("{line}");
}

#[cfg(test)]
thread_local! {
    /// The lines extensions wrote on this thread, for the tests to read.
    static SAID: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// A call's limits over every memory and instance its part makes: the memories' bytes summed (a component may have several
/// linear memories, each of which was allowed the whole limit: audit 11-01 M2), and few instances, memories and tables.
impl wasmtime::ResourceLimiter for Held {
    fn memory_growing(&mut self, current: usize, desired: usize, _: Option<usize>) -> wasmtime::Result<bool> {
        let total = self.memory.saturating_add(desired.saturating_sub(current));
        if total > self.max_bytes {
            self.full = true; // (said by `stopped`: the call fails, the node goes on)
            wasmtime::bail!("an extension's memory past {} MB", self.max_bytes >> 20);
        }
        self.memory = total;
        Ok(true)
    }
    /// A table grows to 2^20 elements at most, and its elements count in the call's bytes, a pointer each (audit 11-02 L1:
    /// 64 tables of 2^20 held 512 MB past the limit).
    fn table_growing(&mut self, current: usize, desired: usize, _: Option<usize>) -> wasmtime::Result<bool> {
        if desired > 1 << 20 {
            return Ok(false);
        }
        let total = self.memory.saturating_add(desired.saturating_sub(current).saturating_mul(size_of::<usize>()));
        if total > self.max_bytes {
            self.full = true;
            wasmtime::bail!("an extension's tables past {} MB", self.max_bytes >> 20);
        }
        self.memory = total;
        Ok(true)
    }
    fn instances(&self) -> usize { 64 }
    fn memories(&self) -> usize { 16 }
    fn tables(&self) -> usize { 64 }
}

/// A store for one call of `who`'s part: nothing kept from another, its limits set, given what its part is (`Given`).
fn store(limits: Limits, who: &str, given: &Given) -> Store<Held> {
    let until = crate::clock::now() + std::time::Duration::from_secs_f64(limits.secs);
    let held = Held { max_bytes: limits.mb << 20, memory: 0, full: false, who: who.to_string(), lines: 0, until, given: given.clone() };
    let mut store = Store::new(engine(), held);
    store.limiter(|held| held);
    store.set_epoch_deadline(ticks(limits.secs));
    store
}

/// A call that stopped, said by why: past its time (57014, as a cancelled statement is), past its memory (53200, out of
/// memory), or a trap of its own (38000, as its own error is).
fn stopped(store: &Store<Held>, limits: Limits, name: &str, function: &str, e: wasmtime::Error) -> anyhow::Error {
    if matches!(e.downcast_ref::<wasmtime::Trap>(), Some(wasmtime::Trap::Interrupt)) {
        return coded("57014", format!("{name}'s {function} ran past {} s, its time for one batch (PONDRA_EXTENSION_SECS)", limits.secs));
    }
    if store.data().full {
        return coded("53200", format!("{name}'s {function} passed {} MB, an extension's memory (PONDRA_EXTENSION_MB)", limits.mb));
    }
    coded("38000", format!("{name}'s {function} stopped: {e:#}"))
}

/// Where compiled parts are kept: `PONDRA_CACHE_DIR`, else the user's cache folder; in a folder per Wasmtime release, whose
/// compiled code only that release reads. None: compiled at each load.
fn cache() -> Option<PathBuf> {
    let base = crate::env::get("PONDRA_CACHE_DIR").map(PathBuf::from).or_else(|| {
        crate::env::var_os("XDG_CACHE_HOME").map(PathBuf::from).or_else(|| crate::env::var_os("HOME").map(|h| PathBuf::from(h).join(".cache"))).map(|c| c.join("pondra"))
    })?;
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    engine().precompile_compatibility_hash().hash(&mut h);
    Some(base.join("extensions").join(format!("{:016x}", h.finish())))
}

/// `bytes` compiled: read back from the cache when this Wasmtime compiled them before, else compiled and kept there. A file
/// the cache can't read (another build's, cut short) is compiled again and replaced.
fn compiled(bytes: &[u8], sha256: &str) -> Result<Component> {
    // (a hash names the cache's file, and only a hash: a record's `sha256` is read from a bucket, and a path in it would load
    // a file elsewhere on this disk as native code. `ext_host::part` refuses such a record before this; anything else
    // that isn't a hash is compiled, and not cached)
    let file = cache().filter(|_| crate::extension::sha_ok(sha256)).map(|dir| dir.join(format!("{sha256}.cwasm")));
    if let Some(file) = file.as_ref().filter(|f| f.exists()) {
        // SAFETY: the file is this process's own compiled output, written whole and renamed into place below; Wasmtime checks
        // that it was compiled by this release with these settings before it runs any of it.
        if let Ok(c) = unsafe { Component::deserialize_file(engine(), file) } {
            return Ok(c);
        }
    }
    let component = Component::new(engine(), bytes).map_err(|e| coded("22023", format!("not a WebAssembly component Pondra can load: {e:#}")))?;
    if let (Some(file), Ok(code)) = (file, component.serialize()) {
        let kept = file.parent().map(std::fs::create_dir_all).transpose().and_then(|_| {
            let part = file.with_extension(format!("{}.part", uuid::Uuid::new_v4().simple()));
            std::fs::write(&part, code).and_then(|()| std::fs::rename(&part, &file))
        });
        if let Err(e) = kept {
            eprintln!("an extension's compiled code wasn't kept ({}): {e}", file.display()); // (it is compiled again next time)
        }
    }
    Ok(component)
}

/// Loads a part from its bytes: compiled (or read from the cache), linked against what this Pondra offers (`OFFERED`), and
/// asked what it has. A part that imports anything else is refused by the import's name and this Pondra's version (`needs
/// pondra:http/http@2.0.0, which Pondra 1.2.0 doesn't offer …`, 0A000: the caller names the extension); one whose `describe()` can't be read is
/// refused saying why. Every function of a part that imports the clock is volatile.
pub fn load(bytes: &[u8], sha256: &str) -> Result<Loaded> {
    let component = compiled(bytes, sha256)?;
    let imports: Vec<String> = component.component_type().imports(engine()).map(|(import, _)| import.to_string()).collect();
    if let Some(missing) = imports.iter().find(|i| !OFFERED.contains(&i.as_str())) {
        return Err(coded("0A000", format!("needs {missing}, which Pondra {} doesn't offer (it offers {}): make the part use one of those", env!("CARGO_PKG_VERSION"), offered())));
    }
    let mut linker: Linker<Held> = Linker::new(engine());
    Extension::add_to_linker::<Held, wasmtime::component::HasSelf<Held>>(&mut linker, |held| held)?;
    let instance_pre = linker.instantiate_pre(&component)?;
    let pre = ExtensionPre::new(instance_pre.clone())?;
    let limits = Limits::now();
    let mut store = store(limits, "(loading)", &Given::default());
    let said = match pre.instantiate(&mut store).and_then(|i| i.call_describe(&mut store)) {
        Ok(said) => said,
        Err(e) => return Err(stopped(&store, limits, "the extension", "describe()", e)),
    };
    let Said { name, version, mut functions, kinds, statements, formats, asks, secrets, files, settings, requires, jobs, clauses } = described(&said)?;
    if imports.iter().any(|i| VOLATILE.contains(&i.as_str())) {
        functions.iter_mut().for_each(|f| f.volatile = true);
    }
    if !asks.is_empty() && !imports.iter().any(|i| i == HTTP) {
        return Err(coded("22023", format!("{name}'s describe() names hosts it reaches (\"network\": {}), but it doesn't import {HTTP}", asks.join(", "))));
    }
    if let Some(first) = settings.first().filter(|_| !imports.iter().any(|i| i == SETTINGS)) {
        return Err(coded("22023", format!("{name}'s describe() declares settings ({}.{} …), but it doesn't import {SETTINGS}", name, first.name)));
    }
    if !secrets.is_empty() && !imports.iter().any(|i| i == SECRET) {
        return Err(coded("22023", format!("{name}'s describe() names secrets it reads (\"secrets\": {}), but it doesn't import {SECRET}", secrets.join(", "))));
    }
    if statements.is_empty() && jobs.is_empty() && imports.iter().any(|i| i == REQUEST) {
        return Err(coded("22023", format!("{name} imports {REQUEST}, which a statement or a job asks queries by, but its describe() names no statements or jobs: a function takes the rows it needs as its arguments")));
    }
    if !files.is_empty() && !imports.iter().any(|i| i == FILES) {
        return Err(coded("22023", format!("{name}'s describe() names places it reads files from (\"files\": {}), but it doesn't import {FILES}", files.join(", "))));
    }
    let given = Given { values: settings.iter().filter_map(|s| Some((s.name.clone(), s.default.clone()?))).collect(), ..Given::default() };
    let tables = match functions.iter().filter(|f| f.is_table()).map(|f| f.name.as_str()).collect::<Vec<_>>() {
        none if none.is_empty() => None,
        named => Some(tables::ExtensionWithTablesPre::new(instance_pre.clone()).map_err(|e| {
            coded("22023", format!("{name}'s describe() names table functions ({}), but it doesn't export open, next and close: {e:#}", named.join(", ")))
        })?),
    };
    let said = match statements.first() {
        None => None,
        Some(s) => Some(with_statements::ExtensionWithStatementsPre::new(instance_pre.clone()).map_err(|e| {
            coded("22023", format!("{name}'s describe() names statements ({} …), but it doesn't export statement: {e:#}", s.words.join(" ")))
        })?),
    };
    let folds = match functions.iter().filter(|f| f.is_aggregate()).map(|f| f.name.as_str()).collect::<Vec<_>>() {
        none if none.is_empty() => None,
        named => Some(with_aggregates::ExtensionWithAggregatesPre::new(instance_pre.clone()).map_err(|e| {
            coded("22023", format!("{name}'s describe() names aggregates ({}), but it doesn't export update, merge and finish: {e:#}", named.join(", ")))
        })?),
    };
    let formatted = match formats.iter().map(|f| f.name.as_str()).collect::<Vec<_>>() {
        none if none.is_empty() => None,
        named => Some(with_formats::ExtensionWithFileFormatsPre::new(instance_pre.clone()).map_err(|e| {
            coded("22023", format!("{name}'s describe() names file formats ({}), but it doesn't export infer, read-open, read-chunk, read-close, write-open, write-batch and write-finish: {e:#}", named.join(", ")))
        })?),
    };
    let jobbed = match jobs.first() {
        None => None,
        Some(j) => Some(with_jobs::ExtensionWithJobsPre::new(instance_pre.clone()).map_err(|e| {
            coded("22023", format!("{name}'s describe() names jobs ({} …), but it doesn't export job: {e:#}", j.name))
        })?),
    };
    let clausal = match clauses.first() {
        None => None,
        Some(c) => Some(with_clauses::ExtensionWithClausesPre::new(instance_pre.clone()).map_err(|e| {
            coded("22023", format!("{name}'s describe() names clauses ({} …), but it doesn't export clause: {e:#}", c.word))
        })?),
    };
    Ok(Loaded { name, version, functions, kinds, statements, formats, asks, secrets, files, settings, requires, jobs, clauses, given, pre, tables, said, folds, formatted, jobbed, clausal })
}

/// What `describe()` says.
struct Said {
    name: String,
    version: String,
    functions: Vec<Function>,
    kinds: Vec<crate::extension::KindAdded>,
    statements: Vec<crate::extension::StatementAdded>,
    formats: Vec<crate::ext_names::FormatAdded>,
    asks: Vec<String>,
    secrets: Vec<String>,
    files: Vec<String>,
    settings: Vec<crate::extension::SettingAdded>,
    requires: Vec<crate::ext_requires::Requires>,
    jobs: Vec<crate::extension::JobAdded>,
    clauses: Vec<crate::extension::ClauseAdded>,
}

/// `describe()`'s JSON: the name, version and functions, each type Arrow's as written (`Int64`, `Utf8`), and the kinds of
/// object, statements (none before 15-5) and file formats (none before 15-6) it adds. Fields a host doesn't know are passed
/// over, as the world says. tools/surface.py reads the fields from this function's `v[…]`, `f[…]`, `c[…]`, `a[…]`, `k[…]`,
/// `s[…]`, `d[…]`, `e[…]` and `l[…]`: keep those names.
fn described(json: &str) -> Result<Said> {
    let v: serde_json::Value = serde_json::from_str(json).context("describe() isn't JSON")?;
    let text = |v: &serde_json::Value, k: &str| v[k].as_str().map(str::to_string).with_context(|| format!("describe() has no \"{k}\""));
    let ty = |t: &serde_json::Value| -> Result<DataType> {
        let t = t.as_str().context("a type is a string")?;
        t.parse::<DataType>().map_err(|_| coded("22023", format!("describe() names a type Pondra doesn't know: {t}")))
    };
    let mut functions = vec![];
    for f in v["functions"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let arguments = f["arguments"].as_array().map(Vec::as_slice).unwrap_or_default().iter().map(ty).collect::<Result<_>>()?;
        let mut columns = vec![];
        for c in f["columns"].as_array().map(Vec::as_slice).unwrap_or_default() {
            columns.push((text(c, "name")?, ty(&c["type"])?));
        }
        let returns = if columns.is_empty() { ty(&f["returns"])? } else { DataType::Null };
        functions.push(Function { name: text(f, "name")?, arguments, returns, volatile: f["volatile"].as_bool().unwrap_or(false), columns, state: vec![] });
    }
    // (an aggregate: its groups' state, a row of these columns each, kept by the host between calls: step 15-5c)
    for a in v["aggregates"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let name = text(a, "name")?;
        let arguments = a["arguments"].as_array().map(Vec::as_slice).unwrap_or_default().iter().map(ty).collect::<Result<_>>()?;
        let state: Vec<DataType> = a["state"].as_array().map(Vec::as_slice).unwrap_or_default().iter().map(ty).collect::<Result<_>>()?;
        if state.is_empty() {
            return Err(coded("22023", format!("describe()'s aggregate {name} has no \"state\": the columns a group's state is kept in")));
        }
        functions.push(Function { name, arguments, returns: ty(&a["returns"])?, volatile: false, columns: vec![], state });
    }
    let mut kinds = vec![];
    for k in v["kinds"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let name = text(k, "name")?;
        if !crate::extension::kind_name_ok(&name) {
            return Err(coded("22023", format!("describe() names a kind {name:?}: a kind's name is lower-case words of letters, digits and _")));
        }
        if k["schema"]["type"] != "object" {
            return Err(coded("22023", format!("describe()'s kind {name} has no schema of an object (\"schema\": {{\"type\": \"object\", …}}): its objects' definitions are checked against it")));
        }
        kinds.push(crate::extension::KindAdded { name, about: k["about"].as_str().unwrap_or_default().to_string(), schema: k["schema"].clone() });
    }
    let mut statements = vec![];
    for s in v["statements"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let words: Vec<String> = s["words"].as_array().map(Vec::as_slice).unwrap_or_default().iter().filter_map(|w| w.as_str().map(str::to_string)).collect();
        if !crate::extension::words_ok(&words) {
            return Err(coded("22023", format!("describe() names a statement {words:?}: its words are one to four upper-case words of letters, digits and _")));
        }
        statements.push(crate::extension::StatementAdded { words, about: s["about"].as_str().unwrap_or_default().to_string() });
    }
    // (a file format: its name, the endings of its files' names and the options it takes, each a lower-case word: step 15-6)
    let mut formats = vec![];
    for d in v["file_formats"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let name = text(d, "name")?;
        let words = |w: &serde_json::Value| -> Vec<String> { w.as_array().map(Vec::as_slice).unwrap_or_default().iter().filter_map(|w| w.as_str().map(str::to_string)).collect() };
        let (suffixes, options) = (words(&d["suffixes"]), words(&d["options"]));
        if let Some(bad) = std::iter::once(&name).chain(&suffixes).chain(&options).find(|w| !crate::ext_names::word_ok(w)) {
            return Err(coded("22023", format!("describe()'s file format {name} names {bad:?}: a format's name, suffixes and options are lower-case words of letters, digits and _")));
        }
        formats.push(crate::ext_names::FormatAdded { name, suffixes, options, about: d["about"].as_str().unwrap_or_default().to_string() });
    }
    // (the hosts its requests reach, which its INSTALL must grant: step 15-4)
    let mut asks = vec![];
    for h in v["network"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let host = h.as_str().map(str::to_ascii_lowercase).unwrap_or_default();
        if !crate::extension::host_ok(&host) {
            return Err(coded("22023", format!("describe()'s \"network\" names {h}: a host is a name or an address, with :port when it isn't HTTPS's own")));
        }
        asks.push(host);
    }
    // (the lake's secrets it reads, by name, which its INSTALL must grant: step 15-4)
    let mut secrets = vec![];
    for n in v["secrets"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let name = n.as_str().map(str::to_ascii_lowercase).unwrap_or_default();
        if !crate::extension::secret_name_ok(&name) {
            return Err(coded("22023", format!("describe()'s \"secrets\" names {n}: a secret is named by lower-case letters, digits, _ and -")));
        }
        secrets.push(name);
    }
    // (the places its files are read from, which its INSTALL must grant a prefix of: step 15-4)
    let mut files = vec![];
    for p in v["files"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let place = p.as_str().unwrap_or_default().to_string();
        if !crate::extension::place_ok(&place) {
            return Err(coded("22023", format!("describe()'s \"files\" names {p}: a place is a bucket's or a web server's URL (s3://, gs://, az://, https://, …) or a connection's (@name/…)")));
        }
        files.push(place);
    }
    // (what it requires of the other installed extensions: each a name, and a range of its versions, which INSTALL checks
    // is installed at a fitting version: P2. A range is empty for any version, and a name is its own word, named once)
    if !v["requires"].is_null() && !v["requires"].is_array() {
        return Err(coded("22023", "describe()'s \"requires\" isn't a list: [{\"name\": …, \"version\": …}]".to_string()));
    }
    let own = text(&v, "name")?;
    let mut requires: Vec<crate::ext_requires::Requires> = vec![];
    for r in v["requires"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let Some(name) = r["name"].as_str() else { return Err(coded("22023", format!("describe()'s \"requires\" has an entry with no name: {r}"))) };
        let version = match &r["version"] {
            serde_json::Value::Null => String::new(),
            other => other.as_str().map(str::to_string).ok_or_else(|| coded("22023", format!("describe()'s \"requires\" gives {name} a version that isn't text: {other}")))?,
        };
        if !crate::extension::valid(name) {
            return Err(coded("22023", format!("describe()'s \"requires\" names {name:?}: an extension's name is letters, digits, _ and -")));
        }
        if name == own {
            return Err(coded("22023", format!("describe() requires its own name ({name}): an extension needs the others")));
        }
        if !crate::ext_requires::range_ok(&version) {
            return Err(coded("22023", format!("describe()'s \"requires\" gives {name} the version {version:?}: a range is comparators such as >=1.2, <2, or a bare version (1.2 is >=1.2, <2)")));
        }
        if requires.iter().any(|q| q.name == name) {
            return Err(coded("22023", format!("describe()'s \"requires\" names {name} twice: name it once, with its range")));
        }
        requires.push(crate::ext_requires::Requires { name: name.to_string(), version });
    }
    // (its own settings, each a lower-case word of one of the types a setting takes, its default of that type: step 15-4)
    let mut settings: Vec<crate::extension::SettingAdded> = vec![];
    for e in v["settings"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let name = text(e, "name")?;
        let kind = e["type"].as_str().unwrap_or("text").to_string();
        if !crate::ext_names::word_ok(&name) || settings.iter().any(|s| s.name == name) {
            return Err(coded("22023", format!("describe() declares a setting {name:?}: a setting's name is a lower-case word of letters, digits and _, each once")));
        }
        if !crate::extension::SETTING_TYPES.contains(&kind.as_str()) {
            return Err(coded("22023", format!("describe()'s setting {name} is of type {kind:?}: a setting is one of {}", crate::extension::SETTING_TYPES.join(", "))));
        }
        let mut setting = crate::extension::SettingAdded { name, kind, default: None, about: e["about"].as_str().unwrap_or_default().to_string() };
        let default = match &e["default"] {
            serde_json::Value::Null => None,
            serde_json::Value::String(d) => Some(d.clone()),
            d => Some(d.to_string()), // (a number or a bool written as JSON's own)
        };
        let default = default.map(|d| setting.taken("", &d).map_err(|_| coded("22023", format!("describe()'s setting {} has the default {d:?}, which isn't of its type, {}", setting.name, setting.kind))));
        setting.default = default.transpose()?;
        settings.push(setting);
    }
    // (its jobs, each a lower-case word its task is named by (`<extension>_<job>`), and how often it runs, read as a task's
    // SCHEDULE is: P3. Each name once)
    let mut jobs: Vec<crate::extension::JobAdded> = vec![];
    for j in v["jobs"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let name = text(j, "name")?;
        let every = text(j, "every")?;
        if !crate::ext_names::word_ok(&name) || jobs.iter().any(|x| x.name == name) {
            return Err(coded("22023", format!("describe() declares a job {name:?}: a job's name is a lower-case word of letters, digits and _, each once")));
        }
        crate::runs::schedule_ok(&every).map_err(|e| coded("22023", format!("describe()'s job {name} has the every {every:?}: {}", crate::codes::words(&e))))?;
        jobs.push(crate::extension::JobAdded { name, every, about: j["about"].as_str().unwrap_or_default().to_string() });
    }
    // (its clauses, each a word of one upper-case word of letters, digits and _, 2 to 64 long, named once: P1. A `l` is a clause
    // in surface.py's places)
    let mut clauses: Vec<crate::extension::ClauseAdded> = vec![];
    for l in v["clauses"].as_array().map(Vec::as_slice).unwrap_or_default() {
        let word = text(l, "word")?;
        let ok = (2..=64).contains(&word.len()) && word.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
        if !ok || clauses.iter().any(|c| c.word == word) {
            return Err(coded("22023", format!("describe() declares a clause {word:?}: a clause's word is one upper-case word of letters, digits and _, 2 to 64 long, each once")));
        }
        clauses.push(crate::extension::ClauseAdded { word, about: l["about"].as_str().unwrap_or_default().to_string() });
    }
    Ok(Said { name: text(&v, "name")?, version: text(&v, "version")?, functions, kinds, statements, formats, asks, secrets, files, settings, requires, jobs, clauses })
}

impl Loaded {
    /// This part as a lake's record of it grants (`ext_host::part`): its calls' requests reaching `network`, its calls
    /// reading the `secrets` it is lent and the files under the places `files` names.
    pub fn granted(&self, network: &[String], files: &[String], secrets: Vec<Lent>) -> Loaded {
        let given = Given { network: Arc::from(network), files: Arc::from(files), secrets: secrets.into(), ..self.given.clone() };
        Loaded { given, ..self.clone() }
    }

    /// This part, its calls' file reads made as `reader` reads them: as the caller of the query or statement that calls it
    /// may (`ext_host::functions`, `asked`).
    pub fn called_by(&self, reader: Arc<dyn Reads>) -> Loaded { Loaded { given: Given { reader: Some(reader), ..self.given.clone() }, ..self.clone() } }

    /// This part, the queries of a statement it carries out asked of `asker`: as that statement's caller reads
    /// (`ext_host::asked`). Only a statement's call is given one.
    pub fn asked_by(&self, asker: Arc<dyn Asks>) -> Loaded { Loaded { given: Given { asker: Some(asker), ..self.given.clone() }, ..self.clone() } }

    /// The hosts its calls' requests reach (`granted`).
    #[cfg(test)]
    pub fn network(&self) -> &[String] { &self.given.network }

    /// This part, its calls reading the settings a session `set` (by their own names, `SET` having taken each) over their
    /// defaults (`ext_host::functions`). A name it doesn't declare is passed over.
    pub fn set(&self, set: &[(String, String)]) -> Loaded {
        let value = |s: &crate::extension::SettingAdded| set.iter().find(|(n, _)| *n == s.name).map(|(_, v)| v.clone()).or_else(|| s.default.clone());
        let given = Given { values: self.settings.iter().filter_map(|s| Some((s.name.clone(), value(s)?))).collect(), ..self.given.clone() };
        Loaded { given, ..self.clone() }
    }

    /// Calls `function` over `columns`, one per argument, cast to the types `describe()` gave: its one column of answers, as
    /// many as the rows. The function's own error, a trap or an answer of the wrong type or length fails the call with its
    /// words.
    pub fn call(&self, function: &str, columns: &[ArrayRef], rows: usize) -> Result<ArrayRef> { self.call_with(function, columns, rows, Limits::now()) }

    /// `call`, within `limits`.
    pub fn call_with(&self, function: &str, columns: &[ArrayRef], rows: usize, limits: Limits) -> Result<ArrayRef> {
        let f = self.functions.iter().find(|f| f.name == function && !f.is_aggregate()).with_context(|| format!("{} has no function {function}", self.name))?;
        let batch = arguments(f, columns, rows)?;
        let mut store = store(limits, &self.name, &self.given);
        let out = match self.pre.instantiate(&mut store).and_then(|i| i.call_call(&mut store, function, &batch)) {
            Ok(out) => out,
            Err(e) => return Err(stopped(&store, limits, &self.name, function, e)),
        };
        let out = out.map_err(|said| coded("38000", format!("{}'s {function}: {said}", self.name)))?;
        let column = crate::sent::batches(&out, limits.mb << 20)?.next().context("an answer with no batch")??.columns().first().cloned().context("an answer with no column")?;
        if column.len() != rows || column.data_type() != &f.returns {
            bail!("{}'s {function} answered {} rows of {}, not {rows} of {}", self.name, column.len(), column.data_type(), f.returns);
        }
        Ok(column)
    }
}

/// A call of an aggregate's (step 15-5c): rows added to their groups' states, other partial aggregates' states merged into
/// them, or each group's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fold {
    Update,
    Merge,
    Finish,
}

/// An aggregate's instance, kept by its accumulator between batches (step 15-5c): a batch then costs its rows, not a fresh
/// instance's memory faulted in again. Its memory, time and log lines are the accumulator's, as a table function's are its
/// call's (`Rows`). The extension keeps nothing between calls (the host passes each group's state), and an instance whose
/// call failed or trapped is dropped, never called again.
pub struct Folding {
    store: Store<Held>,
    instance: with_aggregates::ExtensionWithAggregates,
    limits: Limits,
}

impl Folding {
    /// The bytes its memories and tables have grown to, which its accumulator counts as its own (audit 12-06 M8).
    pub fn bytes(&self) -> usize { self.store.data().memory }
}

impl std::fmt::Debug for Folding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Folding") }
}

impl Loaded {
    /// One call of the aggregate `function`: given `states`, a row per group in its `state` columns, and for `Update` the
    /// rows' columns (one per argument) or for `Merge` other partials' state columns, each row's group in `groups` (a row
    /// of `states`), it answers the groups' new states, or for `Finish` their answers (one column). On the instance in
    /// `kept` (one is made when there is none, or the limits have changed), which stays there if the call answers. Within
    /// `limits`; the extension's own error is 38000 in its words, and an answer of the wrong shape fails the call.
    pub fn fold(&self, kept: &mut Option<Folding>, step: Fold, function: &str, states: &[ArrayRef], rows: &[ArrayRef], groups: &datafusion::arrow::array::UInt32Array, limits: Limits) -> Result<Vec<ArrayRef>> {
        let f = self.functions.iter().find(|f| f.name == function && f.is_aggregate()).with_context(|| format!("{} has no aggregate {function}", self.name))?;
        let pre = self.folds.as_ref().with_context(|| format!("{} has no aggregate {function}", self.name))?;
        let n = states.first().map_or(0, |c| c.len());
        let batch = |columns: &[ArrayRef], types: &[DataType], more: Option<ArrayRef>, rows: usize| -> Result<Vec<u8>> {
            if columns.len() != types.len() {
                bail!("{function} takes {} columns, not {}", types.len(), columns.len());
            }
            let mut cast = columns.iter().zip(types).map(|(c, t)| datafusion::arrow::compute::cast(c, t)).collect::<Result<Vec<_>, _>>()?;
            let mut fields: Vec<Field> = types.iter().enumerate().map(|(i, t)| Field::new(format!("c{i}"), t.clone(), true)).collect();
            if let Some(m) = more {
                fields.push(Field::new("group", DataType::UInt32, false));
                cast.push(m);
            }
            ipc(&RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), cast, &RecordBatchOptions::new().with_row_count(Some(rows)))?)
        };
        let held = batch(states, &f.state, None, n)?;
        let more = match step {
            Fold::Update => batch(rows, &f.arguments, Some(Arc::new(groups.clone())), groups.len())?,
            Fold::Merge => batch(rows, &f.state, Some(Arc::new(groups.clone())), groups.len())?,
            Fold::Finish => vec![],
        };
        let mut on = match kept.take() {
            Some(on) if on.limits.mb == limits.mb && on.limits.secs == limits.secs => on,
            _ => {
                let mut store = store(limits, &self.name, &self.given);
                match pre.instantiate(&mut store) {
                    Ok(instance) => Folding { store, instance, limits },
                    Err(e) => return Err(stopped(&store, limits, &self.name, function, e)),
                }
            }
        };
        on.store.set_epoch_deadline(ticks(limits.secs)); // (its time is each batch's)
        let Folding { store, instance, .. } = &mut on;
        let answered = match step {
            Fold::Update => instance.call_update(&mut *store, function, &held, &more),
            Fold::Merge => instance.call_merge(&mut *store, function, &held, &more),
            Fold::Finish => instance.call_finish(&mut *store, function, &held),
        };
        let out = match answered {
            Ok(out) => out,
            Err(e) => return Err(stopped(&on.store, limits, &self.name, function, e)), // (the instance as it stopped: dropped)
        };
        let out = out.map_err(|said| coded("38000", format!("{}'s {function}: {said}", self.name)))?;
        let columns = crate::sent::batches(&out, limits.mb << 20)?.next().context("an answer with no batch")??.columns().to_vec();
        let want = if step == Fold::Finish { std::slice::from_ref(&f.returns) } else { f.state.as_slice() };
        if columns.len() != want.len() || columns.iter().zip(want).any(|(c, t)| c.len() != n || c.data_type() != t) {
            let got: Vec<String> = columns.iter().map(|c| format!("{} rows of {}", c.len(), c.data_type())).collect();
            bail!("{}'s {function} answered {}, not {n} rows of {}", self.name, got.join(", "), want.iter().map(ToString::to_string).collect::<Vec<_>>().join(", "));
        }
        *kept = Some(on);
        Ok(columns)
    }
}

impl Loaded {
    /// Carries out one of the statements `describe()` names, by its leading words (`CREATE WIDGET`), given the whole
    /// statement's text: what the extension answers, as JSON (`ext_host::answered` reads it), within `limits`. Its own
    /// error is the statement's refusal in its words (38000); a trap or a runaway fails as a function's call does.
    pub fn statement(&self, words: &str, text: &str, limits: Limits) -> Result<serde_json::Value> {
        let pre = self.said.as_ref().filter(|_| self.statements.iter().any(|s| s.words.join(" ") == words)).with_context(|| format!("{} has no statement {words}", self.name))?;
        self.answered(words, limits, |store| pre.instantiate(&mut *store)?.call_statement(store, words, text))
    }

    /// Runs the job `name` once (P3): what the extension answers, as JSON (`ext_host::answered` carries it out as the job's
    /// role), within `limits`. Its own error is the job's failure in its words (38000); a trap or a runaway fails as a call does.
    pub fn job(&self, name: &str, limits: Limits) -> Result<serde_json::Value> {
        let pre = self.jobbed.as_ref().filter(|_| self.jobs.iter().any(|j| j.name == name)).with_context(|| format!("{} has no job {name}", self.name))?;
        self.answered(&format!("job {name}"), limits, |store| pre.instantiate(&mut *store)?.call_job(store, name))
    }

    /// The one way a part's answer is asked for and read (`statement`, `job`): `call` makes the call in a store of its own;
    /// `what` names the call in a refusal (its statement's words, or `job {name}`). The answer must be JSON.
    fn answered(&self, what: &str, limits: Limits, call: impl FnOnce(&mut Store<Held>) -> wasmtime::Result<std::result::Result<String, String>>) -> Result<serde_json::Value> {
        let out = self.asked(what, limits, call)?;
        serde_json::from_str(&out).with_context(|| format!("{}'s {what} answered what isn't JSON", self.name))
    }

    /// The answer of a call as the part gave it, text (`answered` reads it as JSON; `clause` takes it as the statement's text).
    fn asked(&self, what: &str, limits: Limits, call: impl FnOnce(&mut Store<Held>) -> wasmtime::Result<std::result::Result<String, String>>) -> Result<String> {
        let mut store = store(limits, &self.name, &self.given);
        let out = match call(&mut store) {
            Ok(out) => out,
            Err(e) => return Err(stopped(&store, limits, &self.name, what, e)),
        };
        out.map_err(|said| coded("38000", format!("{}'s {what}: {said}", self.name)))
    }

    /// Rewrites `text`'s clause `word` (P1): the whole statement in Pondra's SQL as the part answers, within `limits`. `at` is
    /// the byte offsets of the word in `text`. Its own error is the statement's refusal in its words (38000).
    pub fn clause(&self, word: &str, text: &str, at: &[u32], limits: Limits) -> Result<String> {
        let pre = self.clausal.as_ref().filter(|_| self.clauses.iter().any(|c| c.word == word)).with_context(|| format!("{} has no clause {word}", self.name))?;
        self.asked(&format!("clause {word}"), limits, |store| pre.instantiate(&mut *store)?.call_clause(store, word, text, at))
    }

    /// Starts a call of the table function `function` with its arguments, one value each, cast to the types `describe()`
    /// gave: its rows, read a batch at a time (`Rows::next`). The call keeps its store until it is dropped, within `limits`:
    /// its memory for the whole call, its time for each batch.
    pub fn rows(&self, function: &str, values: &[ArrayRef], limits: Limits) -> Result<Rows> {
        let f = self.functions.iter().find(|f| f.name == function && f.is_table()).with_context(|| format!("{} has no table function {function}", self.name))?;
        let pre = self.tables.as_ref().with_context(|| format!("{} has no table function {function}", self.name))?;
        let (bytes, mut store) = (arguments(f, values, 1)?, store(limits, &self.name, &self.given));
        let opened = pre.instantiate(&mut store).and_then(|i| Ok((i.call_open(&mut store, function, &bytes)?, i)));
        let (handle, instance) = match opened {
            Ok((handle, instance)) => (handle.map_err(|said| coded("38000", format!("{}'s {function}: {said}", self.name)))?, instance),
            Err(e) => return Err(stopped(&store, limits, &self.name, function, e)),
        };
        Ok(Rows { store, instance, handle, name: self.name.clone(), function: function.to_string(), schema: f.schema(), limits, open: true })
    }
}

/// A file's columns as the file-format world writes them: `[{"name": "a", "type": "Int64"}, …]`.
pub fn columns_json(schema: &Schema) -> String {
    serde_json::Value::Array(schema.fields().iter().map(|f| serde_json::json!({"name": f.name(), "type": f.data_type().to_string()})).collect()).to_string()
}

impl Loaded {
    /// The file format `format` of this part's, or refused by its name.
    fn format(&self, format: &str) -> Result<&with_formats::ExtensionWithFileFormatsPre<Held>> {
        self.formatted.as_ref().filter(|_| self.formats.iter().any(|f| f.name == format)).with_context(|| format!("{} has no file format {format}", self.name))
    }

    /// The columns of a file of `format`, from its first bytes (`head`: the whole file when it is at most 1 MiB, else its
    /// first MiB), read with `options` (JSON, the caller's): each nullable, its type as `infer` wrote it. Within `limits`; the
    /// extension's own error is 38000 in its words, and columns Pondra can't read fail the call.
    pub fn infer(&self, format: &str, head: &[u8], options: &str, limits: Limits) -> Result<Schema> {
        let pre = self.format(format)?;
        let mut store = store(limits, &self.name, &self.given);
        let out = match pre.instantiate(&mut store).and_then(|i| i.call_infer(&mut store, format, head, options)) {
            Ok(out) => out,
            Err(e) => return Err(stopped(&store, limits, &self.name, format, e)),
        };
        let out = out.map_err(|said| coded("38000", format!("{}'s {format}: {said}", self.name)))?;
        let wrong = |why: String| coded("22023", format!("{}'s {format} gave columns Pondra can't read ({why}): {out}", self.name));
        let columns: Vec<serde_json::Value> = serde_json::from_str(&out).map_err(|e| wrong(e.to_string()))?;
        let mut fields = vec![];
        for c in &columns {
            let (Some(name), Some(t)) = (c["name"].as_str(), c["type"].as_str()) else { return Err(wrong("a column is {\"name\": …, \"type\": …}".into())) };
            fields.push(Field::new(name, t.parse::<DataType>().map_err(|_| wrong(format!("a type Pondra doesn't know: {t}")))?, true));
        }
        if fields.is_empty() {
            return Err(wrong("none".into()));
        }
        Ok(Schema::new(fields))
    }

    /// Starts a read of one file of `format` whose rows have `schema`'s columns, with `options` (JSON, the caller's): its
    /// rows, a piece of its bytes at a time (`Reading::chunk`). The read keeps its instance until it is dropped, within
    /// `limits`: its memory for the whole file, its time for each piece.
    pub fn read(&self, format: &str, schema: Arc<Schema>, options: &str, limits: Limits) -> Result<Reading> {
        let pre = self.format(format)?;
        let mut store = store(limits, &self.name, &self.given);
        let opened = pre.instantiate(&mut store).and_then(|i| Ok((i.call_read_open(&mut store, format, &columns_json(&schema), options)?, i)));
        let (handle, instance) = match opened {
            Ok((handle, instance)) => (handle.map_err(|said| coded("38000", format!("{}'s {format}: {said}", self.name)))?, instance),
            Err(e) => return Err(stopped(&store, limits, &self.name, format, e)),
        };
        Ok(Reading { store, instance, handle, name: self.name.clone(), format: format.to_string(), schema, limits, open: true })
    }

    /// Starts a write of one file of `format` whose rows have `schema`'s columns, with `options` (JSON, the caller's): the
    /// file's bytes a batch at a time (`Writing::batch`), then its last (`Writing::finish`). One instance for the file,
    /// within `limits` as a read is.
    pub fn write(&self, format: &str, schema: Arc<Schema>, options: &str, limits: Limits) -> Result<Writing> {
        let pre = self.format(format)?;
        let mut store = store(limits, &self.name, &self.given);
        let opened = pre.instantiate(&mut store).and_then(|i| Ok((i.call_write_open(&mut store, format, &columns_json(&schema), options)?, i)));
        let (handle, instance) = match opened {
            Ok((handle, instance)) => (handle.map_err(|said| coded("38000", format!("{}'s {format}: {said}", self.name)))?, instance),
            Err(e) => return Err(stopped(&store, limits, &self.name, format, e)),
        };
        Ok(Writing { store, instance, handle, name: self.name.clone(), format: format.to_string(), schema, limits, open: true })
    }
}

/// A read of one file of an extension's format in progress: its instance, held until the file is read or it is dropped.
pub struct Reading {
    store: Store<Held>,
    instance: with_formats::ExtensionWithFileFormats,
    handle: u32,
    name: String,
    format: String,
    schema: Arc<Schema>,
    limits: Limits,
    open: bool,
}

impl Reading {
    /// The rows the file's next bytes complete (`last`: they end it), in the read's columns: none, one batch or more. A
    /// batch of other columns fails the read, as a trap or the extension's own error does, and a read that failed is called
    /// no more.
    pub fn chunk(&mut self, bytes: &[u8], last: bool) -> Result<Vec<RecordBatch>> {
        if !self.open {
            bail!("{}'s {}: the read has ended", self.name, self.format);
        }
        self.store.set_epoch_deadline(ticks(self.limits.secs)); // (its time is each piece's)
        let out = match self.instance.call_read_chunk(&mut self.store, self.handle, bytes, last) {
            Ok(out) => out,
            Err(e) => {
                self.open = false; // (a trapped instance is called no more)
                return Err(stopped(&self.store, self.limits, &self.name, &self.format, e));
            }
        };
        let out = out.map_err(|said| {
            self.open = false;
            coded("38000", format!("{}'s {}: {said}", self.name, self.format))
        })?;
        if last {
            self.close();
        }
        if out.is_empty() {
            return Ok(vec![]);
        }
        let types = |s: &Schema| s.fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>();
        let mut batches = vec![];
        for got in crate::sent::batches(&out, self.limits.mb << 20)? {
            let got = got?;
            if types(&got.schema()) != types(&self.schema) {
                self.open = false;
                bail!("{}'s {} gave columns of {:?}, not {:?}", self.name, self.format, types(&got.schema()), types(&self.schema));
            }
            batches.push(RecordBatch::try_new_with_options(self.schema.clone(), got.columns().to_vec(), &RecordBatchOptions::new().with_row_count(Some(got.num_rows())))?);
        }
        Ok(batches)
    }

    fn close(&mut self) {
        if std::mem::take(&mut self.open) {
            self.store.set_epoch_deadline(1000 / TICK.as_millis() as u64); // (a second to let go)
            let _ = self.instance.call_read_close(&mut self.store, self.handle);
        }
    }
}

impl Drop for Reading {
    fn drop(&mut self) { self.close() } // (a query that stops reading lets the read go)
}

/// A write of one file of an extension's format in progress: its instance, held until the file's last bytes (a write
/// dropped before them lets its instance go, and its file isn't put).
pub struct Writing {
    store: Store<Held>,
    instance: with_formats::ExtensionWithFileFormats,
    handle: u32,
    name: String,
    format: String,
    schema: Arc<Schema>,
    limits: Limits,
    open: bool,
}

impl Writing {
    /// The bytes that follow the file's so far for `batch`'s rows, which have the write's columns' types.
    pub fn batch(&mut self, batch: &RecordBatch) -> Result<Vec<u8>> {
        let types = |s: &Schema| s.fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>();
        if types(&batch.schema()) != types(&self.schema) {
            bail!("{}'s {}: rows of {:?}, not the write's {:?}", self.name, self.format, types(&batch.schema()), types(&self.schema));
        }
        let given = ipc(&RecordBatch::try_new_with_options(self.schema.clone(), batch.columns().to_vec(), &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())))?)?;
        self.store.set_epoch_deadline(ticks(self.limits.secs)); // (its time is each batch's)
        let out = match self.open {
            true => self.instance.call_write_batch(&mut self.store, self.handle, &given),
            false => bail!("{}'s {}: the write has ended", self.name, self.format),
        };
        self.said(out)
    }

    /// The file's last bytes (a footer, rows the format holds back): the write ends.
    pub fn finish(mut self) -> Result<Vec<u8>> {
        if !self.open {
            bail!("{}'s {}: the write has ended", self.name, self.format);
        }
        self.store.set_epoch_deadline(ticks(self.limits.secs));
        let out = self.instance.call_write_finish(&mut self.store, self.handle);
        let out = self.said(out);
        self.open = false;
        out
    }

    /// A call's answer: its bytes, or the extension's words (38000), or how it stopped. A write that failed is called no more.
    fn said(&mut self, out: wasmtime::Result<std::result::Result<Vec<u8>, String>>) -> Result<Vec<u8>> {
        match out {
            Ok(Ok(bytes)) => Ok(bytes),
            Ok(Err(said)) => {
                self.open = false;
                Err(coded("38000", format!("{}'s {}: {said}", self.name, self.format)))
            }
            Err(e) => {
                self.open = false;
                Err(stopped(&self.store, self.limits, &self.name, &self.format, e))
            }
        }
    }
}

/// A call's arguments as the part reads them: `rows` rows of one column each, cast to the types `describe()` gave, in Arrow IPC.
fn arguments(f: &Function, columns: &[ArrayRef], rows: usize) -> Result<Vec<u8>> {
    if columns.len() != f.arguments.len() {
        bail!("{} takes {} arguments, not {}", f.name, f.arguments.len(), columns.len());
    }
    let cast = columns.iter().zip(&f.arguments).map(|(c, t)| datafusion::arrow::compute::cast(c, t)).collect::<Result<Vec<_>, _>>()?;
    let fields: Vec<Field> = f.arguments.iter().enumerate().map(|(i, t)| Field::new(format!("a{i}"), t.clone(), true)).collect();
    ipc(&RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), cast, &RecordBatchOptions::new().with_row_count(Some(rows)))?)
}

/// A table function's call in progress: its store, held until its rows are read or it is dropped.
pub struct Rows {
    store: Store<Held>,
    instance: tables::ExtensionWithTables,
    handle: u32,
    name: String,
    function: String,
    schema: Arc<Schema>,
    limits: Limits,
    open: bool,
}

impl Rows {
    /// The next batch, in the columns `describe()` gave, or None once the call has given them all. A batch of other columns
    /// fails the call, as a trap or the function's own error does.
    pub fn next(&mut self) -> Result<Option<RecordBatch>> {
        if !self.open {
            return Ok(None);
        }
        self.store.set_epoch_deadline(ticks(self.limits.secs)); // (its time is each batch's)
        let out = match self.instance.call_next(&mut self.store, self.handle) {
            Ok(out) => out,
            Err(e) => {
                self.open = false; // (a trapped instance is called no more)
                return Err(stopped(&self.store, self.limits, &self.name, &self.function, e));
            }
        };
        let Some(bytes) = out.map_err(|said| coded("38000", format!("{}'s {}: {said}", self.name, self.function)))? else {
            self.close();
            return Ok(None);
        };
        let got = crate::sent::batches(&bytes, self.limits.mb << 20)?.next().context("a batch with no rows")??;
        let types = |s: &Schema| s.fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>();
        if types(&got.schema()) != types(&self.schema) {
            bail!("{}'s {} gave columns of {:?}, not {:?}", self.name, self.function, types(&got.schema()), types(&self.schema));
        }
        Ok(Some(RecordBatch::try_new(self.schema.clone(), got.columns().to_vec())?)) // (its names as describe() gave them)
    }

    fn close(&mut self) {
        if std::mem::take(&mut self.open) {
            self.store.set_epoch_deadline(1000 / TICK.as_millis() as u64); // (a second to let go)
            let _ = self.instance.call_close(&mut self.store, self.handle);
        }
    }
}

impl Drop for Rows {
    fn drop(&mut self) { self.close() } // (a query that stops reading lets the call go)
}

/// A batch as Arrow IPC stream bytes, the world's own form.
fn ipc(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut out = vec![];
    let mut w = StreamWriter::try_new(&mut out, &batch.schema())?;
    w.write(batch)?;
    w.finish()?;
    drop(w);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};

    /// `tests/extensions/words`, built by tools/extension_fixture.sh: word_count, shout and boom (spin and hog, for limits;
    /// words_of and series, tables).
    const WORDS: &[u8] = include_bytes!("../tests/fixtures/extensions/words-0.1.wasm");

    fn words() -> Loaded { load(WORDS, "words-test").unwrap() }

    #[test]
    fn a_part_says_what_it_has() {
        let w = words();
        assert_eq!((w.name.as_str(), w.version.as_str()), ("words", "0.1"));
        assert_eq!(w.functions[0], Function { name: "word_count".into(), arguments: vec![DataType::Utf8], returns: DataType::Int64, volatile: false, columns: vec![], state: vec![] });
        assert_eq!(w.functions[5].columns, [("word".to_string(), DataType::Utf8), ("place".to_string(), DataType::Int64)], "a table function's columns");
        assert_eq!(w.functions.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["word_count", "shout", "boom", "spin", "hog", "words_of", "series"]);
    }

    #[test]
    fn a_scalar_answers_each_row_and_its_nulls() {
        let w = words();
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("a quick test"), None, Some("")]));
        let counted = w.call("word_count", &[text.clone()], 3).unwrap();
        assert_eq!(counted.as_any().downcast_ref::<Int64Array>().unwrap(), &Int64Array::from(vec![Some(3), None, Some(0)]));
        let shouted = w.call("shout", &[text], 3).unwrap();
        assert_eq!(shouted.as_any().downcast_ref::<StringArray>().unwrap(), &StringArray::from(vec![Some("A QUICK TEST"), None, Some("")]));
        // (an argument of another type is cast to the one describe() gave: a view of strings to Utf8)
        let view: ArrayRef = Arc::new(datafusion::arrow::array::StringViewArray::from(vec!["one two"]));
        assert_eq!(w.call("word_count", &[view], 1).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 2);
    }

    #[test]
    fn a_functions_error_is_its_own_words_and_the_part_goes_on() {
        let w = words();
        let n: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let e = w.call("boom", &[n], 1).unwrap_err();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("38000", "words's boom: boom always fails".to_string()));
        assert!(w.call("nope", &[], 0).unwrap_err().to_string().contains("words has no function nope"));
        let text: ArrayRef = Arc::new(StringArray::from(vec!["still here"]));
        assert_eq!(w.call("word_count", &[text], 1).unwrap().len(), 1, "a failed call leaves nothing behind");
    }

    /// A runaway call is stopped at its time, and one that takes too much memory at its limit, each failing alone with its
    /// code; the part answers the next call.
    #[test]
    fn a_runaway_or_a_hog_fails_alone() {
        let w = words();
        let n: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let started = std::time::Instant::now();
        let e = w.call_with("spin", &[n.clone()], 1, Limits { mb: 256, secs: 1.0 }).unwrap_err();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("57014", "words's spin ran past 1 s, its time for one batch (PONDRA_EXTENSION_SECS)".to_string()));
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "stopped at its time: {:?}", started.elapsed());
        let big: ArrayRef = Arc::new(Int64Array::from(vec![64]));
        let e = w.call_with("hog", &[big.clone()], 1, Limits { mb: 32, secs: 30.0 }).unwrap_err();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("53200", "words's hog passed 32 MB, an extension's memory (PONDRA_EXTENSION_MB)".to_string()));
        assert_eq!(w.call("hog", &[big], 1).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 64 << 20, "under the default 256 MB it answers");
        let text: ArrayRef = Arc::new(StringArray::from(vec!["still here"]));
        assert_eq!(w.call("word_count", &[text], 1).unwrap().len(), 1, "the part goes on");
    }

    #[test]
    fn tables_grow_in_the_calls_bytes() {
        use wasmtime::ResourceLimiter;
        let mut held = Held { max_bytes: 4 << 20, memory: 0, full: false, who: "t".into(), lines: 0, until: crate::clock::now(), given: Given::default() };
        assert!(held.memory_growing(0, 1 << 20, None).unwrap());
        assert!(held.table_growing(0, 1 << 18, None).unwrap(), "2 MB of elements beside 1 MB of memory");
        assert_eq!(held.memory, (1 << 20) + (1 << 18) * size_of::<usize>());
        assert!(!held.table_growing(0, (1 << 20) + 1, None).unwrap(), "past 2^20 elements a table doesn't grow");
        assert!(held.table_growing(0, 1 << 18, None).is_err() && held.full, "another 2 MB passes the 4 MB");
    }

    /// A table function's rows come a batch at a time, in its columns, until there are none; a call let go before its end
    /// leaves the part as it was.
    #[test]
    fn a_table_function_gives_its_rows_a_batch_at_a_time() {
        use datafusion::arrow::array::AsArray;
        let w = words();
        let n: ArrayRef = Arc::new(Int64Array::from(vec![2500]));
        let mut rows = w.rows("series", &[n.clone()], Limits::now()).unwrap();
        let (mut batches, mut sum) = (0, 0i64);
        while let Some(b) = rows.next().unwrap() {
            assert_eq!(b.schema().field(0).name(), "i");
            batches += 1;
            sum += b.column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().flatten().sum::<i64>();
        }
        assert_eq!((batches, sum), (3, 2500 * 2501 / 2), "1,000 a batch");
        assert!(rows.next().unwrap().is_none(), "and none after its end");
        let text: ArrayRef = Arc::new(StringArray::from(vec!["to be or not"]));
        let got = w.rows("words_of", &[text], Limits::now()).unwrap().next().unwrap().unwrap();
        assert_eq!((got.num_rows(), got.column(0).as_string::<i32>().value(3)), (4, "not"));
        drop(w.rows("series", &[n], Limits::now()).unwrap()); // (let go unread)
        assert!(w.rows("word_count", &[], Limits::now()).err().unwrap().to_string().contains("no table function word_count"));
    }

    /// `tests/extensions/clocked`, built by tools/extension_fixture.sh: the capabilities 1.0 offers, the clock and the log.
    const CLOCKED: &[u8] = include_bytes!("../tests/fixtures/extensions/clocked-0.1.wasm");

    /// `tests/extensions/needs-later.wat`: a part that needs a capability this Pondra doesn't offer, as one built for a later
    /// Pondra may.
    const NEEDS_LATER: &[u8] = include_bytes!("../tests/fixtures/extensions/needs-later.wasm");

    fn said() -> Vec<String> { SAID.with(|s| std::mem::take(&mut *s.borrow_mut())) }

    /// A part may import the clock and the node's log (E5): its functions answer with the time and write lines, at most 100 a
    /// call and then one counting the rest; every function of a part that imports the clock is volatile, whatever its
    /// `describe()` says. One that needs a capability this Pondra doesn't offer is refused by the import's name, and one
    /// built before either came (words) loads as it did.
    #[test]
    fn a_part_imports_the_clock_and_the_log_and_nothing_else() {
        let c = load(CLOCKED, "clocked-test").unwrap();
        assert!(c.functions.iter().all(|f| f.volatile), "the clock makes each volatile: {:?}", c.functions);
        let micros = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_micros() as i64;
        let before = micros();
        let now = c.call("now_us", &[Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef], 2).unwrap();
        let now = now.as_any().downcast_ref::<Int64Array>().unwrap().value(1);
        assert!((before..=micros()).contains(&now), "{before} <= {now}");
        said();
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("hello\nthere"), None, Some("again")]));
        assert_eq!(c.call("say", &[text], 3).unwrap().len(), 3);
        assert_eq!(said(), ["extension clocked: info: hello there", "extension clocked: info: again"]);
        c.call("chatty", &[Arc::new(Int64Array::from(vec![150])) as ArrayRef], 1).unwrap();
        let lines = said();
        assert_eq!((lines.len(), lines[99].as_str()), (101, "extension clocked: debug: line 99"));
        assert_eq!(lines[100], "extension clocked: 50 more lines not written (a call writes at most 100)");
        assert!(!words().functions[0].volatile, "a part without the clock keeps describe()'s word");
        let e = load(NEEDS_LATER, "needs-later-test").unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("0A000", format!("needs pondra:http/http@2.0.0, which Pondra {} doesn't offer (it offers pondra:log/log@1.0.0, pondra:clock/clock@1.0.0, pondra:http/http@1.0.0, pondra:settings/settings@1.0.0, pondra:secret/secret@1.0.0, pondra:files/files@1.0.0 and pondra:request/request@1.0.0): make the part use one of those", env!("CARGO_PKG_VERSION")).as_str()));
    }

    /// `tests/extensions/tuned`, built by tools/extension_fixture.sh: settings (`pondra:settings`, step 15-4).
    const TUNED: &[u8] = include_bytes!("../tests/fixtures/extensions/tuned-0.1.wasm");

    /// An extension's settings (step 15-4): `describe()` declares each with its type and default, which its calls read until
    /// a session sets one (`Loaded::set`, the session's values `SET` took); a name it doesn't declare reads none, and so does a
    /// setting with no default its session didn't set. A `describe()` whose settings aren't well formed is refused.
    #[test]
    fn a_part_reads_its_settings_as_its_session_set_them() {
        use datafusion::arrow::array::AsArray;
        let t = load(TUNED, "tuned-test").unwrap();
        let declared: Vec<_> = t.settings.iter().map(|s| (s.name.as_str(), s.kind.as_str(), s.default.as_deref())).collect();
        assert_eq!(declared, [("greeting", "text", Some("hello")), ("times", "int", Some("1")), ("loud", "bool", Some("false")), ("ratio", "float", None)]);
        assert!(t.functions.iter().all(|f| !f.volatile), "settings leave a function as describe() says: every call of a query reads the same");
        let say = |part: &Loaded, f: &str, arg: &str| part.call(f, &[Arc::new(StringArray::from(vec![arg])) as ArrayRef], 1).unwrap().as_string::<i32>().iter().next().flatten().map(str::to_string);
        assert_eq!(say(&t, "greet", "Ada").as_deref(), Some("hello Ada"), "its defaults");
        assert_eq!((say(&t, "told", "ratio"), say(&t, "told", "volume")), (None, None), "no default, and no such setting");
        let set: Vec<(String, String)> = [("greeting", "hi"), ("times", "2"), ("loud", "true"), ("ratio", "0.5"), ("volume", "11")].map(|(n, v)| (n.to_string(), v.to_string())).into();
        let s = t.set(&set);
        assert_eq!(say(&s, "greet", "Ada").as_deref(), Some("HI HI ADA"), "as its session set them");
        assert_eq!((say(&s, "told", "ratio").as_deref(), say(&s, "told", "volume")), (Some("0.5"), None), "a name it doesn't declare is passed over");
        assert_eq!(say(&t.set(&[("times".into(), "3".into())]), "greet", "Ada").as_deref(), Some("hello hello hello Ada"), "one set, the rest their defaults");
        assert_eq!(say(&t, "greet", "Ada").as_deref(), Some("hello Ada"), "the part as loaded keeps its defaults");
        let bad = |settings: &str| described(&format!(r#"{{"name": "x", "version": "1", "settings": [{settings}]}}"#)).err().map(|e| (crate::codes::of(&e), e.to_string()));
        assert_eq!(bad(r#"{"name": "Loud"}"#).unwrap().0, "22023", "a name is a lower-case word");
        assert_eq!(bad(r#"{"name": "a"}, {"name": "a"}"#).unwrap().0, "22023", "each once");
        assert_eq!(bad(r#"{"name": "a", "type": "date"}"#), Some(("22023", r#"describe()'s setting a is of type "date": a setting is one of text, int, float, bool"#.to_string())));
        assert_eq!(bad(r#"{"name": "a", "type": "int", "default": "many"}"#), Some(("22023", r#"describe()'s setting a has the default "many", which isn't of its type, int"#.to_string())));
        assert_eq!(bad(r#"{"name": "a", "type": "int", "default": 7}, {"name": "b", "type": "bool", "default": true}"#), None, "a default may be JSON's number or bool");
    }

    /// `tests/extensions/keyed`, built by tools/extension_fixture.sh: secrets (`pondra:secret`, step 15-4).
    const KEYED: &[u8] = include_bytes!("../tests/fixtures/extensions/keyed-0.1.wasm");

    /// A part reads the secrets a lake's record lends it, by name (step 15-4): their fields as given (`granted`: as the lake
    /// keeps them), or why not, and a name it isn't lent is refused by name. As loaded it is lent none. A `describe()` that
    /// names secrets without importing `pondra:secret`, or names one that isn't a secret's name, is refused.
    #[test]
    fn a_part_reads_the_secrets_it_is_lent() {
        use datafusion::arrow::array::AsArray;
        let k = load(KEYED, "keyed-test").unwrap();
        assert_eq!(k.secrets, ["maps_key"], "the secrets its describe() names");
        let say = |part: &Loaded, f: &str, arg: &str| part.call(f, &[Arc::new(StringArray::from(vec![arg])) as ArrayRef], 1);
        let one = |part: &Loaded, f: &str, arg: &str| say(part, f, arg).unwrap().as_string::<i32>().iter().next().flatten().map(str::to_string);
        assert_eq!(one(&k, "lent", "maps_key").as_deref(), Some("keyed isn't lent the secret maps_key: its INSTALL grants it, WITH (secrets = 'maps_key')"), "none as loaded");
        let fields = |f: &[(&str, &str)]| f.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>();
        let lent = k.granted(&[], &[], vec![("maps_key".into(), Ok(fields(&[("token", "abc"), ("type", "generic")])))]);
        assert_eq!((one(&lent, "key_field", "token").as_deref(), one(&lent, "key_field", "region")), (Some("abc"), None), "its fields, NULL for one it hasn't");
        assert_eq!(one(&lent, "lent", "maps_key").as_deref(), Some("token, type"));
        assert_eq!(one(&lent, "lent", "other").as_deref(), Some("keyed isn't lent the secret other: its INSTALL grants it, WITH (secrets = 'other')"), "only what it is lent");
        let gone = k.granted(&[], &[], vec![("maps_key".into(), Err("the lake has no secret maps_key now".into()))]);
        let e = say(&gone, "key_field", "token").unwrap_err();
        assert!(format!("{e:#}").contains("the lake has no secret maps_key now"), "{e:#}");
        let bad = |said: &str| described(&format!(r#"{{"name": "x", "version": "1", "secrets": [{said}]}}"#)).err().map(|e| (crate::codes::of(&e), e.to_string()));
        assert_eq!(bad(r#""maps key""#), Some(("22023", r#"describe()'s "secrets" names "maps key": a secret is named by lower-case letters, digits, _ and -"#.to_string())));
        assert_eq!(bad(r#""Maps_Key""#), None, "lower-cased, as CREATE SECRET names one");
        let e = load(WORDS, "words-test").map(|w| w.secrets.is_empty());
        assert!(e.unwrap(), "a part that names none is lent none");
    }

    /// `tests/extensions/peeked`, built by tools/extension_fixture.sh: files (`pondra:files`, step 15-4).
    const PEEKED: &[u8] = include_bytes!("../tests/fixtures/extensions/peeked-0.1.wasm");

    /// Files as a test's caller reads them: these, by URL, or the refusal a caller who may not read one gets.
    struct Kept(Vec<(&'static str, &'static [u8])>);

    impl Reads for Kept {
        fn size(&self, url: String) -> futures::future::BoxFuture<'static, Result<u64>> {
            let found = self.0.iter().find(|(u, _)| *u == url).map(|(_, b)| b.len() as u64);
            Box::pin(async move { found.ok_or_else(|| coded("42501", format!("no secret covers {url}"))) })
        }
        fn read(&self, url: String, range: std::ops::Range<u64>) -> futures::future::BoxFuture<'static, Result<bytes::Bytes>> {
            let found: Option<&'static [u8]> = self.0.iter().find(|(u, _)| *u == url).map(|(_, b)| *b);
            let got = found.map(|b| bytes::Bytes::from_static(&b[(range.start as usize).min(b.len())..(range.end as usize).min(b.len())]));
            Box::pin(async move { got.ok_or_else(|| coded("42501", format!("no secret covers {url}"))) })
        }
    }

    /// A part reads a file only under a place a lake's record grants it AND as its call's caller may (`Reads`): both hold, or
    /// it is told why not. A range past the call's memory is refused before it is read; a call with no caller reads nothing.
    #[test]
    fn a_part_reads_a_file_under_a_granted_place_as_its_caller_may() {
        use datafusion::arrow::array::{AsArray, Int64Array};
        let p = load(PEEKED, "peeked-test").unwrap();
        assert_eq!(p.files, ["s3://peek/open/"], "the places its describe() names");
        assert!(p.functions.iter().all(|f| f.volatile), "a file outside the lake may change: its answers aren't remembered");
        let text = |part: &Loaded, f: &str, args: &[ArrayRef]| part.call(f, args, 1).map(|a| a.as_string::<i32>().value(0).to_string());
        let url = |u: &str| Arc::new(StringArray::from(vec![u.to_string()])) as ArrayRef;
        let at = |n: i64| Arc::new(Int64Array::from(vec![n])) as ArrayRef;
        let a = "s3://peek/open/a.txt";
        assert_eq!(text(&p, "peek", &[url(a)]).unwrap(), "not granted: peeked may read no files, not s3://peek/open/a.txt: an admin grants a place with INSTALL peeked FROM '…' WITH (files = '…')");
        let granted = p.granted(&[], &["s3://peek/open/".to_string()], vec![]);
        assert_eq!(text(&granted, "peek", &[url(a)]).unwrap(), "s3://peek/open/a.txt: a call no query or statement made reads no file");
        let read = granted.called_by(Arc::new(Kept(vec![(a, &b"hello, world"[..]), ("s3://peek/shut/b.txt", &b"shut"[..])])));
        assert_eq!(text(&read, "peek", &[url(a)]).unwrap(), "hello, world", "granted, and its caller may read it");
        assert_eq!(text(&read, "peek_at", &[url(a), at(7), at(5)]).unwrap(), "world", "a range of it");
        assert_eq!(text(&read, "peek_at", &[url(a), at(7), at(100)]).unwrap(), "world", "fewer at its end");
        assert_eq!(read.call("sized", &[url(a)], 1).unwrap().as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 12);
        assert!(text(&read, "peek", &[url("s3://peek/shut/b.txt")]).unwrap().starts_with("not granted: peeked may read files under s3://peek/open/, not s3://peek/shut/b.txt"), "its caller may, but no place is granted");
        assert!(text(&read, "peek", &[url("s3://peek/open/../shut/b.txt")]).unwrap().starts_with("not granted:"), "no stepping out of a place");
        assert_eq!(text(&read, "peek", &[url("s3://peek/open/c.txt")]).unwrap(), "no secret covers s3://peek/open/c.txt", "granted, but its caller may not read it");
        let e = text(&read, "peek_at", &[url(a), at(0), at(1 << 40)]).unwrap_err();
        assert!(format!("{e:#}").contains("too big: 1099511627776 bytes asked"), "{e:#}");
        let bad = |said: &str| described(&format!(r#"{{"name": "x", "version": "1", "files": [{said}]}}"#)).err().map(|e| (crate::codes::of(&e), e.to_string()));
        assert_eq!(bad(r#""/etc/""#).map(|b| b.0), Some("22023"), "never the node's own disk");
        assert_eq!(bad(r#""s3://maps/""#), None);
    }

    /// `tests/extensions/fetched`, built by tools/extension_fixture.sh: requests (`pondra:http`, step 15-4).
    const FETCHED: &[u8] = include_bytes!("../tests/fixtures/extensions/fetched-0.1.wasm");

    /// A server on this machine for `fetched`'s requests, each answered by its path: `/hello` says hi, `/away` is sent on to
    /// `/hello`, `/elsewhere` to the same server by another name, `/big` says it has a gigabyte, `/slow` answers after 3 s,
    /// and `/echo` says the request's method, its `x-said` header and its body. Its port.
    fn server() -> u16 {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for mut s in listener.incoming().flatten() {
                std::thread::spawn(move || {
                    let (mut got, mut b) = (Vec::new(), [0u8; 4096]);
                    let end = loop {
                        match s.read(&mut b) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => got.extend_from_slice(&b[..n]),
                        }
                        if let Some(at) = got.windows(4).position(|w| w == b"\r\n\r\n") {
                            break at + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
                    let header = |name: &str| head.lines().find_map(|l| l.strip_prefix(&format!("{name}: ")).map(str::to_string)).unwrap_or_default();
                    let length: usize = header("content-length").parse().unwrap_or(0);
                    while got.len() < end + length {
                        match s.read(&mut b) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => got.extend_from_slice(&b[..n]),
                        }
                    }
                    let (method, path) = head.split_once(' ').map(|(m, rest)| (m.to_uppercase(), rest.split(' ').next().unwrap_or("").to_string())).unwrap_or_default();
                    let (status, extra, body) = match path.as_str() {
                        "/hello" => ("200 OK", String::new(), "hi".to_string()),
                        "/away" => ("302 Found", "location: /hello\r\n".to_string(), String::new()),
                        "/elsewhere" => ("302 Found", format!("location: http://localhost:{port}/hello\r\n"), String::new()),
                        "/big" => {
                            let _ = s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 1000000000\r\n\r\n");
                            return;
                        }
                        "/slow" => {
                            std::thread::sleep(std::time::Duration::from_secs(3));
                            ("200 OK", String::new(), "late".to_string())
                        }
                        "/echo" => ("200 OK", String::new(), format!("{method} {} {}", header("x-said"), String::from_utf8_lossy(&got[end..]))),
                        _ => ("404 Not Found", String::new(), String::new()),
                    };
                    let _ = write!(s, "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n{extra}\r\n{body}", body.len());
                });
            }
        });
        port
    }

    /// An extension's requests (step 15-4): a part that imports `http` names the hosts it reaches, and its functions are
    /// volatile. As loaded it reaches no host; granted one, it reaches that host alone, a redirect there followed (a POST's
    /// as a GET) and one elsewhere answered as it came; an answer bigger than its memory, or later than its time, isn't one.
    /// A build sends only HTTPS, and only to public addresses (here, in a test, a server on this machine over plain HTTP).
    #[test]
    fn requests_reach_only_the_hosts_granted_within_the_calls_limits() {
        use datafusion::arrow::array::AsArray;
        let port = server();
        let f = load(FETCHED, "fetched-test").unwrap();
        assert!(f.functions.iter().all(|f| f.volatile), "requests make each volatile: {:?}", f.functions);
        assert_eq!(f.asks, ["example.com"], "the hosts its describe() names");
        let at = format!("127.0.0.1:{port}");
        let g = f.granted(std::slice::from_ref(&at), &[], vec![]);
        let ask = |part: &Loaded, function: &str, args: &[&str], limits: Limits| -> Result<String> {
            let columns: Vec<ArrayRef> = args.iter().map(|a| Arc::new(StringArray::from(vec![*a])) as ArrayRef).collect();
            Ok(part.call_with(function, &columns, 1, limits)?.as_string::<i32>().value(0).to_string())
        };
        let get = |part: &Loaded, url: &str| ask(part, "fetched", &[url], Limits::now()).unwrap();
        let url = |path: &str| format!("http://{at}{path}");
        http::LOOPBACK.store(true, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(get(&g, &url("/hello")), "200 hi");
        assert_eq!(get(&g, &url("/away")), "200 hi", "a redirect to a granted host is followed");
        assert_eq!(get(&g, &url("/elsewhere")), "302 ", "one to a host no grant names is the answer, as it came");
        assert_eq!(ask(&g, "posted", &[&url("/echo"), "the body"], Limits::now()).unwrap(), "200 POST posted the body");
        assert_eq!(ask(&g, "posted", &[&url("/away"), "the body"], Limits::now()).unwrap(), "200 hi", "a POST sent on by a 302 goes on as a GET");
        let big = get(&g, &url("/big"));
        let room: u64 = big.strip_prefix("error: too big: ").and_then(|n| n.parse().ok()).unwrap_or_else(|| panic!("{big}"));
        assert!((200 << 20..=256 << 20).contains(&room), "a gigabyte is past its memory's room, about 256 MB: {big}");
        let late = ask(&g, "fetched", &[&url("/slow")], Limits { mb: 256, secs: 1.0 }).unwrap();
        assert_eq!(late, "error: timed out", "a request has what is left of its call's time, less a tenth the call keeps to answer without it");
        assert_eq!(get(&f, &url("/hello")), format!("error: not granted: fetched may reach no host, not {at}: an admin grants it with INSTALL fetched FROM '…' WITH (network = '{at}')"));
        http::LOOPBACK.store(false, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(get(&g, &url("/hello")), format!("error: refused: http://{at}/hello: an extension's requests are https:// only"));
        let private = get(&g, &format!("https://{at}/hello"));
        assert!(private.starts_with("error: refused: ") && private.contains("isn't a public address"), "{private}");
        let other = f.granted(&["example.com".to_string()], &[], vec![]);
        assert!(get(&other, "https://example.org/").starts_with("error: not granted: fetched may reach example.com, not example.org"));
        assert!(get(&other, "https://example.com:8443/").contains("not example.com:8443"), "a port that isn't HTTPS's own is granted on its own");
    }

    /// `extensions/hello`, written with the kit (`extensions/kit`, E4): its functions over plain Rust values.
    const HELLO: &[u8] = include_bytes!("../tests/fixtures/extensions/hello-0.1.wasm");

    /// The kit takes each function's types from its Rust signature; a NULL skips a function whose argument is a plain type
    /// and reaches one whose argument is an Option; an Err fails the call in its words; a table function's tuples come a
    /// thousand rows a batch.
    #[test]
    fn the_kits_functions_take_their_types_from_their_signatures() {
        use datafusion::arrow::array::AsArray;
        let h = load(HELLO, "hello-test").unwrap();
        let shape = |n: &str| h.functions.iter().find(|f| f.name == n).map(|f| (f.arguments.clone(), f.returns.clone(), f.columns.clone(), f.volatile)).unwrap();
        assert_eq!(shape("greet"), (vec![DataType::Utf8], DataType::Utf8, vec![], false));
        assert_eq!(shape("add"), (vec![DataType::Int64, DataType::Int64], DataType::Int64, vec![], false));
        let int = DataType::Int64;
        assert_eq!(shape("count_to"), (vec![int.clone()], DataType::Null, vec![("i".to_string(), int.clone()), ("square".to_string(), int)], false));
        let names: ArrayRef = Arc::new(StringArray::from(vec![Some("Ada Lovelace"), None]));
        let strings = |a: ArrayRef| a.as_string::<i32>().iter().map(|v| v.map(str::to_string)).collect::<Vec<_>>();
        assert_eq!(strings(h.call("greet", &[names.clone()], 2).unwrap()), [Some("hello, Ada Lovelace".to_string()), None]);
        assert_eq!(strings(h.call("initials", &[names], 2).unwrap()), [Some("AL".to_string()), None]);
        let (seven, zero): (ArrayRef, ArrayRef) = (Arc::new(Int64Array::from(vec![7])), Arc::new(Int64Array::from(vec![0])));
        let e = h.call("checked_div", &[seven, zero], 1).unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("38000", "hello's checked_div: checked_div: division by zero"));
        let mut rows = h.rows("count_to", &[Arc::new(Int64Array::from(vec![2500])) as ArrayRef], Limits::now()).unwrap();
        let (mut batches, mut squares) = (0, 0i64);
        while let Some(b) = rows.next().unwrap() {
            batches += 1;
            squares += b.column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().flatten().sum::<i64>();
        }
        assert_eq!((batches, squares), (3, 2500 * 2501 * 5001 / 6));
    }

    /// `tests/extensions/widgets`, built by tools/extension_fixture.sh: a kind of object and its statements (step 15-5).
    const WIDGETS: &[u8] = include_bytes!("../tests/fixtures/extensions/widgets-0.1.wasm");

    /// A part's `describe()` may add kinds of object and statements: the host reads them, and asks the part what each of its
    /// statements means, the answer JSON; the part's own refusal is 38000 in its words. A part from before adds neither.
    #[test]
    fn a_part_adds_kinds_and_statements() {
        let w = load(WIDGETS, "widgets-test").unwrap();
        assert_eq!(w.kinds.iter().map(|k| k.name.as_str()).collect::<Vec<_>>(), ["widget"]);
        assert_eq!(w.kinds[0].schema["required"], serde_json::json!(["size"]));
        assert_eq!(w.statements.iter().map(|s| s.words.join(" ")).collect::<Vec<_>>(), ["CREATE WIDGET", "DROP WIDGET", "LOG WIDGET", "PEEK WIDGETS"]);
        let put = w.statement("CREATE WIDGET", "create widget W1 size 3 color 'red'", Limits::now()).unwrap();
        assert_eq!(put, serde_json::json!({"put": {"kind": "widget", "name": "w1", "definition": {"size": 3, "color": "red"}}}));
        let sql = w.statement("LOG WIDGET", "LOG WIDGET w1", Limits::now()).unwrap();
        assert_eq!(sql["sql"][1], "INSERT INTO widget_log VALUES ('w1')");
        let e = w.statement("CREATE WIDGET", "CREATE WIDGET", Limits::now()).unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("38000", "widgets's CREATE WIDGET: CREATE WIDGET name: a widget's name is missing"));
        assert!(w.statement("MAKE WIDGET", "MAKE WIDGET x", Limits::now()).unwrap_err().to_string().contains("widgets has no statement MAKE WIDGET"));
        let old = words();
        assert!(old.kinds.is_empty() && old.statements.is_empty(), "a part from before 15-5 adds neither");
    }

    /// A statement's queries (`pondra:request`, step 15-4): asked of what its call is given, the query's text as written, within
    /// the call's time and the memory it has left; the answer is the extension's. A call given none (a function's, or a part's
    /// as loaded) is refused, saying a query is a statement's.
    #[test]
    fn a_statement_asks_its_queries_of_what_its_call_is_given() {
        struct Asked(std::sync::Mutex<Vec<(String, usize)>>);
        impl Asks for Asked {
            fn query(&self, sql: String, until: crate::clock::Instant, room: usize) -> Result<Vec<u8>> {
                assert!(until > crate::clock::now(), "within the call's time");
                self.0.lock().unwrap().push((sql.clone(), room));
                match sql.as_str() {
                    "SELECT 1" => Ok(vec![0xab, 0x01]),
                    _ => Err(coded("25006", "a statement's query reads")),
                }
            }
        }
        let w = load(WIDGETS, "widgets-test").unwrap();
        let asked = Arc::new(Asked(Default::default()));
        let peek = w.asked_by(asked.clone());
        assert_eq!(peek.statement("PEEK WIDGETS", "PEEK WIDGETS SELECT 1", Limits::now()).unwrap(), serde_json::json!({"sql": ["SELECT 'ab01' AS ipc"]}));
        let e = peek.statement("PEEK WIDGETS", "PEEK WIDGETS DELETE FROM t", Limits::now()).unwrap_err();
        assert_eq!(crate::codes::of(&e), "38000");
        assert!(e.to_string().contains("a statement's query reads"), "{e}");
        let said = asked.0.lock().unwrap().clone();
        assert_eq!(said.iter().map(|(s, _)| s.as_str()).collect::<Vec<_>>(), ["SELECT 1", "DELETE FROM t"]);
        assert!(said.iter().all(|(_, room)| *room > 0 && *room <= Limits::now().mb << 20), "the memory it has left: {said:?}");
        let e = w.statement("PEEK WIDGETS", "PEEK WIDGETS SELECT 1", Limits::now()).unwrap_err();
        assert!(e.to_string().contains("a query is asked only while the extension carries out a statement"), "{e}");
    }

    /// `tests/extensions/sessions`, built by tools/extension_fixture.sh: one clause, SESSIONIZE (P1).
    const SESSIONS: &[u8] = include_bytes!("../tests/fixtures/extensions/sessions-0.1.wasm");

    /// A part's `describe()` may add clauses, and its `clause` rewrites each place of its word: the whole statement in Pondra's SQL.
    /// A word that isn't followed by BY is a column named so, left as it is; a malformed one is refused in its words (38000).
    #[test]
    fn a_part_with_clauses_says_them_and_rewrites_them() {
        let s = load(SESSIONS, "sessions-test").unwrap();
        assert_eq!(s.clauses.iter().map(|c| c.word.as_str()).collect::<Vec<_>>(), ["SESSIONIZE", "BABBLE"]);
        let text = "SELECT user, count(*) FROM clicks SESSIONIZE BY user GAP '30 minutes'";
        let out = s.clause("SESSIONIZE", text, &[text.find("SESSIONIZE").unwrap() as u32], Limits::now()).unwrap();
        assert!(out.starts_with("SELECT user, count(*) FROM (SELECT *, sum(new_session) OVER"), "{out}");
        assert!(out.ends_with(") AS clicks"), "{out}");
        assert!(out.contains("INTERVAL '30 minutes'"), "{out}");
        let two = "SELECT 1 FROM a SESSIONIZE BY u GAP '1 minutes' JOIN b SESSIONIZE BY u GAP '2 minutes'";
        let at: Vec<u32> = two.match_indices("SESSIONIZE").map(|(i, _)| i as u32).collect();
        let out = s.clause("SESSIONIZE", two, &at, Limits::now()).unwrap();
        assert!(!out.contains("SESSIONIZE") && out.contains("INTERVAL '1 minutes'") && out.contains("INTERVAL '2 minutes'"), "both places rewritten: {out}");
        let kept = "SELECT sessionize FROM t";
        assert_eq!(s.clause("SESSIONIZE", kept, &[7], Limits::now()).unwrap(), kept, "a column named so is left as it is");
        let bad = "SELECT 1 FROM t SESSIONIZE BY user GAP 'soon'";
        let e = s.clause("SESSIONIZE", bad, &[bad.find("SESSIONIZE").unwrap() as u32], Limits::now()).unwrap_err();
        assert_eq!(crate::codes::of(&e), "38000");
        assert!(format!("{e:#}").contains("GAP wants 'n minutes'"), "{e:#}");
        assert!(format!("{:#}", s.clause("NOPE", text, &[0], Limits::now()).unwrap_err()).contains("has no clause NOPE"));
        assert!(words().clauses.is_empty(), "a part from before adds none");
    }

    /// A `describe()` whose clauses aren't well formed is refused, saying which: a word is one upper-case word of letters, digits and
    /// _, 2 to 64 long, named once.
    #[test]
    fn a_clause_not_well_formed_is_refused() {
        let said = |extra: &str| described(&format!(r#"{{"name": "x", "version": "1", "functions": [], {extra}}}"#)).map(|s| s.clauses).map_err(|e| format!("{e:#}"));
        assert_eq!(said(r#""clauses": [{"word": "SESSIONIZE", "about": "x"}]"#).unwrap()[0].word, "SESSIONIZE");
        assert!(said(r#""clauses": [{"word": "sessionize"}]"#).unwrap_err().contains("upper-case word"));
        assert!(said(r#""clauses": [{"word": "X"}]"#).unwrap_err().contains("upper-case word"), "one letter is too short");
        assert!(said(r#""clauses": [{"word": "AB"}, {"word": "AB"}]"#).unwrap_err().contains("each once"));
    }

    /// `tests/extensions/chores`, built by tools/extension_fixture.sh: two jobs, `sweep` and `idle` (P3).
    const CHORES: &[u8] = include_bytes!("../tests/fixtures/extensions/chores-0.1.wasm");

    /// A part's `describe()` may add jobs: the host reads each's name and `every`, and asks the part for a job's SQL, its answer
    /// JSON. A part from before adds none, and asks for none of `job`.
    #[test]
    fn a_part_with_jobs_says_them_and_answers_them() {
        let c = load(CHORES, "chores-test").unwrap();
        assert_eq!(c.jobs.iter().map(|j| (j.name.as_str(), j.every.as_str())).collect::<Vec<_>>(), [("sweep", "1 hour"), ("idle", "1 day")]);
        assert_eq!(c.job("sweep", Limits::now()).unwrap(), serde_json::json!({"sql": ["INSERT INTO swept SELECT count(*) AS n, current_user AS who FROM notes"]}));
        assert_eq!(c.job("idle", Limits::now()).unwrap(), serde_json::json!({"sql": []}), "nothing to do is an empty list");
        let e = c.job("nope", Limits::now()).unwrap_err();
        assert!(format!("{e:#}").contains("has no job nope"), "{e:#}");
        assert!(words().jobs.is_empty(), "a part from before adds none");
    }

    /// A `describe()` whose jobs aren't well formed is refused, saying which: a job's name is a lower-case word, named once, and its
    /// `every` is a schedule a task may have.
    #[test]
    fn a_job_not_well_formed_is_refused() {
        let said = |extra: &str| described(&format!(r#"{{"name": "chores", "version": "1", "functions": [], {extra}}}"#)).map(|s| s.jobs).map_err(|e| format!("{e:#}"));
        let ok = said(r#""jobs": [{"name": "sweep", "every": "1 hour", "about": "count"}, {"name": "idle", "every": "cron 0 2 * * * UTC"}]"#).unwrap();
        assert_eq!(ok.iter().map(|j| j.name.as_str()).collect::<Vec<_>>(), ["sweep", "idle"]);
        assert!(said(r#""note": "none""#).unwrap().is_empty());
        assert!(said(r#""jobs": [{"name": "Sweep", "every": "1 hour"}]"#).unwrap_err().contains("lower-case word"));
        assert!(said(r#""jobs": [{"name": "sweep", "every": "1 hour"}, {"name": "sweep", "every": "1 day"}]"#).unwrap_err().contains("each once"));
        assert!(said(r#""jobs": [{"name": "sweep", "every": "soon"}]"#).unwrap_err().contains("job sweep has the every"));
        assert!(said(r#""jobs": [{"name": "sweep"}]"#).unwrap_err().contains("no \"every\""));
    }

    /// A `describe()` whose kinds or statements aren't well formed is refused, saying which.
    #[test]
    fn a_kind_or_a_statement_not_well_formed_is_refused() {
        let said = |extra: &str| described(&format!(r#"{{"name": "x", "version": "1", "functions": [], {extra}}}"#)).err().map(|e| e.to_string());
        assert!(said(r#""kinds": [{"name": "Widget", "schema": {"type": "object"}}]"#).unwrap().contains("lower-case words"));
        assert!(said(r#""kinds": [{"name": "widget", "schema": {"type": "array"}}]"#).unwrap().contains("no schema of an object"));
        assert!(said(r#""statements": [{"words": ["create", "widget"]}]"#).unwrap().contains("upper-case words"));
        assert!(said(r#""statements": [{"words": []}]"#).unwrap().contains("one to four"));
        assert!(said(r#""file_formats": [{"name": "CSVW"}]"#).unwrap().contains("lower-case words"), "a file format's name");
        assert!(said(r#""file_formats": [{"name": "csvw", "suffixes": [".csvw"]}]"#).unwrap().contains("lower-case words"), "an ending, without its dot");
        assert!(said(r#""file_formats": [{"name": "csvw"}]"#).is_none(), "neither suffixes nor options: a format read by read_csvw alone");
        assert_eq!(said(r#""kinds": [{"name": "big widget", "schema": {"type": "object"}}], "statements": [{"words": ["MAKE", "BIG", "WIDGET"]}]"#), None);
    }

    /// What a part requires (P2, `describe()`'s `requires`) is read as a list of names, each once, with a range that reads (or
    /// none, for any version); a name that isn't an extension's, its own name, or a range that doesn't read is refused.
    #[test]
    fn a_requires_not_well_formed_is_refused() {
        let said = |extra: &str| described(&format!(r#"{{"name": "tiles", "version": "1", "functions": [], {extra}}}"#)).map(|s| s.requires).map_err(|e| format!("{e:#}"));
        let ok = said(r#""requires": [{"name": "geo", "version": ">=1.2, <2"}, {"name": "h3"}]"#).unwrap();
        assert_eq!(ok, [crate::ext_requires::Requires { name: "geo".into(), version: ">=1.2, <2".into() }, crate::ext_requires::Requires { name: "h3".into(), version: String::new() }]);
        assert!(said(r#""note": "none""#).unwrap().is_empty() && said(r#""requires": []"#).unwrap().is_empty() && said(r#""requires": null"#).unwrap().is_empty());
        assert!(said(r#""requires": {"name": "geo"}"#).unwrap_err().contains("isn't a list"));
        assert!(said(r#""requires": [{"version": "1"}]"#).unwrap_err().contains("no name"));
        assert!(said(r#""requires": [{"name": "geo", "version": 2}]"#).unwrap_err().contains("isn't text"));
        assert!(said(r#""requires": [{"name": "Geo"}]"#).unwrap_err().contains("letters, digits, _ and -"));
        assert!(said(r#""requires": [{"name": "tiles"}]"#).unwrap_err().contains("its own name"));
        assert!(said(r#""requires": [{"name": "geo", "version": ">=1,"}]"#).unwrap_err().contains("a range is comparators"));
        assert!(said(r#""requires": [{"name": "geo"}, {"name": "geo", "version": "1"}]"#).unwrap_err().contains("names geo twice"));
    }

    /// Each part in tests/fixtures/extensions/released/ was built for an earlier Pondra and stays as it was
    /// (tools/extension_fixture.sh never writes there): every later build loads it and gets its answers, as the extension
    /// contract promises (docs/extension-contract.md: "a newer Pondra loads an older extension"). A release adds its own.
    #[test]
    fn every_released_part_still_loads_and_answers() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/extensions/released");
        let mut loaded = vec![];
        for path in std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()) {
            let part = load(&std::fs::read(&path).unwrap(), "released").unwrap_or_else(|e| panic!("{} no longer loads: {e:#}", path.display()));
            assert!(!part.functions.is_empty(), "{} has functions", path.display());
            loaded.push(format!("{} {}", part.name, part.version));
            if part.name == "words" {
                let text: ArrayRef = Arc::new(StringArray::from(vec![Some("built for 0.33"), None]));
                let counted = part.call("word_count", &[text], 2).unwrap();
                assert_eq!(counted.as_any().downcast_ref::<Int64Array>().unwrap(), &Int64Array::from(vec![Some(3), None]));
            }
        }
        loaded.sort();
        assert!(loaded.contains(&"words 0.1".to_string()), "words 0.1 is kept: {loaded:?}");
    }

    #[test]
    fn what_isnt_a_component_is_refused() {
        let e = load(b"\0asm\x01\0\0\0", "not-a-component").unwrap_err();
        assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
    }

    /// `tests/extensions/folds`: geo_mean(Float64), its state the sum of the logs and how many.
    const FOLDS: &[u8] = include_bytes!("../tests/fixtures/extensions/folds-0.1.wasm");

    #[test]
    fn an_aggregate_folds_the_states_of_the_groups_a_batch_touches() {
        use datafusion::arrow::array::{Float64Array, UInt32Array};
        let f = load(FOLDS, "folds-test").unwrap();
        assert_eq!((f.functions[0].name.as_str(), f.functions[0].state.as_slice()), ("geo_mean", [DataType::Float64, DataType::Int64].as_slice()));
        let new = |n: usize| -> Vec<ArrayRef> { vec![Arc::new(Float64Array::from(vec![None; n])), Arc::new(Int64Array::from(vec![None; n]))] };
        let floats = |xs: Vec<Option<f64>>| -> ArrayRef { Arc::new(Float64Array::from(xs)) };
        // three new groups: 2 and 8 to the first, 3 to the second (a NULL row is skipped), none to the third
        let x = floats(vec![Some(2.0), Some(3.0), None, Some(8.0)]);
        let (mut kept, mut other) = (None, None);
        let ours = f.fold(&mut kept, Fold::Update, "geo_mean", &new(3), &[x], &UInt32Array::from(vec![0, 1, 1, 0]), Limits::now()).unwrap();
        assert_eq!(ours[1].as_any().downcast_ref::<Int64Array>().unwrap(), &Int64Array::from(vec![Some(2), Some(1), None]), "a group no row reached stays NULL");
        // another node's partial: 9 and 1 in its one group, merged into our second
        let theirs = f.fold(&mut other, Fold::Update, "geo_mean", &new(1), &[floats(vec![Some(9.0), Some(1.0)])], &UInt32Array::from(vec![0, 0]), Limits::now()).unwrap();
        assert!(kept.is_some() && other.is_some(), "each keeps its instance for its next batch");
        assert!(kept.as_ref().unwrap().bytes() > 0, "a kept instance's memory is counted");
        let merged = f.fold(&mut kept, Fold::Merge, "geo_mean", &ours, &theirs, &UInt32Array::from(vec![1]), Limits::now()).unwrap();
        let done = f.fold(&mut kept, Fold::Finish, "geo_mean", &merged, &[], &UInt32Array::from(Vec::<u32>::new()), Limits::now()).unwrap();
        let done = done[0].as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((done.value(0) - 4.0).abs() < 1e-9 && (done.value(1) - 3.0).abs() < 1e-9 && done.is_null(2), "geo_mean(2, 8) = 4, geo_mean(3, 9, 1) = 3, none: {done:?}");
        // the extension's own error is its words; an aggregate isn't a scalar's call; an unknown one is named
        let e = f.fold(&mut kept, Fold::Update, "geo_mean", &new(1), &[floats(vec![Some(-1.0)])], &UInt32Array::from(vec![0]), Limits::now()).unwrap_err();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("38000", "folds's geo_mean: geo_mean takes positive numbers, not -1".to_string()));
        assert!(kept.is_none(), "an instance whose call failed isn't called again");
        let again = f.fold(&mut kept, Fold::Update, "geo_mean", &new(1), &[floats(vec![Some(5.0)])], &UInt32Array::from(vec![0]), Limits::now()).unwrap();
        assert_eq!(again[1].as_any().downcast_ref::<Int64Array>().unwrap(), &Int64Array::from(vec![Some(1)]), "a new instance after it, from no state");
        assert!(f.call("geo_mean", &[floats(vec![Some(1.0)])], 1).unwrap_err().to_string().contains("folds has no function geo_mean"));
        assert!(f.fold(&mut None, Fold::Finish, "nope", &new(1), &[], &UInt32Array::from(Vec::<u32>::new()), Limits::now()).unwrap_err().to_string().contains("folds has no aggregate nope"));
        // a part of scalars alone has no aggregates to call
        assert!(words().fold(&mut None, Fold::Finish, "word_count", &new(1), &[], &UInt32Array::from(Vec::<u32>::new()), Limits::now()).is_err());
    }

    /// `tests/extensions/csvw` (tools/extension_fixture.sh): CSV as an extension's file format, by arrow-csv (step 15-6).
    const CSVW: &[u8] = include_bytes!("../tests/fixtures/extensions/csvw-0.1.wasm");

    /// A file format's columns come from its head, and its rows from its bytes pushed a piece at a time: a row (and a quoted
    /// field's newline) cut by a piece's end waits for the next, so any cut gives the same rows. The extension's own error is
    /// 38000 in its words; a format it doesn't have is refused by name.
    #[test]
    fn a_file_format_reads_a_file_a_piece_at_a_time() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        let c = load(CSVW, "csvw-test").unwrap();
        assert_eq!(c.formats, [crate::ext_names::FormatAdded { name: "csvw".into(), suffixes: vec!["csvw".into()], options: ["delim", "header", "quote", "escape", "comment", "all_varchar"].map(String::from).to_vec(), about: "CSV, read and written by arrow-csv inside an extension".into() }]);
        let file = b"id,name,amount\n1,ann,2.5\n2,\"bo,\njr\",3\n3,cy,";
        let schema = Arc::new(c.infer("csvw", file, "{}", Limits::now()).unwrap());
        let types: Vec<String> = schema.fields().iter().map(|f| format!("{} {}", f.name(), f.data_type())).collect();
        assert_eq!(types, ["id Int64", "name Utf8", "amount Float64"]);
        let rows = |cuts: &[usize]| -> Vec<(i64, Option<String>)> {
            let mut read = c.read("csvw", schema.clone(), "{}", Limits::now()).unwrap();
            let mut out = vec![];
            let mut from = 0;
            for (i, &to) in cuts.iter().chain([file.len()].iter()).enumerate() {
                for b in read.chunk(&file[from..to], i == cuts.len()).unwrap() {
                    let (ids, names) = (b.column(0).as_primitive::<Int64Type>(), b.column(1).as_string::<i32>());
                    out.extend((0..b.num_rows()).map(|r| (ids.value(r), names.is_valid(r).then(|| names.value(r).to_string()))));
                }
                from = to;
            }
            out
        };
        let whole = rows(&[]);
        assert_eq!(whole, [(1, Some("ann".into())), (2, Some("bo,\njr".into())), (3, Some("cy".into()))]);
        for cut in 1..file.len() {
            assert_eq!(rows(&[cut]), whole, "cut at {cut}");
        }
        assert_eq!(rows(&(1..file.len()).collect::<Vec<_>>()), whole, "a byte a piece");
        let mut ended = c.read("csvw", schema.clone(), "{}", Limits::now()).unwrap();
        assert_eq!(ended.chunk(b"", true).unwrap().len(), 0, "an empty file: no rows");
        assert!(ended.chunk(b"1,a,2", false).unwrap_err().to_string().contains("the read has ended"));
        let e = c.infer("csvw", file, r#"{"delim": ";;"}"#, Limits::now()).unwrap_err();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("38000", "csvw's csvw: delim is one character, not \";;\"".to_string()));
        assert!(c.infer("tsvw", file, "{}", Limits::now()).unwrap_err().to_string().contains("csvw has no file format tsvw"));
        assert!(words().infer("csvw", file, "{}", Limits::now()).unwrap_err().to_string().contains("words has no file format csvw"));
        let semi = c.infer("csvw", b"1;x\n2;y\n", r#"{"delim": ";", "header": "false"}"#, Limits::now()).unwrap();
        assert_eq!(semi.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["column_1", "column_2"]);
    }

    #[test]
    fn a_file_format_writes_a_file_a_batch_at_a_time() {
        use datafusion::arrow::array::{AsArray, Float64Array};
        use datafusion::arrow::datatypes::Int64Type;
        let c = load(CSVW, "csvw-test").unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("name", DataType::Utf8, true), Field::new("amount", DataType::Float64, true)]));
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![7, 8])), Arc::new(StringArray::from(vec![Some("a,\"b\""), None])), Arc::new(Float64Array::from(vec![1.5, 2.0]))];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        // (each batch's bytes, then the last: one file, its header once, that a read gives back as written)
        let mut w = c.write("csvw", schema.clone(), "{}", Limits::now()).unwrap();
        let mut file = w.batch(&batch).unwrap();
        file.extend(w.batch(&batch.slice(0, 1)).unwrap());
        file.extend(w.finish().unwrap());
        assert_eq!(String::from_utf8_lossy(&file).matches("id,name,amount").count(), 1);
        let back = c.read("csvw", schema.clone(), "{}", Limits::now()).unwrap().chunk(&file, true).unwrap();
        let rows: Vec<(i64, Option<String>)> = back.iter().flat_map(|b| {
            let (ids, names) = (b.column(0).as_primitive::<Int64Type>(), b.column(1).as_string::<i32>());
            (0..b.num_rows()).map(|r| (ids.value(r), names.is_valid(r).then(|| names.value(r).to_string()))).collect::<Vec<_>>()
        }).collect();
        assert_eq!(rows, [(7, Some("a,\"b\"".into())), (8, None), (7, Some("a,\"b\"".into()))]);
        // (no rows: the header alone; a batch of other columns, or after the end, refused)
        assert_eq!(c.write("csvw", schema.clone(), "{}", Limits::now()).unwrap().finish().unwrap(), b"id,name,amount\n");
        let mut w = c.write("csvw", schema.clone(), r#"{"delim": ";"}"#, Limits::now()).unwrap();
        let other = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("x", DataType::Utf8, true)])), vec![Arc::new(StringArray::from(vec!["x"]))]).unwrap();
        assert!(w.batch(&other).unwrap_err().to_string().contains("not the write's"));
        assert!(String::from_utf8(w.batch(&batch.slice(1, 1)).unwrap()).unwrap().starts_with("id;name;amount\n8;;2"), "the write goes on after a batch refused");
        let e = c.write("csvw", schema.clone(), r#"{"delim": ";;"}"#, Limits::now()).err().unwrap();
        assert_eq!(crate::codes::of(&e), "38000");
    }
}
