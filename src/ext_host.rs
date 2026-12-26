//! The extension host (ADR-075 §6): an installed extension's part loaded and run (its functions and table functions in a
//! session, its statements and objects, its file formats). The records and the statements are the engine's (`extension.rs`);
//! a build without the `wasm-host` feature leaves this out, and `extension::Hosts` is empty.

use crate::codes::coded;
use crate::extension::{clash, file_key, file_of, key, listed, named, the_file, unsigned_allowed, valid, Described, Grants, Installed, StatementAdded};
use crate::store::{json, Lake};
use anyhow::{Context, Result};
use std::sync::Arc;

/// An extension's functions as its record keeps them, from its loaded part.
fn described(part: &crate::wasm::Loaded) -> Vec<Described> {
    part.functions.iter().map(|f| Described {
        name: f.name.clone(),
        arguments: f.arguments.iter().map(ToString::to_string).collect(),
        returns: f.returns.to_string(),
        volatile: f.volatile,
        columns: f.columns.iter().map(|(n, t)| (n.clone(), t.to_string())).collect(),
        state: f.state.iter().map(ToString::to_string).collect(),
    }).collect()
}

/// Checks the file's bytes, loads them (`wasm::load`: compiled, and asked what it has), and keeps them at
/// `ext/<name>/<version>/<sha256>.wasm` (content-addressed: a file already there is kept already); then makes the record of
/// them, its version and functions as the file says, and what `grants` gives it: the hosts its requests reach, the secrets
/// its calls read and the places they read files from. A file that isn't WebAssembly is refused by its name, one that isn't
/// a component Pondra can load saying why, a `VERSION` the file doesn't say by both versions, a function whose name another
/// function has by that name (`extension::clash`), and a part that asks to reach a host, read a secret or read files from a place
/// `grants` doesn't cover by the `WITH` that would (42501: the admin who installs it says what it reaches and reads, all in
/// one `WITH`, since what it reads it can send to what it reaches). `by`: who installs it, a name (none: the node's own,
/// "admin").
pub async fn keep(lake: &Lake, name: &str, from: &str, version: Option<String>, grants: Grants, bytes: Vec<u8>, by: &str) -> Result<Installed> {
    let file = file_of(from);
    if !bytes.starts_with(b"\0asm") {
        return Err(coded("22023", format!("{file} is not a WebAssembly file")));
    }
    let sha256 = crate::text::hex(&crate::text::sha256(&bytes));
    let part = part_of(bytes.clone(), &sha256, &format!("{name} ({file})")).await?;
    if let Some(asked) = version.filter(|v| *v != part.version) {
        return Err(coded("22023", format!("{file} is {} {}, not {asked}", part.name, part.version)));
    }
    let version = part.version.clone();
    let Grants { network, secrets, files } = grants;
    let hosts: Vec<&String> = part.asks.iter().filter(|h| !network.contains(h)).collect();
    let reads: Vec<&String> = part.secrets.iter().filter(|n| !secrets.contains(n)).collect();
    let places: Vec<&String> = part.files.iter().filter(|p| !files.iter().any(|g| crate::wasm::under(p, g))).collect();
    if !hosts.is_empty() || !reads.is_empty() || !places.is_empty() {
        let list = |them: &[&String]| them.iter().map(|h| h.as_str()).collect::<Vec<_>>().join(", ");
        let with = |granted: &[String], asked: &[&String], key: &str| {
            let all: Vec<&String> = granted.iter().chain(asked.iter().copied()).collect();
            (!all.is_empty()).then(|| format!("{key} = '{}'", list(&all)))
        };
        let mut what = vec![];
        if !hosts.is_empty() {
            what.push(format!("reaches {}", list(&hosts)));
        }
        if !reads.is_empty() {
            what.push(format!("reads the secret{} {}", if reads.len() > 1 { "s" } else { "" }, list(&reads)));
        }
        if !places.is_empty() {
            what.push(format!("reads files under {}", list(&places)));
        }
        let with: Vec<String> = [with(&network, &hosts, "network"), with(&secrets, &reads, "secrets"), with(&files, &places, "files")].into_iter().flatten().collect();
        return Err(coded("42501", format!("{name} ({file}) {}: grant it as you install it, INSTALL {name} FROM '{from}' WITH ({})", what.join(" and "), with.join(", "))));
    }
    let functions = described(&part);
    clash(lake, name, &functions, &part.kinds, &part.statements, &part.formats, &part.clauses).await?;
    let size = bytes.len() as u64;
    let at = file_key(name, &version, &sha256);
    match lake.put(&at, bytes).await {
        Ok(()) => {}
        // (these bytes are kept already, unless another file was put under their hash: refused, as `part` would refuse it)
        Err(e) if matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::AlreadyExists { .. })) => {
            if crate::text::hex(&crate::text::sha256(&lake.object(&at).await?)) != sha256 {
                return Err(coded("XX001", format!("{at} holds another file than its name says: remove it, then INSTALL {name} again")));
            }
        }
        Err(e) => return Err(e),
    }
    Ok(Installed {
        object_id: Default::default(),
        version,
        sha256,
        bytes: size,
        from: kept_from(from),
        by: if by.is_empty() { "admin".to_string() } else { by.to_string() },
        at_ms: crate::log::now_ms(),
        signed_by: None,
        functions,
        kinds: part.kinds.clone(),
        statements: part.statements.clone(),
        file_formats: part.formats.clone(),
        network,
        secrets,
        files,
        settings: part.settings.clone(),
        requires: part.requires.clone(),
        jobs: part.jobs.clone(),
        clauses: part.clauses.clone(),
    })
}

/// The parts loaded in this process, by their file's SHA-256: a part holds no lake's state and its file never changes under
/// its hash, so one serves every lake and node in the process. (Kept until the process ends: an extension installed again is
/// a new file, a new entry.)
static PARTS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Arc<crate::wasm::Loaded>>>> = std::sync::LazyLock::new(Default::default);

/// A part from its bytes, compiled off the async threads (a megabyte takes Cranelift a second the first time; the disk cache
/// makes it milliseconds after) and kept in `PARTS`. One that needs a capability this Pondra doesn't offer is refused naming
/// `who` and the import (`words (words-0.2.wasm) needs pondra:http/http@2.0.0, …`, 0A000).
async fn part_of(bytes: Vec<u8>, sha256: &str, who: &str) -> Result<Arc<crate::wasm::Loaded>> {
    if let Some(p) = PARTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(sha256) {
        return Ok(p.clone());
    }
    let sha = sha256.to_string();
    let loaded = tokio::task::spawn_blocking(move || crate::wasm::load(&bytes, &sha)).await?;
    let part = Arc::new(loaded.map_err(|e| match crate::codes::of(&e) {
        "0A000" => coded("0A000", format!("{who} {e}")),
        _ => e,
    })?);
    PARTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(sha256.to_string(), part.clone());
    Ok(part)
}

/// An installed extension's part, on a node its admin allows unsigned extensions on (`unsigned_allowed`): from `PARTS`, else
/// its file read from the lake its record is in, hashing to the record's `sha256` (`extension::the_file`). Its functions are those its
/// record names, or it is refused (XX001): a record is what a session registers by, and a node runs only what was installed.
async fn part(lake: &Lake, name: &str, r: &Installed) -> Result<Arc<crate::wasm::Loaded>> {
    unsigned_allowed(name)?;
    let cached = PARTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&r.sha256).cloned();
    let part = match cached {
        Some(p) => p,
        None => part_of(the_file(lake, name, r).await?.to_vec(), &r.sha256, name).await?,
    };
    if described(&part) != r.functions || part.kinds != r.kinds || part.statements != r.statements || part.formats != r.file_formats || part.settings != r.settings || part.clauses != r.clauses {
        return Err(coded("XX001", format!("the extension {name}'s file doesn't have the functions, kinds, statements, file formats, settings and clauses its record names: INSTALL it again")));
    }
    if r.network.is_empty() && r.secrets.is_empty() && r.files.is_empty() {
        return Ok(part);
    }
    // (its calls' requests reach what this lake's record grants, and read the secrets it lends (`pondra:secret`, step 15-4),
    // each by its name as the lake keeps it now: its fields and `type`, or why its calls can't read it. The lake's own secret
    // alone, never a session's temporary one of that name, nor a key lent to a branch to read its base with, ADR-058)
    let mut lent = Vec::with_capacity(r.secrets.len());
    for name in &r.secrets {
        let fields = match lake.cat.get::<crate::ext::Secret>(&crate::ext::secret_key(name)).await? {
            Some(s) if !s.lent => crate::ext::reveal_secret(name, &s).map_err(|e| format!("{e:#}")).map(|mut v| {
                v.entry("type".into()).or_insert(s.kind.clone());
                v.into_iter().collect()
            }),
            _ => Err(format!("the lake has no secret {name} now: an admin makes it, CREATE SECRET {name} (TYPE …)")),
        };
        lent.push((name.clone(), fields));
    }
    // (and read files under the places it names)
    Ok(Arc::new(part.granted(&r.network, &r.files, lent)))
}

/// A clause's answer (`clauses::read`): the part asked as a pure function of the statement's text. Its record is taken with no
/// network, files or secrets granted, so a request, a file or a secret is out of its reach (a query of its own is refused: no
/// statement asks it), and its settings are the declared defaults, never a session's `SET`. So a statement means the same on
/// every node, in every session and at every door.
pub async fn clause(lake: &Lake, name: &str, r: &Installed, word: &str, text: &str, at: Vec<u32>, secs: f64) -> Result<String> {
    let pure = Installed { network: vec![], secrets: vec![], files: vec![], ..r.clone() };
    let part = part(lake, name, &pure).await?;
    let (word, text) = (word.to_string(), text.to_string());
    tokio::task::spawn_blocking(move || part.clause(&word, &text, &at, crate::wasm::Limits { secs, ..crate::wasm::Limits::now() })).await?
}

/// The functions of the lake's installed extensions a statement `calls` (the query and the views it reads: `mentioned.rs`), in
/// its session (`query::session_for`): each a scalar function by its own name, run by its extension's part. An extension no
/// query names is never loaded, so one whose file can't be read fails only the queries that call it. On every node a spread
/// query reaches, its session registers the same, from the same records.
pub async fn functions(lake: &Lake, ctx: &datafusion::prelude::SessionContext, calls: &(dyn Fn(&str) -> bool + Sync)) -> Result<()> {
    let installed = listed(lake).await?;
    if installed.is_empty() {
        return Ok(());
    }
    for (name, r) in &named(installed, calls) {
        let part = part(lake, name, r).await?;
        // (its calls read the settings the session has now, as it plans the query: every call of the query reads the same)
        // (each checked as SET checked it: `set_config` can't, having no lake to ask, `set::config`)
        let mut set = vec![];
        for (n, v) in crate::set::of_extension(name) {
            if let Some(s) = r.settings.iter().find(|s| s.name == n) {
                set.push((n, s.taken(name, &v)?));
            }
        }
        let part = match set.is_empty() {
            true => part,
            false => Arc::new(part.set(&set)),
        };
        // (its file reads are its caller's: the query runs on this node alone, `routines::pinned`, in a session whose scope is
        // its caller's, `Scope::onto`; a node running another's share of a query reads as itself, and never calls these)
        let part = call::Caller::of(lake, part, r, crate::rights::Scope::of_session(ctx.state_ref().read().config()));
        for f in &part.functions {
            if f.is_table() {
                ctx.register_udtf(&f.name, Arc::new(TableCall { part: part.clone(), function: f.clone() }));
            } else if f.is_aggregate() {
                ctx.register_udaf(datafusion::logical_expr::AggregateUDF::new_from_impl(call::fold::Folded::new(part.clone(), f)));
            } else {
                ctx.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(call::Call::new(part.clone(), f)));
            }
        }
    }
    Ok(())
}

/// One of an extension's table functions in a session: `f(…)` in FROM, its arguments values worked out once, as a
/// Python table function's are (`pyfn::TableFn`).
#[derive(Debug)]
struct TableCall {
    part: Arc<crate::wasm::Loaded>,
    function: crate::wasm::Function,
}

impl datafusion::catalog::TableFunctionImpl for TableCall {
    fn call(&self, args: &[datafusion::prelude::Expr]) -> datafusion::error::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        use datafusion::optimizer::simplify_expressions::ExprSimplifier;
        let simplifier = ExprSimplifier::new(datafusion::logical_expr::simplify::SimplifyContext::builder().with_current_time().build());
        let mut values = vec![];
        for a in args {
            match simplifier.simplify(crate::optimize::whole_literals(a.clone())?)? {
                datafusion::prelude::Expr::Literal(v, _) => values.push(v.to_array()?),
                e => return datafusion::common::plan_err!("{}: its arguments are values (worked out once), not {e}", self.function.name),
            }
        }
        Ok(Arc::new(Called { part: self.part.clone(), function: self.function.clone(), values }))
    }
}

/// A table function called with its arguments: its rows, streamed from the part as the query reads them.
#[derive(Debug)]
struct Called {
    part: Arc<crate::wasm::Loaded>,
    function: crate::wasm::Function,
    values: Vec<datafusion::arrow::array::ArrayRef>,
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for Called {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef { self.function.schema() }
    fn table_type(&self) -> datafusion::datasource::TableType { datafusion::datasource::TableType::Temporary }

    async fn scan(&self, _: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, _: &[datafusion::prelude::Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let rows: Arc<dyn datafusion::physical_plan::streaming::PartitionStream> = Arc::new(Streamed { part: self.part.clone(), function: self.function.name.clone(), values: self.values.clone(), schema: self.function.schema() });
        Ok(Arc::new(datafusion::physical_plan::streaming::StreamingTableExec::try_new(self.function.schema(), vec![rows], projection, [], false, limit)?))
    }
}

/// The call's rows as one stream, a batch each time the query asks for one: opened, and each batch made, on a blocking
/// thread for as long as that takes within the call's limits (`calling`), and no thread held between them. A query that
/// stops reading drops the stream, and with it the call. (Made two batches ahead on a thread of its own, a call held that
/// thread while a slow client wasn't reading: audit 11-01 M1.)
#[derive(Debug)]
struct Streamed {
    part: Arc<crate::wasm::Loaded>,
    function: String,
    values: Vec<datafusion::arrow::array::ArrayRef>,
    schema: datafusion::arrow::datatypes::SchemaRef,
}

impl datafusion::physical_plan::streaming::PartitionStream for Streamed {
    fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef { &self.schema }

    fn execute(&self, _: Arc<datafusion::execution::TaskContext>) -> datafusion::execution::SendableRecordBatchStream {
        use datafusion::error::DataFusionError;
        enum At {
            Start(Arc<crate::wasm::Loaded>, String, Vec<datafusion::arrow::array::ArrayRef>),
            Open(Box<crate::wasm::Rows>),
        }
        let gone = |e: tokio::task::JoinError| DataFusionError::External(Box::new(e));
        let start = At::Start(self.part.clone(), self.function.clone(), self.values.clone());
        let batches = futures::stream::try_unfold(start, move |at| async move {
            let (rows, batch) = tokio::task::spawn_blocking(move || {
                let mut rows = match at {
                    At::Start(part, function, values) => Box::new(calling(|| part.rows(&function, &values, crate::wasm::Limits::now()))?),
                    At::Open(rows) => rows,
                };
                let batch = calling(|| rows.next())?;
                anyhow::Ok((rows, batch))
            })
            .await
            .map_err(gone)?
            .map_err(crate::codes::for_datafusion)?;
            Ok::<_, DataFusionError>(batch.map(|b| (b, At::Open(rows))))
        });
        Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

/// Runs one extension call (a scalar function's batch, a table function's opening or next batch), waiting while
/// [`CALLS`] others run: each holds a thread for as long as its batch takes, up to `PONDRA_EXTENSION_SECS`, and past
/// that many the queries that call more wait their turn rather than take every thread of the node (audit 11-01 M1).
pub(crate) fn calling<T>(f: impl FnOnce() -> T) -> T {
    use std::sync::{Condvar, LazyLock, Mutex};
    static TURNS: LazyLock<(Mutex<usize>, Condvar)> = LazyLock::new(|| (Mutex::new(0), Condvar::new()));
    struct Turn;
    impl Drop for Turn {
        fn drop(&mut self) {
            *TURNS.0.lock().unwrap_or_else(|e| e.into_inner()) -= 1;
            TURNS.1.notify_one();
        }
    }
    let mut busy = TURNS.0.lock().unwrap_or_else(|e| e.into_inner());
    while *busy >= *CALLS {
        busy = TURNS.1.wait(busy).unwrap_or_else(|e| e.into_inner());
    }
    *busy += 1;
    drop(busy);
    let _turn = Turn;
    f()
}

/// How many extension calls a node runs at once: one a core.
static CALLS: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| crate::env::cores().max(1));

/// An extension's scalar functions (`Call`) and aggregates (`fold::Folded`) in a session, each batch to its part.
mod call {
    use super::*;

    /// The caller of a query or statement that calls an extension, as its part's file reads take it (`pondra:files`, step 15-4):
    /// the lake, and the caller's scope, so a part reads only a file its caller may (`ext::check_url`), through the store a
    /// secret covering it makes for that caller, as the caller's own `read_parquet` would. A file on the node's own disk is no
    /// extension's to read, whoever calls it. Its reads run on the extensions' runtime, with none of the request's task-locals:
    /// the program that started the node reads as its scope says, as anyone else does.
    pub(super) struct Caller {
        pub(super) lake: std::sync::Weak<Lake>,
        pub(super) scope: crate::rights::Scope,
    }

    impl Caller {
        /// A part `r` grants files to, its reads made as `scope` may: the part as it was for one that grants none.
        pub(super) fn of(lake: &Lake, part: Arc<crate::wasm::Loaded>, r: &Installed, scope: crate::rights::Scope) -> Arc<crate::wasm::Loaded> {
            match r.files.is_empty() {
                true => part,
                false => Arc::new(part.called_by(Arc::new(Caller { lake: Arc::downgrade(&lake.arc()), scope }))),
            }
        }

        /// The store `url` is read through for this caller, and its path there, once the caller may read it.
        fn opened(&self, url: String) -> impl std::future::Future<Output = Result<(Arc<dyn object_store_df::ObjectStore>, object_store_df::path::Path)>> + Send + 'static {
            let (lake, scope) = (self.lake.clone(), self.scope.clone());
            async move {
                let lake = lake.upgrade().context("the lake was closed")?;
                if crate::connections::named_in(&url).is_none() && crate::ext::on_disk(&url) {
                    return Err(coded("42501", format!("{url} is a path on the node's own disk, which an extension doesn't read")));
                }
                crate::ext::check_url(&lake, &url, &scope).await?;
                crate::ext::store_following(&lake, &url, &scope, false).await // (a web address's redirects unfollowed: its grant names this place, not where it sends the read, audit 12-08 M3)
            }
        }
    }

    /// What answers the queries of a statement an extension carries out (`pondra:request`, step 15-4): read-only SQL as the
    /// statement's caller, one deeper, on the node's runtime; its rows whole as Arrow IPC, within the call's memory and time.
    pub(super) struct Asker {
        pub(super) app: crate::app::App,
        pub(super) who: crate::routines::Who,
        pub(super) runtime: tokio::runtime::Handle,
        /// The caller's session, if its statement ran in one (`statement::Session::current`): its queries run in it, as the caller's own would.
        pub(super) session: Option<crate::statement::Session>,
    }

    impl crate::wasm::Asks for Asker {
        fn query(&self, sql: String, until: crate::clock::Instant, room: usize) -> Result<Vec<u8>> {
            if crate::statement::is_write(&sql) || crate::statement::changes_session(&sql) { // (nor the caller's session: it runs in it)
                return Err(crate::statement::refused(&sql).unwrap_or_else(|| coded("25006", "a statement's query reads: what it changes goes in its {\"sql\": …} answer, run as its caller")));
            }
            let (app, who) = (self.app.clone(), crate::routines::Who { role: crate::auth::Role::Read, ..self.who.clone() });
            let session = self.session.clone();
            let asked = self.runtime.spawn(async move {
                // (in the caller's session: its time zone, search_path and temporary tables, as its own query would be: audit 12-08 L1)
                crate::statement::in_session(session, async move {
                    use futures::TryStreamExt;
                    // (a clause of an installed extension is read here, into the text it wrote: a write it made is refused as one
                    // asked as sent is, so the same checks hold of the text that runs)
                    let sql = crate::clauses::read(&app.lake, &sql, who.by.as_ref()).await?.unwrap_or(sql);
                    if crate::statement::is_write(&sql) || crate::statement::changes_session(&sql) {
                        return Err(coded("25006", "a statement's query reads: what it changes goes in its {\"sql\": …} answer, run as its caller"));
                    }
                    let mut rows = Box::pin(crate::routines::deeper(&app, &sql, &who, None)).await?.batches();
                    let (mut batches, mut bytes) = (Vec::new(), 0);
                    while let Some(b) = rows.try_next().await? {
                        bytes += b.get_array_memory_size();
                        if bytes > room {
                            return Err(coded("53200", format!("a statement's query answered more rows than its call has memory for ({} MB left)", room >> 20)));
                        }
                        batches.push(b);
                    }
                    crate::answer::ipc(&batches)
                }).await
            });
            let stop = asked.abort_handle();
            let left = until.saturating_duration_since(crate::clock::now());
            match self.runtime.block_on(tokio::time::timeout(left, asked)) {
                Ok(answered) => answered.map_err(|e| anyhow::anyhow!("the query stopped: {e}"))?,
                Err(_) => {
                    stop.abort();
                    Err(coded("57014", "a statement's query ran past its call's time"))
                }
            }
        }
    }

    impl crate::wasm::Reads for Caller {
        fn size(&self, url: String) -> futures::future::BoxFuture<'static, Result<u64>> {
            use object_store_df::ObjectStoreExt as _;
            let opened = self.opened(url);
            Box::pin(async move {
                let (store, at) = opened.await?;
                Ok(store.head(&at).await?.size)
            })
        }

        fn read(&self, url: String, range: std::ops::Range<u64>) -> futures::future::BoxFuture<'static, Result<bytes::Bytes>> {
            use object_store_df::ObjectStoreExt as _;
            let opened = self.opened(url);
            Box::pin(async move {
                let (store, at) = opened.await?;
                let size = store.head(&at).await?.size;
                let range = range.start.min(size)..range.end.min(size);
                if range.is_empty() {
                    return Ok(bytes::Bytes::new());
                }
                Ok(store.get_range(&at, range).await?)
            })
        }
    }

    /// `ctx`, ready to read files of `format`, which an installed extension adds (step 15-6, `ext_names::formats_into`): its
    /// part loaded, and the format in the session's `ext_names::Formats`, which `ext_names::file_format` reads. Only the
    /// extension a read names is loaded.
    pub(super) async fn formats_into(lake: &Lake, ctx: &datafusion::prelude::SessionContext, format: &str) -> Result<()> {
        let had = ctx.state().config().get_extension::<crate::ext_names::Formats>();
        let Some((name, r, added)) = listed(lake).await?.into_iter().find_map(|(n, r)| r.file_formats.iter().find(|f| f.name == format).cloned().map(|f| (n, r, f))) else { return Ok(()) };
        let part = part(lake, &name, &r).await?;
        let mut all = had.map(|f| (*f).clone()).unwrap_or_default();
        let (suffix, options) = (added.suffixes.first().cloned().unwrap_or_else(|| format.to_string()), added.options.clone());
        let make: crate::ext_names::MakeFormat = Arc::new(move |given| crate::wasm::format::format(part.clone(), &added, given));
        all.0.insert(format.to_string(), crate::ext_names::Added { suffix, options, make });
        ctx.state_ref().write().config_mut().set_extension(Arc::new(all));
        Ok(())
    }

    /// An extension's aggregates in a session (`Folded`, step 15-5c): the host keeps each group's state, a row of the
    /// aggregate's `state` columns (NULL for a group not yet seen), and each batch's rows go to the part with the states of the
    /// groups they touch, a fresh instance a call (`wasm::Loaded::fold`). The part keeps nothing between calls, so a partial
    /// aggregate's state is those columns, and its final aggregate on another node merges them (`merge`).
    pub(super) mod fold {
        use super::*;
        use crate::wasm::Fold;
        use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, UInt32Array};
        use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
        use datafusion::logical_expr::utils::format_state_name;
        use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility};

        /// One of an extension's aggregates in a session.
        #[derive(Debug)]
        pub(in crate::ext_host) struct Folded {
            function: crate::wasm::Function,
            signature: Signature,
            part: Arc<crate::wasm::Loaded>,
        }

        impl Folded {
            pub(in crate::ext_host) fn new(part: Arc<crate::wasm::Loaded>, f: &crate::wasm::Function) -> Self {
                let signature = if f.arguments.is_empty() { Signature::nullary(Volatility::Immutable) } else { Signature::exact(f.arguments.clone(), Volatility::Immutable) };
                Folded { function: f.clone(), signature, part }
            }
        }

        // (one aggregate of one file: the same name and hash is the same aggregate)
        impl PartialEq for Folded {
            fn eq(&self, other: &Self) -> bool { self.function.name == other.function.name && Arc::ptr_eq(&self.part, &other.part) }
        }
        impl Eq for Folded {}
        impl std::hash::Hash for Folded {
            fn hash<H: std::hash::Hasher>(&self, h: &mut H) { (&self.function.name, Arc::as_ptr(&self.part)).hash(h) }
        }

        impl AggregateUDFImpl for Folded {
            fn name(&self) -> &str { &self.function.name }
            fn signature(&self) -> &Signature { &self.signature }
            fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> { Ok(self.function.returns.clone()) }
            fn state_fields(&self, args: StateFieldsArgs) -> datafusion::error::Result<Vec<FieldRef>> {
                Ok(self.function.state.iter().enumerate().map(|(i, t)| Arc::new(Field::new(format_state_name(args.name, &format!("s{i}")), t.clone(), true))).collect())
            }
            fn accumulator(&self, _: AccumulatorArgs) -> datafusion::error::Result<Box<dyn Accumulator>> { Ok(Box::new(One(States::new(self)))) }
            fn groups_accumulator_supported(&self, _: AccumulatorArgs) -> bool { true }
            fn create_groups_accumulator(&self, _: AccumulatorArgs) -> datafusion::error::Result<Box<dyn GroupsAccumulator>> { Ok(Box::new(States::new(self))) }
            fn create_sliding_accumulator(&self, _: AccumulatorArgs) -> datafusion::error::Result<Box<dyn Accumulator>> {
                Ok(Box::new(Frame { one: One(States::new(self)), held: Default::default(), gone: 0, stale: false }))
            }
        }

        /// The most groups one call of an aggregate's finish is given: a call's memory and time are an instance's (256 MB, 30 s),
        /// so many groups are finished a slice at a time (audit 12-06 M8).
        const FINISH_GROUPS: usize = 65_536;

        /// The groups' states. A group's latest is a row of one of `chunks`, at `at[g]` (chunk, row): a call's answers become a
        /// new chunk and the groups it touched point into it, so a batch costs what it touches, not what the groups hold. Chunk
        /// 0 is a row of NULLs, a new group's state. When the chunks hold more than twice the groups they are made one again.
        #[derive(Debug)]
        struct States {
            part: Arc<crate::wasm::Loaded>,
            function: crate::wasm::Function,
            chunks: Vec<Vec<ArrayRef>>,
            at: Vec<(usize, usize)>,
            rows: usize,
            /// A group's place among the batch's touched groups while a batch is read, `u32::MAX` otherwise.
            place: Vec<u32>,
            /// The part's instance, kept between this accumulator's batches (`wasm::Folding`).
            kept: std::sync::Mutex<Option<crate::wasm::Folding>>,
        }

        impl States {
            fn new(f: &Folded) -> Self {
                let none = f.function.state.iter().map(|t| datafusion::arrow::array::new_null_array(t, 1)).collect();
                States { part: f.part.clone(), function: f.function.clone(), chunks: vec![none], at: vec![], rows: 1, place: vec![], kept: Default::default() }
            }

            /// No groups yet, for the same aggregate.
            fn fresh(&self) -> Self {
                States { part: self.part.clone(), function: self.function.clone(), chunks: vec![self.chunks[0].clone()], at: vec![], rows: 1, place: vec![], kept: Default::default() }
            }

            /// A call of the part, on the node's runtime as a scalar's call is (`call::Call`'s `invoke_with_args`), on the
            /// instance this accumulator keeps.
            fn call(&self, step: Fold, states: &[ArrayRef], rows: &[ArrayRef], groups: &UInt32Array) -> datafusion::error::Result<Vec<ArrayRef>> {
                let call = || calling(|| {
                    let mut kept = self.kept.lock().unwrap_or_else(|e| e.into_inner());
                    self.part.fold(&mut kept, step, &self.function.name, states, rows, groups, crate::wasm::Limits::now())
                });
                let answer = match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
                    Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(call),
                    _ => call(),
                };
                answer.map_err(crate::codes::for_datafusion)
            }

            /// The states at `which` (a chunk and a row each), as columns.
            fn columns(&self, which: &[(usize, usize)]) -> datafusion::error::Result<Vec<ArrayRef>> {
                (0..self.function.state.len())
                    .map(|c| {
                        let arrays: Vec<&dyn Array> = self.chunks.iter().map(|ch| ch[c].as_ref()).collect();
                        Ok(datafusion::arrow::compute::interleave(&arrays, which)?)
                    })
                    .collect()
            }

            /// Room for `total` groups, a new one's state NULL.
            fn grow(&mut self, total: usize) {
                if self.at.len() < total {
                    self.at.resize(total, (0, 0));
                    self.place.resize(total, u32::MAX);
                }
            }

            /// `values`' rows (a column an argument, or other partials' state columns for `Merge`) folded into their groups'
            /// states, `total` groups so far: one call for the groups the batch touches, numbered in the order first seen.
            fn fold(&mut self, step: Fold, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> datafusion::error::Result<()> {
                self.grow(total);
                let (mut kept, mut local, mut touched) = (Vec::with_capacity(groups.len()), Vec::with_capacity(groups.len()), vec![]);
                for (r, &g) in groups.iter().enumerate() {
                    if filter.is_some_and(|f| !f.is_valid(r) || !f.value(r)) {
                        continue;
                    }
                    if self.place[g] == u32::MAX {
                        self.place[g] = touched.len() as u32;
                        touched.push(g);
                    }
                    kept.push(r as u32);
                    local.push(self.place[g]);
                }
                touched.iter().for_each(|&g| self.place[g] = u32::MAX);
                if kept.is_empty() {
                    return Ok(());
                }
                let rows: Vec<ArrayRef> = match kept.len() == groups.len() {
                    true => values.to_vec(),
                    false => {
                        let kept = UInt32Array::from(kept);
                        values.iter().map(|v| datafusion::arrow::compute::take(v, &kept, None)).collect::<Result<_, _>>()?
                    }
                };
                let which: Vec<(usize, usize)> = touched.iter().map(|&g| self.at[g]).collect();
                let answered = self.call(step, &self.columns(&which)?, &rows, &UInt32Array::from(local))?;
                let chunk = self.chunks.len();
                self.chunks.push(answered);
                self.rows += touched.len();
                touched.iter().enumerate().for_each(|(i, &g)| self.at[g] = (chunk, i));
                self.compact()
            }

            /// The chunks made one, when they hold more than twice the groups (or are many): each group's state, in order.
            fn compact(&mut self) -> datafusion::error::Result<()> {
                if self.rows <= 2 * self.at.len() + 1024 && self.chunks.len() <= 256 {
                    return Ok(());
                }
                let one = self.columns(&self.at)?;
                self.chunks.truncate(1);
                self.chunks.push(one);
                self.at.iter_mut().enumerate().for_each(|(g, a)| *a = (1, g));
                self.rows = 1 + self.at.len();
                Ok(())
            }

            /// The answers (`finish`) of the groups 0..n.
            fn answers(&self, n: usize) -> datafusion::error::Result<ArrayRef> {
                if n == 0 {
                    return Ok(datafusion::arrow::array::new_empty_array(&self.function.returns));
                }
                let slices = self.at[..n].chunks(FINISH_GROUPS).map(|at| {
                    Ok(self.call(Fold::Finish, &self.columns(at)?, &[], &UInt32Array::from(Vec::<u32>::new()))?.remove(0))
                });
                let answers: Vec<ArrayRef> = slices.collect::<datafusion::error::Result<_>>()?;
                if answers.len() == 1 {
                    return Ok(answers[0].clone());
                }
                Ok(datafusion::arrow::compute::concat(&answers.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?)
            }

            /// How many groups `emit_to` lets go of.
            fn emitted(&self, emit_to: EmitTo) -> usize {
                match emit_to {
                    EmitTo::All => self.at.len(),
                    EmitTo::First(k) => k.min(self.at.len()),
                }
            }

            /// Lets the first `n` groups go, the rest numbered from 0.
            fn let_go(&mut self, n: usize) {
                self.at.drain(..n);
                self.place.truncate(self.at.len());
            }
        }

        impl GroupsAccumulator for States {
            fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> datafusion::error::Result<()> {
                self.fold(Fold::Update, values, groups, filter, total)
            }
            fn merge_batch(&mut self, values: &[ArrayRef], groups: &[usize], total: usize) -> datafusion::error::Result<()> {
                self.fold(Fold::Merge, values, groups, None, total)
            }
            /// Each row its own group's state (a partial aggregate that stops grouping): one call, a group a row.
            fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> datafusion::error::Result<Vec<ArrayRef>> {
                let n = values.first().map_or(0, |v| v.len());
                let mut each = self.fresh();
                each.fold(Fold::Update, values, &(0..n).collect::<Vec<_>>(), filter, n)?;
                each.grow(n);
                each.columns(&each.at)
            }
            fn evaluate(&mut self, emit_to: EmitTo) -> datafusion::error::Result<ArrayRef> {
                let n = self.emitted(emit_to);
                let out = self.answers(n)?;
                self.let_go(n);
                Ok(out)
            }
            fn state(&mut self, emit_to: EmitTo) -> datafusion::error::Result<Vec<ArrayRef>> {
                let n = self.emitted(emit_to);
                let out = self.columns(&self.at[..n])?;
                self.let_go(n);
                Ok(out)
            }
            /// The states held, and the kept instance's memory, so the memory pool sees both.
            fn size(&self) -> usize {
                let held: usize = self.chunks.iter().flatten().map(|c| c.get_array_memory_size()).sum();
                let instance = self.kept.lock().unwrap_or_else(|e| e.into_inner()).as_ref().map_or(0, |f| f.bytes());
                held + instance + self.at.capacity() * size_of::<(usize, usize)>() + self.place.capacity() * size_of::<u32>()
            }
        }

        /// One group (no GROUP BY, or a window's frame): `States` with group 0.
        #[derive(Debug)]
        struct One(States);

        impl One {
            fn ones(values: &[ArrayRef]) -> Vec<usize> { vec![0; values.first().map_or(0, |v| v.len())] }
        }

        impl Accumulator for One {
            fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.0.fold(Fold::Update, values, &Self::ones(values), None, 1)
            }
            fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.0.fold(Fold::Merge, states, &Self::ones(states), None, 1)
            }
            fn state(&mut self) -> datafusion::error::Result<Vec<ScalarValue>> {
                self.0.grow(1);
                self.0.columns(&self.0.at[..1])?.iter().map(|c| ScalarValue::try_from_array(c, 0)).collect()
            }
            fn evaluate(&mut self) -> datafusion::error::Result<ScalarValue> {
                self.0.grow(1);
                ScalarValue::try_from_array(&self.0.answers(1)?, 0)
            }
            fn size(&self) -> usize { size_of::<Self>() + self.0.size() }
        }

        /// A window's sliding frame: the rows in it, folded again from the first still in it once rows have left, since an
        /// extension's state is folded and never taken apart.
        #[derive(Debug)]
        struct Frame {
            one: One,
            held: std::collections::VecDeque<Vec<ArrayRef>>,
            /// Rows that have left the frame, not yet let go of.
            gone: usize,
            stale: bool,
        }

        impl Frame {
            /// The state folded again from the rows still in the frame, if any have left it.
            fn refold(&mut self) -> datafusion::error::Result<()> {
                if !self.stale {
                    return Ok(());
                }
                while let Some(first) = self.held.front() {
                    let n = first.first().map_or(0, |c| c.len());
                    if self.gone < n {
                        if self.gone > 0 {
                            let rest = first.iter().map(|c| c.slice(self.gone, n - self.gone)).collect();
                            self.held[0] = rest;
                        }
                        break;
                    }
                    self.gone -= n;
                    self.held.pop_front();
                }
                self.gone = 0;
                self.one = One(self.one.0.fresh());
                if !self.held.is_empty() {
                    let columns = (0..self.held[0].len())
                        .map(|c| datafusion::arrow::compute::concat(&self.held.iter().map(|b| b[c].as_ref()).collect::<Vec<_>>()))
                        .collect::<Result<Vec<_>, _>>()?;
                    self.one.update_batch(&columns)?;
                }
                self.stale = false;
                Ok(())
            }
        }

        impl Accumulator for Frame {
            fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.held.push_back(values.to_vec());
                if self.stale { Ok(()) } else { self.one.update_batch(values) }
            }
            fn retract_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.gone += values.first().map_or(0, |v| v.len());
                self.stale = true;
                Ok(())
            }
            fn supports_retract_batch(&self) -> bool { true }
            fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::error::Result<()> {
                self.refold()?;
                self.one.merge_batch(states)
            }
            fn state(&mut self) -> datafusion::error::Result<Vec<ScalarValue>> {
                self.refold()?;
                self.one.state()
            }
            fn evaluate(&mut self) -> datafusion::error::Result<ScalarValue> {
                self.refold()?;
                self.one.evaluate()
            }
            fn size(&self) -> usize {
                size_of::<Self>() + self.one.size() + self.held.iter().flatten().map(|c| c.get_array_memory_size()).sum::<usize>()
            }
        }
    }

    /// One of an extension's functions in a session: its batches go to the part, a fresh instance for each (`wasm::Loaded::call`).
    #[derive(Debug)]
    pub(super) struct Call {
        function: String,
        returns: datafusion::arrow::datatypes::DataType,
        signature: datafusion::logical_expr::Signature,
        part: Arc<crate::wasm::Loaded>,
    }

    impl Call {
        pub(super) fn new(part: Arc<crate::wasm::Loaded>, f: &crate::wasm::Function) -> Self {
            use datafusion::logical_expr::{Signature, Volatility};
            let volatility = if f.volatile { Volatility::Volatile } else { Volatility::Immutable };
            let signature = if f.arguments.is_empty() { Signature::nullary(volatility) } else { Signature::exact(f.arguments.clone(), volatility) };
            Call { function: f.name.clone(), returns: f.returns.clone(), signature, part }
        }
    }

    // (one function of one file: the same name and hash is the same function)
    impl PartialEq for Call {
        fn eq(&self, other: &Self) -> bool { self.function == other.function && Arc::ptr_eq(&self.part, &other.part) }
    }
    impl Eq for Call {}
    impl std::hash::Hash for Call {
        fn hash<H: std::hash::Hasher>(&self, h: &mut H) { (&self.function, Arc::as_ptr(&self.part)).hash(h) }
    }

    impl datafusion::logical_expr::ScalarUDFImpl for Call {
        fn name(&self) -> &str { &self.function }
        fn signature(&self) -> &datafusion::logical_expr::Signature { &self.signature }
        fn return_type(&self, _: &[datafusion::arrow::datatypes::DataType]) -> datafusion::error::Result<datafusion::arrow::datatypes::DataType> { Ok(self.returns.clone()) }

        fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
            use datafusion::logical_expr::ColumnarValue;
            let rows = args.number_rows;
            let columns = args.args.iter().map(|a| match a {
                ColumnarValue::Array(a) => Ok(a.clone()),
                ColumnarValue::Scalar(s) => s.to_array_of_size(rows),
            }).collect::<datafusion::error::Result<Vec<_>>>()?;
            // (on the node's runtime its worker first hands its other tasks to another, so a call that takes seconds holds no
            // door or heartbeat behind it: audit 11-01 M1; elsewhere, a test's one-thread runtime or a blocking thread, as it is)
            let call = || calling(|| self.part.call(&self.function, &columns, rows));
            let answer = match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
                Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(call),
                _ => call(),
            };
            answer.map(ColumnarValue::Array).map_err(crate::codes::for_datafusion)
        }
    }
}

/// Where a record says its file came from: the file or URL as INSTALL named it, without a URL's query or fragment (a presigned
/// URL's signature is a credential, and the record is shown to every reader by `extensions()`).
fn kept_from(from: &str) -> String { from.split(['?', '#']).next().unwrap_or(from).to_string() }

/// The lake's installed statements, asked of on the node (`statements::Installs`), off the page: a page runs no
/// extension's part.
mod asked {
    use super::*;

    /// The installed statement `sql` is: its extension, its record and its entry, the one with the most words where two begin
    /// it.
    pub(super) fn found<'i>(installed: &'i [(String, Installed)], sql: &str) -> Option<(&'i String, &'i Installed, &'i StatementAdded)> {
        if installed.iter().all(|(_, r)| r.statements.is_empty()) {
            return None;
        }
        let said = crate::words::Words::of(sql)?;
        installed.iter().flat_map(|(n, r)| r.statements.iter().map(move |s| (n, r, s))).filter(|(_, _, s)| said.begins(&s.words.iter().map(String::as_str).collect::<Vec<_>>())).max_by_key(|(_, _, s)| s.words.len())
    }

    /// `statements::Installs`' claims: whether `sql` is one of the lake's installed statements.
    pub(super) fn claims<'a>(lake: &'a Lake, sql: &'a str) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(found(&listed(lake).await?, sql).is_some()) })
    }

    /// The statement `sql` is, if a lake's installed extension adds it (`statements::Installs::ask`): the entry whose words
    /// begin it, the longest where two do. Run on its own, by any caller (step 15-3): the extension's part is asked what it
    /// means (`Loaded::statement`), and its answer carried out as the caller, with the caller's rights (`answered`).
    pub(super) fn ask<'a>(app: &'a crate::app::App, sql: &'a str, who: &'a crate::routines::Who, job: Option<String>) -> futures::future::BoxFuture<'a, Result<Option<crate::answer::Answer>>> {
        Box::pin(async move {
            let installed = listed(&app.lake).await?;
            let Some((name, r, s)) = found(&installed, sql) else { return Ok(None) };
            let words = s.words.join(" ");
            if crate::txn::open() {
                return Err(coded("0A000", format!("{words} is the extension {name}'s, and runs on its own: not inside BEGIN … COMMIT")));
            }
            if who.depth >= 16 {
                return Err(coded("54001", format!("{words}: statements an extension answered with, 16 deep (a loop?)")));
            }
            let (text, w) = (sql.to_string(), words.clone());
            let session = crate::statement::Session::current();
            let answer = asked_part(app, name, r, who, session, move |p| p.statement(&w, &text, crate::wasm::Limits::now())).await?;
            answered(app, name, r, &words, sql, answer, who, job, false).await.map(|a| Some(a.kinded(crate::answer::Kind::new(words.clone()), None)))
        })
    }

    /// The part of the installed extension `name` (its record `r`), asked by `who` as its caller: `call` runs on a blocking
    /// thread with the part's asker (a statement's session, or none for a job), and answers its JSON. A statement and a job are
    /// both asked so, and so is nothing else.
    pub(super) async fn asked_part(app: &crate::app::App, name: &str, r: &Installed, who: &crate::routines::Who, session: Option<crate::statement::Session>, call: impl FnOnce(&crate::wasm::Loaded) -> Result<serde_json::Value> + Send + 'static) -> Result<serde_json::Value> {
        let part = call::Caller::of(&app.lake, part(&app.lake, name, r).await?, r, who.scope.clone());
        let part = part.asked_by(Arc::new(call::Asker { app: app.clone(), who: who.clone(), runtime: tokio::runtime::Handle::current(), session }));
        tokio::task::spawn_blocking(move || call(&part)).await?
    }

    /// A job of an installed extension, run as its role (`runs::attempt`, P3): the part is asked for the job's SQL, which is
    /// carried out as `answered` carries a statement's, each statement named by its text (`answered`: a job is asked again on
    /// each try). `{}` is nothing to do. The extension and its job must be installed (42704).
    pub(super) async fn job(app: &crate::app::App, extension: &str, job: &str, who: &crate::routines::Who, id: Option<String>) -> Result<crate::answer::Answer> {
        let installed = listed(&app.lake).await?;
        let (_, r) = installed.iter().find(|(n, _)| n == extension).ok_or_else(|| coded("42704", format!("extension {extension} is not installed")))?;
        if !r.jobs.iter().any(|j| j.name == job) {
            return Err(coded("42704", format!("extension {extension} has no job {job}")));
        }
        let (words, text, j) = (format!("job {job}"), crate::runs::Runs::text(extension, job), job.to_string());
        let answer = asked_part(app, extension, r, who, None, move |p| p.job(&j, crate::wasm::Limits::now())).await?;
        if answer.as_object().is_some_and(|o| o.is_empty()) {
            return Ok(crate::answer::Answer::done(serde_json::json!({"command": words})));
        }
        answered(app, extension, r, &words, &text, answer, who, id, true).await
    }
}

/// What an extension's statement answered, carried out as its caller: `{"sql": […]}` run in order through
/// `routines::one`, one deeper, the last one's answer given, each under a job of its own (`{job}:{i}`, as a script's
/// statements are: one job for all of them answered every write after the first a duplicate, 12-05 audit H4); `{"put": …}` or `{"drop": …}` of an object of one of its kinds,
/// sent to the leader (`keep_object`) once the caller may define the lake (an admin's right, as CREATE VIEW's: 42501). Anything
/// else is refused in the extension's name (38000).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn answered(app: &crate::app::App, name: &str, r: &Installed, words: &str, sql: &str, answer: serde_json::Value, who: &crate::routines::Who, job: Option<String>, by_text: bool) -> Result<crate::answer::Answer> {
    let wrong = |why: &str| coded("38000", format!("{name}'s {words} answered {why}"));
    if let Some(all) = answer.get("sql") {
        let all = all.as_array().ok_or_else(|| wrong("\"sql\" that isn't a list of statements"))?;
        let mut last = crate::answer::Answer::done(serde_json::json!({"command": words}));
        let mut seen = std::collections::HashMap::<&str, usize>::new();
        for (i, s) in all.iter().enumerate() {
            let s = s.as_str().ok_or_else(|| wrong("a statement that isn't text"))?;
            // (a statement of a job is named by its text: a job is asked again on each try, and may answer other SQL then, so
            // one that already landed is kept and the rest run; an extension's statements are named by their place)
            let key = match (&job, by_text) {
                (Some(j), false) => Some(format!("{j}:{i}")),
                (Some(j), true) => {
                    let n = seen.entry(s).or_insert(0);
                    *n += 1;
                    Some(format!("{j}:{}:{n}", crate::text::hex(&crate::text::sha256(s.as_bytes())[..8])))
                }
                (None, _) => None,
            };
            // (a statement is prepared as a client's is, with its `current_*` and search path: `current_user` is the caller, as
            // in any statement; `deeper` runs the text as it is given, and an extension's wasn't prepared, so it failed to plan)
            // (the statement's clauses read into Pondra's SQL first: `clauses::read`, the text it wrote)
            let read = crate::clauses::read(&app.lake, s, who.by.as_ref()).await?;
            let sent = crate::routines::prepare(&app.lake, read.as_deref().unwrap_or(s), &Default::default(), &Default::default(), &who.scope).await?;
            last = Box::pin(crate::routines::deeper(app, &sent, who, key)).await?;
        }
        return Ok(last);
    }
    let (put, of) = match (answer.get("put"), answer.get("drop")) {
        (Some(p), None) => (true, p),
        (None, Some(d)) => (false, d),
        _ => return Err(wrong("neither {\"sql\": …}, {\"put\": …} nor {\"drop\": …}")),
    };
    let (kind, object) = (of["kind"].as_str().unwrap_or_default(), of["name"].as_str().unwrap_or_default());
    if !r.kinds.iter().any(|k| k.name == kind) {
        return Err(wrong(&format!("an object of the kind {kind:?}, which isn't one of its kinds")));
    }
    if !valid(object) {
        return Err(wrong(&format!("an object named {object:?}: a name is lower-case letters, digits, _ and -")));
    }
    // (keeping or dropping an object defines the lake, as CREATE VIEW does: the caller's right, step 15-3)
    crate::rights::may(&who.asker(), crate::rights::Action::Define, crate::rights::Object::Lake)?;
    let tree = serde_json::json!({"extension": name, "kind": kind, "name": object, "definition": if put { of["definition"].clone() } else { serde_json::Value::Null }, "text": sql, "by": who.name()});
    let stmt = crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::Entry { words: crate::statements::INSTALLED.to_string(), object: format!("xo/{name}/{kind}/{object}"), tree }]);
    let said = crate::write::on_node_as(app, stmt, job, who.files, &who.asker()).await?;
    Ok(crate::answer::Answer::done(said))
}

/// Leader: an object of an installed extension's kind kept (`definition` given) or dropped, as `answered` sent it. Checked
/// again here: the extension is installed and has the kind, and the definition fits the kind's schema (`fits`).
fn keep_object(lake: &Lake, tree: serde_json::Value) -> futures::future::BoxFuture<'_, Result<serde_json::Value>> {
    Box::pin(async move {
        let text = |k: &str| tree[k].as_str().unwrap_or_default().to_string();
        let (extension, kind, name) = (text("extension"), text("kind"), text("name"));
        let r = lake.cat.get::<Installed>(&key(&extension)).await?.with_context(|| format!("extension {extension} is not installed"))?;
        let k = r.kinds.iter().find(|k| k.name == kind).with_context(|| format!("the extension {extension} has no kind {kind}"))?;
        let at = format!("xo/{extension}/{kind}/{name}"); // (an object's key: `PREFIXES`)
        let have = lake.cat.get::<serde_json::Value>(&at).await?;
        if tree["definition"].is_null() {
            if have.is_none() {
                return Err(coded("42704", format!("{kind} {name} does not exist")));
            }
            lake.cat.commit(vec![], &[at]).await?;
            return Ok(serde_json::json!({"command": format!("DROP {}", kind.to_uppercase()), kind: name}));
        }
        fits(&tree["definition"], &k.schema, &format!("{kind} {name}")).map_err(|e| coded("22023", format!("{e}")))?;
        let record = serde_json::json!({"definition": tree["definition"], "text": tree["text"], "by": tree["by"], "at_ms": crate::log::now_ms()});
        lake.cat.commit(vec![(at, json(&record))], &[]).await?;
        Ok(serde_json::json!({"command": format!("{} {}", if have.is_some() { "REPLACE" } else { "CREATE" }, kind.to_uppercase()), kind: name}))
    })
}

/// Whether `v` fits `schema`, a JSON Schema's small part an extension's kind may use: `type` (object, array, string,
/// integer, number, boolean, null), an object's `properties` and `required`, an array's `items`, and `enum`. Other words
/// are passed over. The first place it doesn't fit is named (`widget w1: size: not an integer`).
fn fits(v: &serde_json::Value, schema: &serde_json::Value, at: &str) -> Result<()> {
    use serde_json::Value;
    let is = |t: &str| match t {
        "object" => v.is_object(),
        "array" => v.is_array(),
        "string" => v.is_string(),
        "integer" => v.is_i64() || v.is_u64(),
        "number" => v.is_number(),
        "boolean" => v.is_boolean(),
        "null" => v.is_null(),
        _ => true,
    };
    if let Some(t) = schema["type"].as_str() {
        anyhow::ensure!(is(t), "{at}: not {} {t}", if t.starts_with(['a', 'e', 'i', 'o', 'u']) { "an" } else { "a" });
    }
    if let Some(allowed) = schema["enum"].as_array() {
        anyhow::ensure!(allowed.contains(v), "{at}: {v} is none of {}", Value::Array(allowed.clone()));
    }
    if let Value::Object(fields) = v {
        for need in schema["required"].as_array().map(Vec::as_slice).unwrap_or_default().iter().filter_map(Value::as_str) {
            anyhow::ensure!(fields.contains_key(need), "{at}: {need} is missing");
        }
        if let Value::Object(props) = &schema["properties"] {
            for (k, s) in props {
                if let Some(field) = fields.get(k) {
                    fits(field, s, &format!("{at}: {k}"))?;
                }
            }
        }
    }
    if let (Value::Array(items), Some(each)) = (v, schema.get("items")) {
        for (i, item) in items.iter().enumerate() {
            fits(item, each, &format!("{at}[{i}]"))?;
        }
    }
    Ok(())
}

/// The host of installed extensions (`ext_host`), as an extension: it runs their parts.
pub static EXT_HOST: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "ext_host",
    requires: &["installed extensions"],
    register: |r| {
        r.section_mut::<crate::statements::Installs>().set(asked::ask, keep_object, asked::claims);
        r.section_mut::<crate::ext_names::FormatHost>().loads(|lake, ctx, format| Box::pin(call::formats_into(lake, ctx, format)));
        // (a call's work is its part's, which no row count bounds: a plan that makes one is never light)
        r.section_mut::<crate::query::OwnCode>().add(|f| f.inner().is::<call::Call>(), |f| f.inner().is::<call::fold::Folded>());
        r.section_mut::<crate::extension::Hosts>().set(&HOST);
    },
};

/// What the engine asks the host for (`extension::Hosts`): a file kept as a part, and a statement's functions.
const HOST: crate::extension::Host = crate::extension::Host {
    keep: |lake, name, from, version, grants, bytes, by| Box::pin(keep(lake, name, from, version, grants, bytes, by)),
    functions: |lake, ctx, calls| Box::pin(functions(lake, ctx, calls)),
    job: |app, extension, job, who, id| Box::pin(asked::job(app, extension, job, who, id)),
    clause: |lake, name, r, word, text, at, secs| Box::pin(clause(lake, name, r, word, text, at, secs)),
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extension::{file_key, files, install, setting, uninstall};
    use crate::ext_requires::Requires;

    /// An installed kind's objects are checked against its schema's small part (type, required, properties, enum, items), the
    /// first place one doesn't fit named; other words of a schema are passed over.
    #[test]
    fn a_definition_fits_its_kinds_schema_or_is_refused_saying_where() {
        let schema = serde_json::json!({"type": "object", "required": ["size"], "additionalProperties": false, "properties": {"size": {"type": "integer"},
            "color": {"type": "string", "enum": ["red", "blue"]}, "tags": {"type": "array", "items": {"type": "string"}}}});
        let fit = |v: serde_json::Value| fits(&v, &schema, "widget w").map_err(|e| e.to_string());
        assert_eq!(fit(serde_json::json!({"size": 3, "color": "red", "tags": ["a"], "other": 1})), Ok(()));
        assert_eq!(fit(serde_json::json!({"color": "red"})).unwrap_err(), "widget w: size is missing");
        assert_eq!(fit(serde_json::json!({"size": "3"})).unwrap_err(), "widget w: size: not an integer");
        assert_eq!(fit(serde_json::json!({"size": 3, "color": "pink"})).unwrap_err(), r#"widget w: color: "pink" is none of ["red","blue"]"#);
        assert_eq!(fit(serde_json::json!({"size": 3, "tags": ["a", 2]})).unwrap_err(), "widget w: tags[1]: not a string");
        assert_eq!(fit(serde_json::json!([1])).unwrap_err(), "widget w: not an object");
    }

    /// `tests/extensions/words` (tools/extension_fixture.sh): word_count, shout and boom.
    #[cfg(feature = "lake")]
    const WORDS: &[u8] = include_bytes!("../tests/fixtures/extensions/words-0.1.wasm");

    /// The record and the bytes: the file loaded and asked what it has, kept under its hash, a second copy kept already;
    /// a file that isn't WebAssembly, or isn't a component, refused by its name; a VERSION the file doesn't say, and functions
    /// another extension has, refused; the record's replacing or unchanged, and dropping it, as the leader does them.
    #[cfg(feature = "lake")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_installed_extension_is_kept_until_uninstalled() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-extension-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let e = keep(&lake, "words", "/data/words-0.1.txt", None, Grants::default(), b"text".to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("22023", "words-0.1.txt is not a WebAssembly file".to_string()));
        let e = keep(&lake, "words", "/data/module.wasm", None, Grants::default(), b"\0asm\x01\0\0\0".to_vec(), "").await.err().unwrap();
        assert!(crate::codes::of(&e) == "22023" && format!("{e:#}").contains("not a WebAssembly component"), "{e:#}");

        let first = keep(&lake, "words", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await?;
        assert_eq!((first.version.as_str(), first.bytes as usize), ("0.1", WORDS.len()), "the version is the file's own");
        assert_eq!(first.functions[0], Described { name: "word_count".into(), arguments: vec!["Utf8".into()], returns: "Int64".into(), volatile: false, columns: vec![], state: vec![] });
        let e = keep(&lake, "words", "/data/words.wasm", Some("0.2".into()), Grants::default(), WORDS.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("22023", "words.wasm is words 0.1, not 0.2".to_string()));
        let again = keep(&lake, "words", "https://x.org/words.wasm", Some("0.1".into()), Grants::default(), WORDS.to_vec(), "").await?;
        assert_eq!(again.sha256, first.sha256, "the same bytes are kept once");
        let out = install(&lake, "words", first.clone()).await?;
        assert_eq!(out["sha256"], serde_json::json!(first.sha256));
        assert_eq!(install(&lake, "words", again).await?["unchanged"], true, "the same file is unchanged");
        let names: Vec<String> = listed(&lake).await?.into_iter().map(|(n, _)| n).collect();
        assert_eq!(names, ["words"]);
        assert!(keep(&lake, "words", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await.is_ok(), "installed again over itself: its own names");
        let e = keep(&lake, "words2", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42723", "words2's function word_count: the extension words has a function word_count already".to_string()));
        let upper = Described { name: "upper".into(), arguments: vec!["Utf8".into()], returns: "Utf8".into(), volatile: false, columns: vec![], state: vec![] };
        let e = clash(&lake, "mine", &[upper], &[], &[], &[], &[]).await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42723", "mine's function upper: Pondra has a function upper already".to_string()));
        // (a branch copies the file each record names: there it is)
        let named = files(&lake.cat.scan_raw("", "\x7f").await?);
        assert_eq!(named, [format!("ext/words/0.1/{}.wasm", first.sha256)]);
        assert_eq!(lake.object(&named[0]).await?.to_vec(), WORDS, "the file is kept where its record says");

        assert_eq!(uninstall(&lake, "words", false, false).await?["removed"], true);
        assert!(listed(&lake).await?.is_empty());
        let e = uninstall(&lake, "words", false, false).await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42704", "extension words is not installed".to_string()));
        assert_eq!(uninstall(&lake, "words", true, false).await?["removed"], false, "IF EXISTS takes nothing and says so");
        // (a part that reaches hosts is installed only when its INSTALL grants each: step 15-4)
        let e = keep(&lake, "fetched", "/data/fetched-0.1.wasm", None, Grants { network: vec!["api.other.example".into()], ..Grants::default() }, FETCHED.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "fetched (fetched-0.1.wasm) reaches example.com: grant it as you install it, INSTALL fetched FROM '/data/fetched-0.1.wasm' WITH (network = 'api.other.example, example.com')".to_string()));
        let granted = keep(&lake, "fetched", "/data/fetched-0.1.wasm", None, Grants { network: vec!["example.com".into(), "api.other.example".into()], ..Grants::default() }, FETCHED.to_vec(), "").await?;
        assert_eq!(granted.network, ["example.com", "api.other.example"], "its record keeps what was granted");
        assert!(granted.functions.iter().all(|f| f.volatile), "requests make its functions volatile");
        install(&lake, "fetched", granted).await?;
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true"); // (a node loads a part only so: `unsigned_allowed`)
        let (_, r) = listed(&lake).await?.into_iter().find(|(n, _)| n == "fetched").unwrap();
        assert_eq!(part(&lake, "fetched", &r).await?.network(), ["example.com", "api.other.example"], "a lake's record grants its part's calls");
        // Settings (`pondra:settings`, step 15-4): its record keeps those its describe() declares, and SET checks a value
        // against its type, by the extension's name and the setting's
        let tuned = keep(&lake, "tuned", "/data/tuned-0.1.wasm", None, Grants::default(), TUNED.to_vec(), "").await?;
        assert_eq!(tuned.settings.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(), ["greeting", "times", "loud", "ratio"], "its record keeps its settings");
        install(&lake, "tuned", tuned).await?;
        assert_eq!(setting(&lake, "tuned.loud", "on").await.transpose()?, Some("true".to_string()), "a bool as Postgres takes one");
        assert_eq!(setting(&lake, "tuned.times", " 3 ").await.transpose()?, Some("3".to_string()));
        let e = setting(&lake, "tuned.times", "often").await.unwrap().unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("22023", "invalid value for parameter \"tuned.times\": \"often\" (it takes a whole number)"));
        let e = setting(&lake, "tuned.volume", "11").await.unwrap().unwrap_err();
        assert_eq!((crate::codes::of(&e), e.to_string().as_str()), ("42704", "unrecognized configuration parameter \"tuned.volume\": the extension tuned's settings are tuned.greeting, tuned.times, tuned.loud, tuned.ratio"));
        assert!(setting(&lake, "fetched.x", "1").await.unwrap().is_err(), "an extension with no settings has none to set");
        assert!(setting(&lake, "other.x", "1").await.is_none() && setting(&lake, "timezone", "UTC").await.is_none(), "no installed extension is named so");
        let (_, r) = listed(&lake).await?.into_iter().find(|(n, _)| n == "tuned").unwrap();
        assert_eq!(part(&lake, "tuned", &r).await?.settings, r.settings, "its record's settings are its part's");
        // Secrets (`pondra:secret`, step 15-4): a part that reads one is installed only when its INSTALL lends it (the refusal
        // says every grant in one WITH: what it reads it can send to what it reaches); its calls read the lake's secret as
        // it is when its part is loaded for a query, so the next query reads one made again, and none once it is dropped
        let e = keep(&lake, "keyed", "/data/keyed-0.1.wasm", None, Grants { network: vec!["a.example".into()], ..Grants::default() }, KEYED.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "keyed (keyed-0.1.wasm) reads the secret maps_key: grant it as you install it, INSTALL keyed FROM '/data/keyed-0.1.wasm' WITH (network = 'a.example', secrets = 'maps_key')".to_string()));
        let keyed = keep(&lake, "keyed", "/data/keyed-0.1.wasm", None, Grants { secrets: vec!["maps_key".into()], ..Grants::default() }, KEYED.to_vec(), "").await?;
        assert_eq!(keyed.secrets, ["maps_key"], "its record keeps what was lent");
        install(&lake, "keyed", keyed).await?;
        let (_, r) = listed(&lake).await?.into_iter().find(|(n, _)| n == "keyed").unwrap();
        let token = |p: Arc<crate::wasm::Loaded>| {
            use datafusion::arrow::array::{Array as _, AsArray as _, StringArray};
            let a = p.call("key_field", &[Arc::new(StringArray::from(vec!["token"])) as datafusion::arrow::array::ArrayRef], 1)?;
            Ok::<_, anyhow::Error>(a.as_string::<i32>().is_valid(0).then(|| a.as_string::<i32>().value(0).to_string()))
        };
        let e = token(part(&lake, "keyed", &r).await?).unwrap_err();
        assert!(format!("{e:#}").contains("the lake has no secret maps_key now: an admin makes it, CREATE SECRET maps_key (TYPE …)"), "{e:#}");
        let made = |token: &str| [("type", "generic"), ("token", token)].into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        crate::ext::create(&lake, "maps_key", made("abc"), false, false).await?;
        assert_eq!(token(part(&lake, "keyed", &r).await?)?.as_deref(), Some("abc"), "the lake's secret, as it is now");
        crate::ext::create(&lake, "maps_key", made("xyz"), true, false).await?;
        assert_eq!(token(part(&lake, "keyed", &r).await?)?.as_deref(), Some("xyz"), "made again: the next query reads it so");
        crate::ext::drop(&lake, "maps_key", false, true, "pondra").await?;
        assert!(token(part(&lake, "keyed", &r).await?).is_err(), "dropped: none");
        // Files (`pondra:files`, step 15-4): a part that names a place is installed only when its INSTALL grants a prefix of
        // it; its record keeps the places granted; and a call reads a file as its caller may: never the node's own disk, and
        // a bucket only through a secret that covers it for that caller
        let e = keep(&lake, "peeked", "/data/peeked-0.1.wasm", None, Grants { files: vec!["s3://peek/shut/".into()], ..Grants::default() }, PEEKED.to_vec(), "").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "peeked (peeked-0.1.wasm) reads files under s3://peek/open/: grant it as you install it, INSTALL peeked FROM '/data/peeked-0.1.wasm' WITH (files = 's3://peek/shut/, s3://peek/open/')".to_string()));
        let peeked = keep(&lake, "peeked", "/data/peeked-0.1.wasm", None, Grants { files: vec!["s3://peek/".into()], ..Grants::default() }, PEEKED.to_vec(), "").await?;
        assert_eq!(peeked.files, ["s3://peek/"], "a prefix of its place grants it; its record keeps what was granted");
        let caller = |scope: crate::rights::Scope| super::call::Caller { lake: Arc::downgrade(&lake.arc()), scope };
        use crate::wasm::Reads as _;
        let e = caller(crate::rights::Scope::everything()).size("/etc/hostname".into()).await.unwrap_err();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "/etc/hostname is a path on the node's own disk, which an extension doesn't read".to_string()));
        let e = caller(crate::rights::Scope::nothing()).read("s3://peek/a.txt".into(), 0..10).await.unwrap_err();
        assert!(crate::codes::of(&e) == "42501" && format!("{e:#}").contains("no secret covers s3://peek/a.txt"), "{e:#}");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// `tests/extensions/tuned` (tools/extension_fixture.sh): settings.
    #[cfg(feature = "lake")]
    const TUNED: &[u8] = include_bytes!("../tests/fixtures/extensions/tuned-0.1.wasm");

    /// `tests/extensions/keyed` (tools/extension_fixture.sh): secrets.
    #[cfg(feature = "lake")]
    const KEYED: &[u8] = include_bytes!("../tests/fixtures/extensions/keyed-0.1.wasm");

    /// `tests/extensions/peeked` (tools/extension_fixture.sh): files.
    #[cfg(feature = "lake")]
    const PEEKED: &[u8] = include_bytes!("../tests/fixtures/extensions/peeked-0.1.wasm");

    /// `tests/extensions/fetched` (tools/extension_fixture.sh): requests, asking to reach example.com.
    #[cfg(feature = "lake")]
    const FETCHED: &[u8] = include_bytes!("../tests/fixtures/extensions/fetched-0.1.wasm");

    /// `tests/extensions/leans` (tools/extension_fixture.sh): requirements, of words at 0.1.
    #[cfg(feature = "lake")]
    const LEANS: &[u8] = include_bytes!("../tests/fixtures/extensions/leans-0.1.wasm");

    /// `tests/extensions/widgets` (tools/extension_fixture.sh): a kind of object.
    #[cfg(feature = "lake")]
    const WIDGETS: &[u8] = include_bytes!("../tests/fixtures/extensions/widgets-0.1.wasm");

    /// An extension waits for what its `requires` names, at a version that fits: INSTALL refuses it until that is installed
    /// (42704 when none is, 55000 when another version is), and a record of what it requires at a version it doesn't fit is
    /// refused (2BP01); UNINSTALL refuses the one it requires (2BP01, naming it), and CASCADE takes it too. The file of a
    /// record of words at 0.2 is other bytes (its hash is the record's, so `install` finds them the same).
    #[cfg(feature = "lake")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_extension_waits_for_what_it_requires() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-extension-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let words = keep(&lake, "words", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await?;
        let leans = keep(&lake, "leans", "/data/leans-0.1.wasm", None, Grants::default(), LEANS.to_vec(), "").await?;
        assert_eq!(leans.requires, [Requires { name: "words".into(), version: "0.1".into() }], "its record keeps what it requires");
        let refused = |e: anyhow::Error| (crate::codes::of(&e).to_string(), format!("{e:#}"));
        assert_eq!(refused(install(&lake, "leans", leans.clone()).await.err().unwrap()), ("42704".into(), "leans requires words 0.1, which isn't installed: INSTALL words first".into()));
        // (a record of words at 0.2: other bytes under their own hash, which `the_file` reads back)
        let other = b"words, at 0.2".to_vec();
        let sha = crate::text::hex(&crate::text::sha256(&other));
        lake.put(&file_key("words", "0.2", &sha), other).await?;
        let at_02 = Installed { version: "0.2".into(), sha256: sha, ..words.clone() };
        install(&lake, "words", at_02.clone()).await?;
        assert_eq!(refused(install(&lake, "leans", leans.clone()).await.err().unwrap()), ("55000".into(), "leans requires words 0.1, and words 0.2 is installed: INSTALL a version of words that fits".into()));
        install(&lake, "words", words.clone()).await?;
        install(&lake, "leans", leans.clone()).await?;
        assert_eq!(refused(uninstall(&lake, "words", false, false).await.err().unwrap()), ("2BP01".into(), "extension words is required by leans: UNINSTALL words CASCADE takes them too".into()));
        assert_eq!(refused(install(&lake, "words", at_02).await.err().unwrap()), ("2BP01".into(), "leans requires words 0.1: words 0.2 doesn't fit it".into()));
        assert_eq!(uninstall(&lake, "words", false, true).await?["notice"], "UNINSTALL words took the extension leans", "CASCADE says what it took");
        assert!(listed(&lake).await?.is_empty());
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// UNINSTALL takes the objects of the kinds an extension adds only with CASCADE, which takes them in the same commit as
    /// the extension and names them in its notice; without it the objects refuse the UNINSTALL, naming them and saying so.
    #[cfg(feature = "lake")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cascade_takes_the_objects_of_its_kinds() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-extension-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let widgets = keep(&lake, "widgets", "/data/widgets-0.1.wasm", None, Grants::default(), WIDGETS.to_vec(), "").await?;
        install(&lake, "widgets", widgets).await?;
        for of in ["widget/w1", "big widget/w2"] {
            lake.cat.commit(vec![(format!("xo/widgets/{of}"), crate::store::json(&serde_json::json!({"size": 3})))], &[]).await?;
        }
        let e = uninstall(&lake, "widgets", false, false).await.err().unwrap();
        assert_eq!(format!("{e:#}"), "extension widgets still has 2 objects of its kinds (big widget w2, widget w1): drop them first, or UNINSTALL widgets CASCADE");
        // (an extension that requires it goes too, with it: one commit, one notice)
        let leans = keep(&lake, "leans", "/data/leans-0.1.wasm", None, Grants::default(), LEANS.to_vec(), "").await?;
        install(&lake, "leans", Installed { requires: vec![Requires { name: "widgets".into(), version: String::new() }], ..leans }).await?;
        let before = lake.cat.version();
        assert_eq!(uninstall(&lake, "widgets", false, true).await?["notice"], "UNINSTALL widgets took the extension leans and 2 objects (big widget w2, widget w1)");
        assert_eq!(lake.cat.version(), before.map(|v| v + 1), "in one commit");
        assert!(listed(&lake).await?.is_empty());
        assert!(lake.cat.scan::<serde_json::Value>("xo/", "xo0").await?.is_empty(), "the objects are gone with the extension");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// No more extension calls run at once than `CALLS`: the rest wait their turn.
    #[cfg(feature = "lake")]
    #[test]
    fn calls_past_one_a_core_wait_their_turn() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        static NOW: AtomicUsize = AtomicUsize::new(0);
        static MOST: AtomicUsize = AtomicUsize::new(0);
        let threads: Vec<_> = (0..*CALLS + 3).map(|_| std::thread::spawn(|| calling(|| {
            MOST.fetch_max(NOW.fetch_add(1, SeqCst) + 1, SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(30));
            NOW.fetch_sub(1, SeqCst);
        }))).collect();
        for t in threads {
            t.join().unwrap();
        }
        assert!(MOST.load(SeqCst) <= *CALLS, "{} at once, past {}", MOST.load(SeqCst), *CALLS);
    }

    /// In a query: an installed extension's functions answer by their own names, over a column of strings as a table reads
    /// it (a view of strings, cast to the type describe() gave), for each row and its NULLs; its own error is 38000 in its
    /// words; and once uninstalled, its names are no function. (On a runtime of many threads, as the node's: a scalar call
    /// hands its worker's other tasks on first, `block_in_place`.)
    #[cfg(feature = "lake")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_installed_extensions_functions_answer_in_a_query() -> Result<()> {
        use datafusion::arrow::array::{AsArray, Int64Array};
        let dir = std::env::temp_dir().join(format!("pondra-extension-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        // (each node asks the switch as it loads a part, the node this test is included: `unsigned_allowed`)
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true");
        let record = keep(&lake, "words", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await?;
        install(&lake, "words", record).await?;
        let run = |sql: &'static str| {
            let lake = &lake;
            async move {
                let ctx = crate::query::session_for(lake, sql, "", None, &crate::auth::Principal::node().scope).await?;
                anyhow::Ok(ctx.sql(sql).await?.collect().await?)
            }
        };
        let got = run("SELECT word_count(t) AS n, shout(t) AS s FROM (VALUES (arrow_cast('a quick test', 'Utf8View')), (NULL), ('')) AS v(t)").await?;
        assert_eq!(got[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>(), &Int64Array::from(vec![Some(3), None, Some(0)]));
        assert_eq!(got[0].column(1).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("A QUICK TEST"), None, Some("")]);
        let got = run("SELECT count(*) AS n, sum(i) AS s FROM series(2500)").await?;
        assert_eq!(got[0].column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 2500 * 2501 / 2, "a table function's rows, every batch");
        let got = run("SELECT word FROM words_of('to be or not') WHERE place > 2 ORDER BY place").await?;
        assert_eq!(got[0].column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("or"), Some("not")]);
        assert!(run("SELECT * FROM series(2500) LIMIT 3").await?.iter().map(|b| b.num_rows()).sum::<usize>() == 3, "a query that stops reading lets the call go");
        let e = run("SELECT boom(1)").await.err().unwrap();
        assert_eq!((crate::codes::of(&e), crate::codes::words(&e)), ("38000", "words's boom: boom always fails".to_string()));
        uninstall(&lake, "words", false, false).await?;
        assert!(run("SELECT word_count('a b')").await.is_err(), "uninstalled: no such function");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A file format an installed extension adds (step 15-6, `tests/extensions/csvw`) is read as the built-in formats are: by
    /// a path's ending, by `read_csvw(…)` with its own options, a folder's files of it, a file of many pieces; its rows are the
    /// built-in CSV reader's. A compressed name, an option it doesn't take, and once uninstalled its ending, are refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_extensions_file_format_reads_as_the_built_in_ones() -> Result<()> {
        /// One statement as `pondra sql` runs it (`cli.rs`), for a caller that is the program that started the node or not.
        async fn run(lake: &Lake, owner: bool, sql: &str) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
            let node = &crate::auth::Principal::node().scope;
            crate::ext::scope(owner, async { // (the whole statement, its front's rewrites too, as a door scopes it: `statement::sql`)
                let expanded = crate::routines::expand(lake, sql, node).await?;
                let planned = crate::sys::planned(&expanded)?;
                anyhow::Ok(crate::engine::with_files(crate::query::session_for(lake, &expanded, "", None, node).await?).sql(&planned).await?.collect().await?)
            })
            .await
        }
        const CSVW: &[u8] = include_bytes!("../tests/fixtures/extensions/csvw-0.1.wasm");
        let dir = std::env::temp_dir().join(format!("pondra-formats-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true");
        let record = keep(&lake, "csvw", "/data/csvw-0.1.wasm", None, Grants::default(), CSVW.to_vec(), "").await?;
        assert_eq!(record.file_formats[0].name, "csvw");
        install(&lake, "csvw", record).await?;
        let sales = b"id,name,amount\n1,ann,2.5\n2,\"bo, jr\",3\n3,cy,\n".to_vec();
        for name in ["sales.csvw", "sales.csv", "parts/a.csvw", "parts/b.csvw"] {
            lake.put(&format!("files/{name}"), sales.clone()).await?;
        }
        lake.put("files/semi.csvw", b"1;x\n2;y\n".to_vec()).await?;
        // (a file of more than one piece: 8 MiB each)
        let big: String = (0..600_000).map(|i| format!("{i},row {i}\n")).collect();
        assert!(big.len() > 8 << 20);
        lake.put("files/big.csvw", format!("n,label\n{big}").into_bytes()).await?;
        let int = |b: &[datafusion::arrow::record_batch::RecordBatch], c: usize| datafusion::arrow::compute::cast(b[0].column(c), &datafusion::arrow::datatypes::DataType::Int64).unwrap().as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap().value(0);
        let got = run(&lake, false, "SELECT sum(id) AS s, count(*) AS n, count(amount) AS a FROM 'sales.csvw'").await?;
        assert_eq!((int(&got, 0), int(&got, 1), int(&got, 2)), (6, 3, 2), "by its ending");
        let got = run(&lake, false, "SELECT count(*) AS n FROM (SELECT * FROM 'sales.csvw' EXCEPT SELECT * FROM 'sales.csv') AS d").await?;
        assert_eq!(int(&got, 0), 0, "the built-in reader's rows");
        let typed = run(&lake, false, "SELECT * FROM read_csvw('sales.csvw')").await?;
        assert_eq!(typed[0].schema(), run(&lake, false, "SELECT * FROM 'sales.csv'").await?[0].schema(), "and its types");
        let got = run(&lake, false, "SELECT column_1 AS n FROM read_csvw('semi.csvw', delim => ';', header => 'false') WHERE column_2 = 'y'").await?;
        assert_eq!(int(&got, 0), 2, "its own options");
        let got = run(&lake, false, "SELECT count(*) AS n FROM read_csvw('parts/')").await?;
        assert_eq!(int(&got, 0), 6, "a folder's files of the format");
        let got = run(&lake, false, "SELECT count(*) AS n, sum(n) AS s FROM 'big.csvw'").await?;
        assert_eq!((int(&got, 0), int(&got, 1)), (600_000, 599_999 * 600_000 / 2), "a file of many pieces");
        let e = run(&lake, false, "SELECT * FROM read_csvw('sales.csvw', bogus => 'x')").await.unwrap_err();
        assert!(format!("{e:#}").contains("read_csvw has no option bogus"), "{e:#}");
        let e = run(&lake, false, "SELECT * FROM 'sales.csvw.gz'").await.unwrap_err();
        assert!(format!("{e:#}").contains("csvw files are read as they are, not compressed"), "{e:#}");
        // COPY … TO writes the format through the part (15-6b): a file by its ending, a folder, PARTITION_BY folders, and its
        // own options; each read back as written.
        let out = std::env::temp_dir().join(format!("pondra-formats-out-{}", uuid::Uuid::new_v4())); // (beside the lake: its own files aren't COPY's)
        let copy = |sql: String, to: String, options: &[(&str, &str)]| {
            let options: std::collections::BTreeMap<String, String> = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            let (lake, node) = (&lake, crate::auth::Principal::node().scope);
            async move { crate::ext::scope(true, async { crate::copy::copy_to(lake, &sql, &to, &options, &crate::spmd::Over { live: 1, ..crate::spmd::Over::here() }, "", &node).await }).await }
        };
        let o = |p: &str| format!("{}/{p}", out.display());
        let lf = |p: &str| format!("{}/files/{p}", dir.display()); // (the lake's files by their paths: an owner's relative name is its own disk's)
        let said = copy(format!("SELECT * FROM '{}'", lf("sales.csv")), o("one.csvw"), &[]).await?;
        assert_eq!(said["copied"], 3, "{said}");
        assert_eq!(std::fs::read_to_string(out.join("one.csvw"))?.lines().next(), Some("id,name,amount"), "a header, as the built-in writer's");
        let got = run(&lake, true, &format!("SELECT count(*) AS n FROM (SELECT * FROM '{}' EXCEPT SELECT * FROM '{}') AS d", o("one.csvw"), lf("sales.csv"))).await?;
        assert_eq!(int(&got, 0), 0, "read back as written");
        copy(format!("SELECT * FROM '{}'", lf("big.csvw")), o("many/"), &[("format", "csvw")]).await?;
        let got = run(&lake, true, &format!("SELECT count(*) AS n, sum(n) AS s FROM read_csvw('{}')", o("many/"))).await?;
        assert_eq!((int(&got, 0), int(&got, 1)), (600_000, 599_999 * 600_000 / 2), "a folder of the format's files");
        copy(format!("SELECT id, name, amount, id % 2 AS odd FROM '{}'", lf("sales.csv")), o("parted/"), &[("format", "csvw"), ("partition_by", "odd"), ("delim", ";")]).await?;
        assert!(std::fs::read_dir(out.join("parted"))?.count() == 2, "a folder a value");
        let got = run(&lake, true, &format!("SELECT sum(id) AS s FROM read_csvw('{}', delim => ';') WHERE odd = 1", o("parted/"))).await?;
        assert_eq!(int(&got, 0), 4, "its own options, by value");
        // (past MOST_OPEN, two in tests, the rows of a partition go to files beside its first: all 600,000 read back)
        copy(format!("SELECT n, label, n % 3 AS third FROM '{}'", lf("big.csvw")), o("thirds/"), &[("format", "csvw"), ("partition_by", "third")]).await?;
        assert!(std::fs::read_dir(out.join("thirds"))?.count() == 3, "a folder a value");
        let files = std::fs::read_dir(out.join("thirds"))?.map(|d| Ok::<_, std::io::Error>(std::fs::read_dir(d?.path())?.count())).sum::<std::io::Result<usize>>()?;
        assert!(files > 3, "more files than values: {files}");
        let got = run(&lake, true, &format!("SELECT count(*) AS n, sum(n) AS s FROM read_csvw('{}')", o("thirds/"))).await?;
        assert_eq!((int(&got, 0), int(&got, 1)), (600_000, 599_999 * 600_000 / 2), "every row, in the files beside");
        let e = copy("SELECT 1 AS a".into(), o("x.csvw"), &[("delimiter", ";")]).await.unwrap_err();
        assert!(format!("{e:#}").contains("delimiter isn't csvw's option (delim, header"), "{e:#}");
        let e = copy("SELECT 1 AS a".into(), o("x.csvw.gz"), &[]).await.unwrap_err();
        assert!(format!("{e:#}").contains("not compressed"), "{e:#}");
        uninstall(&lake, "csvw", false, false).await?;
        let e = run(&lake, false, "SELECT * FROM 'sales.csvw'").await.unwrap_err();
        assert!(format!("{e:#}").contains("which format?"), "uninstalled: {e:#}");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&out);
        Ok(())
    }

    /// An aggregate over 140,000 groups (more than two slices of its finish) answers each group as the built-in one does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_aggregate_finishes_many_groups_a_slice_at_a_time() -> Result<()> {
        /// One statement as `pondra sql` runs it (`cli.rs`), for a caller that is the program that started the node or not.
        async fn run(lake: &Lake, owner: bool, sql: &str) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
            let node = &crate::auth::Principal::node().scope;
            crate::ext::scope(owner, async { // (the whole statement, its front's rewrites too, as a door scopes it: `statement::sql`)
                let expanded = crate::routines::expand(lake, sql, node).await?;
                let planned = crate::sys::planned(&expanded)?;
                anyhow::Ok(crate::engine::with_files(crate::query::session_for(lake, &expanded, "", None, node).await?).sql(&planned).await?.collect().await?)
            })
            .await
        }
        const FOLDS: &[u8] = include_bytes!("../tests/fixtures/extensions/folds-0.1.wasm");
        let dir = std::env::temp_dir().join(format!("pondra-aggregates-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true");
        let record = keep(&lake, "folds", "/data/folds-0.1.wasm", None, Grants::default(), FOLDS.to_vec(), "").await?;
        install(&lake, "folds", record).await?;
        let int = |b: &[datafusion::arrow::record_batch::RecordBatch], c: usize| datafusion::arrow::compute::cast(b[0].column(c), &datafusion::arrow::datatypes::DataType::Int64).unwrap().as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap().value(0);
        let got = run(&lake, false, "SELECT count(*) AS n, sum(CASE WHEN abs(a - b) < 1e-9 THEN 1 ELSE 0 END) AS same FROM (SELECT g, geo_mean(x) AS a, exp(avg(ln(x))) AS b FROM (SELECT v % 140000 AS g, CAST(v % 7 + 1 AS DOUBLE) AS x FROM range(280000) AS t(v)) AS r GROUP BY g) AS d").await?;
        assert_eq!((int(&got, 0), int(&got, 1)), (140_000, 140_000), "every group's geo_mean is the built-in one's");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}

/// The jobs' lake tests (`ext_jobs`): they install an extension, which is the host's to keep (`keep`), so they live here
/// (layers.py: a test of a floor's module that reaches up is an upward edge).
#[cfg(test)]
mod job_tests {
    use crate::ddl::Ddl;
    use crate::extension::{install, listed, uninstall, Grants, Installed};
    use crate::runs::{self, Runs, Task};
    use crate::store::Lake;
    use crate::users::{self, User};
    use crate::ext_host::keep;
    use anyhow::{Context, Result};

    const CHORES: &[u8] = include_bytes!("../tests/fixtures/extensions/chores-0.1.wasm");

    async fn lake() -> Result<std::sync::Arc<Lake>> {
        let dir = std::env::temp_dir().join(format!("pondra-jobs-{}", uuid::Uuid::new_v4()));
        Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await
    }

    /// Installs `chores` (two jobs) as it is, and returns its record.
    async fn chores(lake: &Lake) -> Result<Installed> {
        let r = keep(lake, "chores", "/data/chores-0.1.wasm", None, Grants::default(), CHORES.to_vec(), "").await?;
        install(lake, "chores", r.clone()).await?;
        Ok(r)
    }

    async fn task(lake: &Lake, name: &str) -> Result<Option<Task>> {
        Ok(lake.cat.get::<Task>(&runs::task_key(name)).await?)
    }

    /// INSTALL makes each job a task of the extension's own, run as its role, and the role, with no sign-in made: a lake with no
    /// user still has none. UNINSTALL takes the tasks, their ticks and the role in one commit, and a member of the role is let go.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_extensions_job_is_a_task_run_as_its_role() -> Result<()> {
        let lake = lake().await?;
        assert!(!crate::users::any(&lake).await, "no user before");
        let r = chores(&lake).await?;
        assert!(!crate::users::any(&lake).await, "a job's role is no sign-in");
        let sweep = task(&lake, "chores_sweep").await?.context("the sweep task")?;
        assert_eq!((sweep.schedule.as_str(), sweep.sql.as_str()), ("1 hour", "EXTENSION JOB chores.sweep"));
        assert!(matches!(sweep.runs(), Runs::Job { extension: "chores", job: "sweep" }));
        assert!(task(&lake, "chores_idle").await?.is_some());
        let role = lake.cat.get::<User>(&users::user_key("chores")).await?.context("the role")?;
        assert!(!role.login, "a role, not a user");
        let again = install(&lake, "chores", r.clone()).await?;
        assert_eq!(again["unchanged"], true, "the same file, the same jobs, the same role: unchanged");

        // (SUSPEND is kept over a reinstall: a suspended job stays so, as any task's does)
        runs::alter_task(&lake, "chores_sweep", true).await?;
        install(&lake, "chores", r.clone()).await?;
        assert!(task(&lake, "chores_sweep").await?.is_some_and(|t| t.suspended), "SUSPEND kept");

        let before = lake.cat.version();
        uninstall(&lake, "chores", false, false).await?;
        assert_eq!(lake.cat.version(), before.map(|v| v + 1), "UNINSTALL is one commit");
        assert!(task(&lake, "chores_sweep").await?.is_none() && task(&lake, "chores_idle").await?.is_none(), "its tasks go");
        assert!(lake.cat.get::<User>(&users::user_key("chores")).await?.is_none(), "its role goes");
        assert!(listed(&lake).await?.is_empty());
        Ok(())
    }

    /// An extension's task is its own: CREATE TASK … AS EXTENSION JOB is refused, and a job's task can't be replaced, dropped or
    /// its role dropped (2BP01), while an ordinary task of the same lake goes on. INSTALL where a role or task has the name is
    /// 42710, and nothing is written.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_extensions_task_is_its_own() -> Result<()> {
        let lake = lake().await?;
        let plain = |sql: &str| Task { schedule: "1 hour".into(), sql: sql.into(), ..Default::default() };
        let e = runs::create_task(&lake, "mine", plain("EXTENSION JOB chores.sweep"), false).await.err().unwrap();
        assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
        assert!(format!("{e:#}").contains("EXTENSION JOB is written by INSTALL alone"));

        chores(&lake).await?;
        let e = runs::create_task(&lake, "chores_sweep", plain("SELECT 1"), true).await.err().unwrap();
        assert_eq!(crate::codes::of(&e), "2BP01", "{e:#}");
        let e = runs::drop_task(&lake, "chores_sweep", false, "").await.err().unwrap();
        assert_eq!(crate::codes::of(&e), "2BP01", "{e:#}");
        assert!(format!("{e:#}").contains("ALTER TASK chores_sweep SUSPEND stops it"), "{e:#}");
        runs::create_task(&lake, "mine", plain("SELECT 1"), false).await?;
        runs::drop_task(&lake, "mine", false, "").await?;
        let role = Ddl::Users(users::Change::Drop { name: "chores".into(), if_exists: false });
        let e = crate::ddl::apply(&lake, role, &crate::auth::Principal::node()).await.err().unwrap();
        assert_eq!(crate::codes::of(&e), "2BP01", "{e:#}");
        uninstall(&lake, "chores", false, false).await?;

        // (a role of the name first: INSTALL is refused, and writes nothing)
        let make = Ddl::Users(users::Change::Create { name: "chores".into(), login: false, if_not_exists: false, verifier: None, superuser: false, limits: Default::default() });
        crate::ddl::apply(&lake, make, &crate::auth::Principal::node()).await?;
        let before = lake.cat.version();
        let e = chores(&lake).await.err().unwrap();
        assert_eq!(crate::codes::of(&e), "42710", "{e:#}");
        assert!(format!("{e:#}").contains("DROP ROLE chores first"), "{e:#}");
        assert!(listed(&lake).await?.is_empty() && task(&lake, "chores_sweep").await?.is_none(), "nothing written");
        assert_eq!(lake.cat.version(), before);
        Ok(())
    }

    /// A job the new file no longer describes goes: its task and its tick, by what it runs, and the others stay.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_job_no_longer_described_goes() -> Result<()> {
        let lake = lake().await?;
        let mut r = chores(&lake).await?;
        r.jobs.retain(|j| j.name == "sweep");
        install(&lake, "chores", r).await?;
        assert!(task(&lake, "chores_idle").await?.is_none(), "the dropped job's task goes");
        assert!(task(&lake, "chores_sweep").await?.is_some(), "the kept one stays");
        Ok(())
    }

    /// The first user is still made after an INSTALL with jobs: the job's role is no one who could sign in.
    #[tokio::test(flavor = "multi_thread")]
    async fn first_user_still_answers_after_an_install_with_jobs() -> Result<()> {
        let lake = lake().await?;
        chores(&lake).await?;
        assert!(!crate::users::any(&lake).await, "a job's role turns no sign-in on");
        assert!(crate::users::first_user(&lake).await?.is_some(), "a lake whose only role is a job's still has no user");
        Ok(())
    }
}

/// The clauses' lake tests (`clauses`): they install `sessions`, which is the host's to keep (`keep`), so they live here (layers.py:
/// a test of a floor's module that reaches up is an upward edge).
#[cfg(test)]
mod clause_tests {
    use crate::clauses::read;
    use crate::extension::{clash, install, ClauseAdded, Grants};
    use crate::ext_host::keep;
    use crate::store::Lake;

    const SESSIONS: &[u8] = include_bytes!("../tests/fixtures/extensions/sessions-0.1.wasm");

    async fn lake() -> anyhow::Result<std::sync::Arc<Lake>> {
        let dir = std::env::temp_dir().join(format!("pondra-clauses-{}", uuid::Uuid::new_v4()));
        Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await
    }

    /// A lake with `sessions` installed: its record names the clause SESSIONIZE (the part itself is never loaded by these tests).
    async fn with_sessions() -> anyhow::Result<std::sync::Arc<Lake>> {
        let lake = lake().await?;
        let r = keep(&lake, "sessions", "/data/sessions-0.1.wasm", None, Grants::default(), SESSIONS.to_vec(), "").await?;
        install(&lake, "sessions", r).await?;
        Ok(lake)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_text_with_no_word_or_only_in_strings_is_read_to_none_without_a_part() {
        let lake = with_sessions().await.unwrap();
        for sql in ["SELECT 1 FROM t", "SELECT 'sessionize' FROM t", "SELECT 1 -- sessionize by user", "SELECT \"sessionize\" FROM t", "SELECT 1; SELECT 2 FROM t SESSIONIZE BY u GAP '1 minute'", "CREATE FUNCTION f() AS $$ SELECT 1 FROM t SESSIONIZE BY u GAP '1 minute' $$"] {
            assert_eq!(read(&lake, sql, None).await.unwrap(), None, "{sql}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_word_of_ours_is_refused_by_install_and_so_is_another_databases() {
        let lake = lake().await.unwrap();
        for w in crate::clauses::OWN.iter().copied().chain(["FLATTEN", "APPLY"]) {
            let c = vec![ClauseAdded { word: w.into(), about: String::new() }];
            let e = clash(&lake, "mine", &[], &[], &[], &[], &c).await.err().unwrap();
            assert_eq!(crate::codes::of(&e), "42710", "{w}: {e:#}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_clause_is_refused_at_install_when_it_is_sql_s_or_pondra_s_or_another_s() {
        let lake = lake().await.unwrap();
        let c = |w: &str| vec![ClauseAdded { word: w.into(), about: String::new() }];
        let e = clash(&lake, "mine", &[], &[], &[], &[], &c("TTL")).await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42710", "mine's clause TTL: Pondra keeps the word".to_string()));
        let e = clash(&lake, "mine", &[], &[], &[], &[], &c("WHERE")).await.err().unwrap();
        assert_eq!(crate::codes::of(&e), "42710", "a keyword of SQL");
        assert!(clash(&lake, "mine", &[], &[], &[], &[], &c("SESSIONIZE")).await.is_ok());
        let lake = with_sessions().await.unwrap();
        let e = clash(&lake, "mine", &[], &[], &[], &[], &c("SESSIONIZE")).await.err().unwrap();
        assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42710", "mine's clause SESSIONIZE: the extension sessions has a clause or statement SESSIONIZE already".to_string()));
    }

    /// A function as an extension describes it, by its name alone (the rest of its record is its defaults).
    fn function(name: &str) -> crate::extension::Described {
        serde_json::from_value(serde_json::json!({"name": name, "arguments": [], "returns": "Int64"})).unwrap()
    }

    /// A clause's word and a function, a statement's first word, in both orders (INSTALL refuses each against the other, 42723 or 42710;
    /// a window function's name is a function's too). A procedure named as a clause is no clash: it is another kind of object.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_clause_and_a_function_or_a_statement_clash_in_either_order() {
        const WORDS: &[u8] = include_bytes!("../tests/fixtures/extensions/words-0.1.wasm");
        let c = |w: &str| vec![ClauseAdded { word: w.into(), about: String::new() }];
        let code = |e: anyhow::Error| crate::codes::of(&e).to_string();
        // a clause against a window function, and against an installed extension's function: refused (42710)
        let lake = lake().await.unwrap();
        assert_eq!(code(clash(&lake, "mine", &[], &[], &[], &[], &c("LAG")).await.unwrap_err()), "42710", "a window function's name");
        let r = keep(&lake, "words", "/data/words-0.1.wasm", None, Grants::default(), WORDS.to_vec(), "").await.unwrap();
        install(&lake, "words", r).await.unwrap();
        assert_eq!(code(clash(&lake, "mine", &[], &[], &[], &[], &c("SHOUT")).await.unwrap_err()), "42710", "another extension's function");
        // the other order: a function or a statement that comes later may not take the installed clause's word (42723, 42710)
        let lake = with_sessions().await.unwrap();
        assert_eq!(code(clash(&lake, "mine", &[function("sessionize")], &[], &[], &[], &[]).await.unwrap_err()), "42723", "a function named as a clause");
        let st = |w: &[&str]| vec![crate::extension::StatementAdded { words: w.iter().map(|x| x.to_string()).collect(), about: String::new() }];
        assert_eq!(code(clash(&lake, "mine", &[], &[], &st(&["SESSIONIZE", "BY"]), &[], &[]).await.unwrap_err()), "42710", "a statement that begins with the clause's word");
        assert!(clash(&lake, "mine", &[], &[], &[], &[], &c("TWICE")).await.is_ok(), "a word no one has");
    }

    /// The fixture is unsigned: a node loads its part only when its admin allows that (as `node.rs`'s chores test does).
    fn allow_unsigned() { crate::env::give([("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true")]).unwrap(); }

    /// The text `sessions` makes of table `t` with `col` and `minutes` (its fixture's SESSIONIZE, as a subquery).
    fn sessioned(col: &str, minutes: u32) -> String {
        format!("(SELECT *, sum(new_session) OVER (PARTITION BY {col} ORDER BY ts) AS session_id FROM (SELECT *, CASE WHEN lag(ts) OVER (PARTITION BY {col} ORDER BY ts) IS NULL OR ts - lag(ts) OVER (PARTITION BY {col} ORDER BY ts) > INTERVAL '{minutes} minutes' THEN 1 ELSE 0 END AS new_session FROM t) AS sized) AS t")
    }

    const WORD: &str = "SESSIONIZE BY user GAP '30 minutes'";

    #[tokio::test(flavor = "multi_thread")]
    async fn a_clause_is_read_where_a_table_name_is_in_a_cte_a_subquery_a_join_a_union_and_a_write_or_copy_or_view() {
        allow_unsigned();
        let lake = with_sessions().await.unwrap();
        let s = sessioned("user", 30);
        let cases = [
            (format!("WITH c AS (SELECT user FROM t {WORD}) SELECT * FROM c"), format!("WITH c AS (SELECT user FROM {s}) SELECT * FROM c")),
            (format!("SELECT * FROM (SELECT user FROM t {WORD}) AS x"), format!("SELECT * FROM (SELECT user FROM {s}) AS x")),
            (format!("SELECT * FROM a JOIN t {WORD} ON a.id = t.id"), format!("SELECT * FROM a JOIN {s} ON a.id = t.id")),
            (format!("SELECT user FROM t {WORD} UNION SELECT user FROM u"), format!("SELECT user FROM {s} UNION SELECT user FROM u")),
            (format!("INSERT INTO out SELECT user FROM t {WORD}"), format!("INSERT INTO out SELECT user FROM {s}")),
            (format!("COPY (SELECT user FROM t {WORD}) TO 'x.csv'"), format!("COPY (SELECT user FROM {s}) TO 'x.csv'")),
            (format!("PREPARE p AS SELECT user FROM t {WORD}"), format!("PREPARE p AS SELECT user FROM {s}")),
            (format!("CREATE VIEW v AS SELECT user FROM t {WORD}"), format!("CREATE VIEW v AS SELECT user FROM {s}")),
        ];
        for (sql, want) in cases {
            assert_eq!(read(&lake, &sql, None).await.unwrap(), Some(want), "{sql}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_clause_is_read_sixty_subqueries_deep() {
        allow_unsigned();
        let lake = with_sessions().await.unwrap();
        let (mut sql, mut want) = (format!("SELECT user FROM t {WORD}"), format!("SELECT user FROM {}", sessioned("user", 30)));
        for _ in 0..60 {
            sql = format!("SELECT * FROM ({sql}) AS d");
            want = format!("SELECT * FROM ({want}) AS d");
        }
        assert_eq!(read(&lake, &sql, None).await.unwrap(), Some(want));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_word_in_a_column_or_a_string_or_a_comment_is_left_alone_and_asked_once() {
        allow_unsigned();
        let lake = with_sessions().await.unwrap();
        // (a column named so is asked: the part gives its text back, kept by text, so the reads after the first are no call)
        for _ in 0..3 {
            assert_eq!(read(&lake, "SELECT sessionize FROM t", None).await.unwrap(), None);
        }
        assert_eq!(lake.state::<crate::clauses::Answers>().unwrap().kept(), 1, "one answer for the text read three times");
        assert_eq!(read(&lake, "SELECT 'sessionize by user' FROM t -- sessionize", None).await.unwrap(), None, "in a string and a comment");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_install_is_seen_by_the_next_read_and_an_uninstall_leaves_plain_sql() {
        allow_unsigned();
        let lake = lake().await.unwrap();
        let sql = format!("SELECT user FROM t {WORD}");
        assert_eq!(read(&lake, &sql, None).await.unwrap(), None, "no clause is installed yet");
        let r = keep(&lake, "sessions", "/data/sessions-0.1.wasm", None, Grants::default(), SESSIONS.to_vec(), "").await.unwrap();
        install(&lake, "sessions", r).await.unwrap();
        assert_eq!(read(&lake, &sql, None).await.unwrap(), Some(format!("SELECT user FROM {}", sessioned("user", 30))));
        crate::extension::uninstall(&lake, "sessions", false, false).await.unwrap();
        assert_eq!(read(&lake, &sql, None).await.unwrap(), None, "UNINSTALLed: the word is plain SQL again");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dollar_quoted_body_is_kept_as_written() {
        allow_unsigned();
        let lake = with_sessions().await.unwrap();
        let sql = format!("CREATE FUNCTION f() AS $$ SELECT user FROM t {WORD} $$");
        assert_eq!(read(&lake, &sql, None).await.unwrap(), None, "a body in $$ is one string: its word is no place");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_bad_answer_is_refused_by_its_kind_and_named() {
        allow_unsigned();
        let lake = with_sessions().await.unwrap();
        let refused = |sql: &str| {
            let (lake, sql) = (lake.clone(), sql.to_string());
            async move { read(&lake, &sql, None).await.unwrap_err() }
        };
        let e = refused("SELECT user FROM t BABBLE GROW").await;
        assert_eq!(crate::codes::of(&e), "38000");
        assert!(format!("{e:#}").contains("sessions's BABBLE") && format!("{e:#}").contains("after 8 rounds"), "{e:#}");
        let e = refused("SELECT user FROM t BABBLE TWICE").await;
        assert_eq!((crate::codes::of(&e), format!("{e:#}").contains("other than one statement")), ("38000", true), "{e:#}");
        let e = refused("SELECT user FROM t BABBLE WRITE").await;
        assert_eq!((crate::codes::of(&e), format!("{e:#}").contains("a write to a statement that reads")), ("38000", true), "{e:#}");
        let e = refused("SELECT user FROM t BABBLE LONG").await;
        assert_eq!(crate::codes::of(&e), "54000");
        let e = refused("SELECT user FROM t BABBLE FAIL").await;
        assert_eq!(crate::codes::of(&e), "38000");
        assert!(format!("{e:#}").contains("no thanks"), "the part's words: {e:#}");
    }

    /// A statement that leaves GAP out takes the part's setting `gap` at its declared default (30 minutes): the clause is asked with
    /// the declared defaults only, so the same text means the same in every session (a session's SET reaches none of it: node.rs).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_gap_left_out_is_the_declared_default_of_the_part_s_setting() {
        allow_unsigned();
        let lake = with_sessions().await.unwrap();
        assert_eq!(read(&lake, "SELECT user FROM t SESSIONIZE BY user", None).await.unwrap(), Some(format!("SELECT user FROM {}", sessioned("user", 30))));
        assert_eq!(read(&lake, "SELECT user FROM t SESSIONIZE BY user GAP '5 minutes'", None).await.unwrap(), Some(format!("SELECT user FROM {}", sessioned("user", 5))), "a GAP the statement names wins");
    }
}
