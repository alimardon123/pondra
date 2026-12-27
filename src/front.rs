//! The SQL front: what a statement goes through before anything plans it (macros, DuckDB's and Spark's spellings,
//! FROM first, files by name, …), generic over what it asks of where it runs (`Host`). A node is a host
//! (`host.rs`), and so is a browser page (`page.rs`). Each pass runs once a statement or once a name.

use pondra_base::sorts::Sorts;
use crate::codes::Places;
use crate::ext_names::Attached;
use crate::expander::{Kind, Routine};
use crate::measure_views::Definition;
use anyhow::Result;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::DataFrame;
use datafusion::sql::sqlparser::ast::Statement;
use futures::future::BoxFuture;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

/// What the front asks of where it runs. Asked once a statement, or once a name, never once a batch. The front runs the
/// core passes itself (the host's own statements, the measures, DuckDB's and Snowflake's forms), so every host answers
/// them alike; a host answers only what it keeps (routines, attached catalogs, the views with measures it can read,
/// types of its own). Every method is required, so a host says what it keeps rather than inherit a silent "none"
/// (reviews/form-parity.md §2).
pub trait Host: Send + Sync {
    /// The lake's name, the first part of a three-part name (`text::local_in`).
    fn name(&self) -> String;
    /// The host's own statements, asked before anything else (a node's `SHOW CREATE`, `pondra.find`, `RESTORE`, …):
    /// `Own::Go` with the text when it has none.
    fn own(&self, sql: &str) -> impl Future<Output = Result<Own>> + Send;
    /// The macros, functions and procedures a statement may call, by name (`routines::listed`, and a node's session's own).
    fn routines(&self) -> impl Future<Output = Result<Routines>> + Send;
    /// Other engines' catalogs attached (`ext::attached`).
    fn attached(&self) -> impl Future<Output = Result<Vec<(String, Attached)>>> + Send;
    /// The file formats the lake's installed extensions add (step 15-6), which `read_<format>(…)` and a path's ending name.
    /// None where no extension runs (a page, before 1.1).
    fn formats(&self) -> impl Future<Output = Result<Vec<crate::ext_names::FormatAdded>>> + Send { async { Ok(vec![]) } }
    /// The columns of these tables of the lake (names inside it, as `text::local_in` gives them), system columns last;
    /// a name with no table is left out.
    fn columns(&self, tables: BTreeSet<String>) -> impl Future<Output = Result<HashMap<String, Vec<String>>>> + Send;
    /// The views with measures a statement may read, by every name it may give one (`sales`, `crm.sales`, an
    /// attached lake's `other.sales` and `other.public.sales`): a node's from its lake's views.
    fn measure_views(&self, sql: &str) -> impl Future<Output = Result<Arc<HashMap<String, Arc<Definition>>>>> + Send;
    /// The checks a statement's measures and joins are under (`MEASURE_CHECKS`: the session's and the asker's role's
    /// strictest, `set::measure_checks`); `agent_checks` reads it before it tells anything.
    fn measure_checks(&self) -> crate::users::Checks;
    /// The key facts of these tables and views, by the name each is given (as `columns` names them): a table's
    /// constraints, or a stored view's facts. A name with neither is left out.
    fn key_facts(&self, tables: BTreeSet<String>) -> impl Future<Output = Result<HashMap<String, Vec<crate::table_record::Constraint>>>> + Send;
    /// What a name is to the host, for the front's traces (`pg_trace`): a relation's columns, or a stored view's query.
    /// None: not a relation here (a CTE, a file, a table function, an unknown name).
    fn relation(&self, name: &str) -> impl Future<Output = Option<Relation<Self>>> + Send;
    /// Every schema, as stored, where the host's names ignore case (`name_case`); None where they are read as Postgres reads them.
    fn schemas(&self) -> impl Future<Output = Result<Option<Vec<String>>>> + Send { async { Ok(None) } }
    /// A relation's name as it is stored, its schema's and all, whatever case it is asked in (where `schemas` are told). None: none here.
    fn stored(&self, name: &str) -> impl Future<Output = Option<Vec<String>>> + Send {
        let _ = name;
        async { None }
    }
    /// The names of a table's constraints, its key's first (where `schemas` are told).
    fn rules(&self, name: &str) -> impl Future<Output = Vec<String>> + Send {
        let _ = name;
        async { vec![] }
    }
    /// An enum type's labels, in order; None: no such type.
    fn enum_labels(&self, name: &str) -> impl Future<Output = Option<Vec<String>>> + Send;
    /// What a table's columns were declared as, by column, from the catalog: what DESCRIBE and SHOW COLUMNS say of them that
    /// a plan doesn't. Empty for a view, a file, a name with no table or one its asker may not read, and where no catalog
    /// runs.
    fn declared(&self, name: &str) -> impl Future<Output = HashMap<String, Declared>> + Send {
        let _ = name;
        async { HashMap::new() }
    }
    /// The type of each of a table's columns, by its one name (`type_names`: `integer`), from the catalog. Empty where
    /// `declared` is.
    fn types(&self, name: &str) -> impl Future<Output = HashMap<String, String>> + Send {
        let _ = name;
        async { HashMap::new() }
    }
    /// The views a statement's aggregates over a table may read instead (S2, `rollups.rs`), by the table's name inside the
    /// lake (`text::local_in`): each kept in every commit that writes the table, so its rows are the table's aggregated at
    /// the version the statement reads. Empty where the session turned them off (`SET rollups = off`), for a table the
    /// asker can't read whole, and where no catalog runs (a page).
    fn rollups(&self, sql: &str) -> impl Future<Output = Result<Arc<HashMap<String, Rolled>>>> + Send {
        let _ = sql;
        async { Ok(Arc::default()) }
    }
    /// A query the front's passes ask before they can write theirs (`friendly`: a `PIVOT`'s values, the columns
    /// `COLUMNS(…)` and `SUMMARIZE` read), planned as the host plans a user's query, after its front. Its rows are
    /// read only if the pass needs them.
    fn ask(&self, sql: &str) -> impl Future<Output = Result<DataFrame>> + Send;
    /// The rows of a frame `ask` gave, collected as the host collects a query's rows (a page stops the query that grows it
    /// past its memory line, `page::watched`).
    fn collect(&self, frame: DataFrame) -> impl Future<Output = Result<Vec<RecordBatch>>> + Send;
}

/// A table's rollups (`Host::rollups`): its rows, as its files count them, and the views a query over it may read instead.
#[derive(Clone, Debug, Default)]
pub struct Rolled {
    pub rows: u64,
    pub views: Vec<Rollup>,
    /// The columns now of its table and of each table a view joins, each with its Arrow type as text: a view's decimal sum
    /// answers only while the query's sum has its type (a column that widened since the view was made sums wider, invariant 75).
    pub types: HashMap<String, HashMap<String, String>>,
}

/// A view a query over its source may read instead (`rollups.rs`): a plain GROUP BY over the source, or over its join with
/// tables it follows (`joins`), kept in each commit that writes it (`views::inline`).
#[derive(Clone, Debug)]
pub struct Rollup {
    /// Its name in the catalog (`local`).
    pub view: String,
    /// Its query as written; for a view that finishes its answers as it reads them (`parts`), the partial query its table
    /// keeps, each column by its own name (`finish::split`'s).
    pub sql: String,
    /// Its columns as a read gives them, each with its Arrow type as text (`Decimal128(20, 2)`) and how its rows combine
    /// (`sum`, `min`, `max`; None for a key column).
    pub columns: Vec<(String, String, Option<String>)>,
    /// Its rows, as its files count them.
    pub rows: u64,
    /// The tables it joins besides its source, sorted (`looks_up`): a query reads it only over the same join.
    pub joins: Vec<String>,
    /// Its rows are read as its table keeps them, `"parts:<view>"` (`finish::PARTS`): a view that finishes its answers as it
    /// reads them (an average, a distinct count, …), whose own name reads them finished.
    pub parts: bool,
}

/// What the host's own statements made of one: a query to run in its place, or the text to go on with.
pub enum Own {
    #[cfg_attr(not(feature = "lake"), allow(dead_code))] // (only a node's own statements answer: a lake-less build has none)
    Answer(String),
    Go(String),
}

/// What a table's column was declared as (`Host::declared`).
#[derive(Default)]
pub struct Declared {
    /// Its type's one name where its Arrow type doesn't say it (`types::one_name`: `uuid`, `character varying(3)`, an enum's).
    pub sql_type: Option<String>,
    /// It takes no NULL: declared NOT NULL, or a column of the table's PRIMARY KEY.
    pub not_null: bool,
    /// Its key as DuckDB's DESCRIBE writes one: `PRI` in the PRIMARY KEY, `UNI` where it is UNIQUE alone.
    pub key: Option<&'static str>,
    /// Its DEFAULT, as SQL (`information_schema`'s: an identity column has none but a SERIAL's).
    pub default: Option<String>,
}

/// What a name is to the host, for the front's traces (`pg_trace`): a relation's columns by SQL name, each with the
/// Postgres type it holds as text (none: its Arrow type says), or a stored view's query, with the lake it is in when
/// that is another, attached one (its query names that lake's tables).
pub enum Relation<H: ?Sized> {
    Columns(crate::pg_trace::Cols),
    #[cfg_attr(not(feature = "lake"), allow(dead_code))] // (only a node has views: a lake-less build makes none)
    View { sql: String, lake: Option<Arc<H>> },
}

/// What a statement may call: `own` in its own text (a node's session's temporary functions over the lake's, `temp.rs`),
/// and `lake` in the body of one of the lake's: a session's function never changes what the lake's own functions mean,
/// so a lake function, or a stored view, reads the same for every reader (Postgres never looks in `pg_temp` for a
/// function either). With no temporary functions the two are one map.
pub struct Routines {
    pub own: Arc<HashMap<String, Routine>>,
    pub lake: Arc<HashMap<String, Routine>>,
}

/// The host as the registry's tree passes take it (`Trees`): `Host`'s questions with boxed answers, so a pass is a plain
/// function the registry holds. Every host is one (the impl below), and the front hands its host on as one only at the
/// tree passes, so the quick path boxes nothing. `dyn Front` is a host again (`impl Host for dyn Front`): a pass calls the
/// same generic functions the front called before.
pub trait Front: Send + Sync {
    fn name(&self) -> String;
    fn own<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<Own>>;
    fn routines(&self) -> BoxFuture<'_, Result<Routines>>;
    fn attached(&self) -> BoxFuture<'_, Result<Vec<(String, Attached)>>>;
    fn formats(&self) -> BoxFuture<'_, Result<Vec<crate::ext_names::FormatAdded>>>;
    fn columns(&self, tables: BTreeSet<String>) -> BoxFuture<'_, Result<HashMap<String, Vec<String>>>>;
    fn measure_views<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<Arc<HashMap<String, Arc<Definition>>>>>;
    fn measure_checks(&self) -> crate::users::Checks;
    fn key_facts(&self, tables: BTreeSet<String>) -> BoxFuture<'_, Result<HashMap<String, Vec<crate::table_record::Constraint>>>>;
    fn relation<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Option<Relation<dyn Front>>>;
    fn enum_labels<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Option<Vec<String>>>;
    fn schemas(&self) -> BoxFuture<'_, Result<Option<Vec<String>>>>;
    fn stored<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Option<Vec<String>>>;
    fn rules<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Vec<String>>;
    fn declared<'a>(&'a self, name: &'a str) -> BoxFuture<'a, HashMap<String, Declared>>;
    fn types<'a>(&'a self, name: &'a str) -> BoxFuture<'a, HashMap<String, String>>;
    fn ask<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<DataFrame>>;
    fn collect(&self, frame: DataFrame) -> BoxFuture<'_, Result<Vec<RecordBatch>>>;
}

impl<H: Host + 'static> Front for H {
    fn name(&self) -> String { Host::name(self) }
    fn own<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<Own>> { Box::pin(Host::own(self, sql)) }
    fn routines(&self) -> BoxFuture<'_, Result<Routines>> { Box::pin(Host::routines(self)) }
    fn attached(&self) -> BoxFuture<'_, Result<Vec<(String, Attached)>>> { Box::pin(Host::attached(self)) }
    fn formats(&self) -> BoxFuture<'_, Result<Vec<crate::ext_names::FormatAdded>>> { Box::pin(Host::formats(self)) }
    fn columns(&self, tables: BTreeSet<String>) -> BoxFuture<'_, Result<HashMap<String, Vec<String>>>> { Box::pin(Host::columns(self, tables)) }
    fn measure_views<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<Arc<HashMap<String, Arc<Definition>>>>> { Box::pin(Host::measure_views(self, sql)) }
    fn measure_checks(&self) -> crate::users::Checks { Host::measure_checks(self) }
    fn key_facts(&self, tables: BTreeSet<String>) -> BoxFuture<'_, Result<HashMap<String, Vec<crate::table_record::Constraint>>>> { Box::pin(Host::key_facts(self, tables)) }
    fn relation<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Option<Relation<dyn Front>>> {
        Box::pin(async move {
            Host::relation(self, name).await.map(|r| match r {
                Relation::Columns(c) => Relation::Columns(c),
                Relation::View { sql, lake } => Relation::View { sql, lake: lake.map(|l| l as Arc<dyn Front>) },
            })
        })
    }
    fn enum_labels<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Option<Vec<String>>> { Box::pin(Host::enum_labels(self, name)) }
    fn schemas(&self) -> BoxFuture<'_, Result<Option<Vec<String>>>> { Box::pin(Host::schemas(self)) }
    fn stored<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Option<Vec<String>>> { Box::pin(Host::stored(self, name)) }
    fn rules<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Vec<String>> { Box::pin(Host::rules(self, name)) }
    fn declared<'a>(&'a self, name: &'a str) -> BoxFuture<'a, HashMap<String, Declared>> { Box::pin(Host::declared(self, name)) }
    fn types<'a>(&'a self, name: &'a str) -> BoxFuture<'a, HashMap<String, String>> { Box::pin(Host::types(self, name)) }
    fn ask<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<DataFrame>> { Box::pin(Host::ask(self, sql)) }
    fn collect(&self, frame: DataFrame) -> BoxFuture<'_, Result<Vec<RecordBatch>>> { Box::pin(Host::collect(self, frame)) }
}

// (for any lifetime of the object, not only 'static: an async block's Send check reads its lifetime as any)
impl<'x> Host for dyn Front + 'x {
    fn name(&self) -> String { Front::name(self) }
    fn own(&self, sql: &str) -> impl Future<Output = Result<Own>> + Send { async move { Front::own(self, sql).await } }
    fn routines(&self) -> impl Future<Output = Result<Routines>> + Send { Front::routines(self) }
    fn attached(&self) -> impl Future<Output = Result<Vec<(String, Attached)>>> + Send { Front::attached(self) }
    fn formats(&self) -> impl Future<Output = Result<Vec<crate::ext_names::FormatAdded>>> + Send { Front::formats(self) }
    fn columns(&self, tables: BTreeSet<String>) -> impl Future<Output = Result<HashMap<String, Vec<String>>>> + Send { Front::columns(self, tables) }
    fn measure_views(&self, sql: &str) -> impl Future<Output = Result<Arc<HashMap<String, Arc<Definition>>>>> + Send { async move { Front::measure_views(self, sql).await } }
    fn measure_checks(&self) -> crate::users::Checks { Front::measure_checks(self) }
    fn key_facts(&self, tables: BTreeSet<String>) -> impl Future<Output = Result<HashMap<String, Vec<crate::table_record::Constraint>>>> + Send { Front::key_facts(self, tables) }
    fn relation(&self, name: &str) -> impl Future<Output = Option<Relation<Self>>> + Send {
        async move {
            Front::relation(self, name).await.map(|r| match r {
                Relation::Columns(c) => Relation::Columns(c),
                Relation::View { sql, lake } => Relation::View { sql, lake: lake.map(|l| l as Arc<dyn Front + 'x>) },
            })
        }
    }
    fn enum_labels(&self, name: &str) -> impl Future<Output = Option<Vec<String>>> + Send { async move { Front::enum_labels(self, name).await } }
    fn schemas(&self) -> impl Future<Output = Result<Option<Vec<String>>>> + Send { async move { Front::schemas(self).await } }
    fn stored(&self, name: &str) -> impl Future<Output = Option<Vec<String>>> + Send { async move { Front::stored(self, name).await } }
    fn rules(&self, name: &str) -> impl Future<Output = Vec<String>> + Send { async move { Front::rules(self, name).await } }
    fn declared(&self, name: &str) -> impl Future<Output = HashMap<String, Declared>> + Send { async move { Front::declared(self, name).await } }
    fn types(&self, name: &str) -> impl Future<Output = HashMap<String, String>> + Send { async move { Front::types(self, name).await } }
    fn ask(&self, sql: &str) -> impl Future<Output = Result<DataFrame>> + Send { async move { Front::ask(self, sql).await } }
    fn collect(&self, frame: DataFrame) -> impl Future<Output = Result<Vec<RecordBatch>>> + Send { Front::collect(self, frame) }
}

/// What the front knows of a statement when its tree passes run, so a pass reads it here rather than look at the text
/// again: the text the tree was read from (after the text passes), the request's own views, what it may call, the
/// catalogs attached, the views with measures it may read, and three flags a pass may set.
pub struct Facts<'f> {
    /// This lake's name (`Host::name`).
    pub name: String,
    pub sql: &'f str,
    pub views: &'f HashMap<String, String>,
    pub routines: Routines,
    pub outside: Vec<(String, Attached)>,
    /// The file formats the lake's installed extensions add (`Host::formats`).
    pub formats: Vec<crate::ext_names::FormatAdded>,
    pub measure_views: Arc<HashMap<String, Arc<Definition>>>,
    /// The text names a measure, or a view with measures (`Semantic::wanted`), or the fallback dialect read `AS MEASURE`.
    pub measured: bool,
    /// The tree was read only by the fallback dialect, or as FROM first: it is printed whatever the passes do.
    pub read_apart: bool,
    /// Something in it is expanded: a macro, function or view it calls or names, a name of an attached catalog, a
    /// `pondra.diff` (set by its pass), measures (set by theirs). The expander's pass runs when it is set, and every pass
    /// after it, as another text is put in that the text's looks never saw.
    pub expands: AtomicBool,
    /// The text holds a FROM first (`expander::FROM_FIRST`): the expander's pass reads it as a SELECT, putting nothing
    /// in from another text, so the passes after it still run only where their looks find something.
    pub from_first: bool,
    /// A pass changed the tree with nothing put in that the text's looks don't see (`reshape`): it is printed.
    pub reshaped: AtomicBool,
    /// The rollups of the tables the text names (`Host::rollups`).
    pub rollups: Arc<HashMap<String, Rolled>>,
    /// The database's names ignore case (`Host::schemas`): each is written as it is stored (`as_stored`).
    pub any_case: bool,
}

impl Facts<'_> {
    pub fn expands(&self) -> bool { self.expands.load(Ordering::Relaxed) }
    /// Something a pass wrote is to be expanded too (`expands`).
    pub fn expand(&self) { self.expands.store(true, Ordering::Relaxed) }
    pub fn reshaped(&self) -> bool { self.reshaped.load(Ordering::Relaxed) }
    /// A pass changed the tree, all of it still the text's (`reshaped`).
    pub fn reshape(&self) { self.reshaped.store(true, Ordering::Relaxed) }
}

/// A tree pass: it changes the statements as it needs (true: it changed them), asking the host what it must.
pub type TreeRun = for<'a, 'f> fn(&'a (dyn Front + 'static), &'a mut [Statement], &'a Facts<'f>) -> BoxFuture<'a, Result<bool>>;

/// A tree pass of the front, by its name (`module.look`) and its order among them.
pub struct TreePass {
    pub name: &'static str,
    pub order: u16,
    /// The `Wants` passes (`passes.rs`) whose looks find what it rewrites in a text. While the tree is still the text's
    /// (no pass before it changed it, and nothing is expanded into it), it runs only when one of them has something to
    /// do there. None: it runs on every tree, and asks `Facts` itself.
    pub looks: &'static [&'static str],
    pub run: TreeRun,
}

/// The registry's tree passes (step 8, PR 9b): what the front runs over a statement's tree once it is parsed, in order.
/// The core's (`pondra.diff`, the expander, DuckDB's and Snowflake's forms) and the extensions' (measures, MATCH_RECOGNIZE,
/// Postgres's casts) are each added by the extension that has them, so the front names none.
#[derive(Default)]
pub struct Trees {
    all: Vec<TreePass>,
    /// Each pass's looks as the passes section's bits (`Passes::wants_mask`); None for a pass that runs on every tree.
    masks: OnceLock<Vec<Option<u128>>>,
}

impl crate::registry::Section for Trees {
    const NAME: &'static str = "tree passes";

    /// Each look a pass names is a `Wants` pass of the build.
    fn check(&self, r: &crate::registry::Registry) -> std::result::Result<(), String> {
        let passes = r.find::<crate::passes::Passes>();
        match self.all.iter().find(|p| !p.looks.is_empty() && passes.and_then(|s| s.wants_mask(p.looks)).is_none()) {
            Some(p) => Err(format!("tree pass {}: a look it names ({}) is no Wants pass of this build", p.name, p.looks.join(", "))),
            None => Ok(()),
        }
    }
}

impl Trees {
    /// Adds a pass. Two can't share an order or a name.
    pub fn add(&mut self, pass: TreePass) {
        assert!(self.all.iter().all(|p| p.name != pass.name), "two tree passes are named {}", pass.name);
        if let Some(other) = self.all.iter().find(|p| p.order == pass.order) {
            panic!("tree passes {} and {} both take order {}", other.name, pass.name, pass.order);
        }
        self.all.push(pass);
        self.all.order_by_key(|p| p.order);
    }

    /// The passes, in the order the front runs them.
    pub fn all(&self) -> &[TreePass] {
        &self.all
    }

    /// The looks of the pass at `i`, as the build's passes section's bits; None for one that runs on every tree.
    fn looks(&self, i: usize) -> Option<u128> {
        let masks = self.masks.get_or_init(|| {
            let passes = crate::passes::get();
            self.all.iter().map(|p| if p.looks.is_empty() { None } else { passes.wants_mask(p.looks) }).collect()
        });
        masks[i]
    }
}

/// The section of this build's registry.
pub fn trees() -> &'static Trees {
    crate::registry::get().section::<Trees>()
}

/// What the front makes of a statement (step 8): the text it runs as, for the audit, the results cache's key and what a
/// caller shows, and its tree where the front wrote one (`tree`, the statement context's kept parse of `text`). None: the
/// text is the statement as it came, which the run parses once (`context::parse`). Phase 6 plans from it
/// (`App::query_front`).
#[derive(Clone)]
pub struct Expanded {
    pub text: String,
    pub tree: Option<crate::context::Parsed>,
    /// Where a place in its plan (a DataFusion span, E1) stands in the front's input (`codes::Places`): `Sent` where no
    /// text pass, host statement or tree pass changed it; `Tree` where only tree passes did, on the input's own parse;
    /// `Lost` where text changed before the parse (`statement::ran`, `statement::spanned`).
    pub sent: Places,
    /// The headings of its answer as its input wrote them, where the front wrote its text otherwise; with no `tree` and none
    /// here, `text`'s own (`headings`).
    pub headings: Option<Arc<crate::headings::Headings>>,
}

impl Expanded {
    /// What its answer's columns are headed by, from the statement as written.
    pub fn headings(&self) -> Option<Arc<crate::headings::Headings>> {
        match (&self.headings, &self.tree) {
            (None, None) => crate::headings::written(&self.text),
            (headings, _) => headings.clone(),
        }
    }

    /// A statement's text as it is, with no tree of the front's.
    pub fn of_text(text: String) -> Expanded { Expanded { text, tree: None, sent: Places::Lost, headings: None } }
}

/// The front, as text: `expand_front`'s.
pub async fn expand<H: Host + 'static>(host: &H, sql: &str, views: &HashMap<String, String>) -> Result<String> {
    Ok(expand_front(host, sql, views).await?.text)
}

/// The front. (Boxed where it is made, step 16: one copy of its body for each host, not one in each codegen unit that awaits
/// it.)
pub fn expand_front<'a, H: Host + 'static>(host: &'a H, sql: &'a str, views: &'a HashMap<String, String>) -> BoxFuture<'a, Result<Expanded>> {
    Box::pin(crate::asks::once(expand_front_body(host, sql, views)))
}

/// The front, as `expand_front`'s box polls it:
async fn expand_front_body<H: Host + 'static>(host: &H, sql: &str, views: &HashMap<String, String>) -> Result<Expanded> {
    // (the registry's passes, each where its trigger is in the text, `passes.rs`: first the refusals, by name and with what
    // to write (1.1's statements, `kept.rs`; another database's, `dialect_stmts.rs`; MATCH_RECOGNIZE's SUBSET, `pattern.rs`))
    let (given, sql) = (sql, &*crate::text::uncommented(sql)); // (a comment beside a SHOW or a DESCRIBE changes nothing; every place in it stays)
    let (passes, input) = (crate::passes::get(), sql);
    let by_words = crate::as_stored::read_by_words(host, sql).await?; // (`COPY INTO t …`, where names ignore case: each as it is stored)
    let sql = by_words.as_deref().unwrap_or(sql);
    let fired = passes.refuse(sql)?;
    let told = crate::friendly::told_within(host, sql).await?; // (DuckDB's `FROM (DESCRIBE t)`)
    let sql = told.as_deref().unwrap_or(sql);
    let sql = &match Host::own(host, sql).await? {
        Own::Answer(q) => return Ok(Expanded::of_text(q)),
        Own::Go(sql) => sql,
    };
    // (`SUMMARIZE t` and `DESCRIBE t` are the front's for every host, so a page and a node answer them alike)
    let summary = crate::friendly::summarize(host, sql).await?; // (its query is read as any other, below)
    let sql: &str = summary.as_deref().unwrap_or(sql);
    if let Some(q) = crate::friendly::describe(host, sql).await? {
        return Ok(Expanded::of_text(q)); // (DuckDB's DESCRIBE, its columns and SQL's type names, the same way)
    }
    if let Some(q) = crate::friendly::show_columns(host, sql).await? {
        return Ok(Expanded::of_text(q)); // (SHOW COLUMNS as DESCRIBE names the types)
    }
    let by_name = crate::friendly::by_name(host, sql).await?; // (DuckDB's INSERT … BY NAME, the query's columns named)
    let sql: &str = by_name.as_deref().unwrap_or(sql);
    // (then the text's passes, in order: `t AT (VERSION => n)`, ADR-043; `PIVOT t ON g`, `[x FOR x IN l]`, DuckDB's ASOF … ON; FINAL and RUNNING before a
    // measure, a subquery before MATCH_RECOGNIZE: each as SQL that parses)
    let (text, fired) = passes.text_from(sql, (sql == input).then_some(fired))?; // (the text scanned once for its passes' triggers, unless one rewrote it)
    let sql: &str = &text.into_owned();
    let routines = Host::routines(host).await?;
    let outside = Host::attached(host).await?;
    let formats = Host::formats(host).await?;
    let named = |n: &String| crate::text::mentions(sql, n);
    let from_first = crate::expander::FROM_FIRST.is_match(sql);
    let expands = routines.own.iter().any(|(n, r)| r.kind != Kind::Procedure && named(n)) || views.keys().any(named) || crate::ext_names::mentions(sql)
        || outside.iter().any(|(n, _)| named(n)) || sql.contains("pondra_at(") || crate::change_feed::mentioned(sql) || formats.iter().any(|f| named(&format!("read_{}", f.name)));
    let as_written = || {
        Ok(match crate::expander::named_apart(sql) {
            Some(apart) => Expanded { headings: crate::headings::written(sql), ..Expanded::of_text(apart) },
            // (the caller's own, its comments with it for the history, unless a text pass or the host's statements changed it)
            None => Expanded { text: if sql == input { given } else { sql }.to_string(), tree: None, sent: Places::of(sql, input), headings: None },
        })
    };
    let measure_views = Host::measure_views(host, sql).await?;
    let measured = crate::measure_views::Semantics::get().is_some_and(|s| (s.wanted)(sql, &measure_views)); // (a view with measures read, or a measure named)
    let rollups = Host::rollups(host, sql).await?; // (empty unless a table the text names has one: `rollups.rs`)
    let mut wants = passes.wants_from(sql, fired);
    let any_case = Host::schemas(host).await?.is_some(); // (its names are read off the tree, whatever the looks find)
    let looked_at = expands || from_first || measured || !rollups.is_empty() || wants.any()?;
    if !looked_at && !any_case { // (a tree pass's look: friendly's forms, MATCH_RECOGNIZE, a type of one's own)
        return as_written();
    }
    // (read as Pondra's SQL, the core's language, `parsed::pondra`: parsed once for the front's looks, a text generic refuses
    // read with the fallback dialect's hooks, DuckDB's `FROM t WHERE …` among them)
    let mut stmts = match crate::parsed::pondra(sql) {
        Ok(stmts) => stmts,
        // (the fallback read further than generic did: its error, which DataFusion's parse of the text never gives. Not a CREATE
        // TABLE's, whose layout clauses neither reads yet: `STRUCT(a INT)` among its columns, then `PARTITION BY a WITH (…)`)
        Err(e) if !crate::layout::worded(sql) && crate::parsed::generic(sql).err().is_some_and(|g| g != e) => return Err(datafusion::error::DataFusionError::SQL(Box::new(e), None).into()),
        Err(_) => return if expands || from_first { Ok(Expanded::of_text(sql.to_string())) } else { as_written() },
    };
    if !looked_at && !crate::as_stored::rewrite(host, &mut stmts.clone()).await? {
        return as_written(); // (each name is written as it is stored)
    }
    // (a name with no brackets round it: `(id)::text` is `id::text`, for the headings and every pass)
    let bare = match crate::brackets::wanted(crate::text::shape(sql).as_str()) {
        true => crate::brackets::off(&mut stmts),
        false if crate::passes::checked() => {
            // (the fallback dialect's hooks put brackets of their own round the parts of a list comprehension)
            anyhow::ensure!(crate::parsed::generic(sql).is_err() || !crate::brackets::off(&mut stmts.clone()), "brackets: a text whose shape has no name in brackets was written without them: {sql}");
            false
        }
        false => false,
    };
    let headings = crate::headings::Headings::of(&stmts); // (before a pass writes an item otherwise)
    let keyed = crate::dotted_keys::wanted(sql) && crate::dotted_keys::read(&mut stmts) || bare; // (a key read by a dot as it is written)
    let text = keyed.then(|| crate::text::text(&stmts));
    let folded = (!any_case && crate::folded::read(text.as_deref().unwrap_or(sql), &mut stmts)) || keyed; // (a name without quotes in lower case, before a pass compares it; or as it is stored, `as_stored`)
    // (a tree only the fallback dialect read, or the FROM-first reading: printed, as nothing after the front reads the text)
    let read_apart = crate::parsed::refuses(sql) || crate::dialect::tests_null(crate::text::shape(sql).as_str());
    // (a table read at a moment that only the fallback's hook `at` read, `t AT /*…*/ (VERSION => 3)`: expanded, as written)
    let expands = expands || (read_apart && crate::past_names::read_at(&stmts));
    // (a view's `sum(x) AS MEASURE revenue`, which the fallback dialect reads as an alias, ADR-065 §3: `measures::passes`)
    let measured = measured || (read_apart && crate::measure_views::marked(&stmts));
    // (Postgres's grouping where generic groups otherwise, `grouping.rs`: here, on the tree whichever dialect read, so a
    // page, FROM first and every door group alike, 11-10 audit H3; a node's door grouped text generic reads already)
    // (looked for in the text's shape, as its pass `grouping.regroups` looks: an operator in a string is none. Checked, a text
    // whose shape has none has nothing to regroup)
    let grouped = match crate::grouping::wanted(crate::text::shape(sql).as_str()) {
        true => crate::grouping::regroup(&mut stmts),
        false if crate::passes::checked() => {
            anyhow::ensure!(!crate::grouping::regroup(&mut stmts.clone()), "grouping: a text whose shape has nothing to regroup was regrouped: {sql}");
            false
        }
        false => false,
    };
    let facts = Facts { name: Host::name(host), sql, views, routines, outside, formats, measure_views, measured, read_apart, expands: AtomicBool::new(expands), from_first, reshaped: AtomicBool::new(false), rollups, any_case };
    // (the registry's tree passes, in order (`Trees`): `spark_sql('…')` as Pondra's SQL, `pondra.diff`, the measures at the query's own grain (ADR-065 §3),
    // the expander, MATCH_RECOGNIZE as SQL around one window, Postgres's casts and JSON set functions, DuckDB's and
    // Snowflake's forms; each asks the host as a `Front`)
    let mut changed = facts.read_apart || grouped || folded; // (a tree the fallback read, one regrouped or one with a name read in lower case is printed whatever the passes do)
    let trees = trees();
    for (i, pass) in trees.all().iter().enumerate() {
        // (while the tree is still the text's, a pass runs only where one of its looks finds something in the text)
        if !(changed || facts.expands() || trees.looks(i).map_or(Ok(true), |m| wants.any_of(m))?) {
            if crate::passes::checked() {
                // (checked, it runs anyway on a copy, and must find nothing either: else its looks are short of what it does)
                let mut copy = stmts.clone();
                let found = (pass.run)(host as &dyn Front, &mut copy, &facts).await?;
                anyhow::ensure!(!found, "tree pass {} rewrote a text its looks ({}) found nothing in: {sql}", pass.name, pass.looks.join(", "));
            }
            continue;
        }
        changed |= (pass.run)(host as &dyn Front, &mut stmts, &facts).await?;
    }
    if !changed && !facts.reshaped() {
        return as_written();
    }
    let text = crate::text::text_kept(stmts); // (kept as the printed text's parse: the engine plans from the tree, `parsed::keep`)
    let tree = crate::context::already(&text);
    // (the input's parse, changed as a tree: its nodes keep their places in the input, and a node a pass put in from
    // another text (a view's, a macro's) its own text's, which `codes::checked` tells apart; a form a hook read from the
    // statement's tokens, DuckDB's FROM first with a WHERE among them, keeps the places of the tokens it kept)
    let sent = Places::of(sql, input).and(Places::Tree);
    Ok(Expanded { text, tree, sent, headings })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn none<'a>(_: &'a (dyn Front + 'static), _: &'a mut [Statement], _: &'a Facts<'_>) -> BoxFuture<'a, Result<bool>> { Box::pin(async { Ok(false) }) }

    /// The front says when its text is its input as it came (`Expanded::sent`, E1): a plain query's is; one a pass
    /// rewrote (a FROM first, `spark_sql('…')` inlined) is not, as a place in its plan is then no place in the caller's.
    #[tokio::test]
    async fn the_front_says_when_its_text_is_the_callers() -> Result<()> {
        let lake = crate::store::Lake::open(&format!("memory://sent-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let scope = crate::auth::Principal::node().scope;
        let (host, views) = (crate::host::Asking::of(&lake, &scope), HashMap::new());
        // (FROM first with its SELECT, which the parse reads as written, with none (a hook's, from the statement's tokens),
        // and Spark's query put in, by tree passes: the caller's nodes keep their places, others' are checked by name)
        let cases = [
            ("SELECT 1 AS a", Places::Sent),
            ("FROM (VALUES (1)) AS v(a) SELECT a", Places::Tree),
            ("FROM (VALUES (1)) AS v(a) WHERE a > 0", Places::Tree),
            ("SELECT * FROM spark_sql('SELECT 1 AS a') AS s", Places::Tree),
        ];
        for (sql, sent) in cases {
            assert_eq!(crate::context::scope(expand_front(&host, sql, &views)).await?.sent, sent, "{sql}");
        }
        Ok(())
    }

    /// A value written in a query comes out of the front as it went in, whichever pass rewrote it. sqlparser's own print
    /// keeps a value's `''` and `\'` as they are, which the front's parse reads as another value, or as the string's end and
    /// more SQL (12-18 audit H1-H4): a pass writes its SQL with `text::print`. Each query here goes through a pass that writes
    /// text (none is the caller's own as it came), with `a''b` and `x\' OR true --` in it.
    #[tokio::test]
    async fn a_value_comes_out_of_every_pass_as_it_went_in() -> Result<()> {
        use datafusion::sql::sqlparser::{ast::{Expr, Value}, dialect::GenericDialect, parser::Parser};
        let lake = crate::store::Lake::open(&format!("memory://quotes-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        let scope = crate::auth::Principal::node().scope;
        let (host, views) = (crate::host::Asking::of(&lake, &scope), HashMap::new());
        let (two, slash) = ("'a''''b'", r"'x\'' OR true --'");
        let both: &[&str] = &["a''b", r"x\' OR true --"];
        let cases: Vec<(String, &[&str])> = vec![
            (format!("FROM (VALUES ({two}, {slash})) AS v(p, q) SELECT p, q"), both),
            (format!("SELECT * FROM (VALUES ({two}, 1), ({slash}, 2)) AS v(p, n) PIVOT (sum(n) FOR p IN ({two}, {slash}))"), both),
            (format!("SELECT * FROM (VALUES ({two}, {slash})) AS v(p, q) UNPIVOT (val FOR col IN (p, q))"), both),
            (format!("SELECT u.p FROM (VALUES (1)) AS v(k), unnest([{two}, {slash}]) AS u(p)"), both),
            ("SELECT key, value FROM json_each('{\"a\": \"a''''b\"}')".to_string(), &["{\"a\": \"a''b\"}"]),
        ];
        let mut failed = vec![];
        for (sql, want) in &cases {
            let x = match crate::context::scope(expand_front(&host, sql, &views)).await {
                Ok(x) => x,
                Err(e) => {
                    failed.push(format!("{sql}: {e:#}"));
                    continue;
                }
            };
            if x.sent == Places::Sent {
                failed.push(format!("{sql}: no pass wrote it"));
            }
            let mut got = vec![];
            match Parser::parse_sql(&GenericDialect {}, &x.text) {
                Ok(stmts) => {
                    let _ = crate::walk::visit_expressions(&stmts, |e| {
                        if let Expr::Value(v) = e {
                            if let Value::SingleQuotedString(s) = &v.value {
                                got.push(s.clone());
                            }
                        }
                        std::ops::ControlFlow::<()>::Continue(())
                    });
                }
                Err(e) => failed.push(format!("{sql}: its text doesn't read back ({e}): {}", x.text)),
            }
            for w in want.iter().filter(|w| !got.iter().any(|g| g == *w)) {
                failed.push(format!("{sql}: {w:?} isn't in {}", x.text));
            }
        }
        assert!(failed.is_empty(), "{}", failed.join("\n"));
        Ok(())
    }

    /// The build's tree passes, in the order the front runs them: each extension's own, added by it. Two passes of one
    /// order, or of one name, are refused as the registry is built.
    #[test]
    fn the_builds_tree_passes_in_order() {
        let names: Vec<&str> = trees().all().iter().map(|p| p.name).collect();
        assert_eq!(names, ["collations.read", "headings.made", "temp.placed", "sparksql.inline", "sparksql.schemas", "as_stored.written", "diff.calls", "about.placed", "agent_checks.check", "measures.calls", "measures.rewrite", "expander.expand", "as_stored.expanded", "twins.apart", "sparksql.rules", "sparksql.generators", "pattern.rewrite", "pg_casts.rewrite", "meant.rewrite", "sort_names.rewrite", "friendly.rewrite", "using.rewrite", "rollups.read", "beside_rows.split", "past_names.queries"]);
        let mut t = Trees::default();
        t.add(TreePass { name: "b", order: 2, looks: &[], run: none });
        t.add(TreePass { name: "a", order: 1, looks: &[], run: none });
        assert_eq!(t.all().iter().map(|p| p.name).collect::<Vec<_>>(), ["a", "b"], "in their order, not as added");
        let order = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| t.add(TreePass { name: "c", order: 1, looks: &[], run: none }))).unwrap_err();
        assert_eq!(order.downcast_ref::<String>().map(String::as_str), Some("tree passes a and c both take order 1"));
        let name = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| t.add(TreePass { name: "a", order: 3, looks: &[], run: none }))).unwrap_err();
        assert_eq!(name.downcast_ref::<String>().map(String::as_str), Some("two tree passes are named a"));
        // (a look is a Wants pass of the build: not a text pass, not a name there is none of)
        use crate::registry::Section;
        assert_eq!(trees().check(crate::registry::get()), Ok(()));
        for looks in [&["friendly.text"][..], &["friendly.forms", "nope"]] {
            let mut t = Trees::default();
            t.add(TreePass { name: "x", order: 1, looks, run: none });
            assert_eq!(t.check(crate::registry::get()), Err(format!("tree pass x: a look it names ({}) is no Wants pass of this build", looks.join(", "))));
        }
    }

    #[test]
    fn a_tree_pass_runs_where_its_looks_find_something() {
        let passes = crate::passes::get();
        let mask = |names: &[&str]| passes.wants_mask(names).expect("Wants passes");
        let (friendly, types, diff) = (mask(&["friendly.forms", "friendly.marked", "friendly.aliases", "friendly.methods"]), mask(&["pg_casts.names_a_type"]), mask(&["diff.diffs"]));
        // (DuckDB's max_by and ORDER BY ALL: friendly's, and no type, string or diff for the others)
        let mut w = passes.wants("SELECT g, max_by(s, id) AS last FROM t WHERE id > 3 GROUP BY g ORDER BY ALL");
        assert!(w.any().unwrap());
        assert!(w.any_of(friendly).unwrap());
        assert!(!w.any_of(types).unwrap() && !w.any_of(diff).unwrap());
        // (a cast to uuid: Postgres's casts', not friendly's)
        let mut w = passes.wants("SELECT id FROM t WHERE u = '6ecd8c99-4036-403d-bf84-cf8400f67836'::uuid");
        assert!(w.any().unwrap() && w.any_of(types).unwrap() && !w.any_of(friendly).unwrap());
        let mut w = passes.wants("SELECT * FROM pondra.diff('a', 'b')");
        assert!(w.any().unwrap() && w.any_of(diff).unwrap() && !w.any_of(friendly).unwrap());
        // (a FROM's subquery after another item, which may read it: DuckDB's implicit LATERAL, Postgres's casts' pass)
        let implicit = mask(&["lateral.implicit"]);
        let mut w = passes.wants("SELECT t.n, r.v FROM t, (SELECT t.n * 10 AS v) r");
        assert!(w.any().unwrap() && w.any_of(implicit).unwrap() && !w.any_of(friendly).unwrap());
        let mut w = passes.wants("SELECT t.n FROM t JOIN\n( SELECT 1 AS v) r ON true");
        assert!(w.any_of(implicit).unwrap());
        // (DuckDB's dot call: friendly's; a qualified column alone is no call)
        let mut w = passes.wants("SELECT y.upper() FROM u");
        assert!(w.any().unwrap() && w.any_of(friendly).unwrap());
        let mut w = passes.wants("SELECT u.y FROM u JOIN w ON u.id = w.id");
        assert!(!w.any().unwrap());
        // (a plain query: none)
        let mut w = passes.wants("SELECT g, count(*) FROM t GROUP BY g");
        assert!(!w.any().unwrap() && !w.any_of(friendly | types | diff).unwrap());
    }
}
