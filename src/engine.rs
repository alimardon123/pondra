//! The session every query starts from, in every build: DataFusion's, with Pondra's rules, planners and the
//! functions that need no lake (Spark's, JSON's, `sum` over DOUBLE, …). A node adds its own (`Lake::made`); a page
//! uses it as it is, so both plan a query alike (designs/l2-b4-front-and-web.md).
use pondra_base::sorts::Sorts;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, StringArray, StringBuilder, UnionArray};
use datafusion::arrow::datatypes::{DataType, Field, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::format::{ExplainFormat, MetricCategory, MetricType};
use crate::clock::Instant;
use datafusion::common::{internal_err, DFSchema, Result};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SessionStateBuilder, TaskContext};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr, RawFieldAccessExpr};
use datafusion::logical_expr::LogicalPlan;
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::physical_plan::analyze::AnalyzeExec;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::sqlparser::ast::BinaryOperator;
use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration;

/// A statement's session: `state`'s functions, settings and runtime, with catalogs of its own whose default catalog is
/// `catalog`, so what the statement registers is its alone. Both hosts copy their kept session this way
/// (`Lake::session_with`, the page's `statement`).
pub fn with_catalog(mut state: datafusion::execution::SessionState, catalog: Arc<dyn datafusion::catalog::CatalogProvider>) -> SessionContext {
    let catalogs = datafusion::catalog::MemoryCatalogProviderList::new();
    datafusion::catalog::CatalogProviderList::register_catalog(&catalogs, state.config().options().catalog.default_catalog.clone(), catalog);
    state.register_catalog_list(Arc::new(catalogs));
    SessionContext::new_with_state(state)
}

/// `ctx`, which reads files by their path or URL as tables (`FROM 'jan.parquet'`): DataFusion's `enable_url_table`,
/// with the session's own state changed in place, where DataFusion builds the whole state again (7% of a short
/// query). Every caller's session is its statement's own (`query::session_for`), so no other session sees the change.
pub fn with_files(ctx: SessionContext) -> SessionContext {
    use datafusion::catalog::{DynamicFileCatalog, UrlTableFactory};
    let factory = Arc::new(datafusion::datasource::dynamic_file::DynamicListTableFactory::new(Default::default()));
    {
        let state = ctx.state_ref();
        let mut state = state.write();
        let current = Arc::clone(state.catalog_list());
        state.register_catalog_list(Arc::new(DynamicFileCatalog::new(current, Arc::clone(&factory) as Arc<dyn UrlTableFactory>)));
    }
    factory.session_store().with_state(ctx.state_weak_ref()); // (as DataFusion's: the factory plans its tables in this session)
    ctx
}

/// DataFusion's state with Pondra's config (`optimize::config`: TIMESTAMPTZ in UTC, …) and its column types
/// (`column_sql::Named`: INET, FILE, DuckDB's MAP(K, V) as a cast's type): the session every query starts from
/// (`session`) and the one a CREATE TABLE's declared columns are read in (`write::declared`).
pub fn typed(config: SessionConfig) -> SessionStateBuilder {
    let config = crate::optimize::config(config);
    let types = Arc::new(crate::column_sql::Named(config.options().clone()));
    SessionStateBuilder::new().with_config(config).with_default_features().with_type_planner(types).with_relation_planners(vec![Arc::new(crate::true_keys::Relations)]).with_query_planner(Arc::new(crate::named_once::Planner)) // (a `Once` is planned as a held copy: `named_once`)
}

/// The session every query starts from: DataFusion's, with Pondra's rules and planners, and every function set of the
/// process tier in the registry (`Functions`, `Tier::Process`): the engine's own, Spark's, Postgres's, MATCH_RECOGNIZE's,
/// the AI functions. A lake keeps it with its own tier added (`Lake::session_on`), and a node's statements add theirs.
pub fn session(config: SessionConfig, rt: Arc<RuntimeEnv>) -> SessionContext {
    let state = typed(config.with_information_schema(true)).with_runtime_env(rt);
    let mut state = state.with_analyzer_rules(crate::optimize::analyzer_rules()).with_optimizer_rules(crate::optimize::rules()).with_physical_optimizer_rules(crate::optimize::physical_rules());
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, Arc::new(crate::column_sql::Compared)); // (ip = '10.0.0.1')
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, substrings()); // (SUBSTRING of bytes too)
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, crate::intervals::planner()); // (n * INTERVAL '37 seconds')
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, Arc::new(NullConcat)); // (NULL || NULL)
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, Arc::new(crate::duck_lists::operators())); // (tags @> ARRAY['a'], tags && ARRAY['a'])
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, Arc::new(crate::quoted::Quoted)); // (ok = 'yes', at + '1 day')
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, crate::duck_dates::extracts()); // (extract(second FROM x) with its fraction)
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, crate::whole_rows::counts()); // (count(b.*): refused, so the statement is written, `planned_in`)
    state.expr_planners().get_or_insert_with(Vec::new).insert(0, crate::shifts::planner()); // (lead and lag with a default of the row: a CASE, `shifts.rs`)
    let mut ctx = SessionContext::new_with_state(state.build());
    for set in &crate::registry::get().section::<Functions>().0 {
        if let Tier::Process(add) = set.tier {
            ctx = add(ctx);
        }
    }
    ctx
}

/// The functions a process's own engine has (lower-cased, as `Mentioned::functions` gives a call's name): the names of
/// `session`'s state, which has every function set of the process tier in the registry (`Tier::Process`) and no lake's
/// or a node's tiers (`files()`, `secrets()`, Python, Flight, extensions). A statement that calls only these reads no
/// lake's rows beyond its tables (`Reads`); a view calling one of them has no `calls` edge to keep (`ddl::calls_of`).
/// Built once, as `defaults::BASE` is: the one list both read.
pub(crate) fn own_functions() -> &'static std::collections::HashSet<String> { &OWN[0] }

/// Whether `name` (in lower case) is an aggregate of `own_functions`.
pub(crate) fn own_aggregate(name: &str) -> bool { OWN[1].contains(name) }

/// `own_functions`, and those of them that are aggregates.
static OWN: std::sync::LazyLock<[std::collections::HashSet<String>; 2]> = std::sync::LazyLock::new(|| {
    let state = session(SessionConfig::new(), Arc::new(RuntimeEnv::default())).state();
    let all = state.scalar_functions().keys().chain(state.aggregate_functions().keys()).chain(state.window_functions().keys()).chain(state.table_functions().keys());
    [all.map(|n| n.to_lowercase()).collect(), state.aggregate_functions().keys().map(|n| n.to_lowercase()).collect()]
});

/// The registry's plan errors (`planned_in`): each entry rewords a plan error in its own part's terms, or answers None for one it
/// leaves alone. The first that rewords one wins; a build with none keeps DataFusion's error as it is.
#[derive(Default)]
pub struct Rewords(pub Vec<fn(&datafusion::error::DataFusionError, &str) -> Option<anyhow::Error>>);

impl crate::registry::Section for Rewords {
    const NAME: &'static str = "plan errors";
}

/// The registry's functions section (designs/redesign/redesign.md §6): the sets of functions sessions have, each added by
/// the extension that owns it, in the order the build lists them (`crate::built_in`), and each in its tier (`Tier`), which
/// says how often a session is given it: a statement pays for no set that its tier lets a session keep. Within a tier each
/// set is added to the session the sets before it made, so it sees their functions, and where two name one function the
/// later one's stays.
#[derive(Default)]
pub struct Functions(Vec<FunctionSet>);

/// One extension's functions, and the tier they are added in.
pub struct FunctionSet {
    pub name: &'static str,
    pub tier: Tier,
}

/// Where a set of functions is added (the session recipe's tiers, designs/redesign/redesign.md §5), from the one paid for
/// least often to the one paid for only when asked.
pub enum Tier {
    /// In the session every query starts from (`session`), which a lake makes once for each partition count: functions
    /// that read no lake. `add` registers them, or builds the session again with them (Postgres's JSON puts its
    /// operators' planner ahead of the others).
    Process(fn(SessionContext) -> SessionContext),
    /// In the session a lake keeps (`Lake::session_on`), once for each partition count: functions that read the lake when
    /// they are called (`files('…')`, `secrets()`). They hold it weakly: a lake whose kept session held it would keep
    /// itself.
    #[cfg(feature = "lake")]
    Lake(fn(&SessionContext, std::sync::Weak<crate::store::Lake>)),
    /// In each statement's session (`Lake::session_on`): functions that keep what is the statement's own, as `currval`
    /// keeps the connection it was made in.
    #[cfg(feature = "lake")]
    Session(fn(&SessionContext, Arc<crate::store::Lake>)),
    /// In a statement's session only when it names one of them, or lists the session's functions (`Calls`,
    /// `query::session_for`): the functions a lake's users make, read from its catalog (Flight's, Python's, an installed
    /// extension's).
    #[cfg(feature = "lake")]
    Mentioned(Mentioned, Option<(crate::needs::Need, Needing)>),
}

/// A mentioned set's `add`: it registers, in the statement's session, those of its functions that `Calls` asks for.
#[cfg(feature = "lake")]
pub type Mentioned = for<'a> fn(&'a crate::store::Lake, &'a SessionContext, &'a Calls<'a>) -> futures::future::BoxFuture<'a, anyhow::Result<()>>;

/// A mentioned set's needing (`Functions::mentioned_needing`): of its functions, the first (by name) that the statement calls
/// (`named`, its calls by their short names), as the refusal names it, or None where it calls none.
#[cfg(feature = "lake")]
pub type Needing = for<'a> fn(&'a crate::store::Lake, &'a (dyn Fn(&str) -> bool + Sync)) -> futures::future::BoxFuture<'a, anyhow::Result<Option<String>>>;

/// What a statement asks of the mentioned sets (`Tier::Mentioned`). A function it calls that its session misses would fail
/// it, or, where the function has a built-in's name, run the built-in: so where a call may be anywhere but its text and its
/// views' (`query::session_reading`), every function is asked for.
#[cfg(feature = "lake")]
pub struct Calls<'a> {
    /// Whether it calls a function by this name: its parse's calls and its views', by the last part of the name
    /// (`mentioned.rs`), or an unparsed text's words.
    pub named: &'a (dyn Fn(&str) -> bool + Sync),
    /// Every function: it lists the session's functions (`SHOW FUNCTIONS`, `information_schema.routines`), or may call one
    /// its text doesn't show.
    pub every: bool,
}

#[cfg(feature = "lake")]
impl Calls<'_> {
    /// Whether a set registers its function `name` (`schema.name` or `name`) in the statement's session `ctx`.
    pub fn wants(&self, ctx: &SessionContext, name: &str) -> bool { self.every || self.names(ctx, name) }

    /// `wants`, but not every function where it asks for every one: an installed extension's are loaded only where named.
    /// A function with the name of one `ctx` has already stands in for it wherever that name is called, which no reading
    /// of the text rules out (a built-in a release added after the function was made, or a Flight function named so), so
    /// it is in every statement's session, as before the tiers.
    pub fn names(&self, ctx: &SessionContext, name: &str) -> bool {
        let short = crate::text::split(name).1;
        (self.named)(short) || {
            let state = ctx.state_ref();
            let s = state.read();
            s.scalar_functions().contains_key(short) || s.aggregate_functions().contains_key(short) || s.window_functions().contains_key(short) || s.table_functions().contains_key(short)
        }
    }
}

impl crate::registry::Section for Functions {
    const NAME: &'static str = "functions";
}

impl Functions {
    /// A set of the process tier (`Tier::Process`).
    pub fn add(&mut self, name: &'static str, add: fn(SessionContext) -> SessionContext) { self.set(name, Tier::Process(add)) }

    /// A set of the lake tier (`Tier::Lake`).
    #[cfg(feature = "lake")]
    pub fn lake(&mut self, name: &'static str, add: fn(&SessionContext, std::sync::Weak<crate::store::Lake>)) { self.set(name, Tier::Lake(add)) }

    /// A set of each statement's session (`Tier::Session`).
    #[cfg(feature = "lake")]
    pub fn session(&mut self, name: &'static str, add: fn(&SessionContext, Arc<crate::store::Lake>)) { self.set(name, Tier::Session(add)) }

    /// A set added only where a statement names it (`Tier::Mentioned`).
    #[cfg(feature = "lake")]
    pub fn mentioned(&mut self, name: &'static str, add: Mentioned) { self.set(name, Tier::Mentioned(add, None)) }

    /// A set added only where a statement names one of its functions, which needs `need` of the node that runs it
    /// (`needs`: a statement that calls one is spread only over the members that have it, `spmd::Over::of`).
    #[cfg(feature = "lake")]
    pub fn mentioned_needing(&mut self, name: &'static str, add: Mentioned, need: crate::needs::Need, needing: Needing) { self.set(name, Tier::Mentioned(add, Some((need, needing)))) }

    fn set(&mut self, name: &'static str, tier: Tier) {
        assert!(self.0.iter().all(|s| s.name != name), "two function sets are named {name}");
        self.0.push(FunctionSet { name, tier });
    }

    /// The sets' names and tiers, in the order a session gets them.
    pub fn names(&self) -> impl Iterator<Item = (&'static str, &'static str)> + '_ {
        self.0.iter().map(|s| (s.name, s.tier.name()))
    }

    /// The lake tier's sets (`Tier::Lake`), in order.
    #[cfg(feature = "lake")]
    fn of_lake(&self) -> impl Iterator<Item = fn(&SessionContext, std::sync::Weak<crate::store::Lake>)> + '_ {
        self.0.iter().filter_map(|s| match s.tier { Tier::Lake(add) => Some(add), _ => None })
    }

    /// Each statement's sets (`Tier::Session`), in order.
    #[cfg(feature = "lake")]
    fn of_session(&self) -> impl Iterator<Item = fn(&SessionContext, Arc<crate::store::Lake>)> + '_ {
        self.0.iter().filter_map(|s| match s.tier { Tier::Session(add) => Some(add), _ => None })
    }

    /// The mentioned sets (`Tier::Mentioned`), in order.
    #[cfg(feature = "lake")]
    pub fn of_mentioned(&self) -> impl Iterator<Item = Mentioned> + '_ {
        self.0.iter().filter_map(|s| match s.tier { Tier::Mentioned(add, _) => Some(add), _ => None })
    }
}

/// What a statement's calls need of the node that runs it (`Tier::Mentioned` sets added with `mentioned_needing`): each
/// need with the refusal's words for the function the statement calls, in the order the sets are listed. `named` is the
/// statement's calls (`Calls::named`).
#[cfg(feature = "lake")]
pub async fn needs(lake: &crate::store::Lake, named: &(dyn Fn(&str) -> bool + Sync)) -> anyhow::Result<Vec<(String, crate::needs::Need)>> {
    let sets: Vec<(crate::needs::Need, Needing)> = crate::registry::get().section::<Functions>().0.iter().filter_map(|s| match s.tier { Tier::Mentioned(_, n) => n, _ => None }).collect();
    let mut out = vec![];
    for (need, needing) in sets {
        if let Some(what) = needing(lake, named).await? {
            out.push((what, need));
        }
    }
    Ok(out)
}

impl Tier {
    /// As the docs and `pondra.functions` name it.
    pub fn name(&self) -> &'static str {
        match self {
            Tier::Process(_) => "process",
            #[cfg(feature = "lake")]
            Tier::Lake(_) => "lake",
            #[cfg(feature = "lake")]
            Tier::Session(_) => "session",
            #[cfg(feature = "lake")]
            Tier::Mentioned(..) => "mentioned",
        }
    }
}

/// The engine's own functions, as an extension. It lists every set's as `pondra.functions`.
pub static ENGINE: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "engine",
    requires: &[],
    register: |r| {
        r.section_mut::<Functions>().add("engine", own);
        r.section_mut::<crate::languages::Languages>().add(&crate::parsed::LANGUAGE);
        r.section_mut::<crate::column_types::ColumnTypes>().add(&crate::column_types::INET); // (INET: an address in 17 bytes)
        r.section_mut::<crate::column_types::ColumnTypes>().add(&crate::column_types::FILE); // (FILE: a path, a version and a content type)
        r.section_mut::<crate::file_formats::FileFormats>().add(&crate::file_formats::parquet::PARQUET); // (a table's data files: Parquet, the default)
        #[cfg(feature = "vortex")]
        r.section_mut::<crate::file_formats::FileFormats>().add(&crate::file_formats::vortex::VORTEX); // (and Vortex's, in a build with its feature)
        r.section_mut::<crate::answer::Shown>().set(crate::column_types::show_of, crate::column_types::marked, crate::casts::texts); // (a JSON or CSV answer shows it as text, an Arrow one says its type)
        r.section_mut::<crate::answer::Agent>().set(crate::set::agent_budget); // (`?format=agent`: the session's byte budget)
        let passes = r.section_mut::<crate::passes::Passes>();
        for p in [crate::collations::pass(), crate::kept::pass(), crate::dialect_stmts::pass(), crate::diff::pass(), crate::past_names::pass(), crate::view_clauses::pass(), crate::lateral::implicit_pass(), crate::grouping::pass(), crate::rules::create::toast_pass(), crate::about::pass(), crate::temp::pass(), crate::meant::pass(), crate::using::pass(), crate::sort_names::pass(), crate::headings::pass(), crate::folded::pass(), crate::dotted_keys::pass(), crate::brackets::pass(), crate::twins::pass(), crate::whole_table::pass()].into_iter().chain(crate::friendly::passes()) {
            passes.add(p);
        }
        let trees = r.section_mut::<crate::front::Trees>(); // (the core's tree passes: a made table's columns named, `pondra.diff`, inline meaning's place, the expander, two schemas' tables of one name, DuckDB's forms, a query wrapped whole keeping its order, an item beside rows with a column's name, a subquery AT (…))
        for p in [crate::collations::tree_pass(), crate::headings::tree_pass(), crate::temp::tree_pass(), crate::diff::tree_pass(), crate::about::tree_pass(), crate::expander::tree_pass(), crate::twins::tree_pass(), crate::meant::tree_pass(), crate::sort_names::tree_pass(), crate::friendly::tree_pass(), crate::using::tree_pass(), crate::beside_rows::tree_pass(), crate::past_names::tree_pass()] {
            trees.add(p);
        }
        r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "functions", columns: FUNCTION_COLUMNS, rows: crate::lists::Rows::Built(functions) });
        r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "file_formats", columns: crate::file_formats::COLUMNS, rows: crate::lists::Rows::Built(crate::file_formats::rows) }); // (a table's data files' formats: `file_format`)
        crate::node_metrics::register(r); // (the node's metrics, which /metrics and pondra.metrics walk)
        #[cfg(feature = "lake")] // (how each kind of plan node takes a change, the aggregates that add up: `rules_of_change.rs`)
        crate::rules_of_change::register(r);
        #[cfg(feature = "lake")] // (the core's background jobs, `app::KINDS`; an extension adds its own)
        crate::app::KINDS.iter().chain([&crate::monitors::KIND]).for_each(|k| r.section_mut::<crate::jobs::Kinds>().add(k));
        // (other databases' types and functions, refused by name where they are read: `friendly::spell`, `dialect_fns::call`)
        for n in crate::friendly::OTHER_TYPES.iter().chain(crate::dialect_fns::OURS) {
            r.section_mut::<crate::refusals::Refusals>().add_name(n);
        }
        #[cfg(feature = "lake")] // (the functions of the lake a session queries: `Lake::session_on`)
        {
            let sets = r.section_mut::<Functions>();
            sets.lake("files", crate::files::register); // files('…')
            sets.session("file_read", crate::files::register_read); // file_read(path): what it may read is its caller's
            sets.session("sequences", crate::seq::register); // nextval, currval, lastval, setval: `currval` and `lastval` are the connection's
            sets.session("advisory_locks", crate::advisory::register); // pg_advisory_lock and its kin: the session's
            sets.lake("secrets", crate::ext::register_secrets); // secrets()
        }
        #[cfg(feature = "lake")] // (what a lake does as it opens: `store::OpenHooks`)
        r.section_mut::<crate::store::OpenHooks>().add("branch bases", |lake| Box::pin(crate::branch::load(lake)));
        #[cfg(feature = "lake")] // (a lake's sessions, and the memory watch it tells of its caches: `store::EngineHooks`)
        {
            *r.section_mut::<crate::store::EngineHooks>() = crate::store::EngineHooks { session: Some(session), on_a_page: Some(crate::in_task::planned), roots: Some(crate::oom::roots), wake: Some(crate::oom::wake), sessions: Some(sessions) };
            *r.section_mut::<crate::log::Checks>() = crate::log::Checks { rows: Some(crate::rules::logged), routed: Some(crate::constraints::routed), lands: Some(crate::locks::lands), landed: Some(crate::locks::landed) };
        }
        #[cfg(feature = "lake")] // (what a lake keeps for the engine's modules, `lake_state.rs`: each says what its state holds, `LakeState::ABOUT`)
        {
            let states = r.section_mut::<crate::lake_state::Registered>();
            states.add_at_open::<crate::hot::Hot>(); // (caches every query reads: made as the lake opens, and charged in this order, `Lake::caches`)
            states.add_at_open::<crate::serve::Groups>();
            states.add_at_open::<crate::query::TailsCell>();
            states.add::<crate::old_rows::Kept>();
            states.add::<crate::seq::Blocks>();
            states.add::<crate::seq::Takers>();
            states.add::<crate::pages::Pages>();
            states.add::<crate::readings::Readings>();
            states.add::<crate::page_records::Unsent>();
            states.add::<crate::page_records::Counted>();
            states.add::<crate::ext::Stores>();
            states.add::<crate::ext::Tokens>();
            states.add::<crate::ext::AttachedRead>();
            states.add::<crate::table_formats::Current>(); // (the current metadata of the tables another format keeps, by file: table_formats.rs)
            states.add::<crate::outside::Round>(); // (the publishing round's turn and what it last published: outside.rs)
            states.add::<crate::spmd::Shuffles>();
            states.add::<crate::history::History>();
            states.add::<crate::monitors::Kept>();
            states.add::<crate::history::Writers>();
            states.add::<crate::query::FactsKept>();
            states.add::<crate::query::StoredViews>();
            states.add::<crate::views::Kept>();
            states.add::<crate::jobs::Runner>();
            states.add::<crate::rerun::Kept>();
            states.add::<crate::runs::Kept>();
            states.add::<crate::tasks::Kept>();
            states.add::<crate::fresh::Plans>();
            states.add::<crate::once::Buckets>();
            states.add::<crate::routines::Kept>();
            states.add::<crate::path::Said>();
            states.add::<crate::learned::Kept>();
            states.add::<crate::column_lineage::Noted>();
            states.add::<crate::users::SignIns>();
            states.add::<crate::users::Turns>();
            states.add::<crate::users::Memory>();
            states.add::<crate::users::Providers>();
            states.add::<crate::temp::Sessions>();
            states.add::<crate::follow::Reads>();
            states.add::<crate::follow::Watched>();
            states.add::<crate::tier::Rounds>();
            states.add::<crate::guard::Seen>();
            states.add::<crate::auth::Guesses>();
            states.add::<crate::app::Retention>();
            states.add::<crate::backup::Tended>();
            states.add::<crate::files::Looked>();
            states.add::<crate::host::MeasureViews>();
            states.add::<crate::ddl::Attached>();
            states.add::<crate::audit::Audit>();
            states.add::<crate::constraints::ChangeLock>();
            states.add::<crate::locks::Tables>();
            states.add::<crate::serve::PointPlans>();
            states.add::<crate::serve::PointForms>();
            states.add::<crate::kept_plans::KeptPlans>();
            states.add::<crate::serve::worked::Rests>();
            states.add::<crate::forms::Forms>();
            states.add::<crate::pg_types::Shapes>();
            states.add::<crate::serve::TailKeys>();
        }
        #[cfg(feature = "lake")] // (the engine floor's catalog records: `records`)
        for p in [crate::backup::PREFIXES, crate::branch::PREFIXES, crate::copy::PREFIXES, crate::ddl::PREFIXES, crate::file_uses::PREFIXES, crate::undrop::PREFIXES, crate::ext::PREFIXES, crate::protect::PREFIXES,
                  crate::runs::PREFIXES, crate::tasks::PREFIXES, crate::users::PREFIXES, crate::views::PREFIXES, crate::about::PREFIXES] {
            r.section_mut::<crate::records::Prefixes>().add(p);
        }
        #[cfg(feature = "lake")] // (a view's `binding`: what a rename of what it reads does, `ddl::readers_follow`)
        r.section_mut::<crate::about::Keys>().add(&crate::ddl::BINDING);
        #[cfg(feature = "lake")]
        r.section_mut::<crate::records::Rights>().add(crate::users::RIGHTS);
        #[cfg(feature = "lake")]
        r.section_mut::<crate::records::Rights>().add(crate::about::RIGHTS);
        #[cfg(feature = "lake")]
        r.section_mut::<crate::records::Rights>().add(crate::protect::RIGHTS);
        #[cfg(feature = "lake")] // (who still reads a lake's old files: `pins`)
        for p in [crate::branch::readers(), crate::tasks::readers(), crate::rerun::readers(), crate::readings::readers(), crate::shares::readers()] {
            r.section_mut::<crate::pins::Pins>().add(p);
        }
        #[cfg(feature = "lake")] // (what the catalog keeps with its entries: the folders each table uses)
        r.section_mut::<crate::store::CatalogHooks>().add(crate::ddl::folder_hook());
        #[cfg(feature = "lake")] // (who reads each object: the views and tasks that name it, `ddl::readers`)
        r.section_mut::<crate::store::CatalogHooks>().add(crate::ddl::depends_hook());
        #[cfg(feature = "lake")] // (what the log's commits call: a view's rows, derived as its sources' are packed)
        r.section_mut::<crate::log::CommitHooks>().add(crate::views::hook());
    },
};

/// `pondra.functions`' columns: a function's name, whether it is a `scalar`, `aggregate`, `window` or `table` function,
/// and the set that gives it, its `source` (`datafusion` for DataFusion's own, else its extension's: `engine`, `spark`, `postgres`…);
/// a name refused where it is called has what it says in `refused` and its SQLSTATE in `code`. `about`, `example` and `topic`
/// are its line of `function_texts.tsv`, else what its `documentation()` says (null for a refused name).
const FUNCTION_COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::Text;
    &[("name", Text), ("kind", Text), ("source", Text), ("refused", Text), ("code", Text), ("about", Text), ("example", Text), ("topic", Text)]
};

/// One row per function a session has, made as `session` makes one: DataFusion's, then each set in turn, a name the
/// set added or took over being its. A lake's own routines are `pondra.routines`'.
fn functions(r: &crate::registry::Registry) -> Vec<serde_json::Value> {
    use crate::function_texts::TEXTS;
    use std::collections::BTreeMap;
    fn names<T>(m: &std::collections::HashMap<String, Arc<T>>) -> impl Iterator<Item = (&String, usize)> {
        m.iter().map(|(n, f)| (n, Arc::as_ptr(f) as *const () as usize))
    }
    let now = |ctx: &SessionContext| {
        let s = ctx.state();
        let mut all: BTreeMap<(String, &'static str), usize> = BTreeMap::new();
        for (kind, them) in [("scalar", names(s.scalar_functions()).collect::<Vec<_>>()), ("aggregate", names(s.aggregate_functions()).collect()), ("window", names(s.window_functions()).collect())] {
            all.extend(them.into_iter().map(|(n, p)| ((n.clone(), kind), p)));
        }
        all.extend(names(s.table_functions()).map(|(n, p)| ((n.clone(), "table"), p)));
        all
    };
    let mut ctx = SessionContext::new();
    let mut set: BTreeMap<(String, &'static str), (&'static str, usize)> = now(&ctx).into_iter().map(|(k, p)| (k, ("datafusion", p))).collect();
    // Each set's functions, kept till the end. A set that builds its session again (`pg_json::planned`) lets go of the
    // ones before, and a function it then makes could take a freed one's place in memory, reading as unchanged: which
    // set got `to_timestamp` (the engine's `Zoned`, wrapped in Postgres's `Templated`) changed from run to run.
    let mut kept = vec![ctx.state()];
    for s in &r.section::<Functions>().0 {
        let Tier::Process(add) = s.tier else { continue }; // (a lake's are its sessions' only)
        ctx = add(ctx);
        kept.push(ctx.state());
        let has = now(&ctx);
        set.retain(|k, _| has.contains_key(k)); // (a set may take a name away)
        for (k, p) in has {
            if set.get(&k).is_none_or(|&(_, was)| was != p) {
                set.insert(k, (s.name, p));
            }
        }
    }
    // (what each says of itself, read once from the session every set made: its function under a name is the one the
    // last set to change it gave)
    let last = ctx.state();
    let documented = |name: &str, kind: &str| match kind {
        "scalar" => last.scalar_functions().get(name).and_then(|f| f.documentation()),
        "aggregate" => last.aggregate_functions().get(name).and_then(|f| f.documentation()),
        "window" => last.window_functions().get(name).and_then(|f| f.documentation()),
        _ => None, // (a table function has none)
    };
    let mut rows: Vec<serde_json::Value> = set.iter().map(|((name, kind), (set, _))| {
        let own = documented(name, kind).map(|d| (d.description.as_str(), d.syntax_example.as_str())).unzip();
        let (about, example) = crate::function_texts::said(name, own);
        serde_json::json!({"name": name, "kind": kind, "source": set, "refused": null, "code": null, "about": about, "example": example, "topic": TEXTS.get(name.as_str()).map(|t| t.topic)})
    }).collect();
    // (and the names Pondra writes as other functions, DuckDB's `arg_max`: they are only in the texts)
    let has: std::collections::HashSet<&str> = set.keys().map(|(name, _)| name.as_str()).collect();
    rows.extend(TEXTS.iter().filter(|(n, _)| !has.contains(*n)).map(|(n, t)| serde_json::json!({"name": n, "kind": t.kind(), "source": "names", "refused": null, "code": null, "about": t.about, "example": t.example, "topic": t.topic})));
    // (and the names refused where they are called, with what each says: none is a function, a test checks)
    let refused = r.find::<crate::refusals::Refusals>().into_iter().flat_map(|f| f.names()).filter(|n| n.kind == crate::refusals::Named::Function);
    rows.extend(refused.map(|n| serde_json::json!({"name": n.name, "kind": null, "source": n.extension, "refused": n.said(), "code": n.code, "about": null, "example": null, "topic": null})));
    rows.order_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    rows
}

fn own(mut ctx: SessionContext) -> SessionContext {
    datafusion_functions_json::register_all(&mut ctx).expect("JSON functions register"); // json_get(…), ->, ->>
    ctx.register_udf(JSON_TEXT.as_ref().clone()); // pondra_json_text(x): a union (json_get's answer) as its text
    crate::asof::register(&ctx); // (ASOF JOIN's marker)
    crate::window_exclude::register(&ctx); // (a window frame's EXCLUDE: its marker, pondra_excluding)
    crate::ranks::register(&ctx); // row_number, rank, dense_rank: bigints; ntile: an integer
    crate::diff_steps::register(&ctx); // pondra_diff_steps_counted(id): a pondra.diff_steps call's counts, counted as its plan runs
    crate::fsum::register(&ctx); // sum(DOUBLE): the same answer in any order
    crate::fvar::register(&ctx); // var, stddev (and avg, below) over DOUBLE: the same answer in any order
    crate::pairs::register(&ctx); // corr, covar_samp, regr_slope and kin: Postgres's answers for values far from 0 too
    crate::avg::register(&ctx); // avg(DECIMAL): as sum / count answers it
    crate::hll::register(&ctx); // approx_distinct, hll_accumulate, hll_combine, hll_estimate: Pondra's own, over the stable hash (before dialect_fns: duck_list_aggs copies the session's approx_distinct)
    crate::quantile_sketch::register(&ctx); // approx_percentile_cont and approx_median (over DataFusion's), approx_percentile_accumulate, approx_percentile_combine, approx_percentile_estimate: Pondra's own sketch (before dialect_fns, as hll's)
    crate::ordered_aggs::register(&ctx); // array_agg: a DISTINCT one in the order it asks for
    crate::string_agg::register(&ctx); // string_agg: one group's string held to a share of the query memory
    crate::sql_order::register(&ctx); // max and min whose order is SQL's (a NaN in a group), pondra_order_key(x): what a query compares and sorts by
    pondra_base::any_of::functions().into_iter().for_each(|f| ctx.register_udf(f)); // pondra_any(x, list, op), pondra_all: x op ANY(list) and x op ALL(list)
    ctx.register_udf(crate::duck_lists::made()); // [a, b, c] (before quoted, which reads its texts)
    crate::quoted::register(&ctx); // coalesce, nullif, greatest and least: a quoted text among their values read as their type
    crate::casts::register(&ctx); // pondra_whole(x): what a cast to an integer rounds by
    ctx.register_udf(crate::pg_regex::substring()); // pondra_substring(x, p): substring(x FROM p), planned in Substrings below
    crate::column_sql::register(&ctx); // pondra_inet(x), pondra_inet_text(x), pondra_file(x), …: casts to a column type and from it
    crate::dialect_fns::register(&ctx); // safe_divide(a, b): BigQuery's, typed by its arguments
    crate::finish::register(&ctx); // pondra_moments(x): what a view kept for a variance (made before format 7)
    crate::fvar::register_parts(&ctx); // pondra_mean_parts(x), pondra_var_parts(x): what a view keeps for an average and a variance
    crate::optimize::register_zoned(&ctx); // to_timestamp(column): in the zone its type says
    pondra_base::moment::register(&ctx); // now() and clock_timestamp(), in microseconds
    crate::zones::register(&ctx); // pondra_at_time_zone(x, z): AT TIME ZONE and timezone(z, x), as Postgres answers
    // `pg_bytea` gives Postgres's bytea functions, `byte_length` among them (DataFusion's other byte functions, sha256
    // and md5, take BINARY as they are); substr is below.
    ctx.register_udf(substr().as_ref().clone());
    #[cfg(feature = "lake")]
    crate::panics::test_function(&ctx); // pondra_panic(), for the tests only
    ctx
}

/// `pondra_json_text(x)`: a union (what `json_get` answers: a number, a string, a list…) as the text
/// of its value, which `->>` gives too. JSON, CSV, Parquet and the Postgres port can't write a union.
pub static JSON_TEXT: std::sync::LazyLock<Arc<ScalarUDF>> = std::sync::LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(JsonText(Signature::any(1, Volatility::Immutable)))));

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonText(Signature);

impl ScalarUDFImpl for JsonText {
    fn name(&self) -> &str { "pondra_json_text" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> { Ok(DataType::Utf8) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::error::Result<ColumnarValue> {
        use datafusion::arrow::array::Array;
        let array = args.args[0].to_array(args.number_rows)?;
        let Some(union) = array.as_any().downcast_ref::<UnionArray>() else {
            return Err(datafusion::error::DataFusionError::Execution("pondra_json_text takes a union".into()));
        };
        Ok(ColumnarValue::Array(Arc::new(union_text(union)?)))
    }
}

/// One union column's text: each row's value in the child its type id selects, NULL where that
/// value is NULL or the child is of type Null. Sparse and dense unions alike (`value_offset`).
fn union_text(u: &UnionArray) -> datafusion::arrow::error::Result<StringArray> {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
    use std::collections::{hash_map::Entry, HashMap};
    let options = FormatOptions::default();
    let mut formats: HashMap<i8, ArrayFormatter<'_>> = HashMap::new(); // (one per child, made when first asked)
    let mut out: Vec<Option<String>> = Vec::with_capacity(u.len());
    for i in 0..u.len() {
        let id = u.type_id(i);
        let child = u.child(id);
        let at = u.value_offset(i);
        if child.data_type() == &DataType::Null || child.is_null(at) {
            out.push(None);
            continue;
        }
        let format = match formats.entry(id) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(v) => v.insert(ArrayFormatter::try_new(child.as_ref(), &options)?),
        };
        out.push(Some(format.value(at).to_string()));
    }
    Ok(StringArray::from(out))
}

/// `NULL || NULL`, both sides of no type (a NULL, a CASE of NULLs): NULL text, as Postgres reads `unknown || unknown`,
/// where DataFusion found no string type for the two and refused the query. DuckDB answers NULL too. A NULL beside text or
/// a list keeps the planning it has. And `||` of two values neither of which is text, a list or bytes (`TRUE || FALSE`,
/// `1 || 2`, `DATE '2024-01-01' || 7`): both sides' text joined, as DuckDB answers ('truefalse', '12'), where Postgres and
/// DataFusion refused it.
#[derive(Debug)]
struct NullConcat;

impl ExprPlanner for NullConcat {
    fn plan_binary_op(&self, mut e: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        // (Postgres's and DuckDB's `^@`, starts with: DataFusion's `starts_with`, which its SQL has no operator for)
        if matches!(e.op, BinaryOperator::PGStartsWith) {
            return Ok(PlannerResult::Planned(datafusion::functions::string::expr_fn::starts_with(e.left, e.right)));
        }
        let null = |x: &Expr| x.get_type(schema).is_ok_and(|t| t == DataType::Null);
        let scalar = |x: &Expr| {
            x.get_type(schema).is_ok_and(|t| {
                t == DataType::Null || t.is_numeric() || matches!(t, DataType::Boolean | DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(..))
            })
        };
        if matches!(e.op, BinaryOperator::StringConcat) && null(&e.left) && null(&e.right) {
            e.left = datafusion::logical_expr::cast(e.left, DataType::Utf8);
        } else if matches!(e.op, BinaryOperator::StringConcat) && scalar(&e.left) && scalar(&e.right) {
            e.left = datafusion::logical_expr::cast(e.left, DataType::Utf8);
            e.right = datafusion::logical_expr::cast(e.right, DataType::Utf8);
        }
        Ok(PlannerResult::Original(e))
    }
}

/// `substr` and `SUBSTRING(… FROM … FOR …)`, and `POSITION(… IN …)`, for bytes and text: planned here, ahead of
/// DataFusion's own planner, which knows only the text ones.
fn substrings() -> Arc<dyn ExprPlanner> {
    Arc::new(Substrings)
}

#[derive(Debug)]
struct Substrings;

impl ExprPlanner for Substrings {
    // (Postgres reads `substring(x FROM p)` with a text p as a regular expression: its first group's match, else the whole
    // match, NULL where none, whatever p looks like: `substring('foo2bar' FROM '2')` is '2'. DuckDB reads a text p that is
    // a whole number as a position, so this is not DuckDB's answer. A `substr`'s quoted place is a number by now: `quoted_numbers::positions`)
    fn plan_substring(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        if let [x, pattern] = args.as_slice() {
            if crate::pg_regex::text_of(pattern).is_some() {
                return Ok(PlannerResult::Planned(crate::pg_regex::substring().call(vec![x.clone(), pattern.clone()])));
            }
        }
        Ok(PlannerResult::Planned(substr().call(args)))
    }
    // (DataFusion passes `(string, substring)`, which is strpos's order)
    fn plan_position(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(PlannerResult::Planned(crate::pg_bytea::strpos().call(args)))
    }

    /// A STRUCT column's field by a dot, `addr.city`, in other letters than its own: as `(addr).City` is (`plan_field_access`).
    fn plan_compound_identifier(&self, field: &Field, qualifier: Option<&datafusion::common::TableReference>, names: &[String]) -> Result<PlannerResult<Vec<Expr>>> {
        Ok(match crate::duck_structs::spelled(field.data_type(), names) {
            Some(path) => PlannerResult::Planned(path.iter().fold(Expr::Column(datafusion::common::Column::from((qualifier, field))), |e, name| datafusion::functions::core::expr_fn::get_field(e, name.as_str()))),
            None => PlannerResult::Original(vec![]),
        })
    }

    /// DuckDB's `'hello'[1]` and `'hello'[2:3]`: a string's characters by place, as a list's are, from 1 (from the end
    /// where negative), both ends in; a JSON column's subscripts are `pg_json`'s, a list's and a map's DataFusion's, but for
    /// those `duck_lists::subscript` and `duck_structs::subscript` take.
    fn plan_field_access(&self, e: RawFieldAccessExpr, schema: &DFSchema) -> Result<PlannerResult<RawFieldAccessExpr>> {
        use datafusion::functions::unicode::expr_fn::character_length;
        use datafusion::logical_expr::{lit, when, GetFieldAccess};
        // (a cast to `T[]` keeps the depth of what it casts, so `(ARRAY[[…]]::text[])[1][2]` subscripts the list first)
        let e = RawFieldAccessExpr { expr: crate::casts::as_deep(e.expr, schema)?.data, field_access: e.field_access };
        let field = e.expr.to_field(schema).map(|(_, f)| f);
        match field.as_ref().map(|f| f.data_type()) {
            Ok(DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) => return Ok(crate::duck_lists::subscript(e)),
            Ok(DataType::Map(entries, _)) => return Ok(crate::duck_structs::subscript(e, entries, schema)),
            Ok(DataType::Struct(fields)) => return Ok(PlannerResult::Original(crate::duck_structs::in_any_letters(e, fields))),
            _ => {}
        }
        let text = field.is_ok_and(|f| {
            matches!(f.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
                && !f.metadata().get(crate::column_types::MARK).is_some_and(|m| matches!(m.as_str(), "json" | "jsonb"))
        });
        let (s, access) = (e.expr, e.field_access);
        if !text || matches!(access, GetFieldAccess::NamedStructField { .. }) {
            return Ok(PlannerResult::Original(RawFieldAccessExpr { expr: s, field_access: access }));
        }
        let place = |k: Expr| when(k.clone().lt(lit(0)), character_length(s.clone()) + k.clone() + lit(1)).otherwise(k);
        let (from, to) = match access {
            GetFieldAccess::ListIndex { key } => (place(*key.clone()), place(*key)),
            // (a step is a list's: DuckDB refuses it on a string too)
            GetFieldAccess::ListRange { stride, .. } if *stride != lit(1i64) => {
                return Err(crate::codes::for_datafusion(crate::codes::coded("0A000", "a string's slice takes no step, as in DuckDB: slice its characters, string_to_array(s, NULL)[from:to:step], and join them with array_to_string(…, '')")))
            }
            GetFieldAccess::ListRange { start, stop, .. } => (place(*start), place(*stop)),
            GetFieldAccess::NamedStructField { .. } => unreachable!(),
        };
        let (from, to) = (from?, to?);
        // (a NULL end is a NULL, as DuckDB's: greatest() would pass over it)
        let null = from.clone().is_null().or(to.clone().is_null());
        let from_one = datafusion::functions::core::expr_fn::greatest(vec![from, lit(1)]);
        let count = datafusion::functions::core::expr_fn::greatest(vec![to - from_one.clone() + lit(1), lit(0)]);
        Ok(PlannerResult::Planned(when(null, lit(datafusion::common::ScalarValue::Null)).otherwise(substr().call(vec![s, from_one, count]))?))
    }
}

fn substr() -> Arc<ScalarUDF> {
    static SUBSTR: std::sync::LazyLock<Arc<ScalarUDF>> = std::sync::LazyLock::new(|| {
        let signature = Signature::user_defined(Volatility::Immutable).with_parameter_names(vec!["str", "start_pos", "length"]).expect("names"); // (DataFusion's: `substr(str => …, start_pos => …)`)
        Arc::new(ScalarUDF::new_from_impl(Substr { text: datafusion::functions::unicode::substr(), signature }))
    });
    SUBSTR.clone()
}

/// `substr(bytes, from [, count])` on BINARY, 1-based like the text one; text goes to DataFusion's.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Substr {
    text: Arc<ScalarUDF>,
    signature: Signature,
}

/// A join's conditions, each column of the left side equal to the right's beside it, by their names as they are stored. (`col` and
/// `DataFrame::join` read a name as SQL does, `Id` as id: a table's own column goes by `ident`.)
#[cfg(feature = "lake")]
pub(crate) fn alike(columns: impl Iterator<Item = (String, String)>) -> Vec<datafusion::prelude::Expr> {
    columns.map(|(l, r)| datafusion::prelude::ident(l).eq(datafusion::prelude::ident(r))).collect()
}

pub(crate) fn bytes(t: &DataType) -> bool {
    matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_))
}

impl ScalarUDFImpl for Substr {
    fn name(&self) -> &str {
        "substr"
    }
    fn aliases(&self) -> &[String] {
        self.text.aliases()
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [b, rest @ ..] if bytes(b) && (1..=2).contains(&rest.len()) => Ok([DataType::Binary].into_iter().chain(rest.iter().map(|_| DataType::Int64)).collect()),
            _ => {
                let fields: Vec<_> = types.iter().map(|t| Arc::new(Field::new("a", t.clone(), true))).collect();
                Ok(datafusion::logical_expr::type_coercion::functions::fields_with_udf(&fields, self.text.as_ref())?.iter().map(|f| f.data_type().clone()).collect())
            }
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        if types.first().is_some_and(bytes) { Ok(DataType::Binary) } else { self.text.return_type(types) }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !args.args.first().is_some_and(|a| bytes(&a.data_type())) {
            return self.text.invoke_with_args(args);
        }
        let n = args.number_rows;
        let arrays: Vec<ArrayRef> = args.args.iter().map(|a| a.to_array(n)).collect::<Result<_>>()?;
        let (b, from) = (arrays[0].as_binary::<i32>(), arrays[1].as_primitive::<datafusion::arrow::datatypes::Int64Type>());
        let count = arrays.get(2).map(|c| c.as_primitive::<datafusion::arrow::datatypes::Int64Type>());
        let mut out = BinaryBuilder::new();
        for i in 0..n {
            if b.is_null(i) || from.is_null(i) || count.is_some_and(|c| c.is_null(i)) {
                out.append_null();
                continue;
            }
            let (v, start) = (b.value(i), from.value(i));
            // As SQL's: characters before position 1 count against the length.
            let end = match count {
                Some(c) if c.value(i) < 0 => return Err(crate::pg_json_make::refuse("22011", "negative substring length not allowed")),
                Some(c) => start.saturating_add(c.value(i)),
                None => i64::MAX,
            };
            let (lo, hi) = (start.max(1) - 1, (end - 1).clamp(0, v.len() as i64));
            out.append_value(if lo < hi { &v[lo as usize..hi as usize] } else { &[][..] });
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// A query's union columns planned as their text: every door plans through `sql`, so its schema,
/// its rows and a table made of it all say Utf8. A query with no union column is returned as it is.
fn text_unions(df: datafusion::dataframe::DataFrame) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
    if !df.schema().fields().iter().any(|f| matches!(f.data_type(), DataType::Union(..))) {
        return Ok(df);
    }
    let exprs: Vec<Expr> = df
        .schema()
        .iter()
        .map(|(qualifier, f)| {
            let column = Expr::Column(datafusion::common::Column::from((qualifier, f)));
            match f.data_type() {
                DataType::Union(..) => crate::engine::JSON_TEXT.call(vec![column]).alias_qualified(qualifier.cloned(), f.name()), // (a join's two of one name stay two)
                _ => column,
            }
        })
        .collect();
    df.select(exprs)
}

/// What SQL from users may do on a node: queries only. No `COPY … TO` files, no `CREATE EXTERNAL
/// TABLE` over the node's disk, no session DDL; writes go through `write.rs`, `SET` through pg.rs.
pub fn read_only() -> datafusion::execution::context::SQLOptions {
    datafusion::execution::context::SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false)
}

/// A user's query planned (`read_only`), with a higher-order function's `x -> …` as a lambda
/// (`friendly::lambdas`: the generic dialect's text keeps it as JSON's arrow, so it is planned from
/// the tree). A session's language reads its own text before it gets here (Spark's `"a"` is a string by then).
/// Pondra's own queries go through here; a statement's own query goes through `sql_from`, which also notes the columns it names.
pub async fn sql(ctx: &SessionContext, sql: &str) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    planned_sql(ctx, sql, None, &[], true, statement_state(ctx)).await
}

/// A statement's own query, planned as `sql` plans it: a read's (the front's, phase 6, step 8, or a share of a read spread
/// over the nodes) or a write's source query (an INSERT's rows, a MERGE's source, a CREATE TABLE … AS's query, a staged
/// INSERT's), from `tree`, the front's parse of `sql`, where it made one (`planned_from`), its placeholders bound to
/// `params` (`bound`). The one place the columns it names are noted for the statement's history (`history::named_columns`,
/// as SQL named them, before the planner's rules moved any: 12-11 audit L9), so a new write path that plans its query here
/// notes them too.
pub async fn sql_from(ctx: &SessionContext, sql: &str, tree: Option<&crate::context::Parsed>, params: &Params) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    planned_sql(ctx, sql, tree, params, true, own_state(ctx, params)).await.map(noted)
}

/// An INSERT's rows as first planned: `sql_from`, but a VALUES of two types in one column is left refused
/// (`untyped::mixed`), since its table's columns say what its texts are, not the other rows (`write::planned`).
pub async fn rows_from(ctx: &SessionContext, sql: &str) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    planned_sql(ctx, sql, None, &[], false, own_state(ctx, &[])).await.map(noted)
}

/// `df`, the columns it names noted for the statement's history.
fn noted(df: datafusion::dataframe::DataFrame) -> datafusion::dataframe::DataFrame {
    #[cfg(feature = "lake")]
    crate::history::named_columns(df.logical_plan());
    df
}

/// `sql`, `sql_from` and `rows_from`'s plan, in `state` (`again`: `planned_in`).
async fn planned_sql(ctx: &SessionContext, sql: &str, tree: Option<&crate::context::Parsed>, params: &Params, again: bool, state: datafusion::execution::SessionState) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    let (plan, state) = planned_on(state, sql, tree, again).await?;
    let plan = crate::bound::bound(plan, params)?;
    #[cfg(feature = "lake")]
    let plan = crate::linked::paged(ctx, plan)?;
    read_only().verify_plan(&plan)?;
    run_planned(ctx, plan, state).await
}

/// A statement's typed parameters (phase 6, step 8): each placeholder's value by its name without the `$` (`$1`'s is "1").
/// (`bound` puts them into its plan.)
pub type Params = [(String, datafusion::scalar::ScalarValue)];

/// A user's statement planned as `sql` plans it, refused unless `may` allows its plan. `may` runs before
/// anything does: a `CREATE TABLE … AS` runs as it is planned.
pub async fn sql_checked(ctx: &SessionContext, sql: &str, may: impl Fn(&LogicalPlan) -> anyhow::Result<()>) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    let (plan, state) = planned_with(ctx, sql, None, true).await?;
    may(&plan)?;
    run_planned(ctx, plan, state).await
}

/// A user's statement planned, and nothing run: `run` runs the plan. A caller that must judge the plan first, or hold a
/// lock across the run, takes the two apart. Planning makes no change; a DDL statement takes effect when it runs.
pub async fn planned(ctx: &SessionContext, sql: &str) -> anyhow::Result<LogicalPlan> { planned_from(ctx, sql, None).await }

/// `planned`, from `tree` when the caller has the statement's parse (a door's query: `App::query_front`,
/// `query::session_parsed`), handed down as a value rather than found again by its text in the statement's context
/// (`parsed::already`, which a caller with none still goes by); its lambdas are read from it too (`friendly::lambdas`).
/// `tree` is `sql`'s parse: the one-parse check holds it to DataFusion's parse of `sql` (`checked`).
pub(crate) async fn planned_from(ctx: &SessionContext, sql: &str, tree: Option<&crate::context::Parsed>) -> anyhow::Result<LogicalPlan> {
    Ok(planned_with(ctx, sql, tree, true).await?.0)
}

/// When a statement began, in the settings of a session that runs a part of it: another node's, whose own start is later.
/// Every part's `now()` is this one, as one node's is: each member's own gave an INSERT … SELECT now() a time per node, a
/// `WHERE day = current_date` at midnight two days' halves, and a stand-in's rows other partitions than the first try's.
pub struct Began(pub chrono::DateTime<chrono::Utc>);

/// A copy of `ctx`'s state to plan a statement with: its `now()` is this moment, or the statement's start where the session
/// says one (`Began`).
pub(crate) fn state_of(ctx: &SessionContext) -> datafusion::execution::SessionState {
    let mut state = ctx.state();
    if let Some(at) = state.config().get_extension::<Began>() {
        state.execution_props_mut().query_execution_start_time = Some(at.0);
    }
    state
}

/// The state a statement of `ctx`'s is planned and run in: the copy of its session's that `state_of` takes.
pub(crate) fn statement_state(ctx: &SessionContext) -> datafusion::execution::SessionState {
    #[allow(unused_mut)] // (a page carries no span)
    let mut state = state_of(ctx);
    #[cfg(feature = "lake")]
    crate::telemetry::carry(&mut state); // (the statement's open span, if it has one, for the plan's tasks: a model call's child span)
    state
}

/// `statement_state` for a statement's own query, which runs as it is planned: a large plan may be cut in parts (`with_parts`), but
/// for one with parameters, which are put into it once it is planned.
fn own_state(ctx: &SessionContext, params: &Params) -> datafusion::execution::SessionState {
    let mut state = statement_state(ctx);
    if params.is_empty() {
        state.config_mut().set_extension(Arc::new(crate::with_parts::Runs));
    }
    state
}

/// A query's plan as SQL gives it, its parameters not in it yet, with the state it was planned in (`kept_plans`).
#[cfg(feature = "lake")]
pub(crate) async fn unbound(ctx: &SessionContext, sql: &str, tree: Option<&crate::context::Parsed>) -> anyhow::Result<(LogicalPlan, datafusion::execution::SessionState)> {
    let (plan, state) = planned_with(ctx, sql, tree, true).await?;
    read_only().verify_plan(&plan)?;
    Ok((plan, state))
}

/// `planned_from`'s plan with the state it was planned with: the one copy of the session's state this statement takes
/// (a clone of all of it, about 0.3M instructions with its drop), so `run_planned` runs a query on it rather than copy
/// it again. The copy is taken here, so a query's `now()` is the statement's start.
async fn planned_with(ctx: &SessionContext, sql: &str, tree: Option<&crate::context::Parsed>, again: bool) -> anyhow::Result<(LogicalPlan, datafusion::execution::SessionState)> {
    planned_on(statement_state(ctx), sql, tree, again).await
}

/// `planned_with`, in the copy of the session's state it is given.
async fn planned_on(mut state: datafusion::execution::SessionState, sql: &str, tree: Option<&crate::context::Parsed>, again: bool) -> anyhow::Result<(LogicalPlan, datafusion::execution::SessionState)> {
    crate::untyped::listen(&mut state, [sql])?; // (a FROM's function's arguments, read as a statement's own expressions are)
    Ok((planned_in(&state, sql, tree, again).await?, state))
}

/// A view's query planned as `sql` plans it, in `state`: a copy of its session's state taken once for every view a session
/// registers (`query::register_views`, which has it `listen` for their FROMs' functions), where `sql` made two for each, one
/// of them a frame's.
pub async fn view_plan(state: &datafusion::execution::SessionState, sql: &str) -> anyhow::Result<LogicalPlan> {
    let plan = planned_in(state, sql, None, true).await?;
    read_only().verify_plan(&plan)?;
    Ok(match plan.schema().fields().iter().any(|f| matches!(f.data_type(), DataType::Union(..))) {
        true => text_unions(datafusion::dataframe::DataFrame::new(state.clone(), plan))?.into_unoptimized_plan(), // (rare: as `run` gives it)
        false => plan,
    })
}

/// The plan of `sql`, which asks a FROM item's columns for `whole_rows`: a name in it is no row (`whole_rows` asks once more, when
/// it has written it).
pub(crate) fn probed<'a>(state: &'a datafusion::execution::SessionState, sql: &'a str) -> futures::future::BoxFuture<'a, anyhow::Result<LogicalPlan>> {
    Box::pin(planned_as(state, sql, None, true, false))
}

/// `planned_with`'s plan, in `state`. `again`: a VALUES refused for the two types of a column is read once more, its bare
/// texts of the type its other rows have (`untyped::values`).
async fn planned_in(state: &datafusion::execution::SessionState, sql: &str, tree: Option<&crate::context::Parsed>, again: bool) -> anyhow::Result<LogicalPlan> {
    planned_as(state, sql, tree, again, true).await
}

/// The plan of `stmt`, `refused` for a name that no column has, with the FROM items of such a name written as their rows
/// (`whole_rows`). What is written may be refused for what a query's other readings mend (a VALUES of two types, two columns of one
/// name); the first refusal is the one given.
async fn as_rows(state: &datafusion::execution::SessionState, sql: &str, mut stmt: datafusion::sql::parser::Statement, refused: datafusion::error::DataFusionError) -> datafusion::error::Result<LogicalPlan> {
    if !crate::whole_rows::written(state, &mut stmt, &refused.to_string()).await {
        return Err(refused);
    }
    match crate::whole_groups::planned(state, sql, stmt.clone()).await {
        Err(e) if !crate::whole_groups::refused(&e) => probed(state, &stmt.to_string()).await.map_err(|_| refused),
        planned => planned, // (or the refusal that says what to write)
    }
}

/// `planned_in`, where a name may be a FROM item's row (`rows`), or is none.
async fn planned_as(state: &datafusion::execution::SessionState, sql: &str, tree: Option<&crate::context::Parsed>, again: bool, rows: bool) -> anyhow::Result<LogicalPlan> {
    // (a MATCH_RECOGNIZE's measure named like an input's column: DataFusion's duplicate field, said as the refusal: `Rewords`)
    // (and a query the front's looks parsed, planned from that parse, when the session parses as they did: `parsed_query`)
    let as_looks = parses_as_looks(state);
    let read = || match crate::friendly::lambdas(sql, tree) {
        Some(stmt) => (Some(stmt), false),
        None => match as_looks.then(|| parsed_query(tree.cloned().or_else(|| crate::parsed::already(sql)))).flatten() {
            Some(stmt) => (Some(stmt), true),
            None => (None, false),
        },
    };
    let (stmt, kept) = read();
    if let (Some(stmt), true) = (&stmt, kept && crate::parsed::checked()) {
        datafusions_parse(state, sql, stmt)?;
    }
    // (the parse in hand, or DataFusion's; a window over all its rows as its aggregate says it)
    let whole = |stmt: Option<datafusion::sql::parser::Statement>| -> anyhow::Result<Result<datafusion::sql::parser::Statement>> {
        let mut stmt = stmt.map_or_else(|| statement_of(state, sql), Ok);
        if let (Ok(stmt), true) = (&mut stmt, crate::whole_windows::wanted(sql)) {
            crate::whole_windows::made(stmt)?;
        }
        if let (Ok(stmt), true) = (&mut stmt, crate::short_lists::wanted(sql)) {
            crate::short_lists::made(stmt);
        }
        if let (Ok(Some(stmt)), true) = (stmt.as_mut().map(crate::untyped::tree), crate::star_names::of_a_table(sql)) {
            crate::star_names::in_full(stmt, (&state.config_options().catalog.default_catalog, &|table| crate::temp::schema_naming(state, table)))?;
        }
        if let (Ok(Some(stmt)), true) = (stmt.as_mut().map(crate::untyped::tree), crate::dropped_clauses::wanted(sql) && !crate::rights::Scope::of_session(state.config()).is_upkeep()) {
            crate::dropped_clauses::refused(sql, stmt, state)?; // (not a kept view's upkeep: `Scope::upkeep`)
        }
        if let (Ok(stmt), true) = (&mut stmt, crate::quoted_numbers::may_quote_position(sql)) {
            crate::quoted_numbers::positions(stmt)?;
        }
        if let (Ok(stmt), true) = (&mut stmt, crate::whole_groups::wanted(sql)) {
            crate::whole_groups::by_items(stmt)?;
        }
        Ok(stmt)
    };
    let stmt = whole(stmt)?;
    // (the user's totals inside a subquery, asked before the statement is planned: `outer_totals`)
    let asked = stmt.as_ref().ok().filter(|_| crate::outer_totals::wanted(sql)).and_then(|s| {
        crate::outer_totals::asked(s, &|name: &str| state.aggregate_functions().get(name).map(|f| f.name().to_string()))
    });
    let plan_of = |stmt| crate::whole_groups::planned(state, sql, stmt);
    // (of two refusals the first is the one given, but where the second says what to write)
    let given = |refused, e| if crate::whole_groups::refused(&e) { e } else { refused };
    // (a column beside a GROUP BY that a table's key tells: planned with each table's key told)
    let with_keys = |stmt| {
        let mut told = state.clone();
        async move {
            told.register_relation_planner(Arc::new(crate::true_keys::Keyed::of(sql)))?;
            crate::whole_groups::planned(&told, sql, stmt).await
        }
    };
    let planned = match stmt {
        Ok(stmt) => plan_of(stmt).await,
        Err(e) => Err(e),
    };
    let planned = match planned {
        // (only once it is refused, so a VALUES whose rows agree costs nothing for it)
        Err(refused) if again && crate::untyped::mixed(&refused.to_string()) => match whole(read().0)? {
            Ok(stmt) => match Box::pin(crate::untyped::values(state, sql, stmt, refused)).await {
                Err(refused) if rows && crate::whole_rows::refused(&refused.to_string()) => Box::pin(as_rows(state, sql, whole(read().0)??, refused)).await,
                planned => planned,
            },
            Err(_) => Err(refused), // (it parsed before)
        },
        // (a name the planner reads as a column, which a FROM item of that name is as a row: Postgres's, `whole_rows`)
        Err(refused) if rows && crate::whole_rows::refused(&refused.to_string()) => Box::pin(as_rows(state, sql, whole(read().0)??, refused)).await,
        // (two columns of one name, one given with no AS: both answered, as Postgres does, their names apart in the plan)
        Err(refused) if crate::friendly::alike(&refused.to_string()) => {
            let mut stmt = whole(read().0)??;
            let mut planned = match crate::untyped::tree(&mut stmt).map(crate::friendly::named_apart).transpose()? {
                Some(true) => plan_of(stmt.clone()).await,
                _ => Err(refused),
            };
            // (or an item and a column a `*` gives, one name a refusal: `star_names`)
            while let Err(refused) = &planned {
                match crate::untyped::tree(&mut stmt).map(|s| crate::star_names::apart(s, refused)).transpose()? {
                    Some(true) => planned = plan_of(stmt.clone()).await,
                    _ => break,
                }
            }
            planned
        }
        // (a key that a GROUP BY names twice, inside another query: named once)
        Err(refused) if crate::whole_groups::names_twice(&refused.to_string()) => {
            let mut stmt = whole(read().0)??;
            match crate::whole_groups::once(&mut stmt) {
                true => plan_of(stmt).await,
                false => Err(crate::codes::refused("0A000", "GROUP BY names one key twice: name it once")),
            }
        }
        Err(refused) if crate::true_keys::ungrouped(&refused.to_string()) => with_keys(whole(read().0)??).await.map_err(|e| given(refused, e)),
        // (a quoted number where a number belongs, `round(x, '2')`: written as a number, and planned once more: `quoted_numbers`)
        Err(refused) if crate::quoted_numbers::wanted(sql) => {
            let mut stmt = whole(read().0)??;
            match crate::quoted_numbers::written(&mut stmt) {
                true => {
                    // (a rewrite that gives two columns one name, `abs('2'), abs(2)` written `abs(2), abs(2)`, names them apart as
                    // the alike case above does)
                    crate::untyped::tree(&mut stmt).map(crate::friendly::named_apart).transpose()?;
                    let planned = match plan_of(stmt.clone()).await {
                        Err(e) if crate::true_keys::ungrouped(&e.to_string()) => with_keys(stmt).await,
                        planned => planned,
                    };
                    planned.map_err(|e| given(refused, e))
                }
                false => Err(refused),
            }
        }
        planned => planned,
    };
    // (a recursive query whose steps give more than its first term's types hold: planned with those that do, `recursive_types`)
    let planned = match planned {
        Ok(plan) if crate::recursive_types::wanted(sql) && crate::recursive_types::needed(state, &plan) => match Box::pin(crate::recursive_types::typed(state, whole(read().0)??)).await {
            // (planned as a text of its own, by every reading above: a term with two columns of one name is another query's inside it)
            Ok(Some(stmt)) => Box::pin(planned_as(state, &stmt.to_string(), None, again, rows)).await.or_else(|_| Ok(plan)),
            _ => Ok(plan), // (one that no type holds is refused as it runs, in the words it had)
        },
        planned => planned,
    };
    let plan = planned.map_err(|e| {
        // (an unknown function's hint, Pondra's: `dialect_fns::hinted`)
        let names = state.scalar_functions().keys().chain(state.aggregate_functions().keys()).chain(state.window_functions().keys());
        let e = crate::query::said(state, crate::dialect_fns::hinted(e, names.map(String::as_str)));
        let rewords = crate::registry::get().find::<Rewords>().map_or(&[][..], |r| &r.0[..]);
        rewords.iter().find_map(|r| r(&e, sql)).unwrap_or_else(|| anyhow::Error::new(e))
    })?;
    if let Some(asked) = &asked {
        asked.checked(&plan)?;
    }
    // (a WITH query named more than once, held once for its uses: before the order is kept, which reads the plan's `Once`s)
    let plan = match crate::named_once::wanted(sql) {
        true => crate::named_once::marked(plan)?,
        false => plan,
    };
    // (and one of a plan too large to give each use a copy of, planned apart: `with_parts`)
    let plan = match state.config().get_extension::<crate::with_parts::Runs>() {
        Some(_) => crate::with_parts::parted(plan, state)?,
        None => plan,
    };
    let plan = crate::kept_order::kept(plan)?;
    // (read before the optimizer folds `now()` into the moment it planned at; and only for a run whose answer may be kept:
    // a write's or a transaction's plan isn't walked)
    if crate::query::recording() {
        let moving = moving_in(&plan);
        if !moving.is_empty() {
            crate::query::moving(moving);
        }
    }
    Ok(plan)
}

/// The functions `plan` calls whose answers move with nothing in the lake changing: a Volatile one (`random()`, `pg_sleep`,
/// `uuidv7()`), or the clock's (`now()`, `current_date`, `current_time`: DataFusion's Stable functions, which the optimizer
/// folds into the moment it plans at)? Its subqueries' plans too. A Stable function of the catalog's (pg_catalog's
/// `format_type`, the privilege checks) answers alike while the catalog does, which a kept answer's version says. One rule
/// from the plan for the results cache (`App::remembered`), where the text's words missed a spelling the dialect rewrites
/// (`statement_timestamp()` is planned as `now()`; 12-20 audit M2). By name: a user's Python function is planned as
/// Volatile whatever it says, and its own word is its routine's (`App::remembered`).
pub(crate) fn moving_in(plan: &LogicalPlan) -> std::collections::BTreeSet<String> {
    use datafusion::functions::datetime::{current_date::CurrentDateFunc, current_time::CurrentTimeFunc};
    let moving = |f: &ScalarUDF| {
        let inner = f.inner();
        f.signature().volatility == Volatility::Volatile || pondra_base::moment::is_now(f) || inner.is::<CurrentDateFunc>() || inner.is::<CurrentTimeFunc>()
    };
    let mut names = std::collections::BTreeSet::new();
    crate::optimize::every_expr(plan, &mut |e| if let Expr::ScalarFunction(f) = e {
        if moving(&f.func) {
            names.insert(f.func.name().to_string());
        }
    });
    names
}

/// Where DataFusion's planner says `e` stood in the text it planned: the line and column (both from 1, the column in
/// characters) where its `Diagnostic`'s span starts, as `codes::position` takes them. The planner says it for an unknown
/// table, an unknown column (`collect_spans`, `optimize::config`), an ambiguous one and an unknown function. None where it
/// says nowhere. The text is the one the planner was handed, the front's after its text passes: a door maps the spot to
/// its user's text only where the two are the same (E1, l6/e1-plan.md).
pub fn spot(e: &anyhow::Error) -> Option<(u64, u64)> {
    let said = e.chain().find_map(|c| c.downcast_ref::<datafusion::error::DataFusionError>())?.diagnostic()?;
    said.span.map(|s| (s.start.line, s.start.column)).filter(|&(line, column)| line > 0 && column > 0)
}

/// `sql` as `state`'s parser reads it, held as each parse of the front's is (`balanced`), for a text whose parse nothing
/// handed on: an EXPLAIN, one the front keeps no parse of. A tree too deep to plan is refused here.
pub(crate) fn statement_of(state: &datafusion::execution::SessionState, sql: &str) -> Result<datafusion::sql::parser::Statement> {
    let mut stmt = state.sql_to_statement(sql, &state.config().options().sql_parser.dialect)?;
    crate::balanced::settle_theirs(&mut stmt)?;
    Ok(stmt)
}

/// `kept`, the front's parse of `sql`, is the statement DataFusion parses `sql` to with the session's settings: an error
/// that names the text and both statements when it isn't (`parsed_query` would then be taking a text it must not). The
/// statements are compared, not their plans: DataFusion's planner gives one statement plans that differ run to run where
/// no answer does (the columns an ORDER BY adds below its projection come out of a hash set, in either order).
fn datafusions_parse(state: &datafusion::execution::SessionState, sql: &str, kept: &datafusion::sql::parser::Statement) -> anyhow::Result<()> {
    let mut theirs = state.sql_to_statement(sql, &state.config().options().sql_parser.dialect);
    if let Ok(datafusion::sql::parser::Statement::Statement(s)) = &mut theirs {
        crate::parsed::settle(std::slice::from_mut(s.as_mut()))?; // (as the front's parse has it)
    }
    anyhow::ensure!(theirs.as_ref().is_ok_and(|t| t == kept), "one parse: the front's parse of the text is not DataFusion's, for {sql}\nthe front's: {kept}\nDataFusion's: {theirs:?}");
    Ok(())
}

/// The depth the front's looks parse to: sqlparser's own limit, which is also DataFusion's default
/// (`sql_parser.recursion_limit`). A session set to another depth parses each text itself.
const LOOKS_DEPTH: usize = 50;

/// A query the front's looks parsed already (`parsed::already`), to plan from that parse rather than parse the text a
/// second time (step 8's one parse, while the front still hands on text). In the generic dialect at the same depth limit
/// DataFusion parses a query as this parse did: sqlparser's tokenizer and parser, for any statement but its own CREATE,
/// COPY, EXPLAIN and RESET. So only one statement that is a query is taken, and a text that didn't parse is parsed by
/// DataFusion, for its own words.
fn parsed_query(parsed: Option<crate::context::Parsed>) -> Option<datafusion::sql::parser::Statement> {
    use datafusion::sql::sqlparser::ast::Statement;
    match parsed?.as_ref() {
        Ok(stmts) => match stmts.as_slice() {
            [q @ Statement::Query(_)] => Some(datafusion::sql::parser::Statement::Statement(Box::new(q.clone()))),
            _ => None,
        },
        Err(_) => None,
    }
}

/// Whether `state` parses a text as the front's looks do: at their depth, so that a parse of theirs is the statement
/// DataFusion makes of the text (`parsed_query`).
fn parses_as_looks(state: &datafusion::execution::SessionState) -> bool {
    state.config().options().sql_parser.recursion_limit.get() == LOOKS_DEPTH
}

/// Whether `sql` begins as a query does (`SELECT`, `WITH`, `VALUES`, DuckDB's `FROM`): a text DataFusion parses as the
/// looks do, so a parse made of it here is the one its plan takes.
fn query_head(sql: &str) -> bool { ["select", "with", "values", "from"].contains(&crate::text::head(sql).as_str()) }

/// A door's query as `state`'s parser reads it (phase 6, step 8), when `state` parses as the looks do: from `parse`, the
/// statement's parse handed down as a value (the front's, rewritten as a tree: `App::query_front`), or, where none was,
/// its text's, made here once (`parsed::shared`: its door's, kept) and left in `parse` for its plan (`planned_from`). So
/// what it names (`query::named_records`) and its plan read one parse. A text that doesn't begin as a query's (`EXPLAIN …`,
/// `(SELECT …)`) gets no parse made here, which DataFusion might not take: its door's parse where there is one; else None,
/// and DataFusion parses the text itself. A text whose parse the statement doesn't keep (`parsed::keeps`) is held no
/// longer than this look, as `parsed::keep` holds none: its parse is not left in `parse`, and its plan parses the text
/// again, as before.
pub(crate) fn handed_query(state: &datafusion::execution::SessionState, sql: &str, parse: &std::sync::OnceLock<crate::context::Parsed>) -> Option<datafusion::sql::parser::Statement> {
    if !parses_as_looks(state) {
        return None;
    }
    if parse.get().is_none() {
        let made = match query_head(sql) {
            true => crate::parsed::shared(sql),
            false => crate::parsed::already(sql)?,
        };
        if !crate::parsed::keeps(sql) {
            return parsed_query(Some(made));
        }
        let _ = parse.set(made);
    }
    parsed_query(parse.get().cloned())
}

/// `sql` as `state`'s parser reads it, from the statement's own parse when `state` parses as its looks do (`parsed_query`,
/// as `planned` takes it): the one its looks made, or, for a query no look parsed (`SELECT 1`, which the front leaves
/// alone), the one made here and kept for the planner. So what a query names (`query::named_records`) and its plan read
/// one parse. None: parsed by DataFusion here (another depth, a statement that isn't one query). A door's
/// query has its parse handed down instead (`handed_query`); this is that look with none handed.
pub(crate) fn kept_query(state: &datafusion::execution::SessionState, sql: &str) -> Option<datafusion::sql::parser::Statement> {
    handed_query(state, sql, &std::sync::OnceLock::new())
}

/// A planned statement run, as `sql_checked` runs it: the frame of its rows. A DDL statement takes effect here.
pub async fn run(ctx: &SessionContext, plan: LogicalPlan) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    Ok(text_unions(ctx.execute_logical_plan(plan).await?)?)
}

/// `run` for a plan `planned_with` planned with `state`. A DDL or statement plan goes to DataFusion as `run` sends it
/// (CREATE VIEW, SET, PREPARE…, which it runs itself); any other plan is a query, its frame on `state` (the copy it was
/// planned with, not a second one), then `text_unions` as `run` gives it.
async fn run_planned(ctx: &SessionContext, plan: LogicalPlan, state: datafusion::execution::SessionState) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    if let LogicalPlan::Explain(e) = &plan {
        crate::query::may_be_told(&state, &e.plan)?; // (every door's, in each of its forms: its steps name what they read, so it is refused as its query's run is)
    }
    match plan {
        LogicalPlan::Ddl(_) | LogicalPlan::Statement(_) => run(ctx, plan).await,
        plan => Ok(text_unions(datafusion::dataframe::DataFrame::new(state, plan))?),
    }
}

/// A plan's rows; an answer with none still has its columns, typed as the plan runs them (the physical plan's
/// schema, not the planner's, which types `1e15` as a negative-scale decimal: invariant 88).
pub fn kept(rows: Vec<RecordBatch>, plan: &Arc<dyn ExecutionPlan>) -> Vec<RecordBatch> {
    if rows.is_empty() {
        return vec![RecordBatch::new_empty(plan.schema())];
    }
    rows
}

/// A frame's rows, as `kept` gives them. An `EXPLAIN ANALYZE` runs its plan in this task (`analyzed`).
pub async fn collect(df: datafusion::dataframe::DataFrame) -> anyhow::Result<Vec<RecordBatch>> {
    let level = match df.logical_plan() {
        LogicalPlan::Analyze(a) => Some(a.analyze_level),
        _ => None,
    };
    let task = Arc::new(df.task_ctx());
    let plan = df.create_physical_plan().await?;
    match level {
        Some(level) => analyzed(&plan, task, level).await,
        None => Ok(kept(datafusion::physical_plan::collect(plan.clone(), task).await?, &plan)),
    }
}

/// `EXPLAIN ANALYZE` run in this task. DataFusion's `AnalyzeExec` runs each input partition on a tokio task, and a
/// page has no tokio runtime to spawn one on: it panics there and takes every table of the page with it. So the
/// input's partitions run here, all at once (`in_task::stream`: a hash join's probe partitions wait for each other),
/// and the answer is built as DataFusion builds it. Its names and estimates are made readable by `explain::answered`,
/// on a node and a page alike. `plan` is the statement's, planned from its `LogicalPlan::Analyze`, whose `level` (the
/// statement's own, if it says one) this takes: `collect`'s, and a door's query on a page (`App::run_query`).
pub(crate) async fn analyzed(plan: &Arc<dyn ExecutionPlan>, task: Arc<TaskContext>, level: Option<MetricType>) -> anyhow::Result<Vec<RecordBatch>> {
    let Some(exec) = plan.downcast_ref::<AnalyzeExec>() else {
        return Ok(kept(datafusion::physical_plan::collect(plan.clone(), task).await?, plan));
    };
    let input = exec.input().clone();
    let start = Instant::now();
    let mut rows = 0;
    let mut stream = crate::in_task::stream(input, task.clone())?;
    while let Some(batch) = stream.next().await.transpose()? {
        rows += batch.num_rows();
    }
    let duration = Instant::now() - start;
    // (The planner works the metric types out from the statement's level or the session's; `AnalyzeExec` keeps
    // the result but doesn't expose it, so it is worked out here the same way.)
    let level = level.unwrap_or(task.session_config().options().explain.analyze_level);
    Ok(vec![analyze_output(exec, &plan.schema(), rows, duration, &level.included_types())?])
}

/// The answer of an `EXPLAIN ANALYZE` as one batch of (plan type, plan) rows. This is DataFusion's
/// `create_output_batch` (`physical-plan/src/analyze.rs`), which is private, so its text is kept the same: a page's
/// answer is a node's.
fn analyze_output(exec: &AnalyzeExec, schema: &SchemaRef, rows: usize, duration: Duration, types: &[MetricType]) -> Result<RecordBatch> {
    let (input, verbose) = (exec.input().as_ref(), exec.verbose());
    let categories = exec.metric_categories().map(<[MetricCategory]>::to_vec);
    let mut kinds = StringBuilder::new();
    let mut plans = StringBuilder::new();
    match exec.format() {
        ExplainFormat::Indent => {
            kinds.append_value("Plan with Metrics");
            let plan = DisplayableExecutionPlan::with_metrics(input).set_metric_types(types.to_vec()).set_metric_categories(categories.clone()).set_show_statistics(exec.show_statistics());
            plans.append_value(plan.indent(verbose).to_string());
            if verbose {
                kinds.append_value("Plan with Full Metrics");
                let full = DisplayableExecutionPlan::with_full_metrics(input).set_metric_types(types.to_vec()).set_metric_categories(categories).set_show_statistics(exec.show_statistics());
                plans.append_value(full.indent(verbose).to_string());
                kinds.append_value("Output Rows");
                plans.append_value(rows.to_string());
                kinds.append_value("Duration");
                plans.append_value(format!("{duration:?}"));
            }
        }
        ExplainFormat::PostgresJSON => {
            // (As DataFusion has it: the JSON renderer prints no statistics, so none are asked for here.)
            kinds.append_value("Plan with Metrics");
            let plan = if verbose { DisplayableExecutionPlan::with_full_metrics(input) } else { DisplayableExecutionPlan::with_metrics(input) };
            let mut plan = plan.set_metric_types(types.to_vec()).set_metric_categories(categories);
            if verbose {
                plan = plan.set_summary(Some(rows), Some(duration));
            }
            plans.append_value(plan.pgjson(verbose).to_string());
        }
        other => return internal_err!("AnalyzeExec does not support {other} output format"),
    }
    Ok(RecordBatch::try_new(schema.clone(), vec![Arc::new(kinds.finish()), Arc::new(plans.finish())])?)
}

/// A lake's sessions: the catalog keeps the lake (`store::Lake`), and the engine makes the sessions that query it, with
/// the lake's own functions in each.
#[cfg(feature = "lake")]
fn sessions(lake: &crate::store::Lake, partitions: usize, over: Option<&dyn Fn(crate::store::Pool) -> crate::store::Pool>) -> SessionContext {
    crate::store::spill_room(); // (the spill disk's room as it is now: `Spills` looked at it once, when the first spill made the disk)
    let sets = crate::registry::get().section::<Functions>();
    let kept = || {
        let ctx = lake.made(partitions);
        for add in sets.of_lake() {
            add(&ctx, Arc::downgrade(&lake.arc()));
        }
        ctx.state()
    };
    let state = lake.sessions.lock().unwrap().entry(partitions).or_insert_with(kept).clone();
    let pooled = |state: datafusion::execution::SessionState, pool| {
        let rt = Arc::new(RuntimeEnv { memory_pool: pool, ..(**state.runtime_env()).clone() });
        SessionStateBuilder::new_from_existing(state).with_runtime_env(rt).build()
    };
    // (a job's run's statements share one pool: `query::peaked`)
    let mut state = crate::query::job_state(&state, partitions, |pool| pooled(state.clone(), pool)).unwrap_or(state);
    if let Some(over) = over {
        let pool = over(state.runtime_env().memory_pool.clone());
        state = pooled(state, pool);
    }
    let catalog = datafusion::execution::SessionStateDefaults::default_catalog(state.config(), state.table_factories(), state.runtime_env());
    let ctx = with_catalog(state, Arc::new(catalog));
    for add in sets.of_session() {
        add(&ctx, lake.arc());
    }
    ctx
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::util::display::array_value_to_string;

    /// A lake's caches are charged to its line as it opens, so the node's memory watch takes memory back from them all:
    /// here the tables' tails, after the hot columns and the lookups' row groups, which hold nothing yet.
    #[cfg(feature = "lake")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lakes_caches_are_charged_to_its_line_and_give_memory_back() -> anyhow::Result<()> {
        use crate::ledger::Charged;
        let dir = std::env::temp_dir().join(format!("pondra-charged-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let ledger = lake.rt.memory_pool.downcast_ref::<crate::ledger::LakePool>().expect("a lake's pool is its share of the line").ledger().clone();
        let names: Vec<&str> = lake.caches().iter().map(|(name, _)| *name).collect();
        assert_eq!(names, ["hot", "lookups", "tails", "manifests", "log", "catalog_blocks", "footers", "statistics", "catalog_entries", "catalog_segments"], "a local lake has no cache of a bucket's ranges");
        let _ = crate::query::tails_of(&lake).lock().unwrap().put("t".into(), vec![], 4096);
        // (other tests' lakes may be charged to the same line meanwhile: what this lake holds is the least it reads)
        assert!(ledger.held() >= 4096, "the line counts the tails");
        // (taken back from this lake's caches alone, in the line's order: from the whole line, other tests' would go too)
        let mut freed = 0;
        for (_, cache) in lake.caches() {
            freed += if freed < 4096 { cache.give_back(4096 - freed) } else { 0 };
        }
        assert!(freed >= 4096 && crate::query::tails_of(&lake).held() == 0, "the tails give their memory back");
        assert!(!lake.cached_bytes().iter().any(|(name, _)| *name == "hot"), "the hot columns are `hot_bytes`");
        // (`/metrics` reads the line's list by name: the lake's caches, its manifests among them, and the process's files; a
        // lake's state is charged as it is made, and a node's start makes its planning facts, kept pages and outside tables'
        // logs and manifests, `node::start_app`)
        let metrics: Vec<&str> = lake.cached_bytes().iter().map(|(name, _)| *name).collect();
        assert!(["lookups", "tails", "log", "catalog_blocks", "footers", "statistics", "catalog_entries", "catalog_segments", "manifests", "files"].iter().all(|n| metrics.contains(n)), "{metrics:?}");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A plan's placeholders take their values typed, by name (`$1`'s is "1"), before the analyzer types the plan (`bound`):
    /// its rows are those of the same values written in. One given no value is refused in text binding's words (42P02).
    #[cfg(feature = "lake")]
    #[tokio::test]
    async fn a_plans_placeholders_take_their_values_typed() {
        use datafusion::scalar::ScalarValue;
        let ctx = SessionContext::new();
        let sql = "SELECT id FROM (VALUES (1, 'a'), (2, 'b'), (3, 'b')) AS t(id, s) WHERE s = $1 AND id > $low";
        let params = [("1".to_string(), ScalarValue::Utf8(Some("b".into()))), ("low".to_string(), ScalarValue::Int64(Some(2)))];
        let rows = sql_from(&ctx, sql, None, &params).await.unwrap().collect().await.unwrap();
        let ids: Vec<i64> = rows.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect();
        assert_eq!(ids, [3]);
        let Err(e) = sql_from(&ctx, sql, None, &params[1..]).await else { panic!("planned with no value for $1") };
        assert_eq!(crate::codes::of(&e), "42P02");
        // (each value is found by its name, not looked for among them all: an `IN` of 30,000 took seconds here)
        let plan = ctx.state().create_logical_plan(&format!("SELECT 1 WHERE 7 IN ({})", (1..=30_000).map(|i| format!("${i}")).collect::<Vec<_>>().join(", "))).await.unwrap();
        let params: Vec<_> = (1..=30_000).map(|i: i64| (i.to_string(), ScalarValue::Int64(Some(i)))).collect();
        let t = std::time::Instant::now();
        assert!(crate::bound::bound(plan, &params).unwrap().get_parameter_names().unwrap().is_empty());
        assert!(t.elapsed() < std::time::Duration::from_secs(1), "{:?}", t.elapsed());
    }

    /// A query through `sql_from` answers as before, on the copy it was planned with. `SET`, `PREPARE` + `EXECUTE` and
    /// `CREATE VIEW` are statements and DDL: `sql_from`'s read-only check refuses them, so they go through `sql_checked`
    /// as a permissive caller's, and DataFusion runs them as it always has (`run_planned` hands them to `run`).
    #[tokio::test]
    async fn a_query_answers_and_statements_take_effect_from_one_copy_of_the_state() -> anyhow::Result<()> {
        let ctx = SessionContext::new();
        let rows = sql_from(&ctx, "SELECT 1 + 1 AS two", None, &[]).await?.collect().await?;
        assert_eq!(array_value_to_string(rows[0].column(0), 0)?, "2");
        sql_checked(&ctx, "SET datafusion.execution.batch_size = 77", |_| Ok(())).await?.collect().await?;
        assert_eq!(ctx.state().config().options().execution.batch_size.get(), 77, "SET takes effect in the session");
        sql_checked(&ctx, "PREPARE p AS SELECT $1 + 1", |_| Ok(())).await?.collect().await?;
        let rows = sql_checked(&ctx, "EXECUTE p(4)", |_| Ok(())).await?.collect().await?;
        assert_eq!(array_value_to_string(rows[0].column(0), 0)?, "5", "PREPARE + EXECUTE take effect in the session");
        sql_checked(&ctx, "CREATE VIEW v AS SELECT 3 AS three", |_| Ok(())).await?.collect().await?;
        let rows = sql_from(&ctx, "SELECT three FROM v", None, &[]).await?.collect().await?;
        assert_eq!(array_value_to_string(rows[0].column(0), 0)?, "3", "CREATE VIEW takes effect in the session");
        Ok(())
    }

    /// A lake's sessions get the functions of the lake each module adds (`Tier::Lake`, `Tier::Session`): `files('…')`, the
    /// sequences', `secrets()` and `extensions()`. A session made without a lake has none of them. The lake's own are in
    /// the session it keeps, which holds it weakly: a lake let go is gone, its kept sessions with it.
    #[cfg(feature = "lake")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lakes_sessions_have_its_functions() -> anyhow::Result<()> {
        let sets = crate::registry::get().section::<Functions>();
        let tier = |t: &str| sets.names().filter(|(_, n)| *n == t).map(|(s, _)| s).collect::<Vec<_>>();
        assert_eq!((tier("lake"), tier("session")), (vec!["files", "secrets", "extensions"], vec!["file_read", "sequences", "advisory_locks"]));
        assert_eq!(tier("mentioned"), ["flight", "python", "installed"], "the functions a lake's users make, only where a statement names them");
        let url = format!("memory://lake-functions-{}", uuid::Uuid::new_v4().simple());
        let lake = crate::store::Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
        use datafusion::execution::FunctionRegistry;
        let (ctx, bare) = (lake.session(), session(SessionConfig::new(), Arc::new(RuntimeEnv::default())));
        for f in ["nextval", "currval", "lastval", "setval", "file_read", "pg_advisory_lock"] {
            assert!(ctx.udf(f).is_ok() && bare.udf(f).is_err(), "{f}");
        }
        for f in ["files", "secrets", "extensions"] {
            assert!(ctx.table_function(f).is_ok() && bare.table_function(f).is_err(), "{f}");
        }
        drop(ctx);
        let held = Arc::strong_count(&lake);
        drop(lake.session_with(7)); // (a partition count not asked for yet: the lake makes and keeps its session)
        assert_eq!(Arc::strong_count(&lake), held, "the session a lake keeps holds it weakly");
        Ok(())
    }

    /// Every session gets the build's function sets, in the order `crate::built_in` lists their extensions, and has
    /// each set's functions (one of each, by a name only it registers).
    #[test]
    fn a_session_has_every_function_set_in_order() {
        let sets: Vec<_> = crate::registry::get().section::<Functions>().names().filter(|(_, tier)| *tier == "process").map(|(set, _)| set).collect();
        assert_eq!(sets, ["spark", "engine", "postgres", "pgcrypto", "match_recognize", "ai"]);
        let ctx = session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        use datafusion::execution::FunctionRegistry;
        for f in ["pmod", "pondra_json_text", "quote_ident", "gen_random_uuid", "ai_embed"] {
            assert!(ctx.udf(f).is_ok(), "{f}");
        }
        assert!(ctx.udwf("pondra_match").is_ok());
    }

    /// The function names refused by name are listed as refused, with what each says, and none is a function a session
    /// has: a set that takes one takes its refusal out too.
    #[test]
    fn refused_function_names_are_no_function() {
        let rows = crate::lists::rows(crate::lists::all().iter().find(|l| l.name == "functions").expect("the engine lists its functions"));
        let names = crate::registry::get().section::<crate::refusals::Refusals>().names();
        let functions: Vec<_> = names.iter().filter(|n| n.kind == crate::refusals::Named::Function).collect();
        assert!(functions.iter().any(|n| n.name == "parse_json") && functions.iter().any(|n| n.name == "ai_agent"));
        for n in functions {
            let listed: Vec<_> = rows.iter().filter(|r| r["name"] == n.name).collect();
            assert!(listed.len() == 1 && listed[0]["refused"] == n.said() && listed[0]["code"] == n.code, "{}: {listed:?}", n.name);
        }
        let parse_json = rows.iter().find(|r| r["name"] == "parse_json").expect("parse_json");
        assert_eq!(parse_json["refused"], "PARSE_JSON is Snowflake's: write JSON is text here: payload->>'a', json_extract(payload, '$.a.b')");
        assert!(names.iter().any(|n| n.kind == crate::refusals::Named::Type && n.name == "hugeint" && n.said() == "HUGEINT is DuckDB's 128-bit integer: write DECIMAL(38, 0)"));
    }

    /// `pondra.functions` lists what a session has, each function under the set that gave it.
    #[test]
    fn pondra_functions_lists_each_function_by_its_set() {
        let list = crate::lists::all().iter().find(|l| l.name == "functions").expect("the engine lists its functions");
        let rows = crate::lists::rows(list);
        let set = |name: &str, kind: &str| rows.iter().find(|r| r["name"] == name && r["kind"] == kind).map(|r| r["source"].as_str().unwrap_or_default().to_string());
        assert_eq!(
            [set("abs", "scalar"), set("pmod", "scalar"), set("pondra_json_text", "scalar"), set("quote_ident", "scalar"), set("ai_embed", "scalar"), set("pondra_match", "window"), set("sum", "aggregate"), set("generate_series", "table"), set("to_timestamp", "scalar")],
            [Some("datafusion"), Some("spark"), Some("engine"), Some("postgres"), Some("ai"), Some("match_recognize"), Some("engine"), Some("postgres"), Some("postgres")].map(|s| s.map(String::from))
        );
        let arg_max = rows.iter().find(|r| r["name"] == "arg_max").expect("a name written as another function is listed");
        assert_eq!((&arg_max["kind"], &arg_max["source"], &arg_max["topic"]), (&"aggregate".into(), &"names".into(), &"Aggregates".into()));
        for _ in 0..4 {
            assert_eq!(crate::lists::rows(list), rows, "the same list every time (`to_timestamp`'s set changed from run to run)");
        }
        let ctx = session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let state = ctx.state();
        assert_eq!(rows.iter().filter(|r| r["kind"] == "scalar" && r["source"] != "names").count(), state.scalar_functions().len(), "every scalar function a session has, once");
    }

    /// A session answers as a node's does: one value per query, from the functions the session has.
    #[tokio::test]
    async fn a_session_answers_as_a_node() {
        let ctx = session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let cases = [
            ("SELECT pmod(-7, 3)", "2"),
            ("SELECT sum(x) FROM (VALUES (CAST('1e16' AS DOUBLE)), (CAST('1' AS DOUBLE)), (CAST('-1e16' AS DOUBLE))) t(x)", "1.0"), // (a plain sum gives 0)
            ("SELECT byte_length(X'010203')", "3"),
            ("SELECT avg(x) FROM (VALUES (CAST(1 AS DECIMAL(10,2))), (2), (2)) t(x)", "1.66666667"), // (as sum(x) / count(x) answers it: a DECIMAL(22, 2)'s sum leaves room for 8 places)
            ("SELECT '{\"a\": 7}' ->> 'a'", "7"),
            ("SELECT encode(substring(X'0102030405' FROM 2 FOR 2), 'hex')", "0203"),
            ("SELECT arrow_typeof(NULL || NULL)", "Utf8"), // (text, as Postgres reads `unknown || unknown`: DataFusion refused it)
            ("SELECT (CASE WHEN true THEN NULL ELSE NULL END || NULL) IS NULL", "true"),
            ("SELECT upper(NULL || NULL) IS NULL", "true"),
            ("SELECT coalesce(NULL || NULL, 'a')", "a"),
            ("SELECT count(*) FROM (VALUES (1)) t(x) WHERE (NULL || NULL) IS NULL", "1"),
            ("SELECT 'a' || NULL IS NULL", "true"),
        ];
        for (sql, want) in cases {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let got = array_value_to_string(batches[0].column(0), 0).unwrap();
            assert_eq!(got, want, "{sql}");
        }
    }

    /// `with_files` lets a session read a file by its path as a table, which a plain session can't, and keeps the session's id.
    #[tokio::test]
    async fn with_files_reads_a_file_by_its_path() {
        async fn rows_of(ctx: &SessionContext, sql: &str) -> datafusion::common::Result<Vec<RecordBatch>> {
            ctx.sql(sql).await?.collect().await
        }
        let dir = std::env::temp_dir().join(format!("pondra-with-files-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.csv");
        std::fs::write(&path, "a,b\n1,x\n2,y\n").unwrap();
        let sql = format!("SELECT count(*) FROM '{}'", path.display());
        assert!(rows_of(&SessionContext::new(), &sql).await.is_err(), "a plain session reads no file by its path");
        let ctx = SessionContext::new();
        let id = ctx.session_id();
        let ctx = with_files(ctx);
        assert_eq!(ctx.session_id(), id, "the session keeps its id");
        let batches = rows_of(&ctx, &sql).await.unwrap();
        assert_eq!(array_value_to_string(batches[0].column(0), 0).unwrap(), "2");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A query planned from the front's parse (`parsed_query`) is the plan DataFusion makes of its text: the same tree, the
    /// same names and types, and the same refusal. If DataFusion's parser drifts from sqlparser's (its options: unescaping,
    /// the dialect's trailing commas; its depth; a statement it parses itself), this fails, and `parsed_query` takes fewer
    /// texts. The parse is kept under the very text it was made of, so it is planned only for that text (`parsed::already`).
    #[tokio::test]
    async fn a_query_planned_from_the_fronts_parse_is_datafusions_plan() {
        crate::context::scope(async {
            use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
            let ctx = session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
            let batch = RecordBatch::try_from_iter(vec![("x", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef)]).unwrap();
            ctx.register_batch("t", batch).unwrap();
            let state = ctx.state();
            assert_eq!(state.config().options().sql_parser.recursion_limit.get(), LOOKS_DEPTH, "DataFusion's default depth");
            let deep = |n: usize| format!("SELECT {}1{}", "(".repeat(n), ")".repeat(n));
            let texts = [
                "SELECT x, count(*) AS n FROM t WHERE x > 1 GROUP BY x ORDER BY x DESC NULLS FIRST LIMIT 2 OFFSET 0".to_string(),
                "SELECT 'it''s', 'a\\nb', E'a\\nb', U&'\\0041', X'0102', 1e3, 0.1, -7, 2::bigint, CAST(x AS DOUBLE) FROM t".to_string(),
                r#"SELECT "x" AS "Mixed Case", "x" AS "a""b", t.x AS ünï FROM t AS t"#.to_string(),
                "SELECT E'\\n', E'it\\'s', 'a\nb', 'x''y''' FROM t".to_string(), // (escapes as the tokenizer unescapes them; a newline kept)
                "SELECT x, sum(x), FROM t GROUP BY x".to_string(), // (a trailing comma, as the dialect's own setting reads it)
                "SELECT x FROM t WHERE x IN (1, 2,)".to_string(),
                "WITH a AS (SELECT x FROM t), b AS (SELECT x FROM a) SELECT * FROM b UNION ALL SELECT 1".to_string(),
                "SELECT x, sum(x) OVER (PARTITION BY x % 2 ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t".to_string(),
                "SELECT [1, 2], {'a': 1}, INTERVAL '1 day', x IN (1, 2), x BETWEEN 1 AND 2, x IS DISTINCT FROM 1 FROM t -- a comment".to_string(),
                "/* a comment */ VALUES (1, 'a'), (2, 'b')".to_string(),
                "SELECT * FROM t WHERE x = $1".to_string(),
                "SELECT x FROM nope".to_string(),
                "SELECT nope FROM t".to_string(),
                deep(LOOKS_DEPTH / 2),
            ];
            let mut refused = vec![]; // (the texts neither parse takes)
            for sql in &texts {
                let theirs = state.create_logical_plan(sql).await.map(|p| p.display_indent_schema().to_string()).map_err(|e| e.to_string());
                let Ok(parsed) = Parser::parse_sql(&GenericDialect {}, sql) else {
                    assert!(theirs.is_err(), "{sql}: DataFusion parsed a text sqlparser refused");
                    refused.push(sql.as_str());
                    continue;
                };
                assert!(matches!(parsed.as_slice(), [datafusion::sql::sqlparser::ast::Statement::Query(_)]), "{sql}: one query");
                let stmt = datafusion::sql::parser::Statement::Statement(Box::new(parsed[0].clone()));
                datafusions_parse(&state, sql, &stmt).unwrap_or_else(|e| panic!("{e}"));
                let ours = state.statement_to_plan(stmt).await.map(|p| p.display_indent_schema().to_string()).map_err(|e| e.to_string());
                assert_eq!(ours, theirs, "{sql}");
            }
            assert_eq!(refused, ["SELECT x FROM t WHERE x IN (1, 2,)"], "the texts neither parse takes");
            // (the check itself: a statement unlike DataFusion's parse of the text is refused, naming the text; its own passes)
            let sql = "SELECT x FROM t WHERE x > 1";
            let of = |sql: &str| datafusion::sql::parser::Statement::Statement(Box::new(Parser::parse_sql(&GenericDialect {}, sql).unwrap().remove(0)));
            let err = datafusions_parse(&state, sql, &of("SELECT x FROM t WHERE x > 2")).expect_err("another statement").to_string();
            assert!(err.starts_with("one parse:") && err.contains(sql), "{err}");
            datafusions_parse(&state, sql, &of(sql)).unwrap();
            // (too deep for either parse: DataFusion parses it, for its own words)
            let sql = deep(LOOKS_DEPTH + 5);
            assert!(Parser::parse_sql(&GenericDialect {}, &sql).is_err() && state.create_logical_plan(&sql).await.is_err());
            // (the kept parse is the text's parse, or none: never another text's)
            assert!(crate::parsed::already("SELECT 'never parsed by a look'").is_none());
            let sql = "SELECT x + 1 AS y FROM t";
            let _ = crate::parsed::generic(sql);
            if let Some(kept) = crate::parsed::already(sql) {
                assert_eq!(*kept, Parser::parse_sql(&GenericDialect {}, sql));
            }
            assert_eq!(
                planned(&ctx, sql).await.unwrap().display_indent_schema().to_string(),
                state.create_logical_plan(sql).await.unwrap().display_indent_schema().to_string()
            );
        }).await // (one statement: the front's parse is kept in its context)
    }

    /// A session that parses otherwise than the front's looks (another depth) plans each text from its
    /// own parse, even with the front's parse of that text at hand: `planned` takes the kept parse only as the looks parse.
    #[tokio::test]
    async fn a_session_that_parses_otherwise_plans_from_the_text() {
        crate::context::scope(async {
            let with = |set: &dyn Fn(&mut SessionConfig)| {
                let mut config = SessionConfig::new();
                set(&mut config);
                let ctx = session(config, Arc::new(RuntimeEnv::default()));
                let batch = RecordBatch::try_from_iter(vec![("x", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef)]).unwrap();
                ctx.register_batch("t", batch).unwrap();
                ctx
            };
            // (a depth the looks take but a session set shallower refuses)
            let shallow = with(&|c| c.options_mut().sql_parser.recursion_limit = datafusion::config::ConfigNonZeroUsize::try_new(10).unwrap());
            let sql = format!("SELECT {}x{} FROM t WHERE 'shallow' = 'shallow'", "(".repeat(20), ")".repeat(20));
            assert!(crate::parsed::generic(&sql).is_ok());
            let err = planned(&shallow, &sql).await.expect_err("too deep for the session's parser").to_string();
            assert!(err.to_lowercase().contains("recursion"), "{err}");
            // (and a session that parses as the looks do plans the same text from their parse, to the same plan)
            let generic = with(&|_| {});
            assert!(crate::parsed::generic(&sql).is_ok());
            let plan = planned(&generic, &sql).await.unwrap();
            assert_eq!(plan, generic.state().create_logical_plan(&sql).await.unwrap());
        }).await // (one statement: the front's parse is kept in its context)
    }

    /// A tree the front rewrote is kept as the parse of the text it prints to (`text::text_kept`), so the engine plans it
    /// rather than parse that text: the same statements DataFusion's parse of the text gives (the one-parse check), and
    /// the same plan.
    #[tokio::test]
    async fn a_tree_the_front_rewrote_is_planned_from_itself() {
        crate::context::scope(async {
            use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};
            let ctx = session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
            let batch = RecordBatch::try_from_iter(vec![("x", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef)]).unwrap();
            ctx.register_batch("t", batch).unwrap();
            let state = ctx.state();
            // (a rewrite as the front makes one: a FROM-first query given its `SELECT *`, a projection aliased)
            let mut stmts = Parser::parse_sql(&GenericDialect {}, "FROM t WHERE x > 1 -- kept").unwrap_or_else(|_| Parser::parse_sql(&GenericDialect {}, "SELECT * FROM t WHERE x > 1 -- kept").unwrap());
            let ast::Statement::Query(q) = &mut stmts[0] else { panic!("a query") };
            let ast::SetExpr::Select(s) = q.body.as_mut() else { panic!("a select") };
            s.projection = vec![ast::SelectItem::ExprWithAlias { expr: ast::Expr::Nested(Box::new(ast::Expr::BinaryOp { left: Box::new(ast::Expr::Identifier("x".into())), op: ast::BinaryOperator::Plus, right: Box::new(ast::Expr::Value(ast::Value::Number("1".into(), false).into())) })), alias: ast::Ident::with_quote('"', "x + 1") }];
            // (the kept texts are the last few of the process's looks, which other tests run beside this one: kept again until
            // it is the tree that is found)
            let (text, kept) = (0..20)
                .find_map(|_| {
                    let text = crate::text::text_kept(stmts.clone());
                    parsed_query(crate::parsed::already(&text)).map(|kept| (text, kept))
                })
                .expect("kept as its text's parse");
            assert_eq!(text, r#"SELECT (x + 1) AS "x + 1" FROM t WHERE x > 1"#);
            assert_eq!(kept, datafusion::sql::parser::Statement::Statement(Box::new(stmts[0].clone())));
            assert_eq!(Parser::parse_sql(&GenericDialect {}, &text).unwrap(), stmts, "it parses back to itself");
            datafusions_parse(&state, &text, &kept).unwrap();
            assert_eq!(planned(&ctx, &text).await.unwrap(), state.create_logical_plan(&text).await.unwrap());
            // (`- -3` is written with its space, and reads back to the same tree: kept)
            let minus = ast::Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr: Box::new(ast::Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr: Box::new(ast::Expr::Value(ast::Value::Number("3".into(), false).into())) }) };
            let mut stmts = Parser::parse_sql(&GenericDialect {}, "SELECT 0 AS v FROM t -- minus").unwrap();
            let ast::Statement::Query(q) = &mut stmts[0] else { panic!("a query") };
            let ast::SetExpr::Select(s) = q.body.as_mut() else { panic!("a select") };
            s.projection = vec![ast::SelectItem::ExprWithAlias { expr: minus, alias: "v".into() }];
            let text = crate::text::text_kept(stmts);
            assert_eq!(text, "SELECT - -3 AS v FROM t");
            assert!(crate::parsed::already(&text).is_some(), "kept: {text}");
            assert_eq!(planned(&ctx, &text).await.unwrap(), state.create_logical_plan(&text).await.unwrap());
        }).await // (one statement: the front's parse is kept in its context)
    }

    /// A planning error for a name the planner can't place says where the name stood in the text (`spot`), and so a
    /// door's position (`codes::position`): an unknown column, table or function, an ambiguous column, on any line.
    #[tokio::test]
    async fn a_planning_error_says_where_its_name_stood() {
        let ctx = session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batch = RecordBatch::try_from_iter(vec![("x", Arc::new(Int64Array::from(vec![1])) as ArrayRef)]).unwrap();
        ctx.register_batch("t", batch).unwrap();
        for (sql, name) in [
            ("SELECT nope FROM t", "nope"),
            ("SELECT x FROM t WHERE x > 1 AND\n  t.nope = 2", "t.nope"),
            ("SELECT * FROM nowhere", "nowhere"),
            ("SELECT x FROM t a, t b", "x"),
            ("SELECT x, no_such_function(x) FROM t", "no_such_function"),
        ] {
            let e = planned(&ctx, sql).await.expect_err(sql);
            let at = crate::codes::position(sql, spot(&e)).unwrap_or_else(|| panic!("{sql}: no spot in {e:#}"));
            assert_eq!(at, sql.find(name).unwrap() + 1, "{sql}: {e:#}");
        }
        assert_eq!(spot(&anyhow::anyhow!("no table t")), None, "not the planner's");
    }

    /// `EXPLAIN ANALYZE` is answered by `collect` (`analyzed`, this file's copy of DataFusion's `create_output_batch`) and
    /// by DataFusion itself (its `AnalyzeExec`): the same columns, the same plan types, and the same plan text once every
    /// number is `N` (times and counts differ run to run). If DataFusion changes its answer, this fails, and the copy follows.
    #[tokio::test]
    async fn explain_analyze_is_datafusions_answer() {
        let ctx = session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batch = RecordBatch::try_from_iter(vec![("x", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef)]).unwrap();
        ctx.register_batch("t", batch).unwrap();
        let numbers = regex::Regex::new(r"\d+(\.\d+)?(ns|µs|ms|s|K|M|B)?").expect("a regex");
        let texts = |batches: &[RecordBatch], col: usize| -> Vec<String> {
            batches.iter().flat_map(|b| b.column(col).as_string::<i32>().iter().map(|v| v.unwrap_or_default().to_string()).collect::<Vec<_>>()).collect()
        };
        let names = |batches: &[RecordBatch]| batches[0].schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        for sql in ["EXPLAIN ANALYZE SELECT count(*) FROM t", "EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM t"] {
            let ours = collect(ctx.sql(sql).await.unwrap()).await.unwrap();
            let theirs = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let drift = "the copy has drifted from DataFusion's create_output_batch (physical-plan/src/analyze.rs)";
            assert_eq!(names(&ours), names(&theirs), "{sql}: its columns; {drift}");
            assert_eq!(texts(&ours, 0), texts(&theirs, 0), "{sql}: its plan types; {drift}");
            let plans = |b: &[RecordBatch]| texts(b, 1).iter().map(|t| numbers.replace_all(t, "N").into_owned()).collect::<Vec<_>>();
            assert_eq!(plans(&ours), plans(&theirs), "{sql}: its plan text with numbers as N; {drift}");
        }
    }
}
