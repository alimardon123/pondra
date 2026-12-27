//! A subplan that appears more than once, alike, runs once. A query that names one CTE more than once (TPC-DS's
//! `cross_items`, `v1`, `results`, TPC-H q15's `revenue`) is planned with a copy of it at each use, and each copy
//! reads and groups its tables again. Where the copies are still alike once the filters are pushed down, the first use
//! to run computes it and holds its rows, counted in the query's memory, and every use reads those (`ReuseExec`), as
//! DuckDB and Postgres hold a CTE named twice. Uses the filters reach differently (TPC-DS q39's two months, q31's
//! quarters, q4's sale types) aren't alike, and each keeps its own copy and its own filters. Uses alike only below a
//! column one of them keeps (q27's `results`) share the part below it (`used_more`). At SF10 in process: TPC-DS
//! 68.6 → 64.9 s (q14 3.75 → 2.01, q36 1.10 → 0.34, q47 1.81 → 0.67, q23 3.21 → 2.17), TPC-H q15 1.01 → 0.55.
//!
//! Only what does real work is held: a copy that groups, joins or windows, whose rows are a small part of what it reads
//! (an eighth at most, as its statistics say; a grouping at its top says so when they don't). A join that gives as many
//! rows as it reads (q95's `ws_wh`, web_sales joined to itself) is cheaper run twice, the joins above it filtering its
//! scans as they run, than held whole. A held copy takes no filter from above it (a filter the joins above learn as they
//! run is one use's own), so the copies are found before those are pushed down (`optimize::physical_rules`); and a use
//! whose join learns such a filter for its grouping keeps its own copy (`keyed`: q23's `frequent_ss_items`). A
//! partition's rows stay held until every use counted has started reading them, and go when the last of those reads
//! ends: later sorts and joins have the memory back (11-09 audit L12). A read past the uses counted (the plan run again,
//! or a use a later rule copied) reads a fresh copy of the one that ran, run once and held for every such read, as the
//! first was. A partition being held is kept where every use finds it, and each runs it on (`ForAll`): a use dropped halfway
//! (an anti join whose build side is empty drops its probe side), or never asked again, leaves it to the others. What
//! doesn't fit in the query's memory goes to disk, as a sort's rows do, and each use reads it from there: one copy runs
//! every partition, so no use runs its own beside it (a scan's partitions share its files out as they run, and a
//! partition of a second copy, run alone, would read them all). A plan reset to run again (`fresh`'s kept plans, a
//! recursive query's rounds) runs each use's own copy, as without this. A spread query's slices (`optimize::spread`)
//! hold copies too, each node its own share, every node alike (`Reuse`).
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, SpillFile, TaskContext};
use datafusion::physical_expr::expressions::LikeExpr;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::async_func::AsyncFuncExec;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use crate::named_once::OnceExec;
use crate::nested_rows::ForAll;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::execution_plan::{replace_children_if_necessary, CardinalityEffect};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::statistics::StatisticsContext;
use datafusion::physical_plan::{displayable, ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, PlanProperties, StatisticsArgs};
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

/// The most of what a held copy reads that its rows may be, as a fraction's denominator (`worth`).
const SHARE: usize = 8;

/// Holds each subplan that appears more than once alike, once it does real work (`worth`): see the module's doc.
#[derive(Debug)]
pub struct Reuse;

/// A copy is of a part that two scans read alike (`hold`): a plan with fewer than two scans has none.
impl crate::optimize::PhysicalLooks for Reuse {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        let mut scans = 0;
        crate::optimize::any_exec(plan, &mut |p| {
            scans += usize::from(p.children().is_empty());
            scans > 1
        })
    }
}

impl PhysicalOptimizerRule for Reuse {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if crate::optimize::any_exec(&plan, &mut |p| p.is::<ReuseExec>()) {
            return Ok(plan);
        }
        // A spread query's slice holds a copy that splits over the nodes, and each node holds its own share of it from the
        // step that runs it to the steps that read it, as one node holds all of it: TPC-DS q27's and q36's `results`, named
        // once by each side of a union, each side grouped and shuffled in a step of its own, read `store_sales` three
        // times. A copy runs within one step (`spmd::stays`), or across the exchanges in it where its uses meet only each
        // other in joins (`spmd::holds`, `apart`): q57's `v1`, grouped by a shuffle and ranked by another, was shuffled,
        // grouped and ranked once a use. Its exchanges run once for every use (`alike`). Every node decides alike: the
        // copies are alike on each node or on none, and their statistics are the whole table's. A use a join filters
        // keeps its own copy there too (`keyed`): the joins of a step filter its scans as it runs (`spmd::filtered`).
        let spread = crate::optimize::spread(&plan);
        let (whole, apart) = (plan.clone(), std::cell::OnceCell::new()); // (worked out only for a copy that may hold across)
        let apart = |p: &Arc<dyn ExecutionPlan>, ids: &Ids| ids.of(p).is_none_or(|k| apart.get_or_init(|| self::apart(&whole, ids)).contains(&k));
        hold(plan, config, spread, &|p, ids| !spread || crate::spmd::stays(p) || (crate::spmd::holds(p) && !apart(p, ids)))
    }

    fn name(&self) -> &str {
        "Reuse"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `plan` with each subplan that appears more than once alike, and `may` be, held for all its uses (`ReuseExec`), once
/// it does real work (`worth`); where joins filter as the query runs, a use one filters keeps its own copy (`keyed`).
fn hold(plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions, spread: bool, may: &dyn Fn(&Arc<dyn ExecutionPlan>, &Ids) -> bool) -> Result<Arc<dyn ExecutionPlan>> {
    // (most plans read no table twice alike: they pay for a look at their scans' shapes alone, the node's name and its
    // columns' names and types, and `key` only for the scans whose shape another scan shares; `key` sees no more than that)
    let all = leaves(&plan);
    if all.len() < 2 {
        return Ok(plan);
    }
    let shape = |leaf: &Arc<dyn ExecutionPlan>| {
        let columns: Vec<String> = leaf.schema().fields().iter().map(|f| format!("{}: {}", f.name(), f.data_type())).collect();
        (leaf.name().to_string(), columns)
    };
    let shapes: Vec<_> = all.iter().map(shape).collect();
    let mut alike: HashMap<&(String, Vec<String>), usize> = HashMap::new();
    for s in &shapes {
        *alike.entry(s).or_default() += 1;
    }
    let mut scans: HashMap<String, usize> = HashMap::new();
    for (leaf, s) in all.iter().zip(&shapes) {
        if alike[s] > 1 {
            *scans.entry(key(leaf)).or_default() += 1;
        }
    }
    if scans.values().all(|&n| n < 2) {
        return Ok(plan);
    }
    // How many times each subplan appears, alike (`Ids`).
    let ids = Ids::new(&plan);
    let mut seen: HashMap<usize, usize> = HashMap::new();
    crate::optimize::execs_seen(&plan, &mut |p| {
        *seen.entry(ids.of(p).unwrap_or(usize::MAX)).or_default() += 1;
        Ok(TreeNodeRecursion::Continue)
    })?;
    if seen.values().all(|&n| n < 2) {
        return Ok(plan);
    }
    // From the top down, the widest alike subplans worth holding, one `Held` for the uses of each, unless a part of one is
    // used more often (`used_more`). (Each node it looks at is `plan`'s own: one it holds isn't looked into, and one it
    // doesn't keeps its children.)
    let mut held: HashMap<usize, Arc<Held>> = HashMap::new();
    let plan = crate::optimize::execs_down(plan, &mut |p| {
            let Some(k) = ids.of(&p) else { return Ok(Transformed::no(p)) };
            if seen.get(&k).is_none_or(|&n| n < 2) || !worth(&p)? || !may(&p, &ids) || used_more(&p, seen[&k], &seen, &ids, may)? {
                return Ok(Transformed::no(p));
            }
            let held = held.entry(k).or_default().clone();
            Ok(Transformed::new(Arc::new(ReuseExec { input: p, held, shown: true }) as Arc<dyn ExecutionPlan>, true, TreeNodeRecursion::Jump))
        })
        .data()?;
    // A use a join above filters as the query runs keeps its own copy (`keyed`).
    let plan = match spread || config.optimizer.enable_join_dynamic_filter_pushdown {
        true => {
            // (a spread query's scans take a join's keys only as each step runs: none of its copies is of these)
            let few = if spread { HashSet::new() } else { few(&plan, config)? };
            crate::optimize::execs_up(plan, &mut |p| keyed(p, &few)).data()?
        }
        false => plan,
    };
    // A copy held where it is used just once (its other uses were inside a wider one, or kept their own) runs as it did.
    let mut uses: HashMap<*const Held, usize> = HashMap::new();
    crate::optimize::execs_seen(&plan, &mut |p| {
        if let Some(r) = p.downcast_ref::<ReuseExec>() {
            *uses.entry(Arc::as_ptr(&r.held)).or_default() += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    crate::optimize::execs_up(plan, &mut |p| match p.downcast_ref::<ReuseExec>() {
        Some(r) => {
            let n = uses[&Arc::as_ptr(&r.held)];
            r.held.uses.store(n, Relaxed);
            Ok(if n < 2 { Transformed::yes(r.input.clone()) } else { Transformed::no(p) })
        }
        None => Ok(Transformed::no(p)),
    })
    .data()
}

/// The subplans (by `key`) a join meets with something that may filter them: one of its sides reaches one, and its other
/// side holds no use of it and isn't a whole table (`whole`, whose keys keep every row that can match). A spread copy
/// held across its exchanges serves its every use alike, so such a join can't filter one use's rows by its other side's
/// keys before they are shuffled (`join_filters`, `skew`), nor can a join above it, its filter passed down through the
/// joins between: TPC-DS q23's `frequent_ss_items`, its uses joined to catalog and web sales, sent 999 MB held, 505 MB
/// each use its own (12-05, SF10 on 3 nodes), and q59's `wss` joined to `store`, then to the weeks of a year. Uses joined
/// only to each other, as q57's `v1` to its lag and lead, or to whole tables, as q65's `sa` to `store`, lose nothing.
fn apart(plan: &Arc<dyn ExecutionPlan>, ids: &Ids) -> HashSet<usize> {
    let mut apart = HashSet::new();
    let _ = crate::optimize::execs_seen(plan, &mut |j| {
        if j.name().contains("Join") {
            let mut sides: Vec<HashSet<usize>> = vec![];
            for side in j.children() {
                let mut all = HashSet::new();
                let _ = crate::optimize::execs_seen(side, &mut |p| {
                    all.extend(ids.of(p));
                    Ok(TreeNodeRecursion::Continue)
                });
                sides.push(all);
            }
            let tables: Vec<bool> = j.children().into_iter().map(whole).collect();
            for (i, side) in sides.iter().enumerate() {
                // (a use another side may filter: it holds none of it, and isn't a whole table)
                let filters = |k: &usize| sides.iter().zip(&tables).enumerate().any(|(o, (other, &table))| o != i && !table && !other.contains(k));
                apart.extend(side.iter().filter(|k| filters(k)));
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    apart
}

/// Is a part of `p` used more often than `p` (`n` times), and held in its place: it does real work (`worth`), and what `p`
/// adds reads no table bigger than the part gives (`small_beside`), so that running it again at each use costs less than
/// running the part once more. TPC-DS q27's `results` is named three times; its first use keeps `s_state` from the stores
/// it joins and the other two don't, so those two were held together and the first ran its own: `store_sales` joined to
/// its dates and demographics twice on one node, three times spread. Held below the stores, where all three are alike,
/// it runs once, and each use joins its 34 stores.
fn used_more(p: &Arc<dyn ExecutionPlan>, n: usize, seen: &HashMap<usize, usize>, ids: &Ids, may: &dyn Fn(&Arc<dyn ExecutionPlan>, &Ids) -> bool) -> Result<bool> {
    let mut more = false;
    for part in p.children() {
        crate::optimize::execs_seen(part, &mut |d| {
            more = ids.of(d).and_then(|k| seen.get(&k)).is_some_and(|&m| m > n) && worth(d)? && may(d, ids) && small_beside(p, d);
            Ok(if more { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        if more {
            break;
        }
    }
    Ok(more)
}

/// Does every table `p` reads beside its part `d` hold no more rows than `d` gives, as their statistics say?
fn small_beside(p: &Arc<dyn ExecutionPlan>, d: &Arc<dyn ExecutionPlan>) -> bool {
    let at = |t: &Arc<dyn ExecutionPlan>| Arc::as_ptr(t) as *const () as usize;
    let under: HashSet<usize> = tables(d).iter().map(at).collect();
    let beside: Vec<_> = tables(p).into_iter().filter(|t| !under.contains(&at(t))).collect();
    beside.is_empty() || rows(d).is_some_and(|gives| beside.iter().all(|t| rows(t).is_some_and(|r| r <= gives)))
}

/// Each subplan of a plan as a number, by its node's address: alike subplans (`key`: the same lines, the same sources)
/// one number. Worked out from the leaves up, each node's own line once, where `key` writes out each subplan whole, so
/// a plan's text again for every node above it (TPC-DS q64 spread: 800 nodes).
struct Ids(HashMap<usize, usize>);

impl Ids {
    fn new(plan: &Arc<dyn ExecutionPlan>) -> Ids {
        fn number(p: &Arc<dyn ExecutionPlan>, known: &mut HashMap<(String, Vec<usize>), usize>, of: &mut HashMap<usize, usize>) -> usize {
            let kids: Vec<usize> = p.children().into_iter().map(|c| number(c, known, of)).collect();
            struct Line<'a>(&'a dyn ExecutionPlan); // (its line in `key`: `displayable(..).indent(true)`'s)
            impl std::fmt::Display for Line<'_> {
                fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    self.0.fmt_as(DisplayFormatType::Verbose, f)
                }
            }
            let mut line = Line(p.as_ref()).to_string();
            if kids.is_empty() {
                line.push_str(&source(p));
            }
            let next = known.len();
            let id = *known.entry((line, kids)).or_insert(next);
            of.insert(Arc::as_ptr(p) as *const () as usize, id);
            id
        }
        let mut of = HashMap::new();
        number(plan, &mut HashMap::new(), &mut of);
        Ids(of)
    }

    /// `p`'s number, `p` a node of the plan these are of.
    fn of(&self, p: &Arc<dyn ExecutionPlan>) -> Option<usize> {
        self.0.get(&(Arc::as_ptr(p) as *const () as usize)).copied()
    }
}

/// The name of the rule `Onces`.
pub(crate) const ONCES: &str = "Onces";

/// Makes the uses of each WITH query named more than once (`named_once::OnceExec`, one id) read one held copy: the last physical
/// rule, so that nothing after it changes the rows a use holds for the others.
#[derive(Debug)]
pub struct Onces;

impl crate::optimize::PhysicalLooks for Onces {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| p.is::<OnceExec>())
    }
}

impl PhysicalOptimizerRule for Onces {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let mut uses = HashMap::new();
        once_uses(&plan, &mut uses);
        match uses.is_empty() && !crate::optimize::any_exec(&plan, &mut |p| p.is::<OnceExec>()) {
            true => Ok(plan),
            false => once_held(plan, &uses, &mut HashMap::new()),
        }
    }

    fn name(&self) -> &str {
        ONCES
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// How many uses each id has in `plan`, those inside another `OnceExec` too.
fn once_uses(plan: &Arc<dyn ExecutionPlan>, uses: &mut HashMap<u64, usize>) {
    crate::optimize::any_exec(plan, &mut |p| {
        if let Some(o) = p.downcast_ref::<OnceExec>().filter(|o| o.part.is_none()) {
            *uses.entry(o.id).or_default() += 1;
            once_uses(&o.input, uses);
        }
        false
    });
}

/// `plan` with each `OnceExec` made a use of its id's held copy (`ReuseExec`, `Held::once`), with an input of its own: all are
/// planned alike, and a scalar subquery's answer is read where the use is. An id with one use left is its input alone.
fn once_held(plan: Arc<dyn ExecutionPlan>, uses: &HashMap<u64, usize>, held: &mut HashMap<u64, Arc<Held>>) -> Result<Arc<dyn ExecutionPlan>> {
    crate::optimize::execs_up(plan, &mut |p| {
        let Some(o) = p.downcast_ref::<OnceExec>() else { return Ok(Transformed::no(p)) };
        if let Some(part) = &o.part {
            return Ok(Transformed::yes(part.read(&o.input) as Arc<dyn ExecutionPlan>));
        }
        let input = once_held(o.input.clone(), uses, held)?;
        let n = uses[&o.id];
        if n < 2 {
            return Ok(Transformed::yes(input));
        }
        let held = held.entry(o.id).or_insert_with(|| Arc::new(Held { once: true, uses: AtomicUsize::new(n), ..Held::default() })).clone();
        Ok(Transformed::yes(Arc::new(ReuseExec { input, held, shown: true }) as Arc<dyn ExecutionPlan>))
    })
    .data()
}

/// `plans` (a spread query's, then its subqueries') with every use of each copy held across exchanges one plan, the
/// first use's. A node runs only the copy that runs first, whichever use asks (`Held::input`), so this changes nothing it
/// runs; but the exchanges in the copy (`spmd::holds`) are then one plan wherever it is used, and `spmd::spread` adds
/// each once: they run once for every use. (A copy with none in it keeps each use's own plan: an EXPLAIN ANALYZE shows
/// what ran under its first use alone.)
pub(crate) fn alike(plans: Vec<Arc<dyn ExecutionPlan>>) -> Result<Vec<Arc<dyn ExecutionPlan>>> {
    let mut first: HashMap<*const Held, Arc<dyn ExecutionPlan>> = HashMap::new();
    plans
        .into_iter()
        .map(|plan| {
            crate::optimize::execs_up(plan, &mut |p| {
                let Some(r) = p.downcast_ref::<ReuseExec>().filter(|r| !crate::spmd::stays(&r.input)) else { return Ok(Transformed::no(p)) };
                match first.get(&Arc::as_ptr(&r.held)) {
                    Some(input) if !Arc::ptr_eq(input, &r.input) => Ok(Transformed::yes(Arc::new(ReuseExec { input: input.clone(), held: r.held.clone(), shown: r.shown }) as Arc<dyn ExecutionPlan>)),
                    Some(_) => Ok(Transformed::no(p)),
                    None => {
                        first.insert(Arc::as_ptr(&r.held), r.input.clone());
                        Ok(Transformed::no(p))
                    }
                }
            })
            .data()
        })
        .collect()
}

/// A subplan as text, every detail of each of its nodes, with what each of its scans reads where the text doesn't say
/// (`source`): two subplans of one key read the same rows the same way and give the same rows.
fn key(p: &Arc<dyn ExecutionPlan>) -> String {
    let mut text = displayable(p.as_ref()).indent(true).to_string();
    for leaf in leaves(p) {
        text.push_str(&source(&leaf));
    }
    text
}

/// What a scan reads, where its text doesn't say: its columns, and where rows held in memory are. A scan of files names
/// them, with its columns and filters. Rows in memory (a table made in memory, a transaction's own writes, a VALUES
/// list) show only how many batches they are, so two such tables of one shape would read alike: their batches' arrays
/// tell them apart, as the arrays a hot scan reads do (`hot::identity`). A scan of one empty row or of none gives the same
/// rows wherever it is; any other is alike only to itself.
fn source(leaf: &Arc<dyn ExecutionPlan>) -> String {
    let columns: Vec<String> = leaf.schema().fields().iter().map(|f| format!("{}: {}", f.name(), f.data_type())).collect();
    let at = match leaf.downcast_ref::<DataSourceExec>().map(|s| s.data_source()) {
        Some(s) if s.downcast_ref::<FileScanConfig>().is_some() => String::new(),
        Some(s) => match (crate::hot::identity(s.as_ref()), crate::log_rows::in_memory(s.as_ref())) {
            (Some(hot), _) => hot,
            (None, Some(m)) => {
                let arrays = m.partitions().iter().flatten().map(|b| (b.num_rows(), b.columns().iter().map(|c| Arc::as_ptr(c) as *const () as usize).collect()));
                format!("{:?}", arrays.collect::<Vec<(usize, Vec<usize>)>>())
            }
            (None, None) => format!("{:p}", Arc::as_ptr(leaf) as *const ()),
        },
        None if leaf.is::<PlaceholderRowExec>() || leaf.is::<EmptyExec>() => String::new(),
        None => format!("{:p}", Arc::as_ptr(leaf) as *const ()),
    };
    format!("\n[{}] {at}", columns.join(", "))
}

/// Is `p` worth holding: it groups, joins or windows, reads nothing that changes from one run of it to the next, and
/// groups at its top or gives a small part of what it reads, as its statistics say (`SHARE`)?
fn worth(p: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let text = key(p);
    // (a filter learned as the query runs is one use's own; a recursive query's working table changes between its rounds)
    // (and a scalar subquery's answer is filled in where it is used)
    if ["DynamicFilter", "WorkTable", "ReuseExec", "scalar_subquery("].iter().any(|s| text.contains(s)) || answers_otherwise(p)? {
        return Ok(false);
    }
    if !crate::optimize::any_exec(p, &mut |n| ["Aggregate", "FirstRows", "Join", "Window"].iter().any(|s| n.name().contains(s))) {
        return Ok(false);
    }
    if groups_at_top(p) {
        return Ok(true); // (a grouping's estimate is often its input's: the groups are what a CTE named twice holds)
    }
    Ok(matches!((rows(p), read(p)), (Some(out), Some(read)) if read > 0 && out.saturating_mul(SHARE) <= read))
}

/// The most rows any table `p` reads holds, as its statistics say: a scan's, or the catalog's for a table a spread query
/// shares out or reads whole on every node (`ShareExec`, `WholeExec`), as `p`'s own estimate counts them. What one node
/// holds of a shared table differs from node to node, and so did their copies: TPC-DS q90's web sales joined to its web
/// pages (274 K rows expected) were held on two of 3 nodes and not on the third, whose share was under 8 times that
/// (2.0 M rows, against 2.2 and 2.9 M), the nodes planned the query apart, and it ran on one node (12-06, SF10).
fn read(p: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    tables(p).into_iter().map(|t| rows(&t)).try_fold(0usize, |most, n| n.map(|n| most.max(n)))
}

/// The tables `p` reads: its scans, or a spread query's tables shared out or read whole (`read`).
fn tables(p: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
    if is_table(p) { vec![p.clone()] } else { p.children().into_iter().flat_map(tables).collect() }
}

fn is_table(p: &Arc<dyn ExecutionPlan>) -> bool { p.children().is_empty() || matches!(p.name(), "ShareExec" | "WholeExec") }

/// Does `p` call what may answer otherwise at each run (11-09 audit H3): a function its signature says is volatile
/// (`random()`, `uuidv7()`, `clock_timestamp()`, an extension's or a user's), an aggregate one, or an async one (a
/// sequence's `nextval`, a file's read, Python, AI), which DataFusion runs in its own node and its expression tree
/// doesn't show? Postgres runs a view named twice twice, so two uses draw two values; held once, they'd draw one.
pub(crate) fn answers_otherwise(p: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    use datafusion::logical_expr::Volatility;
    let mut answers = false;
    crate::optimize::execs_seen(p, &mut |n| {
        if n.is::<AsyncFuncExec>() {
            answers = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        if n.downcast_ref::<AggregateExec>().is_some_and(|a| a.aggr_expr().iter().any(|e| e.fun().signature().volatility == Volatility::Volatile)) {
            answers = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        let mut found = false;
        n.apply_expressions(&mut |e| {
            found = datafusion::physical_expr_common::physical_expr::is_volatile(e);
            Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        answers = found;
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(answers)
}

/// The rows `p` gives, as its statistics say.
fn rows(p: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let s = datafusion::physical_plan::statistics::StatisticsContext::new().compute(p.as_ref(), &StatisticsArgs::new()).ok()?;
    s.num_rows.get_value().copied()
}

/// The nodes `p` reads from: its scans.
fn leaves(p: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
    match p.children() {
        kids if kids.is_empty() => vec![p.clone()],
        kids => kids.into_iter().flat_map(leaves).collect(),
    }
}

/// `p`, a hash join, with the use its probe side reaches unwrapped when the join filters it as the query runs: its build
/// side's keys come down to the use's grouping and drop the rows of the groups they can't match (`keys_below`), so that
/// use groups only what it needs. Held, the copy would group every row once for all its uses: TPC-DS q23's
/// `frequent_ss_items` is wanted for 4,200 items of 102,000, and holding it took the query from 3.2 to 6.3 s. So with a copy
/// whose uses want few of its rows between them (`few`). Not when the build side is a whole table, whose keys keep every row
/// that can match, nor when it holds another use of the same copy, whose keys keep the copy's own rows (TPC-H q15's `revenue` joined to `supplier`, TPC-DS q65's `sa` to itself).
fn keyed(p: Arc<dyn ExecutionPlan>, few: &HashSet<*const Held>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(j) = p.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(p)) };
    let (build, probe) = (j.left().clone(), j.right().clone()); // (DataFusion's probe side is the right)
    if whole(&build) {
        return Ok(Transformed::no(p));
    }
    match unheld(&probe, &build, few)? {
        Some(probe) => Ok(Transformed::yes(replace_children_if_necessary(p, vec![build, probe])?)),
        None => Ok(Transformed::no(p)),
    }
}

/// `plan` with the use it reaches through what passes rows as they are unwrapped, when that use groups at its top as
/// `keys_below` finds a grouping (through the same operators), or is one of `few`, and `build` holds no other use of it; None
/// otherwise.
fn unheld(plan: &Arc<dyn ExecutionPlan>, build: &Arc<dyn ExecutionPlan>, few: &HashSet<*const Held>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(r) = plan.downcast_ref::<ReuseExec>() {
        let own = crate::optimize::any_exec(build, &mut |n| n.downcast_ref::<ReuseExec>().is_some_and(|b| Arc::ptr_eq(&b.held, &r.held)));
        return Ok((!own && (grouped(&r.input) || few.contains(&Arc::as_ptr(&r.held)))).then(|| r.input.clone()));
    }
    if !passes(plan) {
        return Ok(None);
    }
    let [child] = plan.children()[..] else { return Ok(None) };
    Ok(match unheld(child, build, few)? {
        Some(child) => Some(replace_children_if_necessary(plan.clone(), vec![child])?),
        None => None,
    })
}

/// The held copies whose uses read half as much between them on their own, or less: each use is met by a join that keeps few of
/// its rows (`wanted`). Of TPC-DS q75's sales of books in five years, held for its two years, each use wanted a fifth.
fn few(plan: &Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<HashSet<*const Held>> {
    let (mut uses, mut reads): (HashMap<*const Held, usize>, HashMap<*const Held, Vec<f64>>) = Default::default();
    crate::optimize::execs_seen(plan, &mut |p| {
        if let Some(r) = p.downcast_ref::<ReuseExec>() {
            *uses.entry(Arc::as_ptr(&r.held)).or_default() += 1;
        }
        if let Some((held, read)) = wanted(p, config)? {
            reads.entry(held).or_default().push(read);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(reads.into_iter().filter(|(held, reads)| reads.len() == uses[held] && reads.iter().sum::<f64>() <= 0.5).map(|(held, _)| held).collect())
}

/// Where `p` is a join whose probe side is a use of a held copy, through what passes rows as they are, and the use on its own
/// has its biggest table's scan look the join's keys up (`kept_keys::pays`): the copy, and what the use reads then beside the
/// copy's one read of that table: the share of the copy's rows that the join keeps, and what is read again beside it (`reads`).
fn wanted(p: &Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Option<(*const Held, f64)>> {
    let Some(j) = p.downcast_ref::<HashJoinExec>().filter(|j| !whole(j.left())) else { return Ok(None) };
    let mut at = j.right();
    while !at.is::<ReuseExec>() {
        match at.children()[..] {
            [child] if passes(at) => at = child,
            _ => return Ok(None),
        }
    }
    let Some(copy) = at.downcast_ref::<ReuseExec>() else { return Ok(None) };
    let (Some(kept), Some(given), Some(big)) = (rows(p), rows(at), probed(&copy.input).and_then(rows)) else { return Ok(None) };
    let Some(again) = reads(&copy.input).map(|all| all.saturating_sub(big)) else { return Ok(None) };
    let held = Arc::as_ptr(&copy.held);
    let Some(own) = unheld(j.right(), j.left(), &HashSet::from([held]))? else { return Ok(None) };
    let own = replace_children_if_necessary(p.clone(), vec![j.left().clone(), own])?;
    Ok(crate::kept_keys::pays(&own, config)?.then(|| (held, kept as f64 / given.max(1) as f64 + again as f64 / big.max(1) as f64)))
}

/// The table at the end of `p`'s joins' probe sides: the one whose scan the keys of a join above come down to.
fn probed(p: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    match p.children()[..] {
        _ if is_table(p) => Some(p),
        [child] => probed(child),
        [_, probe] if p.is::<HashJoinExec>() => probed(probe),
        _ => None,
    }
}

/// The rows `p` takes to run, as a scan's: each of its tables', and eight for one put in a join's table. None where a row costs more
/// than a scan's, or that isn't known: a grouping, a sort, a function or a text looked through.
fn reads(p: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let mut dear = false;
    p.apply_expressions(&mut |e| {
        dear |= e.exists(|e| Ok(e.is::<ScalarFunctionExpr>() || e.is::<LikeExpr>()))?;
        Ok(TreeNodeRecursion::Continue)
    }).ok()?;
    match p.children()[..] {
        _ if dear => None,
        _ if is_table(p) => rows(p),
        [child] if passes(p) => reads(child),
        [build, probe] if p.is::<HashJoinExec>() => Some(reads(probe)?.saturating_add(reads(build)?).saturating_add(rows(build)?.saturating_mul(8))),
        _ => None,
    }
}

/// Does a join's filter that comes down to `p` meet a grouping, through what passes rows as they are (`keys_below`)?
fn grouped(p: &Arc<dyn ExecutionPlan>) -> bool {
    match p.downcast_ref::<AggregateExec>() {
        Some(a) => !a.group_expr().expr().is_empty() && !matches!(a.mode(), AggregateMode::Partial),
        None if p.downcast_ref::<crate::first_rows::FirstRowsExec>().is_some_and(|f| f.whole()) => true,
        None => passes(p) && p.children().first().is_some_and(|c| grouped(c)),
    }
}

/// Does `p` pass its input's rows as they are, for a join's filter to come down through it (`keys_below`)?
fn passes(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.is::<ProjectionExec>() || p.is::<BufferExec>() || p.is::<CoalescePartitionsExec>() || p.is::<RepartitionExec>() || p.is::<FilterExec>() || p.is::<crate::held::LeanExec>()
}

/// Is `p` a whole table: a scan with no filter, through what passes rows as they are? Spread, every node reads such a
/// table whole (`WholeExec`), and TPC-DS q65's `store` is one.
fn whole(p: &Arc<dyn ExecutionPlan>) -> bool {
    match p.downcast_ref::<DataSourceExec>() {
        Some(_) => !key(p).contains("predicate="),
        None => !p.is::<FilterExec>() && (passes(p) || p.name() == "WholeExec") && p.children().first().is_some_and(|c| whole(c)),
    }
}

/// Does `p` group at its top, through what keeps the groups' rows as they are (a window over them adds a column)?
fn groups_at_top(p: &Arc<dyn ExecutionPlan>) -> bool {
    match p.name() {
        "AggregateExec" | "FirstRowsExec" => true,
        "ProjectionExec" | "CoalesceBatchesExec" | "CoalescePartitionsExec" | "RepartitionExec" | "SortExec" | "SortPreservingMergeExec" | "FilterExec"
        | "BoundedWindowAggExec" | "WindowAggExec" => {
            p.children().first().is_some_and(|c| groups_at_top(c))
        }
        _ => false,
    }
}

/// What the uses of one held subplan share: the copy that runs, each partition once a use has asked for it, and how
/// many uses there are (`Reuse` counts them: shown in the plan). One copy runs every partition, whichever use asks first: a copy's
/// exchanges run all of their input for any partition of it, so partitions run by two copies would run it twice.
#[derive(Debug, Default)]
pub(crate) struct Held {
    input: std::sync::OnceLock<Arc<dyn ExecutionPlan>>,
    parts: Mutex<HashMap<usize, Part>>,
    uses: AtomicUsize,
    /// For the reads past the uses counted: a fresh copy of the one that ran, held for every such read (`again`).
    again: Mutex<Option<Arc<Held>>>,
    /// A `Once`'s copy (`named_once`): its rows are kept until the plan goes, and a read past the uses counted reads them too.
    once: bool,
    part: Option<Whole>,
}

/// What a part of a statement (`with_parts`) is to its uses, which may be a hundred: one plan, named, and shown under one of them.
#[derive(Debug)]
struct Whole {
    name: String,
    statistics: Arc<Statistics>,
    shown: std::sync::atomic::AtomicBool,
}

/// One partition of a held subplan: its rows (none once every use counted has started reading them: they go when the last of
/// those reads ends), and how many uses have started.
#[derive(Debug)]
struct Part {
    rows: Option<ForAll<Rows>>,
    started: usize,
}

impl Held {
    /// The rows of a part of a statement, `input`, planned already, for the uses counted as each is planned (`used`).
    pub(crate) fn of_part(name: String, input: Arc<dyn ExecutionPlan>) -> Result<Held> {
        let statistics = StatisticsContext::new().compute(input.as_ref(), &StatisticsArgs::new())?;
        Ok(Held { input: std::sync::OnceLock::from(input), part: Some(Whole { name, statistics, shown: Default::default() }), ..Held::default() })
    }

    /// The plan of a part, for one use more.
    pub(crate) fn used(&self) -> Result<Arc<dyn ExecutionPlan>> {
        self.uses.fetch_add(1, Relaxed);
        self.input.get().cloned().ok_or_else(|| DataFusionError::Internal("a part of a statement with no plan".into()))
    }

    /// What is known of a part's rows, worked out once: a use's own look would go through every part in it, and theirs.
    pub(crate) fn statistics(&self, args: &StatisticsArgs, input: &Arc<dyn ExecutionPlan>) -> Arc<Statistics> {
        match &self.part {
            Some(part) if args.partition().is_none() || input.output_partitioning().partition_count() == 1 => part.statistics.clone(),
            _ => Arc::new(Statistics::new_unknown(&input.schema())),
        }
    }

    /// The step that reads a part's rows, the first asked for with its plan shown under it.
    fn read(self: &Arc<Self>, input: &Arc<dyn ExecutionPlan>) -> Arc<ReuseExec> {
        let shown = self.part.as_ref().is_none_or(|p| !p.shown.swap(true, Relaxed));
        Arc::new(ReuseExec { input: input.clone(), held: self.clone(), shown })
    }

    fn parts(&self) -> std::sync::MutexGuard<'_, HashMap<usize, Part>> {
        self.parts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The rows of partition `p`, of the copy of the first use to ask for any, once it is run; none once the uses counted have them.
    fn rows(&self, own: &Arc<dyn ExecutionPlan>, p: usize, ctx: &Arc<TaskContext>) -> Option<impl Future<Output = Result<Rows>> + Send + 'static> {
        let mut parts = self.parts();
        let rows = parts.entry(p).or_insert_with(|| Part { rows: Some(ForAll::default()), started: 0 }).rows.as_ref()?;
        let (input, ctx) = (self.input.get_or_init(|| own.clone()).clone(), ctx.clone());
        Some(rows.get(move || run(input, p, ctx).boxed()))
    }

    /// One more use starts reading partition `p`: the last of those counted takes the rows from here.
    fn started(&self, p: usize) {
        if let Some(part) = self.parts().get_mut(&p) {
            part.started += 1;
            if !self.once && part.started >= self.uses.load(Relaxed) {
                part.rows = None;
            }
        }
    }

    /// What a read past the uses counted reads: the copy that ran, reset to run again (`reset_plan_states`), whose
    /// partitions are held for every later read and never let go before the plan.
    fn again(&self) -> Result<Arc<Held>> {
        let mut again = self.again.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(held) = &*again {
            return Ok(held.clone());
        }
        let ran = self.input.get().cloned().ok_or_else(|| DataFusionError::Internal("ReuseExec: a partition read with no copy run".into()))?;
        let fresh = datafusion::physical_plan::execution_plan::reset_plan_states(ran)?;
        let held = Arc::new(Held { input: std::sync::OnceLock::from(fresh), uses: AtomicUsize::new(usize::MAX), ..Held::default() });
        *again = Some(held.clone());
        Ok(held)
    }
}

/// Runs partition `p` of `input` and holds its rows: in the query's memory, each buffer counted once (an aggregate gives
/// one batch's slices), or all of them on disk once they don't fit.
async fn run(input: Arc<dyn ExecutionPlan>, p: usize, ctx: Arc<TaskContext>) -> Result<Rows> {
    let mut stream = input.execute(p, ctx.clone())?;
    let reservation = MemoryConsumer::new(format!("ReuseExec[{p}]")).register(ctx.memory_pool());
    let (mut batches, mut counter) = (vec![], RecordBatchMemoryCounter::new());
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if reservation.try_grow(counter.count_batch(&batch)).is_ok() {
            batches.push(batch);
            continue;
        }
        let mut file = spill(&ctx, stream.schema(), p).create_in_progress_file(&format!("ReuseExec[{p}]"))?;
        for b in batches.drain(..).chain([batch]) {
            file.append_batch(&b)?;
        }
        reservation.free();
        while let Some(batch) = stream.next().await {
            file.append_batch(&batch?)?;
        }
        if let Some(file) = file.finish()? {
            return Ok(Rows::Spilled(Arc::new(Spilled(file))));
        }
        break; // (no file: they held no row)
    }
    Ok(Rows::Held(Arc::new(Kept { batches, _reservation: reservation })))
}

/// A partition's rows: in the query's memory, or on disk where they didn't fit.
#[derive(Debug, Clone)]
enum Rows {
    Held(Arc<Kept>),
    Spilled(Arc<Spilled>),
}

/// A partition's rows, counted in the query's memory while they are held.
#[derive(Debug)]
struct Kept {
    batches: Vec<RecordBatch>,
    _reservation: MemoryReservation,
}

/// A partition's rows on disk (gone with the plan, and the last read of them).
struct Spilled(Arc<dyn SpillFile>);

impl std::fmt::Debug for Spilled {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Spilled({:?} bytes)", self.0.size())
    }
}

/// One use of a subplan that appears more than once alike (`Reuse`): the first use to run a partition runs it and
/// holds its rows, and every use reads those; past the query's memory they are held on disk.
#[derive(Debug)]
pub struct ReuseExec {
    input: Arc<dyn ExecutionPlan>,
    held: Arc<Held>,
    /// Whether `input` is under it for a walk of the plan: all but one use of a part have it above or below them.
    shown: bool,
}

impl ReuseExec {
    /// Whether this is one use of a `Once`'s copy (`named_once`), or of a part of a statement (`with_parts`): planned for its one run.
    pub(crate) fn once(&self) -> bool {
        self.held.once || self.held.part.is_some()
    }
}

/// Whether `plan` holds the rows of a `Once`'s copy, which every later run of it would give again.
pub(crate) fn holds(plan: &Arc<dyn ExecutionPlan>) -> bool { crate::optimize::any_exec(plan, &mut |p| p.downcast_ref::<ReuseExec>().is_some_and(ReuseExec::once)) }

impl DisplayAs for ReuseExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ReuseExec: uses={}", self.held.uses.load(Relaxed))?;
        match &self.held.part {
            Some(part) => write!(f, ", rows of {}{}", part.name, if self.shown { "" } else { " (its plan is shown once)" }),
            None => Ok(()),
        }
    }
}

impl ExecutionPlan for ReuseExec {
    fn name(&self) -> &str {
        "ReuseExec"
    }

    // (its rows are its input's, in the same partitions and order)
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.shown.then_some(&self.input).into_iter().collect()
    }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match children.len() {
            0 if !self.shown => Ok(self),
            1 if self.shown => Ok(Arc::new(ReuseExec { input: children.swap_remove(0), held: self.held.clone(), shown: true })),
            n => Err(DataFusionError::Internal(format!("ReuseExec has {} input, not {n}", self.shown as usize))),
        }
    }

    // A plan reset to run again runs each use's own copy (its input, reset), as it would without this: the rows held
    // for the run before are another run's, and the uses' copies reset one at a time share nothing to say they are one run.
    // (a `Once`'s copy is held for the plan's life: the rows its uses read are the same in each run of the plan, as a
    // WITH query's are in one run; and so is a part's)
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        match self.once() {
            true => Ok(self),
            false => Ok(self.input.clone()),
        }
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true; self.shown as usize]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.shown as usize]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition); self.shown as usize]
    }

    fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> {
        Ok(input_stats.first().cloned().unwrap_or_else(|| self.held.statistics(args, &self.input)))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let schema = self.input.schema();
        let (own, held) = (self.input.clone(), self.held.clone());
        let rows = futures::stream::once(take(own, held, p, ctx)).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }
}

/// One use's rows of partition `p`: the held ones, once it is run; past the uses counted, a fresh copy's (`Held::again`).
async fn take(own: Arc<dyn ExecutionPlan>, mut held: Arc<Held>, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
    let schema = own.schema();
    let rows = loop {
        match held.rows(&own, p, &ctx) {
            Some(rows) => break rows.await?,
            None => held = held.again()?,
        }
    };
    held.started(p);
    match rows {
        Rows::Held(kept) => {
            let rows = (0..kept.batches.len()).map(move |i| Ok(kept.batches[i].clone()));
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(rows))))
        }
        Rows::Spilled(file) => spill(&ctx, schema, p).read_spill_as_stream(file.0.clone(), None),
    }
}

/// Where a partition's rows that don't fit in memory go: the query's disk, as a sort's.
fn spill(ctx: &Arc<TaskContext>, schema: datafusion::arrow::datatypes::SchemaRef, p: usize) -> SpillManager {
    SpillManager::new(ctx.runtime_env(), SpillMetrics::new(&ExecutionPlanMetricsSet::new(), p), schema)
        .with_compression_type(ctx.session_config().options().execution.spill_compression)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// A spread query's copy is weighed by the rows of the tables it reads as the catalog has them, alike on every node,
    /// not by what this node holds of them: each node's share of the files differs (`read`). A query on one node reads
    /// its scans' own.
    #[test]
    fn a_copy_is_weighed_alike_on_every_node() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::projection::ProjectionExec;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let scan = |n: i64| -> Arc<dyn ExecutionPlan> {
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from((0..n).collect::<Vec<_>>()))]).unwrap();
            datafusion::datasource::memory::MemorySourceConfig::try_new_exec(&[vec![batch]], schema.clone(), None).unwrap()
        };
        let over = |p: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            let k = datafusion::physical_expr::expressions::col("k", &schema).unwrap();
            Arc::new(ProjectionExec::try_new(vec![(k, "k".to_string())], p).unwrap())
        };
        // (two nodes' shares of a table of 1,000 rows: 200 and 300 of them here)
        let shares: Vec<_> = [200, 300].into_iter().map(|n| over(Arc::new(crate::spmd::ShareExec::new(scan(n), "sales", 1000, None, None).unwrap()))).collect();
        assert_eq!(shares.iter().map(read).collect::<Vec<_>>(), vec![Some(1000), Some(1000)], "the table's rows on every node");
        assert_eq!(read(&over(scan(300))), Some(300), "one node's scan: its own rows");
    }

    async fn session(rt: Arc<RuntimeEnv>, reuse: bool) -> Result<SessionContext> {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(4), rt);
        let rules = crate::optimize::physical_rules().into_iter().filter(|r| reuse || r.name() != "Reuse").collect();
        let ctx = SessionContext::new_with_state(SessionStateBuilder::new_from_existing(ctx.state()).with_physical_optimizer_rules(rules).build());
        ctx.sql("CREATE TABLE sales AS SELECT v % 1000 AS item, v % 7 AS store, v * 1.5 AS amount FROM generate_series(1, 200000) AS t(v)").await?.collect().await?;
        Ok(ctx)
    }

    /// The answer as text, and the plan.
    async fn answer(ctx: &SessionContext, sql: &str) -> Result<(String, String)> {
        let df = ctx.sql(sql).await?;
        let plan = df.clone().create_physical_plan().await?;
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        Ok((pretty_format_batches(&df.collect().await?)?.to_string(), shown))
    }

    const TWICE: &str = "WITH t AS (SELECT item, sum(amount) AS total FROM sales GROUP BY item) \
        SELECT a.item, a.total FROM t a JOIN t b ON a.item = b.item + 1 WHERE a.total > b.total ORDER BY a.item LIMIT 5";

    /// A CTE that groups, named twice, runs once and answers as it did run twice; run again, it runs again.
    #[tokio::test]
    async fn a_cte_named_twice_runs_once() -> Result<()> {
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        let (once, plan) = answer(&ctx, TWICE).await?;
        assert_eq!(plan.matches("ReuseExec: uses=2").count(), 2, "{plan}");
        let (twice, plan) = answer(&session(Arc::new(RuntimeEnv::default()), false).await?, TWICE).await?;
        assert!(!plan.contains("ReuseExec"), "{plan}");
        assert_eq!(once, twice);
        assert_eq!(answer(&ctx, TWICE).await?.0, once, "a second run");
        Ok(())
    }

    /// A CTE named three times, two of whose uses are alike above it (another CTE over it, named twice), runs once for all
    /// three: held where they are alike, under the two alike above it, it ran for those two and again for the third
    /// (TPC-DS q27's `results`, its uses alike under its stores' join).
    #[tokio::test]
    async fn a_part_used_more_often_is_held_for_every_use() -> Result<()> {
        let sql = "WITH g AS (SELECT item, store, sum(amount) AS total FROM sales GROUP BY item, store), \
                   top AS (SELECT item, max(total) AS m FROM g GROUP BY item) \
                   SELECT 'g' AS t, count(*) AS n, sum(total) AS s FROM g \
                   UNION ALL SELECT 'top', count(*), sum(m) FROM top UNION ALL SELECT 'top', min(m), max(m) FROM top ORDER BY 1, 2";
        let (once, plan) = answer(&session(Arc::new(RuntimeEnv::default()), true).await?, sql).await?;
        assert_eq!(plan.matches("ReuseExec: uses=3").count(), 3, "{plan}");
        assert!(!plan.contains("ReuseExec: uses=2"), "{plan}");
        let (plain, _) = answer(&session(Arc::new(RuntimeEnv::default()), false).await?, sql).await?;
        assert_eq!(once, plain);
        Ok(())
    }

    /// A subplan that calls what may answer otherwise at each run is run at each use, as Postgres runs a view named twice
    /// (11-09 audit H3): any function whose signature is volatile, not only the names `random(` and `uuid(` once listed,
    /// and in an aggregate's argument too. Two uses draw two values each row.
    #[tokio::test]
    async fn what_answers_otherwise_runs_at_each_use() -> Result<()> {
        use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        let drawn = Arc::new(AtomicUsize::new(0));
        let next = drawn.clone();
        let draw = move |_: &[ColumnarValue]| Ok(ColumnarValue::Scalar(datafusion::common::ScalarValue::Int64(Some(next.fetch_add(1, Relaxed) as i64))));
        ctx.register_udf(create_udf("draw", vec![], datafusion::arrow::datatypes::DataType::Int64, Volatility::Volatile, Arc::new(draw)));
        let twice = |t: &str| format!("WITH t AS ({t}) SELECT count(*) AS n, count(*) FILTER (WHERE a.id = b.id) AS same FROM t a JOIN t b ON a.item = b.item");
        // (what a ReuseExec holds: the lines below it, more indented)
        let held = |plan: &str| {
            let lines: Vec<&str> = plan.lines().collect();
            let depth = |l: &str| l.len() - l.trim_start().len();
            let mut under = String::new();
            for (i, l) in lines.iter().enumerate().filter(|(_, l)| l.trim_start().starts_with("ReuseExec")) {
                lines[i + 1..].iter().take_while(|m| depth(m) > depth(l)).for_each(|m| under += m);
            }
            under
        };
        for (t, differ) in [
            ("SELECT draw() AS id, item, sum(amount) AS total FROM sales GROUP BY item", true), // (above a grouping that may be held)
            ("SELECT item, max(amount + draw()) AS id FROM sales GROUP BY item", true),         // (in an aggregate's argument)
            ("SELECT item, sum(amount) AS id FROM sales WHERE amount > draw() GROUP BY item", false), // (in a filter below it)
            ("SELECT random() AS id, item, sum(amount) AS total FROM sales GROUP BY item", true),
        ] {
            let (got, plan) = answer(&ctx, &twice(t)).await?;
            assert!(!held(&plan).contains("draw()") && !held(&plan).contains("random()"), "{t}: {plan}");
            assert!(!differ || got.contains("| 1000 | 0    |"), "{t}: every row's two ids differ: {got}\n{plan}");
        }
        // (the control: what answers alike at each run is held)
        let (_, plan) = answer(&ctx, &twice("SELECT item AS id, item, sum(amount) AS total FROM sales GROUP BY item")).await?;
        assert!(plan.contains("ReuseExec: uses=2"), "{plan}");
        Ok(())
    }

    /// Uses the filters reach differently aren't alike: each keeps its own copy, filtered as before.
    #[tokio::test]
    async fn uses_filtered_apart_keep_their_own() -> Result<()> {
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        let sql = "WITH t AS (SELECT store, item, sum(amount) AS total FROM sales GROUP BY store, item) \
                   SELECT a.item, a.total, b.total FROM t a JOIN t b ON a.item = b.item WHERE a.store = 1 AND b.store = 2 ORDER BY a.item LIMIT 5";
        let (_, plan) = answer(&ctx, sql).await?;
        assert!(!plan.contains("ReuseExec"), "{plan}");
        Ok(())
    }

    /// A use that a join filters as it runs, by the keys of a filtered side it builds, groups only those keys' rows:
    /// held, it would group every row (TPC-DS q23), so each use keeps its own copy.
    #[tokio::test]
    async fn uses_a_join_filters_keep_their_own() -> Result<()> {
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        ctx.sql("CREATE TABLE few AS SELECT v AS item, v % 3 AS kind FROM generate_series(1, 30) AS t(v)").await?.collect().await?;
        let sql = "WITH t AS (SELECT item, count(*) AS n FROM sales GROUP BY item) \
                   SELECT sum(t.n) FROM few JOIN t ON few.item = t.item WHERE few.kind = 1 \
                   UNION ALL SELECT sum(t.n) FROM few JOIN t ON few.item = t.item WHERE few.kind = 2";
        let (got, plan) = answer(&ctx, sql).await?;
        assert!(plan.contains("HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(item@0, item@0)]"), "few builds, t probes: {plan}");
        assert!(!plan.contains("ReuseExec"), "{plan}");
        let plain = session(Arc::new(RuntimeEnv::default()), false).await?;
        plain.sql("CREATE TABLE few AS SELECT v AS item, v % 3 AS kind FROM generate_series(1, 30) AS t(v)").await?.collect().await?;
        assert_eq!(got, answer(&plain, sql).await?.0);
        Ok(())
    }

    /// A part of joins that its uses want few rows of between them, whose biggest table's scan then looks up the keys each wants
    /// (`kept_keys`), runs once a use, each over its own rows: TPC-DS q75's sales of books, five years of them held where each use
    /// wants one year's. Held as before where the uses want as many rows as it has, and where what each use would run again beside that
    /// scan is much: another table as big, a grouping, a function of each row.
    #[cfg(feature = "lake")]
    #[tokio::test]
    async fn uses_that_want_few_rows_of_a_scan_keep_their_own() -> Result<()> {
        use crate::unread::tests::session_of;
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        let sold: Vec<RecordBatch> = (0..25i64)
            .map(|b| {
                let of = |f: fn(i64) -> i64| Arc::new(Int64Array::from_iter_values((b * 8000..(b + 1) * 8000).map(f))) as ArrayRef;
                RecordBatch::try_from_iter([("item", of(|v| v % 10_000)), ("day", of(|v| v % 99)), ("amount", of(|v| v))]).unwrap()
            })
            .collect();
        let (ctx, plain) = (session_of(&sold, ""), session_of(&sold, "Reuse"));
        for ctx in [&ctx, &plain] {
            ctx.sql("CREATE TABLE kinds AS SELECT v AS item, v % 20 AS kind FROM generate_series(0, 1999) AS t(v)").await?.collect().await?;
            ctx.sql("CREATE TABLE marks AS SELECT v % 10000 AS item FROM generate_series(0, 99999) AS t(v)").await?.collect().await?;
            ctx.sql("CREATE TABLE days AS SELECT v AS day, v % 10 AS year FROM generate_series(0, 99) AS t(v)").await?.collect().await?;
            ctx.sql("CREATE TABLE eras AS SELECT v AS day, v % 10 AS year FROM generate_series(0, 9999) AS t(v)").await?.collect().await?;
        }
        // (tables in memory say how many rows they have, and no more: by that a use wants 100 of the copy's 2,000 rows, or all of them)
        for (also, days, held) in [
            ("", "days", false),
            ("", "eras", true),
            (" AND EXISTS (SELECT 1 FROM marks m WHERE m.item = t.item)", "days", true),
            (" AND t.item IN (SELECT item FROM kinds GROUP BY item HAVING count(*) = 1)", "days", true),
            (" AND regexp_like(CAST(k.item AS TEXT), '^[0-9]')", "days", true),
        ] {
            let year = |y: u8| format!("SELECT sum(s.amount) AS n FROM s JOIN {days} d ON s.day = d.day WHERE d.year = {y}");
            let sql = format!("WITH s AS (SELECT t.day, t.amount FROM t JOIN kinds k ON t.item = k.item WHERE k.kind = 3{also}) {} UNION ALL {} ORDER BY n", year(1), year(2));
            let (got, plan) = answer(&ctx, &sql).await?;
            assert_eq!(plan.contains("ReuseExec: uses=2"), held, "{days}{also}: {plan}");
            assert_eq!(got, answer(&plain, &sql).await?.0, "{days}{also}");
        }
        Ok(())
    }

    /// Two tables in memory of one shape plan alike, their scans showing only how many batches they hold, and are two
    /// tables: each is grouped on its own (`source`). (A transaction's writes are such a table, and a VALUES list.)
    #[tokio::test]
    async fn tables_in_memory_alike_are_two() -> Result<()> {
        let sql = "SELECT 'a' AS t, item, count(*) AS n FROM a GROUP BY item UNION ALL SELECT 'b', item, count(*) FROM b GROUP BY item ORDER BY 1, 2";
        let mut answers = vec![];
        for reuse in [true, false] {
            let ctx = session(Arc::new(RuntimeEnv::default()), reuse).await?;
            ctx.sql("CREATE TABLE a AS SELECT v % 3 AS item FROM generate_series(1, 300) AS t(v)").await?.collect().await?;
            ctx.sql("CREATE TABLE b AS SELECT v % 5 AS item FROM generate_series(1, 300) AS t(v)").await?.collect().await?;
            let (got, plan) = answer(&ctx, sql).await?;
            assert!(!plan.contains("ReuseExec"), "{plan}");
            answers.push(got);
            // (the control: one table named twice is held)
            let (_, plan) = answer(&ctx, &sql.replace("FROM b", "FROM a")).await?;
            assert_eq!(plan.contains("ReuseExec: uses=2"), reuse, "{plan}");
        }
        assert_eq!(answers[0], answers[1]);
        assert_eq!(answers[0].lines().filter(|l| l.starts_with("| b ")).count(), 5, "b's five items: {}", answers[0]);
        Ok(())
    }

    /// A join that gives as many rows as it reads isn't held: run twice, the joins above filter its scans as they run.
    #[tokio::test]
    async fn a_join_as_big_as_its_input_runs_at_each_use() -> Result<()> {
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        let sql = "WITH t AS (SELECT a.item, a.amount FROM sales a JOIN sales b ON a.item = b.item AND a.store <> b.store) \
                   SELECT count(*) FROM sales WHERE item IN (SELECT item FROM t) AND item IN (SELECT item FROM t WHERE amount > 10)";
        let (_, plan) = answer(&ctx, sql).await?;
        assert!(!plan.contains("ReuseExec"), "{plan}");
        Ok(())
    }

    /// A plan whose scans can't be alike (one table, or two tables of different shapes) is left as it is: `hold` settles it
    /// on the scans' shapes alone, and counts no `key` for them.
    #[tokio::test]
    async fn a_plan_whose_scans_cant_be_alike_is_left_as_it_is() -> Result<()> {
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        ctx.sql("CREATE TABLE few AS SELECT v AS item, v % 3 AS kind FROM generate_series(1, 30) AS t(v)").await?.collect().await?;
        let state = ctx.state();
        let config = state.config_options();
        for sql in [
            "SELECT item, count(*) AS n, sum(amount) AS total FROM sales WHERE amount > 10 GROUP BY item ORDER BY item",
            "SELECT few.kind, sum(sales.amount) AS total FROM sales JOIN few ON sales.item = few.item GROUP BY few.kind ORDER BY few.kind",
        ] {
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            let again = Reuse.optimize(plan.clone(), config)?;
            assert!(Arc::ptr_eq(&plan, &again), "{sql}");
            let shown = displayable(plan.as_ref()).indent(true).to_string();
            assert!(!shown.contains("ReuseExec"), "{shown}");
        }
        Ok(())
    }

    /// What doesn't fit in the query's memory goes to disk, and every use reads every row from the one copy that ran:
    /// the second use's own copy (here an empty one) is never run, whichever use asks for a partition first. Once both
    /// uses counted have read a partition, its rows go, from memory or disk (11-09 audit L12). A read past the uses
    /// counted (the plan run again) reads a fresh copy of the one that ran.
    #[tokio::test]
    async fn too_big_to_hold_goes_to_disk() -> Result<()> {
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        let input = ctx.sql("SELECT item, amount FROM sales").await?.create_physical_plan().await?; // (a scan: it reserves nothing)
        let parts = input.properties().partitioning.partition_count();
        let empty: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(input.schema()).with_partitions(parts));
        for limit in [1 << 10, 1 << 30] {
            let held = Arc::new(Held::default());
            held.uses.store(2, Relaxed);
            let rt = RuntimeEnvBuilder::new().with_memory_limit(limit, 1.0).build_arc()?;
            let task = Arc::new(TaskContext::default().with_runtime(rt));
            let one: Arc<dyn ExecutionPlan> = Arc::new(ReuseExec { input: input.clone(), held: held.clone(), shown: true });
            let two: Arc<dyn ExecutionPlan> = Arc::new(ReuseExec { input: empty.clone(), held: held.clone(), shown: true });
            let (mut first, mut second) = (0, 0);
            for p in 0..parts {
                // (the first use asks first for the first partition, the second for every other)
                let order = if p == 0 { [(&one, &mut first), (&two, &mut second)] } else { [(&two, &mut second), (&one, &mut first)] };
                for (i, (plan, rows)) in order.into_iter().enumerate() {
                    *rows += plan.execute(p, task.clone())?.try_collect::<Vec<_>>().await?.iter().map(|b| b.num_rows()).sum::<usize>();
                    if i == 0 {
                        let spilled = matches!(held.parts()[&p].rows.as_ref().unwrap().known(), Some(Rows::Spilled(_)));
                        assert_eq!(spilled, limit < 1 << 20, "memory limit {limit}, partition {p}");
                    }
                }
            }
            assert_eq!((first, second), (200_000, 200_000), "memory limit {limit}");
            assert!(held.parts().values().all(|p| p.rows.is_none()), "every partition read by both");
            let (memory, disk) = (task.memory_pool().reserved(), task.runtime_env().disk_manager.used_disk_space());
            assert_eq!((memory, disk), (0, 0), "nothing is held once both have read it, memory limit {limit}");
            let (mut third, mut fourth) = (0, 0);
            for p in 0..parts {
                for (plan, rows) in [(&two, &mut third), (&one, &mut fourth)] {
                    *rows += plan.execute(p, task.clone())?.try_collect::<Vec<_>>().await?.iter().map(|b| b.num_rows()).sum::<usize>();
                }
            }
            assert_eq!((third, fourth), (200_000, 200_000), "a third and a fourth read, memory limit {limit}");
            let again = held.again.lock().unwrap().clone().unwrap();
            assert!(again.parts().len() == parts && again.parts().values().all(|p| p.rows.is_some()), "both read one fresh copy's rows");
        }
        Ok(())
    }

    /// A use that goes away while its partition is being held (a join whose build side is empty drops its probe side)
    /// leaves it to the next use, which goes on from where it was: the copy's partitions run once, and every other use
    /// reads every group. So does one that stays and is never asked again (such a join's probe side that is itself a join
    /// whose build side was being held: its future stays in the plan): the others waited for it for ever.
    #[tokio::test]
    async fn a_use_that_goes_away_leaves_its_partition_to_the_next() -> Result<()> {
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        for stays in [false, true] {
            let input = ctx.sql("SELECT item, sum(amount) AS total FROM sales GROUP BY item").await?.create_physical_plan().await?;
            let parts = input.properties().partitioning.partition_count();
            let held = Arc::new(Held::default());
            held.uses.store(3, Relaxed);
            let task = ctx.task_ctx();
            let uses: Vec<Arc<dyn ExecutionPlan>> = (0..3).map(|_| Arc::new(ReuseExec { input: input.clone(), held: held.clone(), shown: true }) as _).collect();
            let (mut left, mut next) = (vec![], vec![]);
            for p in 0..parts {
                let (mut gone, mut waits) = (uses[0].execute(p, task.clone())?, uses[1].execute(p, task.clone())?);
                for asks in [1, 2, 1] {
                    let rows = if asks == 1 { &mut gone } else { &mut waits };
                    assert!(futures::poll!(rows.next()).is_pending(), "partition {p}: its exchange's rows not in yet");
                }
                next.push(waits);
                left.extend(stays.then_some(gone));
            }
            assert!(held.parts().values().all(|p| p.rows.as_ref().unwrap().known().is_none()), "each left halfway");
            let last = (0..parts).map(|p| uses[2].execute(p, task.clone())).collect::<Result<Vec<_>>>()?;
            for reads in [next, last] {
                let mut groups = 0;
                for (p, rows) in reads.into_iter().enumerate() {
                    let rows = tokio::time::timeout(std::time::Duration::from_secs(20), rows.try_collect::<Vec<_>>()).await;
                    let rows = rows.unwrap_or_else(|_| panic!("partition {p} waits for a use never asked again"))?;
                    groups += rows.iter().map(|b| b.num_rows()).sum::<usize>();
                }
                assert_eq!(groups, 1000);
            }
        }
        Ok(())
    }

    /// A plan reset to run again (as `fresh` runs its kept plans) runs each use's own copy, and answers as before.
    #[tokio::test]
    async fn a_plan_reset_runs_each_use_again() -> Result<()> {
        let ctx = session(Arc::new(RuntimeEnv::default()), true).await?;
        let df = ctx.sql(TWICE).await?;
        let plan = df.clone().create_physical_plan().await?;
        assert!(displayable(plan.as_ref()).indent(true).to_string().contains("ReuseExec: uses=2"));
        let first = pretty_format_batches(&datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await?)?.to_string();
        for _ in 0..2 {
            let again = datafusion::physical_plan::execution_plan::reset_plan_states(plan.clone())?;
            assert!(!displayable(again.as_ref()).indent(true).to_string().contains("ReuseExec"));
            assert_eq!(pretty_format_batches(&datafusion::physical_plan::collect(again, ctx.task_ctx()).await?)?.to_string(), first);
        }
        Ok(())
    }
}
